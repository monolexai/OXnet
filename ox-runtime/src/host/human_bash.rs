use super::worker::{self,Config};
use crate::{journal::Journal,tools::{self,ToolOutput,ToolStatus},Error};
use ox_host_wire::host::Work;
use rusqlite::{params,Connection,OptionalExtension};
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};

const CALL:&str="human-bash";

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct Request {pub command:String,pub exclude_from_context:bool}
impl Request {
    pub(crate) fn arguments(&self)->Value {json!({"command":self.command,"timeout":120})}
}
pub(crate) fn validate(request:&Request)->Result<(),Error> {
    if request.command.trim().is_empty() || request.command.contains('\0') {
        return Err(Error::Usage("human Bash command must be nonempty and contain no NUL".into()));
    }
    Ok(())
}
pub(crate) fn require_admission(db:&Connection,session:&str,operation:&str)->Result<Request,Error> {
    let row:Option<Option<String>>=db.query_row("SELECT json_extract(payload,'$.human_bash') FROM admissions WHERE session_id=?1 AND id=?2",
        params![session,operation],|r|r.get(0)).optional()?;
    let raw=row.ok_or_else(||Error::Deny("human Bash admission not found".into()))?;
    Ok(serde_json::from_str(&raw.ok_or_else(||Error::Deny("operation is not a human Bash admission".into()))?)?)
}

pub(crate) fn receipt(db:&Connection,session:&str,operation:&str)->Result<Option<Value>,Error> {
    let human:bool=db.prepare_cached("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2 AND json_type(payload,'$.human_bash')='object')")?
        .query_row(params![session,operation],|r|r.get(0))?;
    if !human {return Ok(None);}
    let request=require_admission(db,session,operation)?;
    let raw:Option<Option<String>>=db.query_row("SELECT e.outcome FROM admissions a JOIN human_tool_plans h ON h.operation_id=a.execution_id
        JOIN effects e ON e.operation_id=h.operation_id AND e.call_id=h.call_id
        WHERE a.session_id=?1 AND a.id=?2",params![session,operation],|r|r.get(0)).optional()?;
    let result=match raw.flatten() {
        Some(raw)=>result(&serde_json::from_str(&raw)?),None=>Value::Null,
    };
    Ok(Some(json!({"command":request.command,"excludeFromContext":request.exclude_from_context,"result":result})))
}

pub(crate) fn result(outcome:&Value)->Value {
    let status=outcome["status"].as_str().unwrap_or("");
    let output=outcome["content"].as_array().into_iter().flatten().filter(|v|v["type"]=="text").filter_map(|v|v["text"].as_str()).collect::<String>();
    let mut result=json!({"output":output,"exitCode":outcome["exitCode"],"cancelled":status=="cancelled",
        "timedOut":status=="timed_out","truncated":output.contains("[truncated]"),"status":status,"isError":status!="succeeded"});
    if let Some(display)=outcome.get("displayOutput") {result["displayOutput"]=display.clone();}
    result
}
pub(crate) fn history_message(request:&Request,outcome:&Value)->Result<Value,Error> {
    let value=result(outcome);
    if outcome["status"]=="uncertain" {return Err(Error::Custody("uncertain human Bash cannot publish known history".into()));}
    let mut message=crate::session::bash_execution_message(&request.command,value["output"].as_str().unwrap(),
        value["exitCode"].as_i64(),value["cancelled"]==true,value["truncated"]==true,None,request.exclude_from_context);
    message["status"]=outcome["status"].clone();message["isError"]=value["isError"].clone();
    if let Some(display)=outcome.get("displayOutput") {message["displayOutput"]=display.clone();}
    message["origin"]=json!("human");Ok(message)
}

pub(crate) fn run(work:&Work,config:&Config,request:Request,segmented:bool)->Result<crate::prompt_segment::Exit,Error> {
    validate(&request)?;
    let _cwd=worker::enter_cwd(Some(&work.session))?;
    let custody=worker::initial_custody(&config.root,&work.session)?;
    if segmented {worker::retain_custody(custody.clone())?;}
    let mut journal=Journal::open(&config.root)?;
    journal.recover_session(&custody)?;
    let mut env=crate::load_execution_envelope(&work.session)?;
    let execution=uuid::Uuid::new_v4().to_string();
    let mut payload=json!({"human_bash":request,"origin":"human","model":null,"provider":null,
        "execution_epoch":custody.epoch,"event_buffer_bytes":config.event_bytes,
        "host_context":worker::context_stamp(),"worker_execution":{"executor":if worker::process_profile(){"subprocess"}else{"in_process"},
            "pid":std::process::id(),"work":work}});
    if let Some(policy)=worker::approval_policy() {payload["approval_policy"]=serde_json::to_value(policy)?;}
    if !journal.claim_human_bash(work,&execution,&payload)? {
        return Ok(crate::prompt_segment::Exit::Completed(work.session.clone()));
    }
    let completion=journal.execute_finalized(&execution,|journal| {
        if segmented {journal.start_segment(work,&execution,&custody)?;}
        let args=request.arguments();
        journal.plan_human_bash(work,&execution,CALL,&request,&args)?;
        let mut denied=if worker::resources().and_then(|r|r.tool_names.clone()).is_some_and(|names|names.iter().any(|name|name=="bash")) {
            None
        } else {Some(ToolOutput::denied("Not executed: bash is outside the accepted host tool selection"))};
        let mut decision=None;let mut approval=None;
        if denied.is_none() && !crate::abort_requested() {
            match super::approval_wait::prepare(journal,&execution,CALL,"bash",&args,None)? {
                super::approval_wait::Gate::NotRequired=>{},
                super::approval_wait::Gate::Postponed=>denied=Some(ToolOutput::with_status(
                    "Not executed: the host stopped while this waited for permission",ToolStatus::Cancelled)),
                super::approval_wait::Gate::Approved{host,ticket,expires_ms}=>approval=Some((host,ticket,expires_ms)),
                super::approval_wait::Gate::Refused{output,decision:why}=>{denied=Some(output);decision=why;}
            }
        }
        let mut out=if crate::abort_requested() {
            ToolOutput::with_status("Not executed: human Bash cancelled before dispatch",ToolStatus::Cancelled)
        } else if let Some(output)=denied {output} else {
            let dispatch=if let Some((host,ticket,expires))=&approval {
                super::approval_wait::dispatch(host,ticket,*expires,journal,&execution,CALL,"bash",&args)?
            } else {journal.dispatch_plan(&execution,CALL,"bash",&args)?;super::approval_wait::Dispatch::Committed};
            match dispatch {
                super::approval_wait::Dispatch::Committed=>{
                    let emit=crate::TOOL_EMIT.with(|slot|slot.borrow().clone());
                    tools::with_session_env(
                        crate::tool_session_env(&work.session,&config.model,&config.thinking),||tools::exec_bash_chunked(&args.to_string(),Some(&|delta| {
                            if let Some(emit)=&emit {
                                let event=json!({"type":"bash_execution_update","id":work.operation,"delta":delta});
                                emit.send_view(crate::event_view::EventView::Legacy(&event));
                            }
                        })))
                },
                super::approval_wait::Dispatch::Refused(verdict)=>{
                    let cancelled=verdict==ox_core::ApprovalVerdict::Cancelled || crate::abort_requested();
                    decision=Some(if cancelled{"cancelled"}else{match verdict {
                        ox_core::ApprovalVerdict::Denied=>"denied",ox_core::ApprovalVerdict::Expired=>"expired",
                        ox_core::ApprovalVerdict::Stale=>"stale",_=>return Err(Error::Custody("nonterminal human Bash approval refusal".into())),
                    }});
                    ToolOutput::with_status(format!("Not executed: approval {} before dispatch",decision.unwrap()),if cancelled{ToolStatus::Cancelled}else{ToolStatus::Denied})
                }
            }
        };
        if !out.artifacts.is_empty(){out.publish_artifacts(&config.root);}
        if out.status==ToolStatus::Uncertain {
            journal.settle_view(&execution,CALL,out.view(decision))?;
            return Err(Error::Custody("human Bash effect remains uncertain; command is not replayable".into()));
        }
        let mut history=crate::execution_session(&work.session,&env.messages)?;
        history.commit_human_bash(journal,&execution,CALL,&request,out.view(decision))?;
        if out.status==ToolStatus::Cancelled {return Err(Error::Cancelled("human Bash cancelled"));}
        env=crate::load_execution_envelope(&work.session)?;
        crate::completion::Completion::prepare(env.clone(),None)
    },|tx,completion|completion.commit(tx,&execution))?;
    completion.publish(journal.connection(),None)?;
    Ok(crate::prompt_segment::Exit::Completed(work.session.clone()))
}

