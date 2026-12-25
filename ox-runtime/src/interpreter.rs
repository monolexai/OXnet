use crate::{
    abort_requested, emit_tool, exec_bash_tool_streaming, execution_head, host::limits, journal::Journal,
    now_iso, tool_session_env, tools, ChatMsg, EnvImage, Envelope, Error,
};
use ox_core::{ModelCycle, ToolDecision};
use serde_json::json;

fn accepted_tool_denial(name:&str)->Option<tools::ToolOutput> {
    if crate::host::worker::current().is_none(){
        return (matches!(name,"Peer"|"Role") || !limits::current().offers(name))
            .then(||tools::ToolOutput::denied("Not executed: this tool is not used here"));
    }
    let accepted=crate::host::worker::resources();
    if accepted.as_ref().and_then(|r|r.tool_names.as_ref()).is_some_and(|names|names.iter().any(|n|n==name)) {
        None
    } else {
        Some(tools::ToolOutput::with_status("Not executed: tool is outside the accepted host selection",tools::ToolStatus::Denied))
    }
}
pub(crate) enum FrontierExit { Settled, Preserve, Child(monolex_ai::ToolCall) }
pub(crate) fn frontier(session:&str,model:&str,env:&mut Envelope,journal:&mut Journal,operation:&str,
    mut calls:Vec<monolex_ai::ToolCall>,mut recorded:Option<ModelCycle>,json_out:bool,delegation:bool)->Result<FrontierExit,Error> {
    while !calls.is_empty() {
        if delegation && crate::host::worker::quiesce_requested() && !abort_requested() && journal.resident_work(operation)? {return Ok(FrontierExit::Preserve);}
        let task=if delegation {calls.iter().position(|c|matches!(c.name.as_str(),"Task"|"Service") && accepted_tool_denial(&c.name).is_none()
            && tools::validate_arguments(&c.name,&c.arguments).is_ok()
            && matches!(crate::journal::remote_children::undeliverable(journal.connection(),c),Ok(None)))}else{None};
        let prefix=task.unwrap_or(calls.len());
        if prefix>0 {
            let tail=calls.split_off(prefix);
            let mut cycle=match recorded.take() {Some(cycle)=>cycle,None=>journal.response_cycle(operation,&calls)?};
            if !tools(session,model,env,journal,operation,calls,json_out,&mut cycle,None)? {return Ok(FrontierExit::Preserve);}
            cycle.response_processed().map_err(|e|Error::Custody(e.to_string()))?;calls=tail;
        }
        if calls.is_empty() {break;}
        if delegation && crate::host::worker::quiesce_requested() && !abort_requested() && journal.resident_work(operation)? {return Ok(FrontierExit::Preserve);}
        let call=calls.remove(0);let args:serde_json::Value=serde_json::from_str(&call.arguments)?;
        if !abort_requested() {
            match crate::host::approval_wait::prepare(journal,operation,&call.id,&call.name,&args,None)? {
                crate::host::approval_wait::Gate::Refused {..}=>{},
                crate::host::approval_wait::Gate::Postponed=>return Ok(FrontierExit::Preserve),
                _=>return Ok(FrontierExit::Child(call)),
            }
        }
        let mut cycle=match recorded.take() {Some(cycle)=>cycle,None=>journal.response_cycle(operation,std::slice::from_ref(&call))?};
        if !tools(session,model,env,journal,operation,vec![call],json_out,&mut cycle,None)? {return Ok(FrontierExit::Preserve);}
    }Ok(FrontierExit::Settled)
}

pub(crate) struct ReadPlan<'a> {
    pub history: crate::session::Session,
    pub message: serde_json::Value,
    pub attempt: &'a str,
}

pub(crate) fn tools(
    session: &str,
    model: &str,
    env: &mut Envelope,
    journal: &mut Journal,
    operation: &str,
    calls: Vec<monolex_ai::ToolCall>,
    json_out: bool,
    cycle: &mut ModelCycle,
    mut plan: Option<ReadPlan<'_>>,
) -> Result<bool, Error> {
    let fault = |e: ox_core::Fault| Error::Custody(e.to_string());
    cycle.begin_tools(calls.iter().map(|c| c.id.clone()).collect()).map_err(fault)?;
    let kernel = cycle.tools_mut().map_err(fault)?;
    for call in &calls {
        if plan.is_none() && crate::host::worker::quiesce_requested() && !abort_requested() && journal.resident_work(operation)? {return Ok(false);}
        let mut call=std::borrow::Cow::Borrowed(call);
        let mut args: serde_json::Value = serde_json::from_str(&call.arguments)
            .map_err(|e| Error::Custody(format!("committed tool arguments are invalid: {e}")))?;
        let (mut effective_arguments, invalid) = match tools::validate_arguments(&call.name, &call.arguments) {
            Ok(effective) => (Some(effective), None),
            Err(denied) => (None, Some(denied)),
        };
        let mut denied=accepted_tool_denial(&call.name).or(invalid);
        if denied.is_none() {
            denied=crate::journal::remote_children::undeliverable(journal.connection(),&call)?.map(tools::ToolOutput::denied);
        }
        let mut before=crate::hooks::Before::default();
        if let Some(effective)=effective_arguments.as_deref().filter(|_|denied.is_none() && plan.is_none() && !abort_requested()) {
            before=tools::with_session_env(tool_session_env(session,model,&env.thinking),||
                crate::hooks::before_tool(journal,operation,&call,effective))?;
        }
        denied=denied.or(before.refused.take().map(tools::ToolOutput::denied));
        if let Some(changed)=before.arguments.take().filter(|_|denied.is_none()) {
            args=serde_json::from_str(&changed)?;
            effective_arguments=tools::validate_arguments(&call.name,&changed).ok();
            call.to_mut().arguments=changed;
        }
        let mut approval=None;let mut approval_decision=None;
        if denied.is_none() && !abort_requested() {
            let changes=call.name!=tools::terminal::NAME || tools::terminal::types(&args);
            let question=before.question().or_else(||(changes && limits::current().asks(&call.name)).then_some(true));
            match crate::host::approval_wait::prepare(journal,operation,&call.id,&call.name,&args,question)? {
                crate::host::approval_wait::Gate::NotRequired=>{},
                crate::host::approval_wait::Gate::Postponed=>return Ok(false),
                crate::host::approval_wait::Gate::Approved {host,ticket,expires_ms}=>approval=Some((host,ticket,expires_ms)),
                crate::host::approval_wait::Gate::Refused {output,decision}=>{
                    denied=Some(match &before.asked {
                        Some(asked) if output.status==tools::ToolStatus::Denied=>tools::ToolOutput::denied(asked.not_allowed()),
                        _=>output,
                    });
                    approval_decision=decision;
                },
            }
        }
        let cancelled=abort_requested();
        let mut nonexecution = match kernel.next_with_denial(cancelled,denied.is_some()).map_err(fault)? {
            ToolDecision::RecordNonexecution(id) if id == call.id => true,
            ToolDecision::RecordIntent(id) if id == call.id => false,
            _ => {
                return Err(Error::Custody(
                    "kernel selected an unexpected tool effect".into(),
                ))
            }
        };
        if let Some(plan)=plan.take() {
            crate::assistant_publication::CommittedAssistant::store_plan(
                plan.history,plan.message,operation,journal,plan.attempt,session,
                &calls,(!nonexecution).then_some(&args))?.publish(emit_tool);
        } else if !nonexecution {
            let refused=if let Some((host,ticket,expires_ms))=&approval {
                match crate::host::approval_wait::dispatch(host,ticket,*expires_ms,journal,operation,&call.id,&call.name,&args)? {
                    crate::host::approval_wait::Dispatch::Committed=>None,
                    crate::host::approval_wait::Dispatch::Refused(verdict)=>Some(verdict),
                }
            }else{journal.dispatch_plan(operation,&call.id,&call.name,&args)?;None};
            if let Some(verdict)=refused {
                let cancelled=abort_requested() || verdict==ox_core::ApprovalVerdict::Cancelled;
                let reason=if cancelled {"cancelled"}else {match verdict {
                    ox_core::ApprovalVerdict::Denied=>"denied",
                    ox_core::ApprovalVerdict::Expired=>"expired",
                    ox_core::ApprovalVerdict::Stale=>"stale",
                    _=>return Err(Error::Custody("approval dispatch returned a nonterminal refusal".into())),
                }};
                kernel.intent_refused(&call.id,cancelled).map_err(fault)?;
                nonexecution=true;approval_decision=Some(reason);
                denied=Some(tools::ToolOutput::with_status(format!("Not executed: approval {reason} before dispatch"),
                    if cancelled {tools::ToolStatus::Cancelled}else{tools::ToolStatus::Denied}));
            }
        }
        let began=std::time::Instant::now();
        let mut out = if nonexecution {
            if !cancelled && denied.is_some() {denied.unwrap()} else {
            tools::ToolOutput::with_status(
                "Not executed: execution cancelled before dispatch",
                tools::ToolStatus::Cancelled,
            )
            }
        } else {
            let effective_arguments = effective_arguments.as_deref()
                .ok_or_else(|| Error::Custody("tool execution lacks validated arguments".into()))?;
            if kernel.intent_committed(&call.id).map_err(fault)?
                != ToolDecision::Execute(call.id.clone())
            {
                return Err(Error::Custody(
                    "kernel did not authorize tool execution".into(),
                ));
            }
            emit_tool(
                json!({"type":"tool_execution_start","toolCallId":call.id,"toolName":call.name,"args":args}),
            );
            if call.name == crate::host::ui_questions::NAME {
                match crate::host::ui_questions::run(journal,operation,&call.id,&args) {
                    Ok(output)=>output,
                    Err(Error::Deny(reason)|Error::Usage(reason)|Error::Conflict(reason)|Error::Budget(reason))=>tools::ToolOutput::denied(reason),
                    Err(Error::Cancelled(reason))=>tools::ToolOutput::with_status(reason,tools::ToolStatus::Cancelled),
                    Err(error)=>return Err(error),
                }
            } else if call.name == "Role" {
                let lease=crate::host::worker::peer_segment()?;
                match journal.role_tool(&lease,&call) {
                    Ok(value)=>tools::ToolOutput::text(serde_json::to_string(&value)?),
                    Err(Error::Deny(reason)|Error::Usage(reason)|Error::Conflict(reason)|Error::Budget(reason))=>tools::ToolOutput::denied(reason),
                    Err(error)=>return Err(error),
                }
            } else if call.name == "Peer" {
                let lease = crate::host::worker::peer_segment()?;
                match journal.peer_tool(&lease, &call) {
                    Ok(value) => tools::ToolOutput::text(
                        crate::bounded_json::encode(&value, ox_host_wire::DEFAULT_MAX_FRAME_BYTES, false)?),
                    Err(Error::Deny(reason) | Error::Usage(reason) | Error::Conflict(reason)
                        | Error::Budget(reason)) => tools::ToolOutput::denied(reason),
                    Err(Error::Limited) => tools::ToolOutput::denied("Peer capacity reached"),
                    Err(Error::Cancelled(reason)) => tools::ToolOutput::with_status(
                        reason, tools::ToolStatus::Cancelled),
                    Err(error) => return Err(error),
                }
            } else if call.name == "bash" {
                exec_bash_tool_streaming(
                    session,
                    model,
                    &env.thinking,
                    &call.id,
                    &call.name,
                    &args,
                    effective_arguments,
                )
            } else {
                tools::with_session_env(tool_session_env(session, model, &env.thinking), || {
                    crate::rewind::with_call_id(&call.id, || tools::exec_validated(&call.name, effective_arguments))
                })
            }
        };
        if !out.artifacts.is_empty() {match crate::runtime_root() {
            Ok(root)=>out.publish_artifacts(&root),
            Err(_)=>out.artifact_root_unavailable(),
        }}
        tools::with_session_env(tool_session_env(session,model,&env.thinking),|| {
            let mut said=crate::hooks::after_tool(operation,&call,effective_arguments.as_deref(),std::mem::take(&mut before.remarks),began.elapsed(),&mut out);
            said.extend(crate::lsp::after_tool(&call.name,effective_arguments.as_deref(),out.status));
            crate::hooks::append(&mut out,&said);
        });
        if !nonexecution {
            kernel
                .outcome_observed(&call.id, out.status == tools::ToolStatus::Uncertain)
                .map_err(fault)?;
        }
        let record = out.view(approval_decision);
        let receipt = if out.status == tools::ToolStatus::Uncertain {
            journal.settle_view(operation, &call.id, record)?;
            None
        } else {
            let mut history = execution_head(session, &env.messages)?;
            Some(history.commit_tool_result_view(journal, operation, &call.id, &call.name, record, None)?)
        };
        if receipt.is_some() {
            kernel.result_committed(&call.id).map_err(fault)?;
        }
        crate::emit_tool_view(crate::event_view::EventView::ToolEnd {
            call:&call.id,name:&call.name,never_started:nonexecution.then_some(&args),result:record,error:out.is_error(),receipt:receipt.as_ref(),
        });
        if json_out {
            println!(
                "{}",
                json!({"type":"tool_result","id":call.id,"name":call.name,"ok":!out.is_error(),"status":out.status})
            );
        }
        if out.status == tools::ToolStatus::Uncertain {
            return Err(Error::Custody(
                "tool outcome remains uncertain; reconciliation required".into(),
            ));
        }
        env.messages.push(ChatMsg {
            provider_content:None,
            role: "tool".into(),
            text: out.text.into(),
            ts: now_iso(),
            thinking: String::new(),
            tool_call_id: Some(call.id.clone()),
            tool_calls: vec![],
            images: out
                .images
                .into_iter()
                .map(|i| EnvImage {
                    data: i.data.into(),
                    mime_type: i.mime_type,
                })
                .collect(),
        });
    }
    if kernel.next(abort_requested()).map_err(fault)? != ToolDecision::Finished {
        return Err(Error::Custody(
            "tool batch did not settle completely".into(),
        ));
    }
    Ok(true)
}
