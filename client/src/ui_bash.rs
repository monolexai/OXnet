use crate::{err,wire,Client,Result,Sink};
use serde_json::{json,Value};

pub(crate) struct Pending {pub(crate) operation:String,request:Option<Value>}

fn request(q:&Value)->Result<(String,bool)> {
    let command=q["command"].as_str().filter(|s|!s.trim().is_empty())
        .ok_or_else(||err("Bash command is required"))?;
    if command.contains('\0') {return Err(err("Bash command contains NUL"));}
    let exclude=match q.get("excludeFromContext") {None=>false,Some(value)=>value.as_bool().ok_or_else(||err("excludeFromContext must be boolean"))?};
    Ok((command.into(),exclude))
}

impl Client {
    pub(crate) fn observe_bash(&mut self,operation:&str,receipt:&Value) {
        if self.pending_bash.is_none() && receipt.get("humanBash").is_some() {
            self.pending_bash=Some(Pending{operation:operation.into(),request:None});
        }
    }

    pub(crate) fn bash_command(&mut self,q:&Value,sink:&mut Sink)->Result<Value> {
        match q["type"].as_str() {
            Some("bash")=>{
                if self.pending.is_some() {self.held.push_back(q.clone());return Ok(json!({"held":true}));}
                let (command,exclude)=request(q)?;
                let writer=self.writer()?;
                let operation=uuid::Uuid::new_v4().to_string();
                self.save_pending(Some(operation.clone()))?;
                self.pending_bash=Some(Pending{operation:operation.clone(),request:Some(q.clone())});
                match self.wire.call(json!({"type":"submit_bash","writer":writer,"operation":operation,
                    "command":command,"exclude_from_context":exclude})) {
                    Ok(receipt)=>Ok(receipt),
                    Err(error) if matches!(wire::refusal(error.as_ref()),Some("invalid"|"busy"|"unauthorized"))=>{
                        self.pending_bash=None;self.restore_refused(None);Err(error)
                    }
                    Err(error)=>{
                        sink.note(format!("Bash admission {operation} is not confirmed: {error}. Original operation retained; command was not resubmitted."))?;
                        Ok(json!({"operationId":operation,"status":"unknown"}))
                    }
                }
            }
            Some("abort_bash")=>{
                let Some(operation)=self.pending.clone() else {return Ok(json!({"cancelled":false}));};
                let writer=self.writer()?;
                self.wire.call(json!({"type":"cancel_human_bash","writer":writer,"operation":operation}))
            }
            _=>Err(err("not a Bash UI command")),
        }
    }

    pub(crate) fn settle_bash(&mut self,operation:&str,receipt:&Value,sink:&mut Sink)->Result<bool> {
        let bound=self.pending_bash.as_ref().is_some_and(|pending|pending.operation==operation);
        if !bound && receipt.get("humanBash").is_none() {return Ok(false);}
        if !matches!(receipt["state"].as_str(),Some("completed"|"stopped"|"cancelled")) {return Ok(true);}
        let pending=if bound {self.pending_bash.take()}else{None};
        let result=terminal_result(receipt);
        if let Some(q)=pending.and_then(|pending|pending.request) {
            sink.response(&q,result)?;
        } else if let Err(error)=result {
            sink.note(format!("Human Bash operation {operation}: {error}"))?;
        }
        Ok(true)
    }

    pub(crate) fn refuse_bash(&mut self,reason:String,sink:&mut Sink)->Result<()> {
        if let Some(q)=self.pending_bash.take().and_then(|pending|pending.request) {
            sink.response(&q,Err(err(reason)))?;
        }
        Ok(())
    }

    pub(crate) fn detach_bash_response(&mut self) {
        if let Some(pending)=&mut self.pending_bash {pending.request=None;}
    }
}

fn terminal_result(receipt:&Value)->Result<Value> {
    let result=&receipt["humanBash"]["result"];
    if result["status"]=="uncertain" || receipt["executionOutcome"]["kind"]=="uncertain" {
        return Err(err("Bash external effects remain uncertain; inspect the original operation before retrying"));
    }
    if result.is_object() && result["output"].is_string() {
        let mut painted=result.clone();crate::ui_output::bash_result(&mut painted);return Ok(painted);
    }
    if receipt["state"]=="cancelled" && receipt["executionId"].is_null() {
        return Ok(json!({"output":"Not executed: Bash cancelled before dispatch","cancelled":true,"exitCode":null,"status":"cancelled"}));
    }
    Err(err(format!("Bash ended without a confirmed effect result: {receipt}")))
}

pub(crate) fn stream_event(event:&Value,sink:&mut Sink)->Result<bool> {
    if event["type"]!="bash_execution_update" {return Ok(false);}
    if !event["delta"].is_string() {return Ok(true);}
    sink.emit(event)?;Ok(true)
}

