use crate::{err,Client,Result,Sink};
use ox_wire::ui::{OutboundSignal,SignalField};
use serde_json::{json,Value};

pub(crate) struct Pending {id:String,request:Option<Value>,then_model:Option<(String,String)>}
impl Client {
    pub(crate) fn compaction_command(&mut self,q:&Value,sink:&mut Sink)->Result<Value> {
        if q["type"]=="abort_compaction" {
            let Some(pending)=&self.pending_compaction else {
                let Some(operation)=self.pending.clone() else {return Ok(json!({"cancelled":false}));};
                let writer=self.writer()?;
                return self.wire.call(json!({"type":"cancel","writer":writer,"operation":operation}));
            };
            let id=pending.id.clone();let writer=self.writer()?;
            return self.wire.call(json!({"type":"abort_compaction","writer":writer,"session":self.session,"compaction":id}));
        }
        if self.pending_compaction.is_some() || self.pending.is_some() {self.held.push_back(q.clone());return Ok(json!({"held":true}));}
        let writer=self.writer()?;
        let mut then_model = None;
        let request=if q["type"]=="navigate_tree" {
            let at=q["targetId"].as_str().or_else(||q["entryId"].as_str()).filter(|id|!id.is_empty()).ok_or_else(||err("navigation target is required"))?;
            json!({"type":"navigate_summary","writer":writer,"session":self.session,"at":at})
        } else if q["type"]=="set_model" && q["mode"]=="compact_first" {
            if q.get("thinkingLevel").is_some() { return Err(err("compact_first does not combine an effort change")); }
            if q["persist"] == true { return Err(err("compact-first applies to this session; save a default separately")); }
            let provider = q["provider"].as_str().filter(|value| !value.is_empty()).ok_or_else(|| err("provider required"))?.to_owned();
            let model = q["modelId"].as_str().filter(|value| !value.is_empty()).ok_or_else(|| err("modelId required"))?.to_owned();
            then_model = Some((provider, model));
            json!({"type":"start_compaction","writer":writer,"session":self.session})
        } else {
            let instructions=q["customInstructions"].as_str().map(str::trim).filter(|text|!text.is_empty());
            let mut request=json!({"type":"start_compaction","writer":writer,"session":self.session});
            if let Some(instructions)=instructions {request["instructions"]=json!(instructions);}
            request
        };
        let receipt=self.wire.call(request)?;
        if receipt["accepted"]==false {return Err(err(receipt["refusal"].as_str().unwrap_or("compact_refused")));}
        let id=receipt["compaction"].as_str().filter(|id|!id.is_empty())
            .ok_or_else(||err("host did not return a compaction identity"))?.to_owned();
        self.pending_compaction=Some(Pending{id,request:Some(q.clone()),then_model});
        sink.signal(&OutboundSignal::CompactionStart{reason:"manual".into()})?;
        Ok(receipt)
    }
    pub(crate) fn poll_compaction(&mut self,sink:&mut Sink)->Result<()> {
        let Some(pending)=&self.pending_compaction else {return Ok(());};
        let id=pending.id.clone();
        let receipt=self.wire.call(json!({"type":"get_compaction","session":self.session,"compaction":id}))?;
        let Some((aborted,mut result))=terminal(&id,&receipt)? else {return Ok(());};
        sink.signal(&OutboundSignal::CompactionEnd{reason:"manual".into(),aborted,will_retry:false,
            result:result.as_ref().map(|data|SignalField::Present(data.clone())).unwrap_or(SignalField::Null),
            error_message:result.as_ref().err().map(ToString::to_string)})?;
        let pending=self.pending_compaction.take().expect("observed maintenance");
        if let Some((provider, model)) = pending.then_model {
            if result.is_ok() {
                result = self.apply_session_model(&provider, &model, None);
            }
        }
        if pending.request.as_ref().is_some_and(|request|request["type"]=="navigate_tree") {
            if let Ok(value)=&mut result {
                if let Some(text)=value.as_object_mut().and_then(|value|value.remove("targetEditorText")) {value["editorText"]=text;}
                value["cancelled"]=json!(false);
            }
        }
        if let Some(request)=pending.request {sink.response(&request,result)?;}
        Ok(())
    }
    pub(crate) fn detach_compaction_response(&mut self) {
        if let Some(pending)=&mut self.pending_compaction {pending.request=None;}
    }
}
fn terminal(id:&str,receipt:&Value)->Result<Option<(bool,Result<Value>)>> {
    if receipt["compaction"]!=id {return Err(err("compaction result identity mismatch"));}
    Ok(match receipt["state"].as_str() {
        Some("completed")=>Some((false,Ok(receipt["result"].clone()))),
        Some("cancelled")=>Some((true,Err(err("compaction aborted")))),
        Some("failed")=>Some((false,Err(err(receipt["error"].as_str().unwrap_or("compaction failed"))))),
        _=>None,
    })
}
