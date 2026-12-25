use crate::{journal::HistoryReceipt,tools::OutcomeView};
use serde::{Serialize,Serializer,ser::SerializeMap};
use serde_json::Value;

#[derive(Clone,Copy)]
pub(crate) enum EventView<'a> {
    Legacy(&'a Value),
    PublishedReply {event:&'a Value, session:&'a str, admission:&'a str, after:i64},
    StoredMessageEnd {event:&'a serde_json::value::RawValue, published:Option<(&'a str,&'a str,i64)>},
    CommittedReply {message:&'a Value, session:&'a str, admission:&'a str, execution:&'a str,
        entry:&'a str, revision:i64, after:i64, bytes:usize},
    CommittedHint {session:&'a str, admission:&'a str, bytes:usize},
    ToolPreview {call:&'a str,name:&'a str,args:&'a Value,text:Option<&'a str>,stopped:Option<bool>},
    ToolEnd {call:&'a str,name:&'a str,never_started:Option<&'a Value>,result:OutcomeView<'a>,error:bool,receipt:Option<&'a HistoryReceipt>},
}
impl EventView<'_> {
    pub(crate) fn committed_route(&self) -> Option<(&str,&str,usize)> {
        match self {
            Self::CommittedReply {session,admission,bytes,..} | Self::CommittedHint {session,admission,bytes} => Some((session,admission,*bytes)),
            Self::Legacy(v) if v["type"]=="reply_committed" => Some((v["session"].as_str()?,v["operationId"].as_str()?,0)),
            _ => None,
        }
    }
    pub(crate) fn painted(&self)->bool {match self {
        Self::Legacy(value)=>value["type"]=="message_end" && value.pointer("/message/role").and_then(Value::as_str)==Some("assistant"),
        Self::PublishedReply {..}|Self::StoredMessageEnd {..}=>true,
        _=>false,
    }}
}
#[derive(Serialize)]
struct Text<'a> {text:&'a str,#[serde(rename="type")]kind:&'static str}
struct Partial<'a>(Option<&'a str>);
impl Serialize for Partial<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        let mut map=s.serialize_map(Some(1))?;
        if let Some(text)=self.0 {map.serialize_entry("content",&[Text {text,kind:"text"}])?;}
        else {map.serialize_entry("content",&[] as &[Text<'_>])?;}
        map.end()
    }
}
impl Serialize for EventView<'_> {
    fn serialize<S:Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        match self {
            Self::Legacy(value)|Self::PublishedReply {event:value,..}=>value.serialize(s),
            Self::StoredMessageEnd {event,..}=>event.serialize(s),
            Self::CommittedHint {..}=>{
                let mut map=s.serialize_map(Some(1))?;
                map.serialize_entry("type","reply_committed")?;
                map.end()
            }
            Self::CommittedReply {message,session,admission,execution,entry,revision,after,..}=>{
                let mut map=s.serialize_map(Some(8))?;
                map.serialize_entry("type","reply_committed")?;
                map.serialize_entry("session",session)?;
                map.serialize_entry("operationId",admission)?;
                map.serialize_entry("executionId",execution)?;
                map.serialize_entry("historyEntryId",entry)?;
                map.serialize_entry("historyRevision",revision)?;
                map.serialize_entry("after",after)?;
                map.serialize_entry("message",message)?;
                map.end()
            }
            Self::ToolPreview {call,name,args,text,stopped}=>{
                let mut map=s.serialize_map(Some(5+usize::from(stopped.is_some())))?;
                map.serialize_entry("args",args)?;
                map.serialize_entry("partialResult",&Partial(*text))?;
                if let Some(stopped)=stopped {map.serialize_entry("previewStopped",stopped)?;}
                map.serialize_entry("toolCallId",call)?;map.serialize_entry("toolName",name)?;
                map.serialize_entry("type","tool_execution_update")?;map.end()
            },
            Self::ToolEnd {call,name,never_started,result,error,receipt}=>{
                let mut map=s.serialize_map(Some(7+usize::from(never_started.is_some())))?;
                if let Some(args)=never_started {map.serialize_entry("args",args)?;}
                map.serialize_entry("historyEntryId",&receipt.map(|r|r.entry_id.as_str()))?;
                map.serialize_entry("historyRevision",&receipt.map(|r|r.revision))?;
                map.serialize_entry("isError",error)?;map.serialize_entry("result",&result.painted())?;
                map.serialize_entry("toolCallId",call)?;map.serialize_entry("toolName",name)?;
                map.serialize_entry("type","tool_execution_end")?;map.end()
            },
        }
    }
}

