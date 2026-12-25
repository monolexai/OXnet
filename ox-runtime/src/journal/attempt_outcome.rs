use crate::Error;
use serde::{Serialize,ser::SerializeMap};

pub(super) const USAGE_BASIS:&str="ox-ai:bfa88ce7299749eb7acd337689fb8aed73e63dcc;input-excludes-cache;reasoning-in-output;provider-total";
const PROVIDER_USAGE_BYTES:usize=4096;
#[derive(Serialize)]
struct UsageEvidence<'a> {
    observed_at_ms:u64,
    #[serde(skip_serializing_if="Option::is_none")]
    cache_routing:Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if="Option::is_none")]
    cache_attribution:Option<serde_json::Value>,
    basis:&'static str,provider_usage:Option<&'a serde_json::Value>,provider_usage_complete:bool,
    raw_stop_reason:Option<&'a str>,response_evidence_complete:bool,
    response_id:Option<&'a str>,response_model:Option<&'a str>,usage:Option<serde_json::Value>,version:u32,
}
fn response_field(value:Option<&str>)->Option<&str> {
    value.filter(|s|!s.is_empty() && s.len()<=512 && !s.chars().any(char::is_control))
}
impl<'a> UsageEvidence<'a> {
    fn capture(turn:&'a monolex_ai::AssistantTurn)->Option<Self> {
        if turn.usage.is_none() && turn.response_id.is_none() && turn.response_model.is_none()
            && turn.raw_stop_reason.is_none() && turn.provider_usage.is_none() {return None;}
        let response_id=response_field(turn.response_id.as_deref());
        let response_model=response_field(turn.response_model.as_deref());
        let raw_stop_reason=response_field(turn.raw_stop_reason.as_deref());
        let provider_usage=turn.provider_usage.as_ref().filter(|raw|crate::bounded_json::measure(raw,PROVIDER_USAGE_BYTES).is_ok());
        Some(Self {version:1,basis:USAGE_BASIS,usage:turn.usage.map(|u|u.to_json()),
            observed_at_ms:monolex_ai::prompt_cache::now_ms(),
            cache_routing:turn.cache_routing.as_ref(),
            cache_attribution:turn.provider_usage.as_ref().and_then(monolex_ai::usage::cache_attribution),
            response_id,response_model,raw_stop_reason,provider_usage,
            provider_usage_complete:turn.provider_usage.is_none() || provider_usage.is_some(),
            response_evidence_complete:(turn.response_id.is_none() || response_id.is_some())
                && (turn.response_model.is_none() || response_model.is_some())
                && (turn.raw_stop_reason.is_none() || raw_stop_reason.is_some())})
    }
}

pub(super) struct Outcome<'a> {
    result:&'a Result<monolex_ai::AssistantTurn,Error>,
    failure:Option<(String,&'static str,&'static str)>,
    usage:Option<UsageEvidence<'a>>,
}
impl<'a> Outcome<'a> {
    pub(super) fn capture(result:&'a Result<monolex_ai::AssistantTurn,Error>)->Self {
        let failure=result.as_ref().err().map(|e|(e.to_string(),match e {
            Error::Model(_)=>"model",Error::Io(_)=>"io",Error::Sqlite(_)=>"sqlite",Error::Transaction(_)=>"storage",Error::Usage(_)=>"usage",
            Error::Custody(_)=>"custody",Error::Conflict(_)=>"conflict",Error::Cancelled(_)=>"cancelled",
            Error::Limited|Error::Budget(_)=>"limited",Error::Deny(_)=>"denied",Error::Dependency(_)=>"dependency",
        },if matches!(e,Error::Cancelled(_)){"cancelled"}else{"failed"}));
        Self {result,failure,usage:result.as_ref().ok().and_then(UsageEvidence::capture)}
    }
}
#[derive(Serialize)]
struct Call<'a> {arguments:&'a str,id:&'a str,name:&'a str}
struct Calls<'a>(&'a [monolex_ai::ToolCall]);
impl Serialize for Calls<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        s.collect_seq(self.0.iter().map(|c|Call {arguments:&c.arguments,id:&c.id,name:&c.name}))
    }
}
impl Serialize for Outcome<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        let mut map=s.serialize_map(None)?;
        if let Some((error,kind,_))=&self.failure {map.serialize_entry("error",error)?;map.serialize_entry("error_kind",kind)?;}
        if let Err(Error::Model(message)) = self.result {
            if let Some(provider_error) = message.provider_error() {
                map.serialize_entry("provider_error", provider_error)?;
            }
        }
        match self.result {
            Ok(turn)=>{
                if let Some(content)=&turn.provider_content {map.serialize_entry("provider_content",content)?;}
                map.serialize_entry("status","response")?;map.serialize_entry("stop_reason",&turn.stop_reason)?;
                map.serialize_entry("text",&turn.text)?;map.serialize_entry("thinking",&turn.thinking)?;
                map.serialize_entry("tool_calls",&Calls(&turn.tool_calls))?;
                if let Some(usage)=&self.usage {map.serialize_entry("usage_evidence",usage)?;}
            },
            Err(_)=>map.serialize_entry("status",&self.failure.as_ref().unwrap().2)?,
        }
        map.end()
    }
}

