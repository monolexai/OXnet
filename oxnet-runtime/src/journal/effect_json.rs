use crate::{bounded_json::{self, ReservedJson}, Error};
use serde::Serialize;

pub(super) struct EncodedEffect {
    start: usize,
    pub event: ReservedJson,
}
impl EncodedEffect {
    pub fn new(call: &str, outcome: &impl Serialize, uncertain: bool) -> Result<Self, Error> {
        let owner = crate::host::worker::request_memory().map(|b| b.quota());
        let key = if uncertain { "observation" } else { "outcome" };
        let prefix = format!("{{\"call_id\":{},\"{key}\":",serde_json::to_string(call)?);
        let event = bounded_json::encode_framed(outcome,owner,&prefix,"}")?;
        Ok(Self {start:prefix.len(),event})
    }
    pub fn payload(&self) -> &str {
        &self.event.as_str()[self.start..self.event.len()-1]
    }
}

