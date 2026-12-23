use std::sync::Arc;
use oxv1_memory::{OwnedBuffer,Quota,Resources};
use crate::Error;

pub(crate) const DEFAULT_LIMIT:usize=64*1024*1024;
pub(crate) fn context_quota()->Arc<Quota> {Quota::new(Resources {bytes:128*1024*1024,buffers:32768})}
pub(crate) fn context_snapshot(quota:&Quota)->serde_json::Value {
    let s=quota.snapshot();serde_json::json!({"limit":s.limit.bytes,"reserved":s.used.bytes,
        "peak_reserved":s.peak.bytes,"reserved_buffers":s.used.buffers,"peak_reserved_buffers":s.peak.buffers,
        "denials":s.denials,"scope":"selected_context_arenas","heap_accounting":false,"poisoned":s.poisoned})
}
const BUFFER_LIMIT:usize=1024;
pub(crate) struct Budget {quota:Arc<Quota>}
impl Budget {
    pub(crate) fn from_quota(quota:Arc<Quota>)->Arc<Self> {Arc::new(Self {quota})}
    pub(crate) fn quota(&self)->Arc<Quota> {self.quota.clone()}
    pub(crate) fn new(limit:usize)->Arc<Self> {
        Arc::new(Self {quota:Quota::new(Resources {bytes:limit,buffers:BUFFER_LIMIT})})
    }
    pub(crate) fn owned_buffer(&self,maximum:usize)->Result<OwnedBuffer,Error> {
        OwnedBuffer::new(self.quota.clone(),maximum).map_err(|e|Error::Budget(e.to_string()))
    }
    pub(crate) fn snapshot(&self)->serde_json::Value {
        let s=self.quota.snapshot();
        serde_json::json!({"limit":s.limit.bytes,"reserved":s.used.bytes,
            "peak_reserved":s.peak.bytes,"denials":s.denials,
            "buffer_limit":s.limit.buffers,"reserved_buffers":s.used.buffers,
            "peak_reserved_buffers":s.peak.buffers,"poisoned":s.poisoned,
            "scope":"journal_and_provider_raw_io","heap_accounting":false})
    }
}

