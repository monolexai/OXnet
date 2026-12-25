use crate::remote::{self, EndpointRef, HostBinding, ValidationError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostScope {
    pub source_host_boot: String,
    pub target_host_boot: String,
    pub source_placement_epoch:Option<remote::DecimalU64>,
    pub target_placement_epoch:Option<remote::DecimalU64>,
}
impl HostScope {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if [self.source_placement_epoch,self.target_placement_epoch].into_iter().flatten().any(|n|n.0>i64::MAX as u64) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn source(&self, original: &EndpointRef, current: &HostBinding) -> bool {
        self.source_host_boot == current.host_boot && self.source_placement_epoch==current.placement_epoch && advances(original, &current.endpoint)
    }
    pub fn target(&self, original: &EndpointRef, current: &HostBinding) -> bool {
        self.target_host_boot == current.host_boot && self.target_placement_epoch==current.placement_epoch && advances(original, &current.endpoint)
    }
}
pub fn advances(original: &EndpointRef, current: &EndpointRef) -> bool {
    crate::remote_continuation::stable_endpoint_eq(original, current)
        && current.registration_revision >= original.registration_revision
}
pub fn same_work(original:&remote::WorkRef,current:&remote::WorkRef)->bool {
    original.session_id==current.session_id && original.admission_id==current.admission_id && advances(&original.endpoint,&current.endpoint)
}
