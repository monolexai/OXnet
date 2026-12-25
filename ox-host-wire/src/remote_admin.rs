use crate::{
    remote::{DecimalU64, GrantBinding, HostBinding, MessageIntent},
    remote_continuation::ContinuationCoverage,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationRequest {
    pub intent: MessageIntent,
    pub authorization_id: String,
    pub current_source: HostBinding,
    pub current_target: HostBinding,
    pub current_grant: GrantBinding,
    pub current_binding_revision: DecimalU64,
    pub expected_coverage: ContinuationCoverage,
    pub expires_at_ms: DecimalU64,
    pub max_message_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationRef {
    pub source_account: String,
    pub source_device: String,
    pub source_endpoint: String,
    pub operation_id: String,
}
