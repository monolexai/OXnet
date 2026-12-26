use crate::{
    remote::{self, MessageIntent, ValidationError},
    remote_broker::{
        BrokerErrorCode, Knowledge, OriginalOperationRef, OriginalQueryOutcome, OriginalRequestKind,
    },
    remote_continuation::ContinuationAuthorization,
    remote_decision::MessageDecision,
    remote_pair::PairPlan,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub const MAX_PEER_CONTROL_BYTES: usize = 128 * 1024;
pub const PEER_QUERY_DOMAIN: &[u8] = b"ox.remote.peer-query.v1";
pub const GRANT_PROOF_DOMAIN: &[u8] = b"ox.remote.grant-proof.v1\0";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GrantProof(String);
impl GrantProof {
    pub fn from_hex(value: &str) -> Result<Self, ValidationError> {
        let proof = Self(value.to_owned());
        proof.validate()?;
        Ok(proof)
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !hex64(&self.0) {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        let mut raw = [0u8; 32];
        for (index, pair) in self.0.as_bytes().chunks(2).enumerate() {
            raw[index] = (nibble(pair[0]) << 4) | nibble(pair[1]);
        }
        let mut hasher = Sha256::new();
        hasher.update(GRANT_PROOF_DOMAIN);
        hasher.update(&raw);
        raw.fill(0);
        Ok(hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }
}
impl std::fmt::Debug for GrantProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GrantProof([REDACTED])")
    }
}
impl Drop for GrantProof {
    fn drop(&mut self) {
        let mut bytes = std::mem::take(&mut self.0).into_bytes();
        bytes.fill(0);
    }
}
fn hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn nibble(byte: u8) -> u8 {
    if byte.is_ascii_digit() {
        byte - b'0'
    } else {
        byte - b'a' + 10
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerControlSchema {
    #[serde(rename = "ox.remote.peer-control.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerControlFrame {
    pub schema: PeerControlSchema,
    pub open_id: String,
    pub plan_digest: String,
    pub message: PeerControl,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PeerControl {
    ChildRequest {
        request_id: String,
        original: OriginalOperationRef,
        request: crate::remote_child_channel::ChildRequest,
        grant_proof: Option<GrantProof>,
    },
    ChildResponse {
        request_id: String,
        original: OriginalOperationRef,
        request_kind: OriginalRequestKind,
        outcome: crate::remote_child_channel::ChildReply,
    },
    QueryOriginal {
        request_id: String,
        original: OriginalOperationRef,
    },
    OriginalQueryResult {
        request_id: String,
        original: OriginalOperationRef,
        outcome: OriginalQueryOutcome,
    },
    RequestFailed {
        request_id: String,
        original: OriginalOperationRef,
        request_kind: OriginalRequestKind,
        code: BrokerErrorCode,
        knowledge: Knowledge,
    },
    DeliverMessage {
        request_id: String,
        original: OriginalOperationRef,
        intent: MessageIntent,
        continuation: Option<ContinuationAuthorization>,
        grant_proof: GrantProof,
    },
    DeliveryDecision {
        request_id: String,
        original: OriginalOperationRef,
        decision: MessageDecision,
    },
}
impl PeerControl {
    pub fn request_id(&self) -> &str {
        match self {
            Self::ChildRequest { request_id, .. } | Self::ChildResponse { request_id, .. }
            | Self::QueryOriginal { request_id, .. }
            | Self::OriginalQueryResult { request_id, .. }
            | Self::RequestFailed { request_id, .. }
            | Self::DeliverMessage { request_id, .. }
            | Self::DeliveryDecision { request_id, .. } => request_id,
        }
    }
    pub fn original(&self) -> &OriginalOperationRef {
        match self {
            Self::ChildRequest { original, .. } | Self::ChildResponse { original, .. }
            | Self::QueryOriginal { original, .. }
            | Self::OriginalQueryResult { original, .. }
            | Self::RequestFailed { original, .. }
            | Self::DeliverMessage { original, .. }
            | Self::DeliveryDecision { original, .. } => original,
        }
    }
}
impl PeerControlFrame {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.message.original().validate()?;
        match &self.message {
            PeerControl::ChildRequest { request, grant_proof, .. } => {
                request.validate()?;
                match (request.requires_grant(), grant_proof) {
                    (true, Some(proof)) => proof.validate(),
                    (false, _) => Ok(()),
                    _ => Err(ValidationError::InvalidScope),
                }
            }
            PeerControl::ChildResponse { original, outcome, .. } => outcome.validate_for(original),
            PeerControl::OriginalQueryResult {
                original, outcome, ..
            } => outcome.validate(original),
            PeerControl::RequestFailed { .. } => Ok(()),
            PeerControl::DeliverMessage {
                intent,
                continuation,
                grant_proof,
                ..
            } => {
                if let Some(auth) = continuation {
                    auth.validate_for(intent)?;
                }
                grant_proof.validate()
            }
            PeerControl::DeliveryDecision {
                original, decision, ..
            } => original.validate_decision(decision),
            PeerControl::QueryOriginal { .. } => Ok(()),
        }
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        remote::hash_contract(PEER_QUERY_DOMAIN, self)
    }
    pub fn validate_for_plan(&self, plan: &PairPlan) -> Result<(), ValidationError> {
        let original = self.message.original();
        let child=matches!(&self.message,PeerControl::ChildRequest{..}|PeerControl::ChildResponse{..})
            || matches!(&self.message,PeerControl::RequestFailed{request_kind,..} if crate::remote_child_channel::is_child_kind(*request_kind));
        let (source,target)=if child {crate::remote_child_channel::endpoints(&plan.source,&plan.target,original)?}
            else {(&plan.source,&plan.target)};
        if self.open_id != plan.open_id
            || !crate::remote_continuation::stable_endpoint_eq(&original.source,&source.endpoint)
            || !crate::remote_continuation::stable_endpoint_eq(&original.original_target,&target.endpoint) {
            return Err(ValidationError::InvalidScope);
        }
        match &self.message {
            PeerControl::ChildRequest { request, .. } => {
                if request.requires_grant() && (!request.contract().source_matches(source)
                    || !request.contract().target_matches(target)) {
                    return Err(ValidationError::InvalidScope);
                }
                if let crate::remote_child_channel::ChildRequest::Submit { submit, .. } = request {
                    if &submit.preview.target != target { return Err(ValidationError::InvalidScope); }
                }
                Ok(())
            }
            PeerControl::ChildResponse { request_kind, outcome, .. } => {
                let outcome = match outcome {
                    crate::remote_child_channel::ChildReply::Scoped { outcome, .. } => outcome.as_ref(),
                    other => other,
                };
                let observed_target = match outcome {
                    crate::remote_child_channel::ChildReply::Preview { receipt } => Some(&receipt.target),
                    crate::remote_child_channel::ChildReply::Accepted { acceptance, .. }
                    | crate::remote_child_channel::ChildReply::Result { acceptance, .. } => Some(&acceptance.target),
                    crate::remote_child_channel::ChildReply::SubmitRefused { receipt } => Some(&receipt.target),
                    _ => None,
                };
                if (matches!(outcome, crate::remote_child_channel::ChildReply::Preview { .. })
                    || *request_kind == OriginalRequestKind::ChildSubmit)
                    && observed_target.is_some_and(|observed| observed != target) {
                    return Err(ValidationError::InvalidScope);
                }
                if observed_target.is_some_and(|observed| !crate::remote_continuation::stable_endpoint_eq(&observed.endpoint, &target.endpoint)) {
                    return Err(ValidationError::InvalidScope);
                }
                Ok(())
            }
            PeerControl::OriginalQueryResult {
                outcome: OriginalQueryOutcome::ProvenAbsent { target, .. },
                ..
            } if target != &plan.target => Err(ValidationError::InvalidScope),
            PeerControl::DeliverMessage {
                intent,
                continuation,
                ..
            } => {
                let exact = match continuation {
                    Some(auth) => {
                        auth.current_source == plan.source && auth.current_target == plan.target
                    }
                    None => {
                        intent.source_work.endpoint == plan.source.endpoint
                            && intent.target == plan.target.endpoint
                    }
                };
                if !exact {
                    return Err(ValidationError::InvalidScope);
                }
                Ok(())
            }
            PeerControl::DeliveryDecision { decision, .. } => {
                let target = match decision {
                    MessageDecision::Accepted(value) => value.target_binding(),
                    MessageDecision::Refused(value) => &value.target,
                };
                if !crate::remote_continuation::stable_endpoint_eq(
                    &target.endpoint,
                    &plan.target.endpoint,
                )
                {
                    return Err(ValidationError::InvalidScope);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    pub fn validate_reply_to(&self, request: &Self) -> Result<(), ValidationError> {
        self.validate()?;
        request.validate()?;
        let paired = match (&request.message, &self.message) {
            (PeerControl::ChildRequest { request, .. }, PeerControl::ChildResponse { outcome, .. }) => {
                let control_matches = match (request, outcome) {
                    (crate::remote_child_channel::ChildRequest::DeliverResult { result, .. },
                        crate::remote_child_channel::ChildReply::ResultRecorded { result_digest }) =>
                            &remote::hash_contract(b"ox.remote.child-result.v1", result)? == result_digest,
                    (crate::remote_child_channel::ChildRequest::DeliverResult { .. },
                        crate::remote_child_channel::ChildReply::Failure { .. }) => true,
                    (crate::remote_child_channel::ChildRequest::DeliverResult { .. }, _)
                        | (_, crate::remote_child_channel::ChildReply::ResultRecorded { .. }) => false,
                    (crate::remote_child_channel::ChildRequest::Cancel { cancellation_id: expected, .. },
                        crate::remote_child_channel::ChildReply::CancelRequested { cancellation_id }) => expected == cancellation_id,
                    _ => true,
                };
                control_matches
                    && outcome.validate_for(&request.original()?).is_ok()
            }
            (PeerControl::ChildRequest { .. }, PeerControl::RequestFailed { .. }) => {
                true
            }
            (PeerControl::QueryOriginal { .. }, PeerControl::OriginalQueryResult { .. })
            | (PeerControl::DeliverMessage { .. }, PeerControl::DeliveryDecision { .. }) => true,
            (PeerControl::QueryOriginal { .. }, PeerControl::RequestFailed { .. }) => {
                true
            }
            (PeerControl::DeliverMessage { .. }, PeerControl::RequestFailed { .. }) => {
                true
            }
            _ => false,
        };
        if !paired
            || self.open_id != request.open_id
            || self.message.request_id() != request.message.request_id()
            || self.message.original() != request.message.original()
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerControlError {
    InvalidLength,
    InvalidJson(remote::DecodeError),
    InvalidContract(ValidationError),
    Encode,
}
impl std::fmt::Display for PeerControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidLength => f.write_str("peer control body exceeds bounds"),
            Self::InvalidJson(error) => std::fmt::Display::fmt(error, f),
            Self::InvalidContract(error) => std::fmt::Display::fmt(error, f),
            Self::Encode => f.write_str("peer control encoding failed"),
        }
    }
}
impl std::error::Error for PeerControlError {}
pub fn decode_control(bytes: &[u8]) -> Result<PeerControlFrame, PeerControlError> {
    if bytes.is_empty() || bytes.len() > MAX_PEER_CONTROL_BYTES {
        return Err(PeerControlError::InvalidLength);
    }
    let value: PeerControlFrame =
        remote::decode_request(bytes).map_err(PeerControlError::InvalidJson)?;
    value
        .validate()
        .map_err(PeerControlError::InvalidContract)?;
    Ok(value)
}
pub fn encode_control(value: &PeerControlFrame) -> Result<Vec<u8>, PeerControlError> {
    value
        .validate()
        .map_err(PeerControlError::InvalidContract)?;
    let mut bytes = crate::serialize_json_line_with_limit(value, MAX_PEER_CONTROL_BYTES)
        .map_err(|error| match error {
            crate::JsonlError::FrameTooLarge(_) => PeerControlError::InvalidLength,
            _ => PeerControlError::Encode,
        })?
        .into_bytes();
    bytes.pop();
    Ok(bytes)
}
