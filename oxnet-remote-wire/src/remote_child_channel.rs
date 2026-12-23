use crate::{remote::{self, DecimalU64, HostBinding, ValidationError},
    remote_broker::{BrokerErrorCode, ChannelReady, ChannelRef, Knowledge, OriginalOperationRef, OriginalRequestKind},
    remote_child::Contract, remote_child_execution::{Acceptance, ChildResult, PreviewReceipt, PromptPart, Proposal, Submit}};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ChildRequest {
    Preview { proposal: Proposal, #[serde(default, skip_serializing_if = "Option::is_none")] part: Option<PromptPart> },
    Submit { submit: Submit, #[serde(default, skip_serializing_if = "std::ops::Not::not")] deliver_result: bool },
    Query { contract: Contract, #[serde(default, skip_serializing_if = "Option::is_none")] after: Option<DecimalU64> },
    Cancel { contract: Contract, cancellation_id: String },
    DeliverResult { contract: Contract, acceptance: Acceptance, result: ChildResult,
        #[serde(default, skip_serializing_if = "Option::is_none")] whole: Option<DecimalU64> },
}
impl ChildRequest {
    pub fn contract(&self) -> &Contract {
        match self { Self::Preview { proposal, .. } => &proposal.contract,
            Self::Submit { submit, .. } => &submit.proposal.contract,
            Self::Query { contract, .. } | Self::Cancel { contract, .. } | Self::DeliverResult { contract, .. } => contract }
    }
    pub fn request_kind(&self) -> OriginalRequestKind {
        match self { Self::Preview { .. } => OriginalRequestKind::ChildPreview,
            Self::Submit { .. } => OriginalRequestKind::ChildSubmit,
            Self::Query { .. } => OriginalRequestKind::ChildQuery,
            Self::Cancel { .. } => OriginalRequestKind::ChildCancel,
            Self::DeliverResult { .. } => OriginalRequestKind::DeliverResult }
    }
    pub fn requires_grant(&self) -> bool {
        matches!(self, Self::Preview { .. } | Self::Submit { .. }) && self.contract().schema.account().is_none()
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self { Self::Preview { proposal, .. } => proposal.validate(), Self::Submit { submit, .. } => submit.validate(),
            Self::Query { contract, .. } => contract.validate(),
            Self::Cancel { contract, .. } => contract.validate(),
            Self::DeliverResult { contract, acceptance, result, .. } => {
                let mut reference = original(contract)?;
                if !contract.target_matches(&acceptance.target) { return Err(ValidationError::InvalidScope); }
                reference.original_target = acceptance.target.endpoint.clone();
                validate_result(acceptance, result, &reference)
            }
        }
    }
    pub fn original(&self) -> Result<OriginalOperationRef, ValidationError> {
        self.validate()?; original(self.contract())
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady, channel: &ChannelRef) -> Result<(), ValidationError> {
        let original=self.original()?; validate_channel(ready, channel, &original)?;
        let (source,target)=endpoints(&ready.source,&ready.target,&original)?;
        if self.requires_grant() && (!self.contract().source_matches(source)
            || !self.contract().target_matches(target)) {
            return Err(ValidationError::InvalidScope);
        }
        if let Self::Submit { submit, .. } = self {
            if &submit.preview.target != target { return Err(ValidationError::InvalidScope); }
        }
        Ok(())
    }
}
pub fn original(contract: &Contract) -> Result<OriginalOperationRef, ValidationError> {
    contract.validate()?;
    let value = OriginalOperationRef { source: contract.parent.endpoint.clone(),
        original_target: contract.placement.target.clone(), operation_id: contract.child_id.clone(),
        intent_digest: contract.digest()? };
    Ok(value)
}
pub fn is_child_kind(kind: OriginalRequestKind) -> bool {
    matches!(kind, OriginalRequestKind::ChildPreview | OriginalRequestKind::ChildSubmit
        | OriginalRequestKind::ChildQuery | OriginalRequestKind::ChildCancel | OriginalRequestKind::DeliverResult)
}
pub fn endpoints<'a>(source:&'a HostBinding,target:&'a HostBinding,reference:&OriginalOperationRef)
    ->Result<(&'a HostBinding,&'a HostBinding),ValidationError>{
    for (from,to) in [(source,target),(target,source)] {
        if crate::remote_continuation::stable_endpoint_eq(&reference.source,&from.endpoint)
            && crate::remote_continuation::stable_endpoint_eq(&reference.original_target,&to.endpoint){return Ok((from,to));}
    }
    Err(ValidationError::InvalidScope)
}
pub fn validate_channel(ready: &ChannelReady, channel: &ChannelRef, reference: &OriginalOperationRef)
    -> Result<(), ValidationError> {
    if channel != &ready.channel {return Err(ValidationError::InvalidScope);}
    endpoints(&ready.source,&ready.target,reference).map(|_|())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitRefusal {
    pub child_id: String,
    pub contract_digest: String,
    pub submit_digest: String,
    pub target: HostBinding,
    pub store_incarnation: String,
    pub child_namespace: String,
    pub recorded_at_ms: DecimalU64,
    pub code: BrokerErrorCode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
impl SubmitRefusal {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.target.validate()?;
        if self.recorded_at_ms.0 > i64::MAX as u64 {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn validate_for(&self, submit: &Submit) -> Result<(), ValidationError> {
        self.validate()?; submit.validate()?;
        if self.child_id != submit.proposal.contract.child_id
            || self.contract_digest != submit.proposal.contract.digest()?
            || self.submit_digest != submit.digest()? || self.target != submit.preview.target
            || self.store_incarnation != submit.preview.store_incarnation
            || self.child_namespace != submit.preview.child_namespace {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbsenceReceipt {
    pub target: HostBinding,
    pub store_incarnation: String,
    pub child_namespace: String,
    pub observed_at_ms: DecimalU64,
}
impl AbsenceReceipt {
    pub fn follows(&self, preview: &PreviewReceipt) -> bool {
        let prior = &preview.target;
        crate::remote_continuation::stable_endpoint_eq(&prior.endpoint, &self.target.endpoint)
            && self.target.host_boot == prior.host_boot && self.target.placement_epoch == prior.placement_epoch
            && self.target.endpoint.registration_revision > prior.endpoint.registration_revision
            && self.store_incarnation == preview.store_incarnation && self.child_namespace == preview.child_namespace
            && self.observed_at_ms >= preview.expires_at_ms
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ChildReply {
    #[serde(rename="scoped_v3")]
    Scoped {contract:Box<Contract>,outcome:Box<ChildReply>},
    Preview { receipt: PreviewReceipt },
    PromptHeld { held: DecimalU64 },
    Accepted { acceptance: Acceptance, #[serde(default, skip_serializing_if = "std::ops::Not::not")] deliver_result: bool },
    Result { acceptance: Acceptance, result: ChildResult, #[serde(default, skip_serializing_if = "Option::is_none")] whole: Option<DecimalU64> },
    ResultPart { after: DecimalU64, text: String },
    ResultRecorded { result_digest: String },
    NotObserved { #[serde(default, skip_serializing_if="Option::is_none")] receipt: Option<AbsenceReceipt> },
    CancelRequested { cancellation_id: String },
    SubmitRefused { receipt: SubmitRefusal },
    Failure { code: BrokerErrorCode, knowledge: Knowledge,
        #[serde(default, skip_serializing_if = "Option::is_none")] reason: Option<String> },
}
impl ChildReply {
    pub fn validate_for(&self, reference: &OriginalOperationRef)
        -> Result<(), ValidationError> {
        reference.validate()?;
        if let Self::Scoped{contract,outcome}=self {
            if original(contract)?!=*reference {
                return Err(ValidationError::InvalidScope);
            }
            let target=match outcome.as_ref() {
                Self::Preview{receipt}=>{receipt.validate_for(contract)?;Some(&receipt.target)},
                Self::Accepted{acceptance,..}|Self::Result{acceptance,..}=>Some(&acceptance.target),
                Self::SubmitRefused{receipt}=>Some(&receipt.target),_=>None,
            };
            let mut observed=reference.clone();
            if let Some(target)=target {
                if !contract.target_matches(target){return Err(ValidationError::InvalidScope);}
                observed.original_target=target.endpoint.clone();
            }
            return outcome.validate_for(&observed);
        }
        match self {
            Self::Preview { receipt } => {
                receipt.target.validate()?; receipt.preview.target.validate()?;
                if receipt.preview.contract_digest != reference.intent_digest
                    || receipt.target.endpoint != receipt.preview.target
                    || receipt.preview.target != reference.original_target
                    || receipt.expires_at_ms.0.checked_sub(receipt.observed_at_ms.0)
                        .is_none_or(|span| span > 30_000)
                    || receipt.expires_at_ms.0 > i64::MAX as u64 {
                    return Err(ValidationError::InvalidScope);
                }
                return Ok(());
            }
            Self::Accepted { acceptance, .. } => {
                validate_acceptance(acceptance, reference)?;
            }
            Self::Result { acceptance, result, .. } => {
                validate_result(acceptance, result, reference)?;
            }
            Self::ResultRecorded { result_digest } => {
                if !remote::valid_digest(result_digest) { return Err(ValidationError::InvalidDigest); }
            }
            Self::SubmitRefused { receipt } => {
                receipt.validate()?;
                if receipt.child_id != reference.operation_id || receipt.contract_digest != reference.intent_digest
                    || receipt.target.endpoint != reference.original_target { return Err(ValidationError::InvalidScope); }
            }
            Self::NotObserved { receipt } => {
                if let Some(receipt) = receipt {
                    receipt.target.validate()?;
                    if !crate::remote_continuation::stable_endpoint_eq(&receipt.target.endpoint,&reference.original_target)
                        || receipt.observed_at_ms.0 > i64::MAX as u64 {return Err(ValidationError::InvalidScope);}
                }
            }
            Self::CancelRequested { .. } | Self::ResultPart { .. } | Self::PromptHeld { .. } => {}
            Self::Failure { .. } => {
                return Ok(());
            }
            _ => return Err(ValidationError::InvalidScope),
        }
        Ok(())
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady) -> Result<(), ValidationError> {
        self.validate_for_target(&ready.target)
    }
    pub fn validate_for_target(&self, current:&HostBinding)->Result<(),ValidationError>{
        if let Self::Scoped{outcome,..}=self {
            return outcome.validate_for_target(current);
        }
        if let Self::Preview { receipt } = self {
            if &receipt.target != current { return Err(ValidationError::InvalidScope); }
        }
        if let Self::NotObserved {receipt:Some(receipt)} = self {
            if &receipt.target != current { return Err(ValidationError::InvalidScope); }
        }
        let target = match self { Self::Preview { receipt } => Some(&receipt.target),
            Self::Accepted { acceptance, .. } | Self::Result { acceptance, .. } => Some(&acceptance.target),
            Self::SubmitRefused { receipt } => Some(&receipt.target), _ => None };
        if target.is_some_and(|target| !crate::remote_continuation::stable_endpoint_eq(&target.endpoint, &current.endpoint)
            || target.endpoint.registration_revision > current.endpoint.registration_revision) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn for_contract<'a>(&'a self,expected:&Contract)->Result<&'a Self,ValidationError> {
        match self {
            Self::Scoped{contract,outcome} if contract.as_ref()==expected=>Ok(outcome),
            Self::Scoped{..}=>Err(ValidationError::InvalidScope),
            Self::Failure{..}|Self::NotObserved{..}|Self::CancelRequested{..}|Self::ResultRecorded{..}|Self::ResultPart{..}|Self::PromptHeld{..}=>Ok(self),
            _ if !expected.schema.follows_registration()=>Ok(self),
            _=>Err(ValidationError::InvalidScope),
        }
    }
}
fn validate_acceptance(acceptance: &Acceptance, reference: &OriginalOperationRef) -> Result<(), ValidationError> {
    acceptance.target.validate()?; acceptance.target_work.validate()?;
    if acceptance.child_id != reference.operation_id || acceptance.contract_digest != reference.intent_digest
        || acceptance.target.endpoint != reference.original_target
        || acceptance.target_work.endpoint != acceptance.target.endpoint
        || acceptance.accepted_at_ms.0 > i64::MAX as u64 {
        return Err(ValidationError::InvalidScope);
    }
    Ok(())
}
fn validate_result(acceptance: &Acceptance, result: &ChildResult, reference: &OriginalOperationRef) -> Result<(), ValidationError> {
    validate_acceptance(acceptance, reference)?;
    result.final_usage.validate()?;
    if let crate::remote_child_execution::Execution::Native { execution_id } = &result.target_execution {
        if !remote::native_work_id(execution_id) { return Err(ValidationError::InvalidIdentity); }
    }
    if result.child_id != reference.operation_id
        || result.acceptance_digest != remote::hash_contract(b"ox.remote.child-accepted.v1", acceptance)?
        || result.text.len() > crate::remote_child_execution::MAX_RESULT
        || result.text_digest != remote::payload_digest(&result.text)
        || result.result_revision.0 > i64::MAX as u64 || result.history_upper_bound.0 > i64::MAX as u64
        || result.unsettled_effects.0 != 0 { return Err(ValidationError::InvalidScope); }
    Ok(())
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildResponse {
    pub request_id: String,
    pub channel: ChannelRef,
    pub original: OriginalOperationRef,
    pub request_kind: OriginalRequestKind,
    pub outcome: ChildReply,
}
impl ChildResponse {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.outcome.validate_for(&self.original)
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady) -> Result<(), ValidationError> {
        self.validate()?; validate_channel(ready, &self.channel, &self.original)?;
        let (_,target)=endpoints(&ready.source,&ready.target,&self.original)?;
        let outcome=match &self.outcome {ChildReply::Scoped{outcome,..}=>outcome.as_ref(),other=>other};
        if self.request_kind == OriginalRequestKind::ChildSubmit {
            let observed = match outcome {
                ChildReply::Accepted { acceptance, .. } | ChildReply::Result { acceptance, .. } => Some(&acceptance.target),
                ChildReply::SubmitRefused { receipt } => Some(&receipt.target), _ => None,
            };
            if observed.is_some_and(|observed| observed != target) { return Err(ValidationError::InvalidScope); }
        }
        self.outcome.validate_for_target(target)
    }
}

