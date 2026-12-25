use crate::remote::{
    self, DecimalU64, DecodeError, EndpointRef, GrantBinding, GrantSpec, HostBinding,
    MessageAcceptance, MessageIntent, TargetScope, ValidationError, WorkRef,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MAX_CONTINUATIONS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationCoverage {
    pub store_incarnation: String,
    pub epoch: DecimalU64,
    pub digest: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinuationSchema {
    #[serde(rename = "ox.remote.continuation-authorization.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationAuthorization {
    pub schema: ContinuationSchema,
    pub authorization_id: String,
    pub original_source: WorkRef,
    pub original_operation_id: String,
    pub original_intent_digest: String,
    pub original_grant: GrantBinding,
    pub original_binding_revision: DecimalU64,
    pub original_ceiling: GrantSpec,
    pub original_ceiling_digest: String,
    pub current_source: HostBinding,
    pub current_target: HostBinding,
    pub current_grant: GrantSpec,
    pub current_binding_revision: DecimalU64,
    pub receiver_store_incarnation: String,
    pub coverage: ContinuationCoverage,
    pub authorized_at_ms: DecimalU64,
    pub expires_at_ms: DecimalU64,
    pub max_message_bytes: u32,
    pub revision: DecimalU64,
    pub authorization_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContinuationTerms {
    pub authorization_id: String,
    pub current_source: HostBinding,
    pub current_target: HostBinding,
    pub current_grant: GrantSpec,
    pub current_binding_revision: DecimalU64,
    pub receiver_store_incarnation: String,
    pub coverage: ContinuationCoverage,
    pub authorized_at_ms: DecimalU64,
    pub expires_at_ms: DecimalU64,
    pub max_message_bytes: u32,
    pub revision: DecimalU64,
}

impl ContinuationAuthorization {
    pub fn new(
        intent: &MessageIntent,
        original_ceiling: GrantSpec,
        terms: ContinuationTerms,
    ) -> Result<Self, ValidationError> {
        intent.validate()?;
        original_ceiling.validate_for(intent)?;
        let original_ceiling_digest = grant_ceiling_digest(&original_ceiling)?;
        let mut value = Self {
            schema: ContinuationSchema::V1,
            authorization_id: terms.authorization_id,
            original_source: intent.source_work.clone(),
            original_operation_id: intent.operation_id.clone(),
            original_intent_digest: intent.digest()?,
            original_grant: intent.grant.clone(),
            original_binding_revision: intent.binding_revision,
            original_ceiling,
            original_ceiling_digest,
            current_source: terms.current_source,
            current_target: terms.current_target,
            current_grant: terms.current_grant,
            current_binding_revision: terms.current_binding_revision,
            receiver_store_incarnation: terms.receiver_store_incarnation,
            coverage: terms.coverage,
            authorized_at_ms: terms.authorized_at_ms,
            expires_at_ms: terms.expires_at_ms,
            max_message_bytes: terms.max_message_bytes,
            revision: terms.revision,
            authorization_digest: String::new(),
        };
        value.authorization_digest = value.calculate_digest()?;
        Ok(value)
    }

    fn calculate_digest(&self) -> Result<String, ValidationError> {
        let mut raw = serde_json::to_value(self).map_err(|_| ValidationError::InvalidDigest)?;
        raw.as_object_mut()
            .ok_or(ValidationError::InvalidDigest)?
            .remove("authorization_digest");
        remote::hash_contract(b"ox.remote.continuation-authorization.v1", &raw)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        self.original_source.validate()?;
        self.original_ceiling.validate()?;
        self.current_source.validate()?;
        self.current_target.validate()?;
        self.current_grant.validate()?;
        if self.original_source.endpoint != self.original_ceiling.source
            || self.original_grant.grant_id != self.original_ceiling.grant_id
            || self.original_grant.revision != self.original_ceiling.revision
            || !stable_endpoint_eq(
                &self.original_source.endpoint,
                &self.current_source.endpoint,
            )
            || !stable_endpoint_eq(&self.original_ceiling.target, &self.current_target.endpoint)
            || self.current_grant.source != self.current_source.endpoint
            || self.current_grant.target != self.current_target.endpoint
            || !stable_scope_eq(
                &self.original_ceiling.target_scope,
                &self.current_grant.target_scope,
            )
            || self.current_grant.conversation_id != self.original_ceiling.conversation_id
        {
            return Err(ValidationError::InvalidScope);
        }
        let source_revision = self.original_source.endpoint.registration_revision;
        let target_revision = self.original_ceiling.target.registration_revision;
        if self.current_source.endpoint.registration_revision < source_revision
            || self.current_target.endpoint.registration_revision < target_revision
            || (self.current_grant.grant_id == self.original_grant.grant_id
                && self.current_grant.revision < self.original_grant.revision)
        {
            return Err(ValidationError::InvalidRevision);
        }
        if self.max_message_bytes > self.original_ceiling.max_message_bytes
            || self.max_message_bytes > self.current_grant.max_message_bytes
        {
            return Err(ValidationError::InvalidQuota);
        }
        if self.expires_at_ms > self.current_grant.expires_at_ms
            || self.authorized_at_ms < self.current_grant.created_at_ms
            || self.authorized_at_ms < self.original_ceiling.created_at_ms
        {
            return Err(ValidationError::InvalidExpiry);
        }
        if self.authorization_digest != self.calculate_digest()? {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }

    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        intent.validate()?;
        self.original_ceiling.validate_for(intent)?;
        if self.original_operation_id != intent.operation_id
            || self.original_intent_digest != intent.digest()?
        {
            return Err(ValidationError::InvalidScope);
        }
        if intent.text.len() > self.max_message_bytes as usize {
            return Err(ValidationError::InvalidQuota);
        }
        if self.expires_at_ms > intent.requested_expiry_ms {
            return Err(ValidationError::InvalidExpiry);
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        Ok(self.authorization_digest.clone())
    }
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = remote::decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

pub fn grant_ceiling_digest(spec: &GrantSpec) -> Result<String, ValidationError> {
    spec.validate()?;
    remote::hash_contract(b"ox.remote.grant-ceiling.v1", spec)
}

pub fn grant_digest(spec: &GrantSpec) -> Result<String, ValidationError> {
    grant_ceiling_digest(spec)
}

pub fn stable_endpoint_eq(left: &EndpointRef, right: &EndpointRef) -> bool {
    left.account_subject == right.account_subject
        && left.device_id == right.device_id
        && left.endpoint_id == right.endpoint_id
        && left.root_store_id == right.root_store_id
        && left.agent_id == right.agent_id
}
pub fn stable_scope_eq(left: &TargetScope, right: &TargetScope) -> bool {
    match (left, right) {
        (
            TargetScope::AgentInbox {
                agent_id: a,
                inbox_id: b,
            },
            TargetScope::AgentInbox {
                agent_id: c,
                inbox_id: d,
            },
        ) => a == c && b == d,
        (TargetScope::ExactWork { work_ref: a }, TargetScope::ExactWork { work_ref: b }) => {
            stable_endpoint_eq(&a.endpoint, &b.endpoint)
                && a.session_id == b.session_id
                && a.admission_id == b.admission_id
        }
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationBatch {
    pub authorizations: Vec<ContinuationAuthorization>,
}
impl ContinuationBatch {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.authorizations.len() > MAX_CONTINUATIONS {
            return Err(ValidationError::InvalidQuota);
        }
        let mut ids = BTreeSet::new();
        let mut operations = BTreeSet::new();
        for authorization in &self.authorizations {
            authorization.validate()?;
            let source = &authorization.original_source.endpoint;
            if !ids.insert(&authorization.authorization_id)
                || !operations.insert((
                    &source.account_subject,
                    &source.device_id,
                    &source.endpoint_id,
                    &authorization.original_operation_id,
                ))
            {
                return Err(ValidationError::InvalidIdentity);
            }
        }
        Ok(())
    }
    pub fn validate_for(&self, intents: &[MessageIntent]) -> Result<(), ValidationError> {
        self.validate()?;
        if self.authorizations.len() != intents.len() {
            return Err(ValidationError::InvalidScope);
        }
        for (authorization, intent) in self.authorizations.iter().zip(intents) {
            authorization.validate_for(intent)?;
        }
        Ok(())
    }
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = remote::decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinuedAcceptanceSchema {
    #[serde(rename = "ox.remote.message-continued-accepted.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuedAcceptance {
    pub schema: ContinuedAcceptanceSchema,
    pub operation_id: String,
    pub intent_digest: String,
    pub message_id: String,
    pub authorization: ContinuationAuthorization,
    pub target: HostBinding,
    pub store_incarnation: String,
    pub target_receive_sequence: DecimalU64,
    pub target_grant_revision: DecimalU64,
    pub accepted_at_ms: DecimalU64,
    pub effective_expiry_ms: DecimalU64,
    pub revision: DecimalU64,
    pub receipt_digest: String,
}
impl ContinuedAcceptance {
    pub fn new(
        intent: &MessageIntent,
        authorization: ContinuationAuthorization,
        target_receive_sequence: DecimalU64,
        accepted_at_ms: DecimalU64,
        effective_expiry_ms: DecimalU64,
        revision: DecimalU64,
    ) -> Result<Self, ValidationError> {
        authorization.validate_for(intent)?;
        let mut value = Self {
            schema: ContinuedAcceptanceSchema::V1,
            operation_id: intent.operation_id.clone(),
            intent_digest: intent.digest()?,
            message_id: intent.message_id.clone(),
            target: authorization.current_target.clone(),
            store_incarnation: authorization.receiver_store_incarnation.clone(),
            target_grant_revision: authorization.current_grant.revision,
            authorization,
            target_receive_sequence,
            accepted_at_ms,
            effective_expiry_ms,
            revision,
            receipt_digest: String::new(),
        };
        value.receipt_digest = value.calculate_digest()?;
        Ok(value)
    }
    fn calculate_digest(&self) -> Result<String, ValidationError> {
        let mut raw = serde_json::to_value(self).map_err(|_| ValidationError::InvalidDigest)?;
        raw.as_object_mut()
            .ok_or(ValidationError::InvalidDigest)?
            .remove("receipt_digest");
        remote::hash_contract(b"ox.remote.continued-receipt.v1", &raw)
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.authorization.validate()?;
        self.target.validate()?;
        if self.receipt_digest != self.calculate_digest()? {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }
    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        self.authorization.validate_for(intent)?;
        if self.operation_id != intent.operation_id
            || self.message_id != intent.message_id
            || self.intent_digest != intent.digest()?
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = remote::decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DeliveryAcceptance {
    Direct(MessageAcceptance),
    Continued(ContinuedAcceptance),
}
impl From<MessageAcceptance> for DeliveryAcceptance {
    fn from(value: MessageAcceptance) -> Self {
        Self::Direct(value)
    }
}
impl From<ContinuedAcceptance> for DeliveryAcceptance {
    fn from(value: ContinuedAcceptance) -> Self {
        Self::Continued(value)
    }
}
impl DeliveryAcceptance {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Direct(value) => value.validate(),
            Self::Continued(value) => value.validate(),
        }
    }
    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        match self {
            Self::Direct(value) => value.validate_for(intent),
            Self::Continued(value) => value.validate_for(intent),
        }
    }
    pub fn intent_digest(&self) -> &str {
        match self {
            Self::Direct(value) => &value.intent_digest,
            Self::Continued(value) => &value.intent_digest,
        }
    }
    pub fn receipt_digest(&self) -> &str {
        match self {
            Self::Direct(value) => &value.receipt_digest,
            Self::Continued(value) => &value.receipt_digest,
        }
    }
    pub fn operation_id(&self) -> &str {
        match self {
            Self::Direct(value) => &value.operation_id,
            Self::Continued(value) => &value.operation_id,
        }
    }
    pub fn message_id(&self) -> &str {
        match self {
            Self::Direct(value) => &value.message_id,
            Self::Continued(value) => &value.message_id,
        }
    }
    pub fn target_binding(&self) -> &HostBinding {
        match self {
            Self::Direct(value) => &value.target,
            Self::Continued(value) => &value.target,
        }
    }
    pub fn target(&self) -> &HostBinding {
        self.target_binding()
    }
    pub fn target_receive_sequence(&self) -> DecimalU64 {
        match self {
            Self::Direct(value) => value.target_receive_sequence,
            Self::Continued(value) => value.target_receive_sequence,
        }
    }
    pub fn receive_sequence(&self) -> DecimalU64 {
        self.target_receive_sequence()
    }
    pub fn grant_revision(&self) -> DecimalU64 {
        match self {
            Self::Direct(value) => value.target_grant_revision,
            Self::Continued(value) => value.target_grant_revision,
        }
    }
    pub fn effective_expiry_ms(&self) -> DecimalU64 {
        match self {
            Self::Direct(value) => value.effective_expiry_ms,
            Self::Continued(value) => value.effective_expiry_ms,
        }
    }
    pub fn store_incarnation(&self) -> &str {
        match self {
            Self::Direct(value) => &value.store_incarnation,
            Self::Continued(value) => &value.store_incarnation,
        }
    }
    pub fn accepted_at_ms(&self) -> DecimalU64 {
        match self {
            Self::Direct(value) => value.accepted_at_ms,
            Self::Continued(value) => value.accepted_at_ms,
        }
    }
    pub fn revision(&self) -> DecimalU64 {
        match self {
            Self::Direct(value) => value.revision,
            Self::Continued(value) => value.revision,
        }
    }
    pub fn authorization(&self) -> Option<&ContinuationAuthorization> {
        match self {
            Self::Direct(_) => None,
            Self::Continued(value) => Some(&value.authorization),
        }
    }
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = remote::decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

