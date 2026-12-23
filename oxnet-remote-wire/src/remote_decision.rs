use crate::remote::{
    decode_response, hash_contract, DecimalU64, DecodeError,
    GrantBinding, HostBinding, MessageIntent, ValidationError, WorkRef,
};
use crate::remote_continuation::{stable_endpoint_eq, DeliveryAcceptance};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalReason {
    GrantRevoked,
    GrantExpired,
    IntentExpired,
    ExactWorkClosed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefusalSchema {
    #[serde(rename = "ox.remote.message-refused.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRefusal {
    pub schema: RefusalSchema,
    pub operation_id: String,
    pub intent_digest: String,
    pub message_id: String,
    pub source_work: WorkRef,
    pub target: HostBinding,
    pub store_incarnation: String,
    pub original_grant: GrantBinding,
    pub binding_revision: DecimalU64,
    pub reason: RefusalReason,
    pub refused_at_ms: DecimalU64,
    pub revision: DecimalU64,
    pub receipt_digest: String,
}

impl MessageRefusal {
    pub fn new(
        intent: &MessageIntent,
        target: HostBinding,
        store_incarnation: String,
        reason: RefusalReason,
        refused_at_ms: DecimalU64,
        revision: DecimalU64,
    ) -> Result<Self, ValidationError> {
        let mut value = Self {
            schema: RefusalSchema::V1,
            operation_id: intent.operation_id.clone(),
            intent_digest: intent.digest()?,
            message_id: intent.message_id.clone(),
            source_work: intent.source_work.clone(),
            target,
            store_incarnation,
            original_grant: intent.grant.clone(),
            binding_revision: intent.binding_revision,
            reason,
            refused_at_ms,
            revision,
            receipt_digest: String::new(),
        };
        value.receipt_digest = value.digest()?;
        Ok(value)
    }

    pub fn digest(&self) -> Result<String, ValidationError> {
        let mut value = serde_json::to_value(self).map_err(|_| ValidationError::InvalidDigest)?;
        value
            .as_object_mut()
            .ok_or(ValidationError::InvalidDigest)?
            .remove("receipt_digest");
        hash_contract(b"ox.remote.refusal.v1", &value)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source_work.validate()?;
        self.target.validate()?;
        if self.source_work.endpoint.account_subject != self.target.endpoint.account_subject {
            return Err(ValidationError::InvalidIdentity);
        }
        if self.receipt_digest != self.digest()? {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }

    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        intent.validate()?;
        if self.operation_id != intent.operation_id
            || self.message_id != intent.message_id
            || self.intent_digest != intent.digest()?
            || !stable_endpoint_eq(&self.target.endpoint, &intent.target)
            || self.target.endpoint.registration_revision < intent.target.registration_revision
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MessageDecision {
    Accepted(DeliveryAcceptance),
    Refused(MessageRefusal),
}

impl MessageDecision {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Accepted(value) => value.validate(),
            Self::Refused(value) => value.validate(),
        }
    }

    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        match self {
            Self::Accepted(value) => value.validate_for(intent),
            Self::Refused(value) => value.validate_for(intent),
        }
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }

    pub fn acceptance(&self) -> Option<&DeliveryAcceptance> {
        match self {
            Self::Accepted(value) => Some(value),
            Self::Refused(_) => None,
        }
    }

    pub fn refusal(&self) -> Option<&MessageRefusal> {
        match self {
            Self::Accepted(_) => None,
            Self::Refused(value) => Some(value),
        }
    }

    pub fn intent_digest(&self) -> &str {
        match self {
            Self::Accepted(value) => value.intent_digest(),
            Self::Refused(value) => &value.intent_digest,
        }
    }

    pub fn receipt_digest(&self) -> &str {
        match self {
            Self::Accepted(value) => value.receipt_digest(),
            Self::Refused(value) => &value.receipt_digest,
        }
    }

    pub fn operation_id(&self) -> &str {
        match self {
            Self::Accepted(value) => value.operation_id(),
            Self::Refused(value) => &value.operation_id,
        }
    }
}

