use crate::{
    remote::{self, DecimalU64, HostBinding, ValidationError},
    remote_broker::{
        BrokerBootstrap, BrokerErrorCode, ChannelReady, ChannelRef, Knowledge,
        RegistrationCurrentAdmission, RegistrationRotationReceipt, RegistrationRotationRequest,
    },
    remote_continuation::ContinuationCoverage,
};
use serde::{Deserialize, Serialize};

pub const MAX_PAIR_ATTEMPTS: usize = 128;
pub const MAX_PAIR_STAGES: usize = 16;
pub const MAX_PAIR_REQUEST_BYTES: usize = 16 * 1024;
pub const MAX_PAIR_RECEIPT_BYTES: usize = 16 * 1024;
pub const MAX_PAIR_STAGE_BYTES: usize = 4 * 1024;
pub const MAX_PAIR_RETAINED_BYTES: usize = 12 * 1024 * 1024;
pub const MAX_PAIR_PENDING: usize = 8;
pub const PAIR_RESERVED_OUTPUT_SLOTS: usize = 2;
pub const PAIR_NORMAL_OUTPUT_SLOTS: usize = 6;
pub const PAIR_NONCE_BYTES: usize = 32;
pub const PAIR_OPEN_MAX_MS: u64 = 30_000;
pub const PAIR_NETWORK_WAIT_MAX_MS: u64 = 5_000;
pub const PAIR_PLAN_DOMAIN: &[u8] = b"ox.remote.pair-plan.v1";
pub const PAIR_ATTEMPT_DOMAIN: &[u8] = b"ox.remote.broker-pair-attempt-request.v1";
pub const PAIR_RECEIPT_DOMAIN: &[u8] = b"ox.remote.broker-pair-attempt-receipt.v1";
pub const PAIR_STAGE_DOMAIN: &[u8] = b"ox.remote.broker-pair-stage.v1";
pub const PAIR_STAGE_RECEIPT_DOMAIN: &[u8] = b"ox.remote.broker-pair-stage-receipt.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairSide {
    Source,
    Target,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PairPlanSchema {
    #[serde(rename = "ox.remote.pair-plan.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairPlan {
    pub schema: PairPlanSchema,
    pub open_id: String,
    pub source: HostBinding,
    pub target: HostBinding,
    pub source_key_digest: String,
    pub target_key_digest: String,
    pub nonce: String,
}
impl PairPlan {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source.validate()?;
        self.target.validate()?;
        hashes(&[&self.source_key_digest, &self.target_key_digest])?;
        if self.source.endpoint.account_subject != self.target.endpoint.account_subject
            || self.nonce.len() != PAIR_NONCE_BYTES * 2
            || !self
                .nonce
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(ValidationError::InvalidScope);
        }
        bounded(self, MAX_PAIR_REQUEST_BYTES)
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        remote::hash_contract(PAIR_PLAN_DOMAIN, self)
    }
    pub fn local(&self, side: PairSide) -> &HostBinding {
        match side {
            PairSide::Source => &self.source,
            PairSide::Target => &self.target,
        }
    }
    pub fn key_digest(&self, side: PairSide) -> &str {
        match side {
            PairSide::Source => &self.source_key_digest,
            PairSide::Target => &self.target_key_digest,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenPair {
    pub request_id: String,
    pub local_rotation_id: String,
    pub side: PairSide,
    pub plan: PairPlan,
}
impl OpenPair {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.plan.validate()?;
        bounded(self, MAX_PAIR_REQUEST_BYTES)
    }
    pub fn validate_for(
        &self,
        bootstrap: &BrokerBootstrap,
        rotation: &RegistrationRotationRequest,
        receipt: &RegistrationRotationReceipt,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        bootstrap.validate()?;
        receipt.validate_for(rotation)?;
        if self.local_rotation_id != rotation.rotation_id
            || self.plan.local(self.side) != &bootstrap.host
            || receipt.binding != bootstrap.host
            || receipt.store_incarnation != bootstrap.store_incarnation
            || receipt.key_digest != self.plan.key_digest(self.side)
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairEffectIds {
    pub socket_operation_id: String,
    pub route_operation_id: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PairAttemptSchema {
    #[serde(rename = "ox.remote.broker-pair-attempt-request.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAttempt {
    pub schema: PairAttemptSchema,
    pub open: OpenPair,
    pub local_rotation_receipt_digest: String,
    pub store_incarnation: String,
    pub bootstrap_id: String,
    pub broker_incarnation: String,
    pub local_effect_ids: PairEffectIds,
}
impl PairAttempt {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.open.validate()?;
        bounded(self, MAX_PAIR_REQUEST_BYTES)
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        remote::hash_contract(PAIR_ATTEMPT_DOMAIN, self)
    }
    pub fn validate_for(
        &self,
        bootstrap: &BrokerBootstrap,
        rotation: &RegistrationRotationRequest,
        receipt: &RegistrationRotationReceipt,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        self.open.validate_for(bootstrap, rotation, receipt)?;
        if self.bootstrap_id != bootstrap.bootstrap_id
            || self.broker_incarnation != bootstrap.broker_incarnation
            || self.store_incarnation != bootstrap.store_incarnation
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PairReceiptSchema {
    #[serde(rename = "ox.remote.broker-pair-attempt-receipt.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAttemptReceipt {
    pub schema: PairReceiptSchema,
    pub root_store_id: String,
    pub open_id: String,
    pub open_request_id: String,
    pub request_digest: String,
    pub plan_digest: String,
    pub side: PairSide,
    pub local_rotation_receipt_digest: String,
    pub store_incarnation: String,
    pub bootstrap_id: String,
    pub broker_incarnation: String,
    pub receipt_digest: String,
}
impl PairAttemptReceipt {
    pub fn new(attempt: &PairAttempt) -> Result<Self, ValidationError> {
        attempt.validate()?;
        let mut value = Self {
            schema: PairReceiptSchema::V1,
            root_store_id: attempt
                .open
                .plan
                .local(attempt.open.side)
                .endpoint
                .root_store_id
                .clone(),
            open_id: attempt.open.plan.open_id.clone(),
            open_request_id: attempt.open.request_id.clone(),
            request_digest: attempt.digest()?,
            plan_digest: attempt.open.plan.digest()?,
            side: attempt.open.side,
            local_rotation_receipt_digest: attempt.local_rotation_receipt_digest.clone(),
            store_incarnation: attempt.store_incarnation.clone(),
            bootstrap_id: attempt.bootstrap_id.clone(),
            broker_incarnation: attempt.broker_incarnation.clone(),
            receipt_digest: String::new(),
        };
        value.receipt_digest = value.expected_digest()?;
        Ok(value)
    }
    fn expected_digest(&self) -> Result<String, ValidationError> {
        remote::hash_contract(
            PAIR_RECEIPT_DOMAIN,
            &serde_json::json!({"schema":self.schema,"root_store_id":self.root_store_id,
            "open_id":self.open_id,"open_request_id":self.open_request_id,"request_digest":self.request_digest,"plan_digest":self.plan_digest,
            "side":self.side,"local_rotation_receipt_digest":self.local_rotation_receipt_digest,"store_incarnation":self.store_incarnation,
            "bootstrap_id":self.bootstrap_id,"broker_incarnation":self.broker_incarnation}),
        )
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        bounded(self, MAX_PAIR_RECEIPT_BYTES)
    }
    pub fn validate_for(&self, attempt: &PairAttempt) -> Result<(), ValidationError> {
        self.validate()?;
        if self.root_store_id != attempt.open.plan.local(attempt.open.side).endpoint.root_store_id
            || self.open_id != attempt.open.plan.open_id
            || self.open_request_id != attempt.open.request_id
            || self.side != attempt.open.side
            || self.store_incarnation != attempt.store_incarnation
            || self.bootstrap_id != attempt.bootstrap_id
            || self.broker_incarnation != attempt.broker_incarnation
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairStageKind {
    SocketRequested,
    SocketAttached,
    PeerKeyObserved,
    RouteRequested,
    RouteObserved,
    ChallengeSent,
    ResponseSent,
    ConfirmationObserved,
    FinishSent,
    FinishReceived,
    PairOpened,
    PairAdmitted,
    Closing,
    Closed,
    Failed,
    Held,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PairStageSchema {
    #[serde(rename = "ox.remote.broker-pair-stage.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairStageObservation {
    pub schema: PairStageSchema,
    pub open_id: String,
    pub stage_id: String,
    pub attempt_receipt_digest: String,
    pub sequence: DecimalU64,
    pub kind: PairStageKind,
    pub knowledge: Knowledge,
    pub evidence_digest: Option<String>,
}
impl PairStageObservation {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.sequence.0 == 0
            || self.sequence.0 > MAX_PAIR_STAGES as u64
        {
            return Err(ValidationError::InvalidRevision);
        }
        bounded(self, MAX_PAIR_STAGE_BYTES)
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        remote::hash_contract(PAIR_STAGE_DOMAIN, self)
    }
    pub fn validate_for(&self, receipt: &PairAttemptReceipt) -> Result<(), ValidationError> {
        self.validate()?;
        receipt.validate()?;
        if self.open_id != receipt.open_id || self.attempt_receipt_digest != receipt.receipt_digest
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PairStageReceiptSchema {
    #[serde(rename = "ox.remote.broker-pair-stage-receipt.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairStageReceipt {
    pub schema: PairStageReceiptSchema,
    pub open_id: String,
    pub stage_id: String,
    pub attempt_receipt_digest: String,
    pub sequence: DecimalU64,
    pub stage_digest: String,
    pub receipt_digest: String,
}
impl PairStageReceipt {
    pub fn new(stage: &PairStageObservation) -> Result<Self, ValidationError> {
        stage.validate()?;
        let mut value = Self {
            schema: PairStageReceiptSchema::V1,
            open_id: stage.open_id.clone(),
            stage_id: stage.stage_id.clone(),
            attempt_receipt_digest: stage.attempt_receipt_digest.clone(),
            sequence: stage.sequence,
            stage_digest: stage.digest()?,
            receipt_digest: String::new(),
        };
        value.receipt_digest = value.expected_digest()?;
        Ok(value)
    }
    fn expected_digest(&self) -> Result<String, ValidationError> {
        remote::hash_contract(
            PAIR_STAGE_RECEIPT_DOMAIN,
            &serde_json::json!({
        "schema":self.schema,"open_id":self.open_id,"stage_id":self.stage_id,"attempt_receipt_digest":self.attempt_receipt_digest,
        "sequence":self.sequence,"stage_digest":self.stage_digest}),
        )
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.sequence.0 == 0 || self.sequence.0 > MAX_PAIR_STAGES as u64 {
            return Err(ValidationError::InvalidRevision);
        }
        bounded(self, MAX_PAIR_STAGE_BYTES)
    }
    pub fn validate_for(&self, stage: &PairStageObservation) -> Result<(), ValidationError> {
        self.validate()?;
        if self.open_id != stage.open_id
            || self.stage_id != stage.stage_id
            || self.attempt_receipt_digest != stage.attempt_receipt_digest
            || self.sequence != stage.sequence
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairStageRecord {
    pub observation: PairStageObservation,
    pub receipt: PairStageReceipt,
}
impl PairStageRecord {
    pub fn validate_for(&self, attempt: &PairAttemptReceipt) -> Result<(), ValidationError> {
        self.observation.validate_for(attempt)?;
        self.receipt.validate_for(&self.observation)?;
        bounded(self, MAX_PAIR_STAGE_BYTES)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PairAttemptQueryOutcome {
    Recorded {
        receipt: PairAttemptReceipt,
        stages: Vec<PairStageRecord>,
    },
    ProvenAbsent {
        store_incarnation: String,
        coverage: ContinuationCoverage,
    },
    HistoryUnavailable {
        code: BrokerErrorCode,
    },
}
impl PairAttemptQueryOutcome {
    pub fn validate_for(&self, attempt: &PairAttempt) -> Result<(), ValidationError> {
        attempt.validate()?;
        match self {
            Self::Recorded { receipt, stages } => {
                receipt.validate_for(attempt)?;
                if stages.len() > MAX_PAIR_STAGES {
                    return Err(ValidationError::InvalidQuota);
                }
                let mut ids_seen = std::collections::BTreeSet::new();
                for (i, stage) in stages.iter().enumerate() {
                    stage.validate_for(receipt)?;
                    if stage.observation.sequence.0 != i as u64 + 1
                        || !ids_seen.insert(&stage.observation.stage_id)
                    {
                        return Err(ValidationError::InvalidRevision);
                    }
                }
                Ok(())
            }
            Self::ProvenAbsent {
                store_incarnation,
                ..
            } => {
                if store_incarnation != &attempt.store_incarnation {
                    return Err(ValidationError::InvalidScope);
                }
                Ok(())
            }
            Self::HistoryUnavailable { .. } => Ok(()),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairCurrentPurpose {
    BeforeOpen,
    BeforePublish,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairCurrentObservation {
    pub purpose: PairCurrentPurpose,
    pub open_id: String,
    pub plan_digest: String,
    pub attempt_receipt_digest: String,
    pub current: RegistrationCurrentAdmission,
}
impl PairCurrentObservation {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.current.validate()
    }
    pub fn validate_for(
        &self,
        bootstrap: &BrokerBootstrap,
        attempt: &PairAttempt,
        attempt_receipt: &PairAttemptReceipt,
        rotation: &RegistrationRotationRequest,
        rotation_receipt: &RegistrationRotationReceipt,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        attempt.validate_for(bootstrap, rotation, rotation_receipt)?;
        attempt_receipt.validate_for(attempt)?;
        self.current.validate_for(
            bootstrap,
            rotation_receipt,
        )?;
        if self.open_id != attempt.open.plan.open_id
            || self.attempt_receipt_digest != attempt_receipt.receipt_digest
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairOpened {
    pub request_id: String,
    pub open_id: String,
    pub plan_digest: String,
    pub attempt_receipt: PairAttemptReceipt,
    pub channel: ChannelReady,
}
impl PairOpened {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.attempt_receipt.validate()?;
        self.channel.validate()?;
        if self.open_id != self.attempt_receipt.open_id
            || self.request_id != self.attempt_receipt.open_request_id
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn validate_for(
        &self,
        attempt: &PairAttempt,
        receipt: &PairAttemptReceipt,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        receipt.validate_for(attempt)?;
        if &self.attempt_receipt != receipt
            || self.channel.source != attempt.open.plan.source
            || self.channel.target != attempt.open.plan.target
            || self.channel.route.source_key_digest != attempt.open.plan.source_key_digest
            || self.channel.route.target_key_digest != attempt.open.plan.target_key_digest
            || self.channel.route.nonce != attempt.open.plan.nonce
        {
            return Err(ValidationError::InvalidScope);
        }
        let route_id = match attempt.open.side {
            PairSide::Source => &self.channel.route.issue_operation_id,
            PairSide::Target => &self.channel.route.redemption_operation_id,
        };
        if route_id != &attempt.local_effect_ids.route_operation_id {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAdmitted {
    pub request_id: String,
    pub open_id: String,
    pub plan_digest: String,
    pub attempt_receipt_digest: String,
    pub channel: ChannelRef,
}
impl PairAdmitted {
    pub fn validate_for(&self, opened: &PairOpened) -> Result<(), ValidationError> {
        opened.validate()?;
        if self.request_id != opened.request_id
            || self.open_id != opened.open_id
            || self.attempt_receipt_digest != opened.attempt_receipt.receipt_digest
            || self.channel != opened.channel.channel
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PairRequestKind {
    Open,
    Current,
    RecordAttempt,
    QueryAttempt,
    AppendStage,
    Admit,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairRequestFailure {
    pub request_id: String,
    pub open_id: String,
    pub request_kind: PairRequestKind,
    pub request_digest: String,
    pub code: BrokerErrorCode,
    pub knowledge: Knowledge,
}

fn hashes(values: &[&str]) -> Result<(), ValidationError> {
    if values.iter().all(|id| remote::valid_digest(id)) {
        Ok(())
    } else {
        Err(ValidationError::InvalidDigest)
    }
}
fn bounded(value: &impl Serialize, max: usize) -> Result<(), ValidationError> {
    match crate::serialize_json_line_with_limit(value, max) {
        Ok(_) => Ok(()),
        Err(_) => Err(ValidationError::InvalidQuota),
    }
}

