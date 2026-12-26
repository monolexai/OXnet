use crate::{
    remote::{self, DecimalU64, EndpointRef, HostBinding, MessageIntent, ValidationError},
    remote_continuation::{stable_endpoint_eq, ContinuationAuthorization, ContinuationCoverage},
    remote_decision::MessageDecision,
    remote_pair as pair,
};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_FRAME_BODY_BYTES: usize = 128 * 1024;
pub const LENGTH_PREFIX_BYTES: usize = 4;
pub const MAX_IN_FLIGHT: usize = 8;
pub const MAX_QUEUED_FRAMES: usize = 8;
pub const MAX_PRINCIPAL_MS: u64 = 30_000;
pub const CLOCK_POLICY_MARGIN_MS: u64 = 5_000;
const NS_PER_MS: u64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeClock {
    MacosContinuousNs,
    LinuxBoottimeNs,
    WindowsInterruptNs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockDomain {
    pub clock: NativeClock,
    pub machine_boot_id: String,
    pub namespace_identity: Option<String>,
}
impl ClockDomain {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !remote::canonical_uuid(&self.machine_boot_id) {
            return Err(ValidationError::InvalidIdentity);
        }
        match (self.clock, self.namespace_identity.as_deref()) {
            (NativeClock::MacosContinuousNs | NativeClock::WindowsInterruptNs, None) => Ok(()),
            (NativeClock::LinuxBoottimeNs, Some(value)) => {
                let parts: Vec<_> = value.split(':').collect();
                if parts.len() == 3
                    && parts[0] == "linux-time-ns"
                    && canonical_uint(parts[1]).is_some()
                    && canonical_uint(parts[2]).is_some_and(|n| n > 0)
                {
                    Ok(())
                } else {
                    Err(ValidationError::InvalidIdentity)
                }
            }
            _ => Err(ValidationError::InvalidIdentity),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockSample {
    pub domain: ClockDomain,
    pub continuous_ns: DecimalU64,
    pub wall_ms: DecimalU64,
}
impl ClockSample {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.domain.validate()?;
        if self.continuous_ns.0 == 0 || self.wall_ms.0 == 0 {
            return Err(ValidationError::InvalidExpiry);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeProcessIdentity {
    pub pid: u32,
    pub start_identity: String,
}
impl NativeProcessIdentity {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.pid == 0 || self.pid > i32::MAX as u32 || self.start_identity.len() > 128 {
            return Err(ValidationError::InvalidIdentity);
        }
        let valid = if let Some(raw) = self.start_identity.strip_prefix("macos-proc-start:v1:") {
            let parts: Vec<_> = raw.split(':').collect();
            parts.len() == 2
                && canonical_uint(parts[0]).is_some_and(|n| n > 0)
                && canonical_uint(parts[1]).is_some_and(|n| n < 1_000_000)
        } else if let Some(raw) = self.start_identity.strip_prefix("linux-starttime:")
            .or_else(|| self.start_identity.strip_prefix("windows-filetime:v1:")) {
            canonical_uint(raw).is_some_and(|n| n > 0)
        } else {
            false
        };
        if valid {
            Ok(())
        } else {
            Err(ValidationError::InvalidIdentity)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BootstrapSchema {
    #[serde(rename = "ox.remote.broker-bootstrap.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerBootstrap {
    pub schema: BootstrapSchema,
    pub bootstrap_id: String,
    pub host: HostBinding,
    pub store_incarnation: String,
    pub host_process: NativeProcessIdentity,
    pub broker_process: NativeProcessIdentity,
    pub broker_incarnation: String,
    pub clock_domain: ClockDomain,
}
impl BrokerBootstrap {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.host.validate()?;
        self.host_process.validate()?;
        self.broker_process.validate()?;
        self.clock_domain.validate()?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelRef {
    pub channel_id: String,
    pub generation: DecimalU64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteEvidence {
    pub issue_operation_id: String,
    pub issue_request_digest: String,
    pub redemption_operation_id: String,
    pub redemption_request_digest: String,
    pub ticket_hash: String,
    pub source_key_digest: String,
    pub target_key_digest: String,
    pub transcript_digest: String,
    pub nonce: String,
}
impl RouteEvidence {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if [
            &self.issue_request_digest,
            &self.redemption_request_digest,
            &self.ticket_hash,
            &self.source_key_digest,
            &self.target_key_digest,
            &self.transcript_digest,
        ]
        .iter()
        .any(|hash| !remote::valid_digest(hash))
            || !hash64(&self.nonce)
            || self.source_key_digest == self.target_key_digest
        {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalLease {
    pub clock_domain: ClockDomain,
    pub auth_started_mono_ns: DecimalU64,
    pub auth_sampled_wall_ms: DecimalU64,
    pub original_route_expires_at_ms: DecimalU64,
    pub original_principal_valid_until_ms: DecimalU64,
    pub server_sampled_wall_ms: DecimalU64,
    pub server_remaining_ms: DecimalU64,
    pub monotonic_deadline_ns: DecimalU64,
}
impl PrincipalLease {
    pub fn new(
        sample: &ClockSample,
        original_route_expires_at_ms: DecimalU64,
        original_principal_valid_until_ms: DecimalU64,
        server_sampled_wall_ms: DecimalU64,
        server_remaining_ms: DecimalU64,
    ) -> Result<Self, ValidationError> {
        sample.validate()?;
        let remaining = server_budget_ms(
            original_route_expires_at_ms,
            original_principal_valid_until_ms,
            server_sampled_wall_ms,
            server_remaining_ms,
        )?;
        let deadline = sample
            .continuous_ns
            .0
            .checked_add(
                remaining
                    .checked_mul(NS_PER_MS)
                    .ok_or(ValidationError::InvalidExpiry)?,
            )
            .ok_or(ValidationError::InvalidExpiry)?;
        let value = Self {
            clock_domain: sample.domain.clone(),
            auth_started_mono_ns: sample.continuous_ns,
            auth_sampled_wall_ms: sample.wall_ms,
            original_route_expires_at_ms,
            original_principal_valid_until_ms,
            server_sampled_wall_ms,
            server_remaining_ms,
            monotonic_deadline_ns: DecimalU64(deadline),
        };
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.clock_domain.validate()?;
        let remaining = server_budget_ms(
            self.original_route_expires_at_ms,
            self.original_principal_valid_until_ms,
            self.server_sampled_wall_ms,
            self.server_remaining_ms,
        )?;
        let budget = remaining
            .checked_mul(NS_PER_MS)
            .ok_or(ValidationError::InvalidExpiry)?;
        let actual = self
            .monotonic_deadline_ns
            .0
            .checked_sub(self.auth_started_mono_ns.0)
            .filter(|n| *n > 0)
            .ok_or(ValidationError::InvalidExpiry)?;
        if actual > budget {
            return Err(ValidationError::InvalidExpiry);
        }
        self.auth_sampled_wall_ms
            .0
            .checked_add(remaining)
            .ok_or(ValidationError::InvalidExpiry)?;
        Ok(())
    }
    pub fn shorten_to(&mut self, deadline: DecimalU64) -> Result<(), ValidationError> {
        self.validate()?;
        if deadline <= self.auth_started_mono_ns || deadline > self.monotonic_deadline_ns {
            return Err(ValidationError::InvalidExpiry);
        }
        self.monotonic_deadline_ns = deadline;
        Ok(())
    }
    pub fn validate_at(&self, now: &ClockSample) -> Result<(), ValidationError> {
        self.validate()?;
        now.validate()?;
        let remaining = server_budget_ms(
            self.original_route_expires_at_ms,
            self.original_principal_valid_until_ms,
            self.server_sampled_wall_ms,
            self.server_remaining_ms,
        )?;
        let wall_deadline = self
            .auth_sampled_wall_ms
            .0
            .checked_add(remaining)
            .ok_or(ValidationError::InvalidExpiry)?;
        if now.continuous_ns < self.auth_started_mono_ns
            || now.continuous_ns >= self.monotonic_deadline_ns
            || now.wall_ms.0 >= wall_deadline
            || now.wall_ms.0.saturating_add(CLOCK_POLICY_MARGIN_MS) < self.auth_sampled_wall_ms.0
        {
            return Err(ValidationError::InvalidExpiry);
        }
        Ok(())
    }
}

fn server_budget_ms(
    route: DecimalU64,
    principal: DecimalU64,
    sampled: DecimalU64,
    remaining: DecimalU64,
) -> Result<u64, ValidationError> {
    let available = route
        .0
        .min(principal.0)
        .checked_sub(sampled.0)
        .ok_or(ValidationError::InvalidExpiry)?;
    if remaining.0 > MAX_PRINCIPAL_MS || remaining.0 > available {
        return Err(ValidationError::InvalidExpiry);
    }
    remaining
        .0
        .checked_sub(CLOCK_POLICY_MARGIN_MS)
        .filter(|budget| *budget > 0)
        .ok_or(ValidationError::InvalidExpiry)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelReady {
    pub channel: ChannelRef,
    pub source: HostBinding,
    pub target: HostBinding,
    pub lease: PrincipalLease,
    pub route: RouteEvidence,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub result_delivery: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub direct: bool,
}
impl ChannelReady {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source.validate()?;
        self.target.validate()?;
        self.lease.validate()?;
        self.route.validate()?;
        if self.source.endpoint.account_subject != self.target.endpoint.account_subject {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
    pub fn validate_for(&self, bootstrap: &BrokerBootstrap) -> Result<(), ValidationError> {
        self.validate()?;
        bootstrap.validate()?;
        self.validate_for_local(&bootstrap.host, &bootstrap.clock_domain)
    }
    pub fn validate_for_local(
        &self,
        local: &HostBinding,
        clock: &ClockDomain,
    ) -> Result<(), ValidationError> {
        self.validate()?;
        local.validate()?;
        clock.validate()?;
        if &self.source != local && &self.target != local {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginalOperationRef {
    pub source: EndpointRef,
    pub original_target: EndpointRef,
    pub operation_id: String,
    pub intent_digest: String,
}
impl OriginalOperationRef {
    pub fn from_intent(intent: &MessageIntent) -> Result<Self, ValidationError> {
        let value = Self {
            source: intent.source_work.endpoint.clone(),
            original_target: intent.target.clone(),
            operation_id: intent.operation_id.clone(),
            intent_digest: intent.digest()?,
        };
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source.validate()?;
        self.original_target.validate()?;
        if self.source.account_subject != self.original_target.account_subject {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        if self != &Self::from_intent(intent)? {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn validate_decision(&self, decision: &MessageDecision) -> Result<(), ValidationError> {
        self.validate()?;
        decision.validate()?;
        if self.operation_id != decision.operation_id()
            || self.intent_digest != decision.intent_digest()
        {
            return Err(ValidationError::InvalidScope);
        }
        let original_source = match decision {
            MessageDecision::Refused(value) => Some(&value.source_work.endpoint),
            MessageDecision::Accepted(value) => value
                .authorization()
                .map(|auth| &auth.original_source.endpoint),
        };
        if original_source.is_some_and(|source| source != &self.source) {
            return Err(ValidationError::InvalidScope);
        }
        let target = match decision {
            MessageDecision::Accepted(value) => &value.target_binding().endpoint,
            MessageDecision::Refused(value) => &value.target.endpoint,
        };
        if !stable_endpoint_eq(target, &self.original_target)
            || target.registration_revision < self.original_target.registration_revision {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OriginalQueryOutcome {
    Recorded { decision: MessageDecision },
    ProvenAbsent { target: HostBinding, store_incarnation: String, coverage: ContinuationCoverage },
    HistoryUnavailable { code: BrokerErrorCode },
}
impl OriginalQueryOutcome {
    pub fn validate(&self, original: &OriginalOperationRef) -> Result<(), ValidationError> {
        original.validate()?;
        match self {
            Self::Recorded { decision } => original.validate_decision(decision),
            Self::ProvenAbsent { target, .. } => {
                target.validate()?;
                if !stable_endpoint_eq(&target.endpoint, &original.original_target)
                    || target.endpoint.registration_revision < original.original_target.registration_revision {
                    return Err(ValidationError::InvalidScope);
                }
                Ok(())
            }
            Self::HistoryUnavailable { .. } => Ok(()),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginalQueryReply {
    pub request_id: String,
    pub channel: ChannelRef,
    pub original: OriginalOperationRef,
    pub outcome: OriginalQueryOutcome,
}
impl OriginalQueryReply {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.outcome.validate(&self.original)
    }
    pub fn validate_for_request(&self, channel: &ChannelRef,
        original: &OriginalOperationRef) -> Result<(), ValidationError> {
        if &self.channel != channel || &self.original != original {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady) -> Result<(), ValidationError> {
        validate_channel_original(ready, &self.channel, &self.original)?;
        match &self.outcome {
            OriginalQueryOutcome::Recorded { decision } => validate_channel_decision(ready, &self.channel, &self.original, decision),
            OriginalQueryOutcome::ProvenAbsent { target, .. } if target != &ready.target => Err(ValidationError::InvalidScope),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationRotationRequest {
    pub rotation_id: String,
    pub startup_intent_id: String,
    pub store_incarnation: String,
    pub original_endpoint: EndpointRef,
    pub expected_revision: DecimalU64,
    pub desired_host_boot: String,
    pub key_digest: String,
}
impl RegistrationRotationRequest {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.original_endpoint.validate()?;
        positive(self.expected_revision)?;
        if self.original_endpoint.registration_revision != self.expected_revision
            || self.expected_revision.0.checked_add(1).is_none() {
            return Err(ValidationError::InvalidRevision);
        }
        valid_hash(&self.key_digest)
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        remote::hash_contract(b"ox.remote.broker-registration-rotation-request.v1", self)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegistrationRotationSchema {
    #[serde(rename = "ox.remote.broker-registration-rotation.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationRotationReceipt {
    pub schema: RegistrationRotationSchema,
    pub rotation_id: String,
    pub request_digest: String,
    pub startup_intent_id: String,
    pub store_incarnation: String,
    pub previous_revision: DecimalU64,
    pub binding: HostBinding,
    pub key_digest: String,
    pub receipt_digest: String,
}
impl RegistrationRotationReceipt {
    pub fn new(request: &RegistrationRotationRequest, binding: &HostBinding) -> Result<Self, ValidationError> {
        request.validate()?;
        let mut receipt = Self { schema: RegistrationRotationSchema::V1, rotation_id: request.rotation_id.clone(),
            request_digest: request.digest()?, startup_intent_id: request.startup_intent_id.clone(),
            store_incarnation: request.store_incarnation.clone(), previous_revision: request.expected_revision,
            binding: binding.clone(), key_digest: request.key_digest.clone(), receipt_digest: String::new() };
        receipt.receipt_digest = receipt.calculate_digest()?;
        Ok(receipt)
    }
    fn calculate_digest(&self) -> Result<String, ValidationError> {
        remote::hash_contract(b"ox.remote.broker-registration-rotation-receipt.v1", &serde_json::json!({
            "schema":self.schema,"rotation_id":self.rotation_id,"request_digest":self.request_digest,
            "startup_intent_id":self.startup_intent_id,"store_incarnation":self.store_incarnation,
            "previous_revision":self.previous_revision,"binding":self.binding,"key_digest":self.key_digest
        }))
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.binding.validate()?;
        positive(self.previous_revision)?;
        valid_hash(&self.key_digest)?;
        if self.previous_revision.0.checked_add(1) != Some(self.binding.endpoint.registration_revision.0) {
            return Err(ValidationError::InvalidRevision);
        }
        Ok(())
    }
    pub fn validate_for(&self, request: &RegistrationRotationRequest) -> Result<(), ValidationError> {
        if self.rotation_id != request.rotation_id
            || self.store_incarnation != request.store_incarnation
            || self.key_digest != request.key_digest
            || self.binding.host_boot != request.desired_host_boot
            || !stable_endpoint_eq(&self.binding.endpoint, &request.original_endpoint) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationCurrentAdmission {
    pub request_id: String,
    pub bootstrap_id: String,
    pub broker_incarnation: String,
    pub rotation_id: String,
    pub request_digest: String,
    pub receipt_digest: String,
    pub binding: HostBinding,
    pub store_incarnation: String,
    pub key_digest: String,
    pub resident_revision: DecimalU64,
    pub coverage: ContinuationCoverage,
}
impl RegistrationCurrentAdmission {
    pub fn new(request_id: &str, bootstrap: &BrokerBootstrap, rotation: &RegistrationRotationRequest,
        receipt: &RegistrationRotationReceipt, resident_revision: DecimalU64, coverage: ContinuationCoverage)
        -> Result<Self, ValidationError> {
        bootstrap.validate()?;
        receipt.validate_for(rotation)?;
        let value = Self { request_id: request_id.into(), bootstrap_id: bootstrap.bootstrap_id.clone(),
            broker_incarnation: bootstrap.broker_incarnation.clone(), rotation_id: rotation.rotation_id.clone(),
            request_digest: receipt.request_digest.clone(), receipt_digest: receipt.receipt_digest.clone(),
            binding: receipt.binding.clone(), store_incarnation: receipt.store_incarnation.clone(),
            key_digest: receipt.key_digest.clone(), resident_revision, coverage };
        if value.binding != bootstrap.host || value.store_incarnation != bootstrap.store_incarnation {
            return Err(ValidationError::InvalidScope);
        }
        Ok(value)
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.binding.validate()?;
        valid_hash(&self.key_digest)
    }
    fn validate_receipt(&self, receipt: &RegistrationRotationReceipt) -> Result<(), ValidationError> {
        if self.binding != receipt.binding || self.store_incarnation != receipt.store_incarnation
            || self.key_digest != receipt.key_digest {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn validate_for(&self, bootstrap: &BrokerBootstrap, receipt: &RegistrationRotationReceipt)
        -> Result<(), ValidationError> {
        self.validate_receipt(receipt)?;
        if self.bootstrap_id != bootstrap.bootstrap_id || self.broker_incarnation != bootstrap.broker_incarnation
            || self.binding != bootstrap.host || self.store_incarnation != bootstrap.store_incarnation {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RotationQueryOutcome {
    Recorded { receipt: RegistrationRotationReceipt },
    ProvenAbsent { store_incarnation: String, coverage: ContinuationCoverage },
    HistoryUnavailable { code: BrokerErrorCode },
}
impl RotationQueryOutcome {
    pub fn validate_for(&self, rotation: &RegistrationRotationRequest) -> Result<(), ValidationError> {
        rotation.validate()?;
        match self {
            Self::Recorded { receipt } => receipt.validate_for(rotation),
            Self::ProvenAbsent { store_incarnation, .. } => {
                if store_incarnation != &rotation.store_incarnation { return Err(ValidationError::InvalidScope); }
                Ok(())
            }
            Self::HistoryUnavailable { .. } => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloseReason {
    LocalShutdown,
    TransportClosed,
    PrincipalExpired,
    BrokerReplaced,
    HostRestarted,
    RegistrationRotated,
    ProtocolViolation,
    Capacity,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerErrorCode {
    ProtocolInvalid,
    BootstrapMismatch,
    StaleChannel,
    PrincipalExpired,
    RegistrationConflict,
    Unavailable,
    Capacity,
    FrameTooLarge,
    HistoryUnavailable,
    IntentConflict,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Knowledge {
    NotDispatchedThisAttempt,
    DispatchedUnknown,
    Recorded,
    HistoryUnavailable,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OriginalRequestKind { Delivery, Query, ChildPreview, ChildSubmit, ChildQuery, ChildCancel, DeliverResult }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostToBroker {
    Bootstrap {
        bootstrap: BrokerBootstrap,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        result_delivery: bool,
    },
    InitializeRegistration {
        startup_intent_id: String,
        original_endpoint: EndpointRef,
        desired_host_boot: String,
        store_incarnation: String,
        resident_revision: DecimalU64,
        coverage: ContinuationCoverage,
    },
    RegistrationRotated {
        request_id: String,
        receipt: RegistrationRotationReceipt,
        current: Option<RegistrationCurrentAdmission>,
    },
    RegistrationRefused {
        request_id: String,
        rotation_id: String,
        request_digest: String,
        code: BrokerErrorCode,
        knowledge: Knowledge,
    },
    RegistrationRotationResult {
        request_id: String,
        rotation: RegistrationRotationRequest,
        outcome: RotationQueryOutcome,
        current: Option<RegistrationCurrentAdmission>,
    },
    OpenPair { open: pair::OpenPair },
    PairAttemptRecorded { request_id: String, attempt: pair::PairAttempt, receipt: pair::PairAttemptReceipt },
    PairAttemptResult { request_id: String, attempt: pair::PairAttempt, outcome: pair::PairAttemptQueryOutcome },
    PairStageRecorded { request_id: String, observation: pair::PairStageObservation, receipt: pair::PairStageReceipt },
    PairCurrentResult {
        request_id: String, purpose: pair::PairCurrentPurpose, attempt: pair::PairAttempt, receipt: pair::PairAttemptReceipt,
        current: Option<pair::PairCurrentObservation>,
    },
    PairAdmitted { admission: pair::PairAdmitted },
    PairRequestFailed { failure: pair::PairRequestFailure },
    DispatchChild {
        request_id: String,
        channel: ChannelRef,
        request: crate::remote_child_channel::ChildRequest,
        grant_custody_id: Option<String>,
    },
    ReturnChild { response: crate::remote_child_channel::ChildResponse },
    DispatchMessage {
        request_id: String,
        channel: ChannelRef,
        intent: MessageIntent,
        continuation: Option<ContinuationAuthorization>,
        grant_custody_id: String,
    },
    QueryOriginalDecision {
        request_id: String,
        channel: ChannelRef,
        original: OriginalOperationRef,
    },
    ReturnDecision {
        request_id: String,
        channel: ChannelRef,
        original: OriginalOperationRef,
        decision: MessageDecision,
    },
    ReturnOriginalQuery { reply: OriginalQueryReply },
    RequestFailed {
        request_id: String, channel: ChannelRef, original: OriginalOperationRef,
        request_kind: OriginalRequestKind, code: BrokerErrorCode, knowledge: Knowledge,
    },
    CloseChannel {
        channel: ChannelRef,
        reason: CloseReason,
    },
    Shutdown {
        reason: CloseReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BrokerToHost {
    Ready {
        bootstrap: BrokerBootstrap,
    },
    RotateRegistration {
        request_id: String,
        rotation: RegistrationRotationRequest,
    },
    QueryRegistrationRotation { request_id: String, rotation: RegistrationRotationRequest },
    RecordPairAttempt { request_id: String, attempt: pair::PairAttempt },
    QueryPairAttempt { request_id: String, attempt: pair::PairAttempt },
    AppendPairStage { request_id: String, attempt_receipt: pair::PairAttemptReceipt, observation: pair::PairStageObservation },
    ReobservePairCurrent { request_id: String, purpose: pair::PairCurrentPurpose, attempt: pair::PairAttempt, receipt: pair::PairAttemptReceipt },
    PairOpened { opened: pair::PairOpened },
    PairRequestFailed { failure: pair::PairRequestFailure },
    ChannelReady {
        channel: ChannelReady,
    },
    IncomingChild {
        request_id: String,
        channel: ChannelRef,
        request: crate::remote_child_channel::ChildRequest,
        grant_proof_hash: Option<String>,
    },
    ChildResponse { response: crate::remote_child_channel::ChildResponse },
    ChildTraffic { channel:ChannelRef, sending:bool, request_kind:OriginalRequestKind, bytes:DecimalU64 },
    IncomingMessage {
        request_id: String,
        channel: ChannelRef,
        intent: MessageIntent,
        continuation: Option<ContinuationAuthorization>,
        grant_proof_hash: String,
    },
    IncomingQuery {
        request_id: String,
        channel: ChannelRef,
        original: OriginalOperationRef,
    },
    RemoteDecision {
        request_id: String,
        channel: ChannelRef,
        original: OriginalOperationRef,
        decision: MessageDecision,
    },
    OriginalQueryResult { reply: OriginalQueryReply },
    OriginalRequestFailed {
        request_id: String, channel: ChannelRef, original: OriginalOperationRef,
        request_kind: OriginalRequestKind, code: BrokerErrorCode, knowledge: Knowledge,
    },
    ChannelClosed {
        channel: ChannelRef,
        reason: CloseReason,
    },
    Failure {
        request_id: String,
        channel: Option<ChannelRef>,
        original: Option<OriginalOperationRef>,
        code: BrokerErrorCode,
        knowledge: Knowledge,
    },
    Stopped {
        bootstrap_id: String,
    },
}

fn validate_delivery(
    intent: &MessageIntent,
    continuation: Option<&ContinuationAuthorization>,
) -> Result<(), ValidationError> {
    intent.validate()?;
    if let Some(auth) = continuation {
        auth.validate_for(intent)?;
    }
    Ok(())
}
impl HostToBroker {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Bootstrap { bootstrap, .. } => bootstrap.validate(),
            Self::InitializeRegistration { original_endpoint, .. } => {
                original_endpoint.validate()?;
                if original_endpoint.registration_revision.0.checked_add(1).is_none() {
                    return Err(ValidationError::InvalidRevision);
                }
                Ok(())
            }
            Self::RegistrationRotated {
                receipt,
                current,
                ..
            } => {
                receipt.validate()?;
                if let Some(current) = current { current.validate_receipt(receipt)?; }
                Ok(())
            }
            Self::RegistrationRefused { .. } => Ok(()),
            Self::RegistrationRotationResult { rotation, outcome, current, .. } => {
                outcome.validate_for(rotation)?;
                if let Some(current) = current {
                    if let RotationQueryOutcome::Recorded { receipt } = outcome {
                        current.validate_receipt(receipt)?;
                    }
                }
                Ok(())
            }
            Self::OpenPair { open, .. } => open.validate(),
            Self::PairAttemptRecorded { attempt, receipt, .. } => {
                receipt.validate_for(attempt)
            }
            Self::PairAttemptResult { attempt, outcome, .. } => {
                outcome.validate_for(attempt)
            }
            Self::PairStageRecorded { observation, receipt, .. } => {
                receipt.validate_for(observation)
            }
            Self::PairCurrentResult { request_id, attempt, receipt, current, .. } => {
                receipt.validate_for(attempt)?;
                if let Some(current)=current {
                    current.validate()?;
                    if current.open_id!=attempt.open.plan.open_id
                        || current.attempt_receipt_digest!=receipt.receipt_digest
                        || current.current.request_id!=*request_id || current.current.bootstrap_id!=attempt.bootstrap_id
                        || current.current.broker_incarnation!=attempt.broker_incarnation
                        || current.current.store_incarnation!=attempt.store_incarnation
                        || current.current.binding!=*attempt.open.plan.local(attempt.open.side)
                        || current.current.rotation_id!=attempt.open.local_rotation_id
                        || current.current.key_digest!=attempt.open.plan.key_digest(attempt.open.side) {
                        return Err(ValidationError::InvalidScope);
                    }
                }Ok(())
            }
            Self::PairAdmitted { .. } => Ok(()),
            Self::PairRequestFailed { .. } => Ok(()),
            Self::DispatchChild { request, grant_custody_id, .. } => {
                request.validate()?;
                match (request.requires_grant(), grant_custody_id) {
                    (true, Some(id)) if id == &request.contract().receiver_grant.grant_id => Ok(()),
                    (false, _) => Ok(()),
                    _ => Err(ValidationError::InvalidScope),
                }
            }
            Self::ReturnChild { response } => response.validate(),
            Self::DispatchMessage {
                intent,
                continuation,
                ..
            } => {
                validate_delivery(intent, continuation.as_ref())
            }
            Self::QueryOriginalDecision {
                original,
                ..
            } => {
                original.validate()
            }
            Self::ReturnDecision {
                original,
                decision,
                ..
            } => {
                original.validate_decision(decision)
            }
            Self::ReturnOriginalQuery { reply } => reply.validate(),
            Self::RequestFailed { original, .. } => {
                original.validate()
            }
            Self::CloseChannel { .. } => Ok(()),
            Self::Shutdown { .. } => Ok(()),
        }
    }
    pub fn validate_for_bootstrap(&self, bootstrap: &BrokerBootstrap) -> Result<(), ValidationError> {
        if let Self::InitializeRegistration { original_endpoint, desired_host_boot, store_incarnation, .. } = self {
            if !stable_endpoint_eq(original_endpoint, &bootstrap.host.endpoint)
                || desired_host_boot != &bootstrap.host.host_boot || store_incarnation != &bootstrap.store_incarnation {
                return Err(ValidationError::InvalidScope);
            }
        }
        Ok(())
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady) -> Result<(), ValidationError> {
        match self {
            Self::DispatchChild { channel, request, .. } => request.validate_for_channel(ready, channel),
            Self::ReturnChild { response } => response.validate_for_channel(ready),
            Self::DispatchMessage {
                channel,
                intent,
                continuation,
                ..
            } => validate_channel_delivery(ready, channel, intent, continuation.as_ref()),
            Self::QueryOriginalDecision {
                channel, original, ..
            } => validate_channel_original(ready, channel, original),
            Self::ReturnDecision {
                channel,
                original,
                decision,
                ..
            } => validate_channel_decision(ready, channel, original, decision),
            Self::ReturnOriginalQuery { reply } => reply.validate_for_channel(ready),
            Self::RequestFailed { channel, original, .. } => validate_channel_original(ready, channel, original),
            Self::CloseChannel { channel, .. } if channel == &ready.channel => Ok(()),
            _ => Err(ValidationError::InvalidScope),
        }
    }
}
impl BrokerToHost {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Ready { bootstrap } => bootstrap.validate(),
            Self::RotateRegistration {
                rotation,
                ..
            } | Self::QueryRegistrationRotation { rotation, .. } => {
                rotation.validate()
            }
            Self::RecordPairAttempt { attempt, .. } | Self::QueryPairAttempt { attempt, .. } => {
                attempt.validate()
            }
            Self::AppendPairStage { attempt_receipt, observation, .. } => {
                observation.validate_for(attempt_receipt)
            }
            Self::ReobservePairCurrent { attempt, receipt, .. } => {
                receipt.validate_for(attempt)
            }
            Self::PairOpened { opened } => opened.validate(),
            Self::PairRequestFailed { .. } => Ok(()),
            Self::ChannelReady { channel } => channel.validate(),
            Self::IncomingChild { request, grant_proof_hash, .. } => {
                request.validate()?;
                match (request.requires_grant(), grant_proof_hash) {
                    (true, Some(hash)) if hash64(hash) => Ok(()),
                    (false, _) => Ok(()),
                    _ => Err(ValidationError::InvalidScope),
                }
            }
            Self::ChildResponse { response } => response.validate(),
            Self::ChildTraffic { .. } => Ok(()),
            Self::IncomingMessage {
                intent,
                continuation,
                grant_proof_hash,
                ..
            } => {
                validate_delivery(intent, continuation.as_ref())?;
                if !hash64(grant_proof_hash) {
                    return Err(ValidationError::InvalidDigest);
                }
                Ok(())
            }
            Self::IncomingQuery {
                original,
                ..
            } => {
                original.validate()
            }
            Self::RemoteDecision {
                original,
                decision,
                ..
            } => {
                original.validate_decision(decision)
            }
            Self::OriginalQueryResult { reply } => reply.validate(),
            Self::OriginalRequestFailed { original, .. } => {
                original.validate()
            }
            Self::ChannelClosed { .. } => Ok(()),
            Self::Failure {
                original,
                ..
            } => {
                if let Some(original) = original {
                    original.validate()?;
                }
                Ok(())
            }
            Self::Stopped { .. } => Ok(()),
        }
    }
    pub fn validate_for_channel(&self, ready: &ChannelReady) -> Result<(), ValidationError> {
        self.validate()?;
        ready.validate()?;
        match self {
            Self::IncomingChild { channel, request, .. } => request.validate_for_channel(ready, channel),
            Self::ChildResponse { response } => response.validate_for_channel(ready),
            Self::IncomingMessage {
                channel,
                intent,
                continuation,
                ..
            } => validate_channel_delivery(ready, channel, intent, continuation.as_ref()),
            Self::IncomingQuery {
                channel, original, ..
            } => validate_channel_original(ready, channel, original),
            Self::RemoteDecision {
                channel,
                original,
                decision,
                ..
            } => validate_channel_decision(ready, channel, original, decision),
            Self::OriginalQueryResult { reply } => reply.validate_for_channel(ready),
            Self::OriginalRequestFailed { channel, original, .. } => validate_channel_original(ready, channel, original),
            Self::ChannelClosed { channel, .. } if channel == &ready.channel => Ok(()),
            Self::Failure {
                channel: Some(channel),
                original,
                ..
            } if channel == &ready.channel => {
                if let Some(original) = original {
                    validate_channel_original(ready, channel, original)?;
                }
                Ok(())
            }
            _ => Err(ValidationError::InvalidScope),
        }
    }
}

fn validate_channel_original(
    ready: &ChannelReady,
    channel: &ChannelRef,
    original: &OriginalOperationRef,
) -> Result<(), ValidationError> {
    if channel != &ready.channel
        || !stable_endpoint_eq(&original.source, &ready.source.endpoint)
        || !stable_endpoint_eq(&original.original_target, &ready.target.endpoint)
    {
        return Err(ValidationError::InvalidScope);
    }
    Ok(())
}
fn validate_channel_delivery(
    ready: &ChannelReady,
    channel: &ChannelRef,
    intent: &MessageIntent,
    continuation: Option<&ContinuationAuthorization>,
) -> Result<(), ValidationError> {
    validate_channel_original(ready, channel, &OriginalOperationRef::from_intent(intent)?)?;
    let valid = if let Some(auth) = continuation {
        auth.current_source == ready.source && auth.current_target == ready.target
    } else {
        intent.source_work.endpoint == ready.source.endpoint
            && intent.target == ready.target.endpoint
    };
    if !valid {
        return Err(ValidationError::InvalidScope);
    }
    Ok(())
}
fn validate_channel_decision(
    ready: &ChannelReady,
    channel: &ChannelRef,
    original: &OriginalOperationRef,
    decision: &MessageDecision,
) -> Result<(), ValidationError> {
    validate_channel_original(ready, channel, original)?;
    let target = match decision {
        MessageDecision::Accepted(value) => value.target_binding(),
        MessageDecision::Refused(value) => &value.target,
    };
    if !stable_endpoint_eq(&target.endpoint, &ready.target.endpoint)
    {
        return Err(ValidationError::InvalidScope);
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IpcSchema {
    #[serde(rename = "ox.remote.broker-ipc.v1")]
    V1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcFrame<M> {
    pub schema: IpcSchema,
    pub bootstrap_id: String,
    pub broker_incarnation: String,
    pub sequence: DecimalU64,
    pub message: M,
}
pub type HostFrame = IpcFrame<HostToBroker>;
pub type BrokerFrame = IpcFrame<BrokerToHost>;
impl<M> IpcFrame<M> {
    pub fn validate_binding(&self, bootstrap: &BrokerBootstrap) -> Result<(), ValidationError> {
        bootstrap.validate()?;
        if self.bootstrap_id != bootstrap.bootstrap_id
            || self.broker_incarnation != bootstrap.broker_incarnation
        {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
}
impl HostFrame {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.message.validate()?;
        if let HostToBroker::Bootstrap { bootstrap, .. } = &self.message {
            self.validate_binding(bootstrap)?;
        }
        let current = match &self.message {
            HostToBroker::RegistrationRotated { current, .. }
                | HostToBroker::RegistrationRotationResult { current, .. } => current.as_ref(),
            _ => None,
        };
        if current.is_some_and(|current| current.bootstrap_id != self.bootstrap_id
            || current.broker_incarnation != self.broker_incarnation) {
            return Err(ValidationError::InvalidIdentity);
        }
        if let HostToBroker::PairCurrentResult { attempt, current, .. }=&self.message {
            pair_frame_binding(&self.bootstrap_id,&self.broker_incarnation,&attempt.bootstrap_id,&attempt.broker_incarnation)?;
            if let Some(observed)=current {
                pair_frame_binding(&self.bootstrap_id,&self.broker_incarnation,&observed.current.bootstrap_id,&observed.current.broker_incarnation)?;
            }
        }
        Ok(())
    }
}
impl BrokerFrame {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.message.validate()?;
        match &self.message {
            BrokerToHost::Ready { bootstrap } => {
                self.validate_binding(bootstrap)?;
            }
            BrokerToHost::Stopped { bootstrap_id } if bootstrap_id != &self.bootstrap_id => {
                return Err(ValidationError::InvalidIdentity)
            }
            BrokerToHost::RecordPairAttempt { attempt, .. } | BrokerToHost::ReobservePairCurrent { attempt, .. } => {
                pair_frame_binding(&self.bootstrap_id,&self.broker_incarnation,&attempt.bootstrap_id,&attempt.broker_incarnation)?;
            }
            BrokerToHost::AppendPairStage { attempt_receipt, .. } => {
                pair_frame_binding(&self.bootstrap_id,&self.broker_incarnation,&attempt_receipt.bootstrap_id,&attempt_receipt.broker_incarnation)?;
            }
            BrokerToHost::PairOpened { opened } => {
                pair_frame_binding(&self.bootstrap_id,&self.broker_incarnation,&opened.attempt_receipt.bootstrap_id,&opened.attempt_receipt.broker_incarnation)?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn pair_frame_binding(outer_bootstrap:&str,outer_broker:&str,inner_bootstrap:&str,inner_broker:&str)->Result<(),ValidationError> {
    if outer_bootstrap!=inner_bootstrap || outer_broker!=inner_broker {return Err(ValidationError::InvalidIdentity);}Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrokerWireError {
    InvalidLength,
    InvalidContract(ValidationError),
    InvalidJson(remote::DecodeError),
    Encode,
}
impl fmt::Display for BrokerWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength => f.write_str("private broker frame length is outside bounds"),
            Self::InvalidContract(error) => fmt::Display::fmt(error, f),
            Self::InvalidJson(error) => fmt::Display::fmt(error, f),
            Self::Encode => f.write_str("private broker frame encoding failed"),
        }
    }
}
impl std::error::Error for BrokerWireError {}
pub fn body_length(prefix: [u8; LENGTH_PREFIX_BYTES]) -> Result<usize, BrokerWireError> {
    let length = u32::from_be_bytes(prefix) as usize;
    if length == 0 || length > MAX_FRAME_BODY_BYTES {
        Err(BrokerWireError::InvalidLength)
    } else {
        Ok(length)
    }
}
pub fn decode_host_body(bytes: &[u8]) -> Result<HostFrame, BrokerWireError> {
    if bytes.is_empty() {
        return Err(BrokerWireError::InvalidLength);
    }
    let frame: HostFrame = remote::decode_request(bytes).map_err(BrokerWireError::InvalidJson)?;
    frame.validate().map_err(BrokerWireError::InvalidContract)?;
    Ok(frame)
}
pub fn decode_broker_body(bytes: &[u8]) -> Result<BrokerFrame, BrokerWireError> {
    if bytes.is_empty() {
        return Err(BrokerWireError::InvalidLength);
    }
    let frame: BrokerFrame = remote::decode_request(bytes).map_err(BrokerWireError::InvalidJson)?;
    frame.validate().map_err(BrokerWireError::InvalidContract)?;
    Ok(frame)
}
pub fn encode_host_frame(frame: &HostFrame) -> Result<Vec<u8>, BrokerWireError> {
    frame.validate().map_err(BrokerWireError::InvalidContract)?;
    encode(frame)
}
pub fn encode_broker_frame(frame: &BrokerFrame) -> Result<Vec<u8>, BrokerWireError> {
    frame.validate().map_err(BrokerWireError::InvalidContract)?;
    encode(frame)
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>, BrokerWireError> {
    let mut body = crate::serialize_json_line_with_limit(value, MAX_FRAME_BODY_BYTES)
        .map_err(|error| match error {
            crate::JsonlError::FrameTooLarge(_) => BrokerWireError::InvalidLength,
            _ => BrokerWireError::Encode,
        })?
        .into_bytes();
    body.pop();
    let length = u32::try_from(body.len()).map_err(|_| BrokerWireError::InvalidLength)?;
    body_length(length.to_be_bytes())?;
    let mut frame = Vec::with_capacity(LENGTH_PREFIX_BYTES + body.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}
fn canonical_uint(value: &str) -> Option<u64> {
    if value.is_empty()
        || value.len() > 20
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    value.parse().ok()
}
fn positive(value: DecimalU64) -> Result<(), ValidationError> {
    if value.0 == 0 {
        Err(ValidationError::InvalidRevision)
    } else {
        Ok(())
    }
}
fn hash64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn valid_hash(value: &str) -> Result<(), ValidationError> {
    if remote::valid_digest(value) {
        Ok(())
    } else {
        Err(ValidationError::InvalidDigest)
    }
}

