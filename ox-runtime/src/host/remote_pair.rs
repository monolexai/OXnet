use super::{remote_broker::Broker, remote_ingress::StartupAuthority, remote_permit::CommitGuard};
use crate::{journal::remote::pair::CurrentPairAdmission, Error};
use ox_host_wire::{remote_broker::{BrokerBootstrap, ChannelReady, ClockSample,
    RegistrationRotationReceipt, RegistrationRotationRequest},
    remote_pair::{OpenPair, PairPlan, PairPlanSchema, PairAttempt, PairAttemptReceipt, PairOpened, PAIR_OPEN_MAX_MS}};
use std::sync::Arc;

fn deny() -> Error { Error::Custody("native pair context mismatch or expired".into()) }
pub(crate) fn new_plan(source: ox_host_wire::remote::HostBinding, target: ox_host_wire::remote::HostBinding,
    source_key_digest: String, target_key_digest: String) -> Result<PairPlan, Error> {
    use std::io::Read;
    let mut nonce = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut nonce)?;
    let nonce = nonce.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    let plan = PairPlan { schema: PairPlanSchema::V1, open_id: uuid::Uuid::new_v4().to_string(),
        source, target, source_key_digest, target_key_digest, nonce };
    plan.validate().map_err(|_| deny())?; Ok(plan)
}
struct Context {
    startup: StartupAuthority,
    bootstrap: BrokerBootstrap,
    open: OpenPair,
    rotation: RegistrationRotationRequest,
    rotation_receipt: RegistrationRotationReceipt,
    started: ClockSample,
    deadline_ns: u64,
}
pub(super) struct NativePairOwner {
    context: Arc<Context>,
    attempt: Option<PairAttempt>,
    receipt: Option<PairAttemptReceipt>,
    opened: Option<NativePairOpened>,
}
#[derive(Clone)]
pub(super) struct NativePairHandle { context: Arc<Context>, attempt: PairAttempt }
#[derive(Clone)]
pub(super) struct NativePairOpened { handle: NativePairHandle, opened: PairOpened }

impl NativePairOwner {
    pub(super) fn new(broker: &Broker, startup: &StartupAuthority, open: OpenPair,
        rotation: RegistrationRotationRequest, rotation_receipt: RegistrationRotationReceipt) -> Result<Self, Error> {
        broker.ready_custody()?.validate()?;
        startup.validate_after_lock()?;
        if startup.bootstrap() != broker.bootstrap() { return Err(deny()); }
        open.validate_for(broker.bootstrap(), &rotation, &rotation_receipt).map_err(|_| deny())?;
        let started = crate::continuous_clock::broker_sample()?;
        if started.domain != broker.bootstrap().clock_domain { return Err(deny()); }
        let deadline_ns = started.continuous_ns.0.checked_add(PAIR_OPEN_MAX_MS * 1_000_000).ok_or_else(deny)?;
        Ok(Self { context: Arc::new(Context { startup: startup.clone(), bootstrap: broker.bootstrap().clone(),
            open, rotation, rotation_receipt, started, deadline_ns }), attempt: None, receipt: None, opened: None })
    }
    pub(super) fn open(&self) -> &OpenPair { &self.context.open }
    pub(super) fn handle(&mut self, broker: &Broker, attempt: &PairAttempt) -> Result<NativePairHandle, Error> {
        self.handle_for(broker, attempt, true)
    }
    pub(super) fn query_handle(&mut self, broker: &Broker, attempt: &PairAttempt) -> Result<NativePairHandle, Error> {
        self.handle_for(broker, attempt, false)
    }
    fn handle_for(&mut self, broker: &Broker, attempt: &PairAttempt, current: bool) -> Result<NativePairHandle, Error> {
        broker.ready_custody()?.validate()?;
        if broker.bootstrap() != &self.context.bootstrap { return Err(deny()); }
        attempt.validate_for(&self.context.bootstrap, &self.context.rotation, &self.context.rotation_receipt).map_err(|_| deny())?;
        if attempt.open != self.context.open || self.attempt.as_ref().is_some_and(|prior| prior != attempt) { return Err(deny()); }
        let handle = NativePairHandle { context: self.context.clone(), attempt: attempt.clone() };
        handle.validate(&self.context.startup, current)?;
        self.attempt = Some(attempt.clone());
        Ok(handle)
    }
    pub(super) fn recorded(&mut self, attempt: &PairAttempt, receipt: &PairAttemptReceipt) -> Result<(), Error> {
        receipt.validate_for(attempt).map_err(|_| deny())?;
        if self.attempt.as_ref() != Some(attempt) || self.receipt.as_ref().is_some_and(|prior| prior != receipt) { return Err(deny()); }
        self.receipt = Some(receipt.clone()); Ok(())
    }
    pub(super) fn retained_handle(&mut self, broker: &Broker, receipt: &PairAttemptReceipt) -> Result<NativePairHandle, Error> {
        if self.receipt.as_ref() != Some(receipt) { return Err(deny()); }
        let attempt = self.attempt.clone().ok_or_else(deny)?;
        receipt.validate_for(&attempt).map_err(|_| deny())?;
        self.handle_for(broker, &attempt, false)
    }
    pub(super) fn opened(&mut self, broker: &Broker, opened: PairOpened) -> Result<NativePairOpened, Error> {
        if let Some(first) = &self.opened { return Ok(first.clone()); }
        let attempt = self.attempt.clone().ok_or_else(deny)?;
        let receipt = self.receipt.as_ref().ok_or_else(deny)?;
        opened.validate_for(&attempt, receipt).map_err(|_| deny())?;
        let handle = self.handle(broker, &attempt)?;
        handle.validate_opened(&opened)?;
        let first = NativePairOpened { handle, opened };
        self.opened = Some(first.clone());
        Ok(first)
    }
}
impl NativePairHandle {
    pub(super) fn attempt(&self) -> &PairAttempt { &self.attempt }
    pub(super) fn rotation(&self) -> &RegistrationRotationRequest { &self.context.rotation }
    pub(super) fn rotation_receipt(&self) -> &RegistrationRotationReceipt { &self.context.rotation_receipt }
    pub(super) fn validate(&self, startup: &StartupAuthority, current: bool) -> Result<(), Error> {
        if !startup.same_owner(&self.context.startup) || startup.bootstrap() != &self.context.bootstrap { return Err(deny()); }
        startup.validate_after_lock()?;
        if current { self.validate_clock()?; }
        Ok(())
    }
    fn validate_clock(&self) -> Result<(), Error> {
        validate_open_clock(&self.context.started, &crate::continuous_clock::broker_sample()?, self.context.deadline_ns)
    }
    pub(super) fn commit_guard<'a>(&self, startup: &'a StartupAuthority) -> Result<CommitGuard<'a>, Error> {
        if !startup.same_owner(&self.context.startup) || startup.bootstrap() != &self.context.bootstrap { return Err(deny()); }
        let held=startup.commit_guard()?;
        self.validate_clock()?;
        Ok(held)
    }
    fn validate_opened(&self, opened: &PairOpened) -> Result<(), Error> {
        self.validate(&self.context.startup, true)?;
        opened.channel.validate_for(&self.context.bootstrap).map_err(|_| deny())?;
        if opened.channel.channel.channel_id != self.context.open.plan.open_id { return Err(deny()); }
        let lease = &opened.channel.lease;
        if lease.auth_started_mono_ns < self.context.started.continuous_ns
            || lease.monotonic_deadline_ns.0 > self.context.deadline_ns { return Err(deny()); }
        lease.validate_at(&crate::continuous_clock::broker_sample()?).map_err(|_| deny())
    }
}

fn validate_open_clock(started: &ClockSample, now: &ClockSample, deadline_ns: u64) -> Result<(), Error> {
    started.validate().map_err(|_| deny())?; now.validate().map_err(|_| deny())?;
    if now.domain != started.domain || now.continuous_ns < started.continuous_ns || now.wall_ms < started.wall_ms
        || deadline_ns <= started.continuous_ns.0 || deadline_ns > started.continuous_ns.0.saturating_add(PAIR_OPEN_MAX_MS*1_000_000)
        || now.continuous_ns.0 >= deadline_ns || now.wall_ms.0 >= started.wall_ms.0.saturating_add(PAIR_OPEN_MAX_MS) { return Err(deny()); }
    Ok(())
}
impl NativePairOpened {
    pub(super) fn handle(&self) -> &NativePairHandle { &self.handle }
    pub(super) fn opened(&self) -> &PairOpened { &self.opened }
    pub(super) fn validate(&self, startup: &StartupAuthority) -> Result<(), Error> {
        self.handle.validate(startup, true)?;
        self.handle.validate_opened(&self.opened)
    }
    pub(super) fn commit_guard<'a>(&self, startup: &'a StartupAuthority) -> Result<CommitGuard<'a>, Error> {
        let held=self.handle.commit_guard(startup)?;
        self.opened.channel.lease.validate_at(&crate::continuous_clock::broker_sample()?).map_err(|_| deny())?;
        Ok(held)
    }
    pub(super) fn checked(self, current: &CurrentPairAdmission, startup: &StartupAuthority) -> Result<ChannelReady, Error> {
        self.handle.validate(startup, true)?;
        self.handle.validate_opened(&self.opened)?;
        if current.bootstrap() != startup.bootstrap() || current.binding() != &startup.bootstrap().host
            || current.store_incarnation() != startup.bootstrap().store_incarnation
            || current.open_id() != self.opened.open_id || current.plan_digest() != self.opened.plan_digest
            || current.attempt_receipt() != &self.opened.attempt_receipt || current.opened() != &self.opened { return Err(deny()); }
        Ok(self.opened.channel)
    }
}

