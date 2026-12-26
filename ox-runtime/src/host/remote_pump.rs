use super::remote_permit::ChannelPermit;
use crate::{journal::remote::OutboxEntry, Error};
use ox_host_wire::{
    remote::MessageIntent,
    remote_broker::{
        BrokerBootstrap, BrokerErrorCode, BrokerToHost, ChannelRef, HostToBroker, Knowledge,
        OriginalOperationRef, OriginalQueryOutcome, OriginalRequestKind,
    },
    remote_continuation::ContinuationAuthorization,
    remote_decision::MessageDecision,
};
use rusqlite::Transaction;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const MAX_PENDING: usize = 32;
const MAX_IN_FLIGHT: usize = ox_host_wire::remote_broker::MAX_IN_FLIGHT;

fn invalid(reason: &str) -> Error {
    Error::Custody(format!("remote pump: {reason}"))
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BrokerOrigin {
    pub bootstrap_id: String,
    pub broker_incarnation: String,
}
impl BrokerOrigin {
    pub(crate) fn from_bootstrap(bootstrap: &BrokerBootstrap) -> Self {
        Self {
            bootstrap_id: bootstrap.bootstrap_id.clone(),
            broker_incarnation: bootstrap.broker_incarnation.clone(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    account: String,
    device: String,
    endpoint: String,
    operation: String,
}
impl Key {
    fn of(intent: &MessageIntent) -> Self {
        let source = &intent.source_work.endpoint;
        Self {
            account: source.account_subject.clone(),
            device: source.device_id.clone(),
            endpoint: source.endpoint_id.clone(),
            operation: intent.operation_id.clone(),
        }
    }
    fn of_original(original: &OriginalOperationRef) -> Self {
        Self {
            account: original.source.account_subject.clone(),
            device: original.source.device_id.clone(),
            endpoint: original.source.endpoint_id.clone(),
            operation: original.operation_id.clone(),
        }
    }
}

pub(crate) struct DeliveryCustody {
    original: OriginalOperationRef,
    grant_custody_id: String,
    continuation: Option<ContinuationAuthorization>,
}
impl DeliveryCustody {
    pub(crate) fn for_original_grant(intent: &MessageIntent) -> Result<Self, Error> {
        Ok(Self {
            original: OriginalOperationRef::from_intent(intent)
                .map_err(|_| invalid("invalid delivery custody intent"))?,
            grant_custody_id: intent.grant.grant_id.clone(),
            continuation: None,
        })
    }
}

#[derive(Clone)]
pub(crate) struct Attempt {
    origin: BrokerOrigin,
    request_id: String,
    kind: OriginalRequestKind,
    original: OriginalOperationRef,
    intent: MessageIntent,
    permit: ChannelPermit,
}
impl Attempt {
    pub(crate) fn origin(&self) -> &BrokerOrigin {
        &self.origin
    }
    pub(crate) fn request_id(&self) -> &str {
        &self.request_id
    }
    pub(crate) fn kind(&self) -> OriginalRequestKind {
        self.kind
    }
    pub(crate) fn original(&self) -> &OriginalOperationRef {
        &self.original
    }
    pub(crate) fn intent(&self) -> &MessageIntent {
        &self.intent
    }
    pub(crate) fn permit(&self) -> &ChannelPermit {
        &self.permit
    }
    pub(crate) fn channel(&self) -> &ChannelRef {
        &self.permit.ready().channel
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeldReason {
    MissingChannel,
    MissingCustody,
    InvalidCustody,
    CommitUncertain,
    CanonicalDispatchFailed,
    ChannelUnavailable,
    CanonicalTerminal,
    RetryBackoff,
}
pub(crate) enum PumpAction {
    InvalidRow,
    Query {
        attempt: Attempt,
        message: HostToBroker,
    },
    MarkDispatch {
        attempt: Attempt,
    },
    Held {
        original: OriginalOperationRef,
        reason: HeldReason,
    },
}
pub(crate) enum DispatchCompletion {
    Ready { message: HostToBroker },
    Held { reason: HeldReason },
}
pub(crate) enum MatchedOutcome {
    Decision(MessageDecision),
    Query(OriginalQueryOutcome),
    Transient {
        code: BrokerErrorCode,
        knowledge: Knowledge,
    },
}
pub(crate) struct MatchedResult {
    attempt: Attempt,
    outcome: MatchedOutcome,
}
impl MatchedResult {
    pub(crate) fn attempt(&self) -> &Attempt {
        &self.attempt
    }
    pub(crate) fn outcome(&self) -> &MatchedOutcome {
        &self.outcome
    }
}

enum Stage {
    AwaitingCommit { message: HostToBroker },
    AwaitingReply,
}
struct Pending {
    attempt: Attempt,
    stage: Stage,
}

pub(crate) struct PendingSnapshot {
    entries: Vec<OutboxEntry>,
    complete: bool,
    pub(crate) next: i64,
    pub(crate) skipped: bool,
}
impl PendingSnapshot {
    pub(crate) fn read_in(tx: &Transaction<'_>, after: i64) -> Result<Self, Error> {
        let (entries, next, skipped) = crate::journal::remote::pending_outbox_page(tx, after, MAX_PENDING)?;
        Ok(Self { entries, next, skipped, complete: after == 0 && next == 0 && !skipped })
    }
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
    pub(crate) fn delivery_custody(&self) -> Vec<DeliveryCustody> {
        self.entries
            .iter()
            .filter_map(|entry| DeliveryCustody::for_original_grant(&entry.intent).ok())
            .collect()
    }
}

pub(crate) struct Pump {
    origin: BrokerOrigin,
    cursor: usize,
    in_flight: BTreeMap<String, Pending>,
    unknown: BTreeMap<Key, String>,
    terminal: BTreeSet<Key>,
    uncertain: BTreeSet<Key>,
    clean: BTreeMap<Key, Retry>,
    turns: u64,
    requests: u64,
    touched: BTreeMap<Key, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Retry {
    attempts: u32,
    due: u64,
}
fn backoff(attempts: u32) -> u64 {
    if attempts >= 6 {
        30
    } else {
        1u64 << attempts.saturating_sub(1)
    }
}

impl Pump {
    pub(crate) fn new(bootstrap: &BrokerBootstrap) -> Self {
        Self {
            origin: BrokerOrigin::from_bootstrap(bootstrap),
            cursor: 0,
            in_flight: BTreeMap::new(),
            unknown: BTreeMap::new(),
            terminal: BTreeSet::new(),
            uncertain: BTreeSet::new(),
            clean: BTreeMap::new(),
            turns: 0,
            requests: 0,
            touched: BTreeMap::new(),
        }
    }

    pub(crate) fn rebind_after_retirement(
        mut self,
        successor: &BrokerBootstrap,
    ) -> Self {
        let origin = BrokerOrigin::from_bootstrap(successor);
        for pending in std::mem::take(&mut self.in_flight).into_values() {
            if matches!(pending.stage, Stage::AwaitingCommit { .. }) {
                self.not_handed_off(&pending.attempt.intent);
            }
        }
        self.origin = origin;
        self
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight.len()
    }
    pub(crate) fn origin(&self) -> &BrokerOrigin {
        &self.origin
    }
    pub(crate) fn tracks(&self, origin: &BrokerOrigin, request_id: &str) -> bool {
        origin == &self.origin && self.in_flight.contains_key(request_id)
    }
    pub(crate) fn knows(&self, original: &OriginalOperationRef) -> bool {
        self.touched.contains_key(&Key::of_original(original))
    }
    pub(crate) fn request_snapshot(&mut self) -> u64 {
        self.requests = self.requests.saturating_add(1);
        self.requests
    }
    pub(crate) fn settle_absent(&mut self, snapshot: &PendingSnapshot, requested: u64) {
        if !snapshot.complete {
            return;
        }
        let listed: BTreeSet<Key> = snapshot
            .entries
            .iter()
            .map(|entry| Key::of(&entry.intent))
            .collect();
        let active: BTreeSet<Key> = self
            .in_flight
            .values()
            .map(|pending| Key::of(&pending.attempt.intent))
            .collect();
        let settled: Vec<Key> = self
            .touched
            .iter()
            .filter(|(key, changed)| {
                **changed < requested && !listed.contains(*key) && !active.contains(*key)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in settled {
            self.unknown.remove(&key);
            self.terminal.remove(&key);
            self.uncertain.remove(&key);
            self.clean.remove(&key);
            self.touched.remove(&key);
        }
    }
    fn touch(&mut self, key: &Key) {
        self.touched.insert(key.clone(), self.requests);
    }
    fn not_handed_off(&mut self, intent: &MessageIntent) {
        let key = Key::of(intent);
        if !self.uncertain.contains(&key) {
            let retry = self.clean.entry(key.clone()).or_insert(Retry { attempts: 0, due: 0 });
            retry.attempts = retry.attempts.saturating_add(1);
            retry.due = self.turns.saturating_add(backoff(retry.attempts));
        }
        self.touch(&key);
    }

    pub(crate) fn plan_available(
        &mut self,
        snapshot: &PendingSnapshot,
        channels: &[ChannelPermit],
        custody: &[DeliveryCustody],
        available: usize,
    ) -> Vec<PumpAction> {
        let snapshot = &snapshot.entries;
        let mut keys = BTreeSet::new();
        let mut duplicates = BTreeSet::new();
        for entry in snapshot {
            let key = Key::of(&entry.intent);
            if !keys.insert(key.clone()) {
                duplicates.insert(key);
            }
        }
        self.turns = self.turns.saturating_add(1);
        self.retire_unavailable();
        let active_keys: BTreeSet<_> = self
            .in_flight
            .values()
            .map(|pending| Key::of(&pending.attempt.intent))
            .collect();
        if snapshot.is_empty() {
            self.cursor = 0;
            return Vec::new();
        }
        let channels: Vec<_> = channels
            .iter()
            .filter(|permit| {
                BrokerOrigin::from_bootstrap(permit.bootstrap()) == self.origin
                    && ox_host_wire::remote_continuation::stable_endpoint_eq(
                        &permit.bootstrap().host.endpoint,
                        &permit.ready().source.endpoint,
                    )
                    && permit.accepting()
                    && permit.validate_after_lock().is_ok()
            })
            .collect();
        let mut actions = Vec::new();
        let mut considered = 0;
        let bound = (self.in_flight.len() + available).min(MAX_IN_FLIGHT);
        while considered < snapshot.len() && self.in_flight.len() < bound {
            let index = self.cursor % snapshot.len();
            self.cursor = (index + 1) % snapshot.len();
            considered += 1;
            let entry = &snapshot[index];
            let key = Key::of(&entry.intent);
            if active_keys.contains(&key)
                || self
                    .in_flight
                    .values()
                    .any(|p| Key::of(&p.attempt.intent) == key)
            {
                continue;
            }
            let Ok(original) = OriginalOperationRef::from_intent(&entry.intent) else {
                actions.push(PumpAction::InvalidRow);
                continue;
            };
            if duplicates.contains(&key) || self.unknown.get(&key).is_some_and(|digest| digest != &original.intent_digest) {
                actions.push(PumpAction::InvalidRow);
                continue;
            }
            if self.terminal.contains(&key) {
                actions.push(PumpAction::Held {
                    original,
                    reason: HeldReason::CanonicalTerminal,
                });
                continue;
            }
            let Some(permit) = channels.iter().copied().find(|permit| {
                HostToBroker::QueryOriginalDecision {
                    request_id: entry.intent.operation_id.clone(),
                    channel: permit.ready().channel.clone(),
                    original: original.clone(),
                }
                .validate_for_channel(permit.ready())
                .is_ok()
            }) else {
                actions.push(PumpAction::Held {
                    original,
                    reason: HeldReason::MissingChannel,
                });
                continue;
            };
            let request_id = uuid::Uuid::new_v4().to_string();
            if entry.state == "dispatched_unknown" && !self.clean.contains_key(&key) {
                self.uncertain.insert(key.clone());
            }
            if self.uncertain.contains(&key) {
                let message = HostToBroker::QueryOriginalDecision {
                    request_id: request_id.clone(),
                    channel: permit.ready().channel.clone(),
                    original: original.clone(),
                };
                let attempt = Attempt {
                    origin: self.origin.clone(),
                    request_id: request_id.clone(),
                    kind: OriginalRequestKind::Query,
                    original,
                    intent: entry.intent.clone(),
                    permit: permit.clone(),
                };
                self.unknown
                    .insert(key.clone(), attempt.original.intent_digest.clone());
                self.touch(&key);
                self.in_flight.insert(
                    request_id,
                    Pending {
                        attempt: attempt.clone(),
                        stage: Stage::AwaitingReply,
                    },
                );
                actions.push(PumpAction::Query { attempt, message });
                continue;
            }
            if self.clean.get(&key).is_some_and(|retry| self.turns < retry.due) {
                actions.push(PumpAction::Held {
                    original,
                    reason: HeldReason::RetryBackoff,
                });
                continue;
            }
            let contexts: Vec<_> = custody
                .iter()
                .filter(|context| context.original == original)
                .collect();
            if contexts.is_empty() {
                actions.push(PumpAction::Held {
                    original,
                    reason: HeldReason::MissingCustody,
                });
                continue;
            }
            if contexts.len() != 1 {
                actions.push(PumpAction::Held { original, reason: HeldReason::InvalidCustody });
                continue;
            }
            let context = contexts[0];
            let message = HostToBroker::DispatchMessage {
                request_id: request_id.clone(),
                channel: permit.ready().channel.clone(),
                intent: entry.intent.clone(),
                continuation: context.continuation.clone(),
                grant_custody_id: context.grant_custody_id.clone(),
            };
            if message.validate_for_channel(permit.ready()).is_err() {
                actions.push(PumpAction::Held {
                    original,
                    reason: HeldReason::InvalidCustody,
                });
                continue;
            }
            let attempt = Attempt {
                origin: self.origin.clone(),
                request_id: request_id.clone(),
                kind: OriginalRequestKind::Delivery,
                original,
                intent: entry.intent.clone(),
                permit: permit.clone(),
            };
            self.unknown
                .insert(key.clone(), attempt.original.intent_digest.clone());
            self.touch(&key);
            self.in_flight.insert(
                request_id,
                Pending {
                    attempt: attempt.clone(),
                    stage: Stage::AwaitingCommit { message },
                },
            );
            actions.push(PumpAction::MarkDispatch { attempt });
        }
        actions
    }

    fn pending(&self, origin: &BrokerOrigin, request_id: &str) -> Result<&Pending, Error> {
        if origin != &self.origin {
            return Err(invalid("foreign broker origin"));
        }
        self.in_flight
            .get(request_id)
            .ok_or_else(|| invalid("unknown or already completed transport request"))
    }

    pub(crate) fn retire_unavailable(&mut self) -> Vec<Attempt> {
        let expired: Vec<_> = self
            .in_flight
            .iter()
            .filter(|(_, pending)| {
                !pending.attempt.permit.accepting()
                    || pending.attempt.permit.validate_after_lock().is_err()
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut retired = Vec::new();
        for id in expired {
            let Some(pending) = self.in_flight.remove(&id) else {
                continue;
            };
            if matches!(pending.stage, Stage::AwaitingCommit { .. }) {
                self.not_handed_off(&pending.attempt.intent);
            }
            retired.push(pending.attempt);
        }
        retired
    }
    pub(crate) fn dispatch_committed(
        &mut self,
        origin: &BrokerOrigin,
        request_id: &str,
        result: Result<OutboxEntry, Error>,
    ) -> Result<DispatchCompletion, Error> {
        let pending = self.pending(origin, request_id)?;
        let Stage::AwaitingCommit { message } = &pending.stage else {
            return Err(invalid("dispatch commit has wrong request phase"));
        };
        let message = message.clone();
        let intent = pending.attempt.intent.clone();
        let permit = pending.attempt.permit.clone();
        match result {
            Ok(_) => {
                self.unknown.insert(
                    Key::of(&intent),
                    intent
                        .digest()
                        .map_err(|_| invalid("invalid committed original"))?,
                );
                if permit.validate_after_lock().is_err() {
                    self.in_flight.remove(request_id);
                    self.not_handed_off(&intent);
                    return Ok(DispatchCompletion::Held {
                        reason: HeldReason::ChannelUnavailable,
                    });
                }
                self.in_flight
                    .get_mut(request_id)
                    .ok_or_else(|| invalid("dispatch reservation disappeared"))?
                    .stage = Stage::AwaitingReply;
                let key = Key::of(&intent);
                self.uncertain.insert(key.clone());
                self.touch(&key);
                Ok(DispatchCompletion::Ready { message })
            }
            Err(error) => {
                self.unknown.insert(
                    Key::of(&intent),
                    intent
                        .digest()
                        .map_err(|_| invalid("invalid held original"))?,
                );
                self.in_flight.remove(request_id);
                self.not_handed_off(&intent);
                let reason = match error {
                    Error::Transaction(failure) if !failure.definite() => {
                        HeldReason::CommitUncertain
                    }
                    _ => HeldReason::CanonicalDispatchFailed,
                };
                Ok(DispatchCompletion::Held { reason })
            }
        }
    }

    pub(crate) fn send_failed(
        &mut self,
        origin: &BrokerOrigin,
        request_id: &str,
    ) -> Result<(), Error> {
        let pending = self.pending(origin, request_id)?;
        if !matches!(pending.stage, Stage::AwaitingReply) {
            return Err(invalid("send failure precedes canonical dispatch result"));
        }
        let intent = pending.attempt.intent.clone();
        self.unknown.insert(
            Key::of(&intent),
            intent
                .digest()
                .map_err(|_| invalid("invalid failed original"))?,
        );
        self.in_flight.remove(request_id);
        self.uncertain.remove(&Key::of(&intent));
        self.not_handed_off(&intent);
        Ok(())
    }

    pub(crate) fn observe_broker(
        &mut self,
        origin: &BrokerOrigin,
        message: &BrokerToHost,
    ) -> Result<MatchedResult, Error> {
        message
            .validate()
            .map_err(|_| invalid("invalid typed broker completion"))?;
        let (request_id, channel, original, kind, outcome) = match message {
            BrokerToHost::RemoteDecision {
                request_id,
                channel,
                original,
                decision,
            } => (
                request_id,
                channel,
                original,
                OriginalRequestKind::Delivery,
                MatchedOutcome::Decision(decision.clone()),
            ),
            BrokerToHost::OriginalQueryResult { reply } => (
                &reply.request_id,
                &reply.channel,
                &reply.original,
                OriginalRequestKind::Query,
                MatchedOutcome::Query(reply.outcome.clone()),
            ),
            BrokerToHost::OriginalRequestFailed {
                request_id,
                channel,
                original,
                request_kind,
                code,
                knowledge,
            } => (
                request_id,
                channel,
                original,
                *request_kind,
                MatchedOutcome::Transient {
                    code: *code,
                    knowledge: *knowledge,
                },
            ),
            _ => return Err(invalid("broker message is not a typed original completion")),
        };
        let pending = self.pending(origin, request_id)?;
        if !matches!(pending.stage, Stage::AwaitingReply)
            || pending.attempt.kind != kind
            || pending.attempt.channel() != channel
            || &pending.attempt.original != original
        {
            return Err(invalid(
                "reply kind, generation or original correlation mismatch",
            ));
        }
        message
            .validate_for_channel(pending.attempt.permit.ready())
            .map_err(|_| invalid("reply failed exact channel validation"))?;
        pending.attempt.permit.validate_after_lock()?;
        let attempt = pending.attempt.clone();
        self.in_flight.remove(request_id);
        self.unknown.insert(
            Key::of(&attempt.intent),
            attempt
                .intent
                .digest()
                .map_err(|_| invalid("invalid completed original"))?,
        );
        self.touch(&Key::of(&attempt.intent));
        Ok(MatchedResult { attempt, outcome })
    }

    pub(crate) fn decision_reconciled(
        &mut self,
        matched: &MatchedResult,
        result: Result<MessageDecision, Error>,
    ) -> Result<(), Error> {
        if matched.attempt.origin != self.origin {
            return Err(invalid("foreign reconciliation origin"));
        }
        match &matched.outcome {
            MatchedOutcome::Decision(_) => {}
            MatchedOutcome::Query(OriginalQueryOutcome::Recorded { .. }) => {}
            _ => {
                return Err(invalid(
                    "query absence or transient failure cannot settle original",
                ))
            }
        };
        result?;
        let key = Key::of(matched.attempt.intent());
        self.terminal.insert(key.clone());
        self.touch(&key);
        Ok(())
    }
}


pub(crate) struct ChildPump {
    origin: BrokerOrigin,
    preparing: BTreeSet<String>,
    in_flight: BTreeMap<String, (String, ox_host_wire::remote_child_channel::ChildRequest, ChannelPermit)>,
    recording: BTreeMap<String, (String, ox_host_wire::remote_child_channel::ChildResponse)>,
    completed: BTreeMap<String, ox_host_wire::remote_child_channel::ChildResponse>,
}
impl ChildPump {
    pub(crate) fn new(bootstrap:&BrokerBootstrap)->Self{
        Self{origin:BrokerOrigin::from_bootstrap(bootstrap),preparing:BTreeSet::new(),in_flight:BTreeMap::new(),recording:BTreeMap::new(),completed:BTreeMap::new()}
    }
    pub(crate) fn count(&self)->usize{self.preparing.len()+self.in_flight.len()+self.recording.len()}
    pub(crate) fn tracks_prepare(&self,child:&str)->bool{self.preparing.contains(child)}
    pub(crate) fn tracks_record(&self,id:&str)->bool{self.recording.contains_key(id)}
    pub(crate) fn reserve(&mut self,child:&str)->bool{
        if self.count()>=MAX_PENDING || self.preparing.contains(child)
            || self.in_flight.values().any(|(held,_,_)|held==child)
            || self.recording.values().any(|(held,_)|held==child){return false}
        self.preparing.insert(child.into())
    }
    pub(crate) fn release_prepare(&mut self,child:&str){self.preparing.remove(child);}
    pub(crate) fn unsent_submit(&self,response:&ox_host_wire::remote_child_channel::ChildResponse)
        ->Option<ox_host_wire::remote_child_execution::Submit> {
        use ox_host_wire::remote_child_channel::{ChildReply,ChildRequest};
        if !matches!(response.outcome,ChildReply::Failure { knowledge:Knowledge::NotDispatchedThisAttempt,.. }) {
            return None;
        }
        let (_,request,permit)=self.in_flight.get(&response.request_id)?;
        let ChildRequest::Submit {submit,..}=request else {return None};
        if response.request_kind!=request.request_kind() || self.origin!=BrokerOrigin::from_bootstrap(permit.bootstrap())
            || response.original!=request.original().ok()? || response.validate_for_channel(permit.ready()).is_err() {
            return None;
        }
        Some(submit.clone())
    }
    pub(crate) fn prepared(&mut self,child:&str,request:ox_host_wire::remote_child_channel::ChildRequest,permit:ChannelPermit)->Result<HostToBroker,Error>{
        request.validate_for_channel(permit.ready(),&permit.ready().channel).map_err(|_|invalid("child dispatch differs from channel"))?;
        permit.validate_after_lock()?;
        if self.origin!=BrokerOrigin::from_bootstrap(permit.bootstrap()) || request.contract().child_id!=child || !self.preparing.remove(child){return Err(invalid("child dispatch lost its reserved native slot"))}
        let request_id=uuid::Uuid::new_v4().to_string();
        let message=HostToBroker::DispatchChild{request_id:request_id.clone(),channel:permit.ready().channel.clone(),
            grant_custody_id:request.requires_grant().then(||request.contract().receiver_grant.grant_id.clone()),request:request.clone()};
        message.validate_for_channel(permit.ready()).map_err(|_|invalid("invalid prepared child packet"))?;
        self.in_flight.insert(request_id,(child.into(),request,permit));Ok(message)
    }
    pub(crate) fn observe(&mut self,response:ox_host_wire::remote_child_channel::ChildResponse)->Result<Option<ox_host_wire::remote_child_channel::ChildResponse>,Error>{
        if let Some((_,previous))=self.recording.get(&response.request_id){return if previous==&response{Ok(None)}else{Err(invalid("child reply changed while recording"))}}
        if let Some(previous)=self.completed.get(&response.request_id){return if previous==&response{Ok(None)}else{Err(invalid("recorded child reply changed"))}}
        let (child,request,permit)=self.in_flight.get(&response.request_id).ok_or_else(||invalid("unsolicited child response"))?;
        permit.validate_after_lock()?;response.validate_for_channel(permit.ready()).map_err(|_|invalid("child response channel changed"))?;
        if self.origin!=BrokerOrigin::from_bootstrap(permit.bootstrap()) || response.original!=request.original().map_err(|_|invalid("child original invalid"))?
            || response.request_kind!=request.request_kind(){return Err(invalid("child response phase/original changed"))}
        let child=child.clone();self.in_flight.remove(&response.request_id);
        self.recording.insert(response.request_id.clone(),(child,response.clone()));Ok(Some(response))
    }
    pub(crate) fn retry_record(&self,id:&str)->Option<ox_host_wire::remote_child_channel::ChildResponse>{self.recording.get(id).map(|(_,reply)|reply.clone())}
    pub(crate) fn release_record(&mut self,id:&str){self.recording.remove(id);}
    pub(crate) fn recorded(&mut self,id:&str)->Result<(),Error>{
        let (_,response)=self.recording.remove(id).ok_or_else(||invalid("child record acknowledgement lost its matched result"))?;
        if self.completed.len()>=128 {if let Some(first)=self.completed.keys().next().cloned(){self.completed.remove(&first);}}
        self.completed.insert(id.into(),response);Ok(())
    }
}
