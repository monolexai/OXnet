use super::{
    remote_broker::{Broker, StartupReadyCustody},
    remote_permit::{ChannelGate, ChannelPermit, CheckedChannel, CommitGuard},
    remote_pair::{NativePairHandle, NativePairOpened},
    runtime::Runtime,
    store::{self, Store},
};
use crate::{
    journal::remote::{
        self,
        broker::{self as canonical, StartupSeed, VerifiedEndpointPeer},
        OutboxEntry,
    },
    Error,
};
use ox_host_wire::{
    remote_child_channel::{ChildRequest,ChildReply,ChildResponse},
    remote::MessageIntent,
    remote_broker::{
        OriginalOperationRef, OriginalQueryOutcome, RegistrationCurrentAdmission,
        RegistrationRotationReceipt, RegistrationRotationRequest, RotationQueryOutcome,
    },
    remote_continuation::ContinuationAuthorization,
    remote_decision::MessageDecision,
    remote_pair::{PairAttemptReceipt, PairAttemptQueryOutcome, PairStageObservation, PairStageReceipt, PairStageKind, PairCurrentPurpose, PairCurrentObservation},
};
use std::sync::Arc;

struct StartupOwner {
    custody: StartupReadyCustody,
    gate: ChannelGate,
    seed: StartupSeed,
}
#[derive(Clone)]
pub(crate) struct StartupAuthority(Arc<StartupOwner>);
impl StartupAuthority {
    pub(super) fn bootstrap(&self) -> &ox_host_wire::remote_broker::BrokerBootstrap { self.0.custody.bootstrap() }
    pub(super) fn same_owner(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
    pub(super) fn admit_pair(&self, opened: NativePairOpened, current: remote::pair::CurrentPairAdmission) -> Result<ChannelPermit, Error> {
        self.validate_after_lock()?;
        self.0.gate.admit(CheckedChannel::from_pair(opened, current, self)?)
    }
    pub(crate) fn from_ready(broker: &Broker, seed: StartupSeed) -> Result<Self, Error> {
        let custody = broker.ready_custody()?;
        if &custody.bootstrap().host != seed.desired_binding()
            || custody.bootstrap().store_incarnation != seed.store_incarnation()
        {
            return Err(Error::Custody(
                "native startup seed differs from admitted helper".into(),
            ));
        }
        let gate = ChannelGate::new(custody.bootstrap().clone())?;
        Ok(Self(Arc::new(StartupOwner {
            custody,
            gate,
            seed,
        })))
    }
    pub(crate) fn seed(&self) -> &StartupSeed {
        &self.0.seed
    }
    pub(crate) fn accepting(&self) -> bool {
        self.0.custody.accepting() && self.0.gate.accepting()
    }
    pub(crate) fn close(&self) {
        self.0.gate.begin_close();
    }
    pub(crate) fn finalize_close(&self) -> Result<super::remote_permit::CloseProgress, Error> {
        self.0.gate.try_finalize_close()
    }
    pub(super) fn validate_after_lock(&self) -> Result<(), Error> {
        self.0.custody.validate()?;
        self.0.gate.validate_startup_after_lock()
    }
    pub(super) fn commit_guard(&self) -> Result<CommitGuard<'_>, Error> {
        self.0.custody.validate()?;
        self.0.gate.startup_commit_guard()
    }
}

pub(crate) enum Command {
    ChildSnapshot { permit:ChannelPermit, after_action:crate::journal::remote_children::ScanKey, after_result:String },
    PrepareChild { permit:ChannelPermit, child_id:String, kind:crate::journal::remote_children::ActionKind },
    RecordChildResponse { permit:ChannelPermit, response:ChildResponse },
    RecoverUnsentChild { permit:ChannelPermit, submit:ox_host_wire::remote_child_execution::Submit },
    ReceiveChild { permit:ChannelPermit, request:ChildRequest, grant_proof_hash:Option<String> },
    RecordPairAttempt { startup: StartupAuthority, handle: NativePairHandle },
    QueryPairAttempt { startup: StartupAuthority, handle: NativePairHandle },
    AppendPairStage { startup: StartupAuthority, handle: NativePairHandle, receipt: PairAttemptReceipt, observation: PairStageObservation },
    ReobservePairCurrent { startup: StartupAuthority, handle: NativePairHandle, receipt: PairAttemptReceipt, purpose: PairCurrentPurpose },
    AdmitEndpointPair { startup: StartupAuthority, opened: NativePairOpened },
    RotateRegistration {
        startup: StartupAuthority,
        rotation: RegistrationRotationRequest,
    },
    QueryRotation {
        startup: StartupAuthority,
        rotation: RegistrationRotationRequest,
    },
    QueryOriginal {
        permit: ChannelPermit,
        peer: VerifiedEndpointPeer,
        original: OriginalOperationRef,
    },
    MarkDispatch {
        permit: ChannelPermit,
        intent: MessageIntent,
    },
    ReconcileDecision {
        permit: ChannelPermit,
        peer: VerifiedEndpointPeer,
        intent: MessageIntent,
        decision: MessageDecision,
    },
    DecideDelivery {
        permit: ChannelPermit,
        peer: remote::VerifiedRemotePeer,
        intent: MessageIntent,
        continuation: Option<ContinuationAuthorization>,
    },
    PendingSnapshot {
        startup: StartupAuthority,
        after: i64,
    },
}
pub(crate) struct Request {
    pub id: String,
    pub command: Command,
}
impl Request {
    pub(crate) fn regular(&self) -> bool {
        matches!(&self.command, Command::ChildSnapshot { .. } | Command::PendingSnapshot { .. })
    }
    pub(crate) fn accepting(&self) -> bool {
        match &self.command {
            Command::RotateRegistration { startup, .. }
            | Command::QueryRotation { startup, .. }
            | Command::PendingSnapshot { startup, .. } => startup.accepting(),
            Command::RecordPairAttempt { startup, .. } | Command::QueryPairAttempt { startup, .. }
            | Command::AppendPairStage { startup, .. } | Command::ReobservePairCurrent { startup, .. }
            | Command::AdmitEndpointPair { startup, .. } => startup.accepting(),
            Command::QueryOriginal { permit, .. }
            | Command::ChildSnapshot { permit, .. } | Command::PrepareChild { permit, .. }
            | Command::RecordChildResponse { permit, .. } | Command::ReceiveChild { permit, .. }
            | Command::RecoverUnsentChild { permit, .. }
            | Command::MarkDispatch { permit, .. }
            | Command::ReconcileDecision { permit, .. }
            | Command::DecideDelivery { permit, .. } => permit.accepting(),
        }
    }
}
pub(crate) enum Response {
    Children(Vec<crate::journal::remote_children::Action>,crate::journal::remote_children::ScanKey),
    ChildPrepared(ChildRequest),
    ChildPredispatchRefused,
    ChildRecorded,
    ChildReceived(ChildReply),
    PairAttempt(PairAttemptReceipt),
    PairAttemptQuery(PairAttemptQueryOutcome),
    PairStage(PairStageReceipt),
    PairCurrent(Option<PairCurrentObservation>),
    PairAdmission { opened: NativePairOpened, current: remote::pair::CurrentPairAdmission },
    Rotation {
        receipt: RegistrationRotationReceipt,
        current: Option<RegistrationCurrentAdmission>,
    },
    RotationQuery {
        outcome: RotationQueryOutcome,
        current: Option<RegistrationCurrentAdmission>,
    },
    Query(OriginalQueryOutcome),
    Dispatch(OutboxEntry),
    Reconciled(MessageDecision),
    Decided(MessageDecision),
    Pending(super::remote_pump::PendingSnapshot),
}
pub(crate) struct Reply {
    pub id: String,
    pub result: Result<Response, Error>,
}

fn channel_store(
    tx: &rusqlite::Transaction<'_>,
    boot: &str,
    permit: &ChannelPermit,
) -> Result<(), Error> {
    store::require_boot(tx, boot)?;
    let native = permit.bootstrap();
    let identity = remote::store_identity(tx)?;
    if native.host.host_boot != boot
        || native.host.endpoint.root_store_id != identity.root_store_id
        || native.store_incarnation != identity.store_incarnation
    {
        return Err(Error::Deny(
            "private channel belongs to another native Store incarnation".into(),
        ));
    }
    permit.validate_after_lock()
}

fn startup_store(
    tx: &rusqlite::Transaction<'_>,
    boot: &str,
    startup: &StartupAuthority,
) -> Result<(), Error> {
    store::require_boot(tx, boot)?;
    let native = startup.0.custody.bootstrap();
    let identity = remote::store_identity(tx)?;
    if native.host.host_boot != boot
        || native.host.endpoint.root_store_id != identity.root_store_id
        || native.store_incarnation != identity.store_incarnation
    {
        return Err(Error::Deny(
            "private startup belongs to another native Store incarnation".into(),
        ));
    }
    startup.validate_after_lock()
}

fn peer_bound(permit: &ChannelPermit, peer: &VerifiedEndpointPeer) -> Result<(), Error> {
    if peer.source() != &permit.ready().source || peer.target() != &permit.ready().target {
        return Err(Error::Deny(
            "checked endpoint peer differs from checked channel".into(),
        ));
    }
    Ok(())
}

fn delivery_peer_bound(
    permit: &ChannelPermit,
    peer: &remote::VerifiedRemotePeer,
) -> Result<(), Error> {
    if peer.source() != &permit.ready().source || peer.target() != &permit.ready().target {
        return Err(Error::Deny(
            "delivery peer differs from checked channel".into(),
        ));
    }
    Ok(())
}

fn local_side(permit: &ChannelPermit, receiver: bool) -> Result<(), Error> {
    let local = if receiver {
        &permit.ready().target
    } else {
        &permit.ready().source
    };
    if &permit.bootstrap().host != local {
        return Err(Error::Deny(
            "private operation selected the foreign endpoint side".into(),
        ));
    }
    Ok(())
}

fn endpoint_bound(permit: &ChannelPermit, intent: &MessageIntent) -> Result<(), Error> {
    intent
        .validate()
        .map_err(|_| Error::Usage("invalid private original intent".into()))?;
    let ready = permit.ready();
    if !ox_host_wire::remote_continuation::stable_endpoint_eq(
        &ready.source.endpoint,
        &intent.source_work.endpoint,
    ) || !ox_host_wire::remote_continuation::stable_endpoint_eq(
        &ready.target.endpoint,
        &intent.target,
    ) {
        return Err(Error::Deny(
            "private channel does not own original endpoints".into(),
        ));
    }
    Ok(())
}

impl Runtime {
    pub(crate) fn remote_command(&mut self, request: Request) -> Reply {
        let result = if !request.accepting() || self.control().stopping() {
            Err(Error::Custody("private remote lane is closed".into()))
        } else {
            match request.command {
                Command::ReceiveChild {permit,request,grant_proof_hash}=>self.receive_child(permit,request,grant_proof_hash),
                command=>self.store.remote_native(&request.id, command),
            }
        };
        Reply {
            id: request.id,
            result,
        }
    }
    fn receive_child(&mut self,permit:ChannelPermit,request:ChildRequest,grant_proof_hash:Option<String>)->Result<Response,Error>{
        request.validate_for_channel(permit.ready(),&permit.ready().channel).map_err(|_|Error::Deny("child request differs from native channel".into()))?;
        if request.requires_grant()!=grant_proof_hash.is_some(){return Err(Error::Deny("child request grant-proof phase differs".into()));}
        if let ChildRequest::DeliverResult { contract, acceptance, result, whole } = &request {
            let boot = self.store.boot().to_owned();
            return self.store.journal.remote_checked_guarded(
                |tx| channel_store(tx,&boot,&permit),
                |tx| crate::journal::remote_children::receive_result_in(tx,&permit,contract,acceptance,result,*whole).map(Response::ChildReceived),
                |_| permit.commit_guard());
        }
        let scoped_contract=request.contract().schema.follows_registration().then(||request.contract().clone());
        let config=self.remote_child_config();let mut db=self.store.db()?;
        let peer=super::remote_target::ChildPeer::for_contract(&db,&permit,request.contract(),grant_proof_hash.as_deref())?;
        let mut admission=None;let mut abort=None;
        let outcome=match request {
            ChildRequest::Preview{proposal,part}=>match super::remote_target::receive_prompt(&mut db,&peer,&proposal,part.as_ref())? {
                Some(held)=>held,
                None=>ChildReply::Preview{receipt:super::remote_target::preview(&db,&config,&peer,&proposal,super::remote::wall_time_ms()?)?},
            },
            ChildRequest::Submit{submit,deliver_result}=>{
                super::environment::ask_a_new_terminal();
                let committed=super::remote_target::submit(&mut db,&config,&peer,&submit,super::remote::wall_time_ms()?,deliver_result)?;
                admission=committed.admission;committed.reply
            },
            ChildRequest::Query{contract,after}=>super::remote_target::query(&mut db,&peer,&contract,after.map(|after|after.0))?,
            ChildRequest::DeliverResult{..}=>unreachable!(),
            ChildRequest::Cancel{contract,cancellation_id}=>{
                let committed=super::remote_target::cancel(&mut db,&peer,&contract,&cancellation_id,super::remote::wall_time_ms()?)?;
                abort=committed.abort;committed.reply
            },
        };
        drop(db);
        self.remote_child_committed(admission.as_ref(),abort.as_ref())?;
        let scoped_contract=scoped_contract.filter(|_|matches!(&outcome,ChildReply::Preview{..}|ChildReply::Accepted{..}|ChildReply::Result{..}|ChildReply::SubmitRefused{..}));
        let outcome=if let Some(contract)=scoped_contract {
            ChildReply::Scoped{contract:Box::new(contract),outcome:Box::new(outcome)}
        }else{outcome};
        Ok(Response::ChildReceived(outcome))
    }
    pub(crate) fn remote_startup_seed(
        &mut self,
        expected: &ox_host_wire::remote::EndpointRef,
        intent_id: &str,
    ) -> Result<StartupSeed, Error> {
        let boot = self.boot().to_owned();
        self.store.journal.remote_checked(
            |tx| store::require_boot(tx, &boot),
            |tx| canonical::startup_seed(tx, &boot, expected, intent_id),
        )
    }
}

impl Store {
    fn remote_native(&mut self, request_id: &str, command: Command) -> Result<Response, Error> {
        let boot = self.boot().to_owned();
        match command {
            Command::ChildSnapshot {permit,after_action,after_result}=>self.journal.remote_checked_guarded(
                |tx|channel_store(tx,&boot,&permit),
                |tx|{
                    use crate::journal::remote_children::{Action, ActionKind, next_actions};
                    let ready=permit.ready();
                    let peer=if permit.bootstrap().host==ready.source {&ready.target}else{&ready.source};
                    let (actions,after)=next_actions(tx,&peer.endpoint.endpoint_id,32,&after_action,ready.result_delivery)?;
                    let deliveries=super::remote_target::pending_results(tx,&permit,&after_result,32)?;
                    let mut merged=Vec::with_capacity(actions.len()+deliveries.len());
                    let mut deliveries=deliveries.into_iter().map(|child_id|Action{kind:ActionKind::DeliverResult,child_id});
                    for action in actions {
                        merged.push(action);
                        merged.extend(deliveries.next());
                    }
                    merged.extend(deliveries);
                    Ok(Response::Children(merged,after))
                },
                |_|permit.commit_guard(),
            ),
            Command::PrepareChild {permit,child_id,kind}=>self.journal.remote_checked_guarded(
                |tx|channel_store(tx,&boot,&permit),
                |tx|crate::journal::remote_children::prepare_action_in(tx,&permit,&child_id,&kind)
                    .map(|request|request.map(Response::ChildPrepared).unwrap_or(Response::ChildPredispatchRefused)),
                |_|permit.commit_guard(),
            ),
            Command::RecoverUnsentChild {permit,submit}=>self.journal.remote_checked_guarded(
                |tx|channel_store(tx,&boot,&permit),
                |tx|{crate::journal::remote_children::retry_unadmitted_in(tx,&permit,&submit)?; Ok(Response::ChildRecorded)},
                |_|permit.commit_guard(),
            ),
            Command::RecordChildResponse {permit,response}=>self.journal.remote_checked_guarded(
                |tx|channel_store(tx,&boot,&permit),
                |tx|{crate::journal::remote_children::record_response_in(tx,&permit,&response)?;Ok(Response::ChildRecorded)},
                |_|permit.commit_guard(),
            ),
            Command::ReceiveChild {..}=>Err(Error::Custody("target child request requires the native Runtime receiver".into())),
            Command::RecordPairAttempt { startup, handle } => self.journal.remote_checked_guarded(
                |tx| { startup_store(tx, &boot, &startup)?; handle.validate(&startup, true) },
                |tx| remote::pair::record_attempt(tx, startup.bootstrap(), handle.attempt()).map(Response::PairAttempt),
                |_| handle.commit_guard(&startup),
            ),
            Command::QueryPairAttempt { startup, handle } => self.journal.remote_checked_guarded(
                |tx| { startup_store(tx, &boot, &startup)?; handle.validate(&startup, false) },
                |tx| remote::pair::query_attempt(tx, startup.bootstrap(), handle.attempt()).map(Response::PairAttemptQuery),
                |_| startup.commit_guard(),
            ),
            Command::AppendPairStage { startup, handle, receipt, observation } => self.journal.remote_checked_guarded(
                |tx| { startup_store(tx, &boot, &startup)?;
                    handle.validate(&startup, matches!(observation.kind, PairStageKind::SocketRequested|PairStageKind::RouteRequested))?;
                    receipt.validate_for(handle.attempt()).map_err(|_| Error::Custody("stage receipt differs from pending open".into())) },
                |tx| remote::pair::append_stage(tx, startup.bootstrap(), &receipt, &observation).map(Response::PairStage),
                |_| if matches!(observation.kind, PairStageKind::SocketRequested|PairStageKind::RouteRequested) {handle.commit_guard(&startup)} else {startup.commit_guard()},
            ),
            Command::ReobservePairCurrent { startup, handle, receipt, purpose } => self.journal.remote_checked_guarded(
                |tx| { startup_store(tx, &boot, &startup)?; handle.validate(&startup, true) },
                |tx| {
                    receipt.validate_for(handle.attempt()).map_err(|_| Error::Custody("pair receipt differs from pending open".into()))?;
                    let current = canonical::current_registration_for_rotation(tx, startup.seed(), startup.bootstrap(), request_id,
                        handle.rotation(), handle.rotation_receipt())?;
                    Ok(Response::PairCurrent(current.map(|current| PairCurrentObservation { purpose,
                        open_id: receipt.open_id.clone(), plan_digest: receipt.plan_digest.clone(),
                        attempt_receipt_digest: receipt.receipt_digest.clone(), current })))
                },
                |_| handle.commit_guard(&startup),
            ),
            Command::AdmitEndpointPair { startup, opened } => {
                let current = self.journal.remote_checked_guarded(
                    |tx| { startup_store(tx, &boot, &startup)?; opened.handle().validate(&startup, true) },
                    |tx| {
                        let current = remote::pair::admit_pair(tx, startup.seed(), startup.bootstrap(), request_id,
                            &opened.opened().attempt_receipt, opened.opened())?;
                        let channel = &opened.opened().channel;
                        let own = &startup.bootstrap().host.endpoint.endpoint_id;
                        let peer = if &channel.source.endpoint.endpoint_id == own { &channel.target } else { &channel.source };
                        crate::journal::account_machines::remember_in(tx, &peer.endpoint, super::remote::wall_time_ms()?)?;
                        Ok(current)
                    },
                    |_| opened.commit_guard(&startup),
                )?;
                Ok(Response::PairAdmission { opened, current })
            }
            Command::RotateRegistration { startup, rotation } => {
                self.journal.remote_checked_guarded(
                    |tx| startup_store(tx, &boot, &startup),
                    |tx| {
                        let receipt =
                            canonical::rotate_registration(tx, startup.seed(), &rotation)?;
                        let current = canonical::current_registration_for_rotation(
                            tx,
                            startup.seed(),
                            startup.0.custody.bootstrap(),
                            request_id,
                            &rotation,
                            &receipt,
                        )?;
                        Ok(Response::Rotation { receipt, current })
                    },
                    |_| startup.commit_guard(),
                )
            }
            Command::QueryRotation { startup, rotation } => self.journal.remote_checked_guarded(
                |tx| startup_store(tx, &boot, &startup),
                |tx| {
                    let outcome = canonical::query_rotation(tx, startup.seed(), &rotation)?;
                    let current = match &outcome {
                        RotationQueryOutcome::Recorded { receipt } => {
                            canonical::current_registration_for_rotation(
                                tx,
                                startup.seed(),
                                startup.0.custody.bootstrap(),
                                request_id,
                                &rotation,
                                receipt,
                            )?
                        }
                        _ => None,
                    };
                    Ok(Response::RotationQuery { outcome, current })
                },
                |_| startup.commit_guard(),
            ),
            Command::QueryOriginal {
                permit,
                peer,
                original,
            } => self.journal.remote_checked_guarded(
                |tx| {
                    channel_store(tx, &boot, &permit)?;
                    local_side(&permit, true)?;
                    peer_bound(&permit, &peer)
                },
                |tx| {
                    let outcome = canonical::query_original(tx, &peer, &original)?;
                    if matches!(outcome, OriginalQueryOutcome::ProvenAbsent { .. }) { permit.require_current_pair_use(tx)?; }
                    Ok(Response::Query(outcome))
                },
                |_| permit.commit_guard(),
            ),
            Command::MarkDispatch { permit, intent } => self.journal.remote_checked_guarded(
                |tx| {
                    channel_store(tx, &boot, &permit)?;
                    local_side(&permit, false)?;
                    endpoint_bound(&permit, &intent)?;
                    permit.require_current_pair_use(tx)?;
                    canonical::validate_current_local(
                        tx,
                        &permit.bootstrap().host,
                    )
                },
                |tx| remote::mark_dispatched(tx, &intent).map(Response::Dispatch),
                |_| permit.commit_guard(),
            ),
            Command::ReconcileDecision {
                permit,
                peer,
                intent,
                decision,
            } => self.journal.remote_checked_guarded(
                |tx| {
                    channel_store(tx, &boot, &permit)?;
                    local_side(&permit, false)?;
                    peer_bound(&permit, &peer)?;
                    endpoint_bound(&permit, &intent)
                },
                |tx| {
                    canonical::reconcile_original(tx, &peer, &intent, &decision)
                        .map(Response::Reconciled)
                },
                |_| permit.commit_guard(),
            ),
            Command::DecideDelivery {
                permit,
                peer,
                intent,
                continuation,
            } => self.journal.remote_checked_guarded(
                |tx| {
                    channel_store(tx, &boot, &permit)?;
                    local_side(&permit, true)?;
                    delivery_peer_bound(&permit, &peer)?;
                    endpoint_bound(&permit, &intent)
                },
                |tx| {
                    let checksum = intent
                        .digest()
                        .map_err(|_| Error::Usage("invalid private delivery intent".into()))?;
                    if let Some(recorded) = remote::decision::query_decision(
                        tx,
                        &peer,
                        &intent.operation_id,
                        &checksum,
                    )? {
                        return Ok(Response::Decided(recorded));
                    }
                    permit.require_current_pair_use(tx)?;
                    remote::decision::decide_message_at(
                        tx,
                        &peer,
                        &intent,
                        continuation.as_ref(),
                        super::remote::wall_time_ms,
                        &remote::Limits::default(),
                    )
                    .map(Response::Decided)
                },
                |_| permit.commit_guard(),
            ),
            Command::PendingSnapshot { startup, after } => self.journal.remote_checked_guarded(
                |tx| startup_store(tx, &boot, &startup),
                |tx| super::remote_pump::PendingSnapshot::read_in(tx, after).map(Response::Pending),
                |_| startup.commit_guard(),
            ),
        }
    }
}

