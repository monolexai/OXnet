use super::{
    actor::{
        Actor, NativeGenerationRequest, PendingGeneration, PreparedGeneration, RemoteLane,
        RemoteLaneId,
    },
    remote_broker::{AdmittedHelper, BootstrapSeed, Broker, BrokerEvent, SpawnFailure},
    remote_ingress::{self, Command, Request, Response, StartupAuthority},
    remote_pump::{Pump, PumpAction},
    remote_pair::NativePairOwner,
    remote_permit::ChannelPermit,
    runtime::Runtime,
};
use crate::{journal::remote::broker::{StartupSeed, VerifiedEndpointPeer}, Error};
use ox_host_wire::{
    remote::{EndpointRef, HostBinding},
    remote_broker::{
        BrokerErrorCode, BrokerToHost, CloseReason, HostToBroker, Knowledge, OriginalOperationRef,
        OriginalRequestKind, RegistrationCurrentAdmission, RegistrationRotationRequest,
        RotationQueryOutcome,
        RegistrationRotationReceipt, OriginalQueryReply, OriginalQueryOutcome,
    },
    remote_pair::{PairPlan, PairSide, OpenPair, PairAttempt, PairAttemptReceipt, PairStageObservation,
        PairCurrentPurpose, PairAdmitted, PairRequestFailure, PairRequestKind, PairAttemptQueryOutcome},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

const MAX_PENDING: usize = 8;
const ACCOUNT: &str = "account";

pub(crate) struct NativeRemoteStartupIntent {
    pub endpoint_id: String,
    pub expected_stable_identity: EndpointRef,
    pub startup_intent_id: String,
    pub admission_ref: String,
}
impl NativeRemoteStartupIntent {
    fn validate(&self) -> Result<(), Error> {
        self.expected_stable_identity
            .validate()
            .map_err(|_| Error::Usage("invalid native startup endpoint".into()))?;
        if self.endpoint_id != self.expected_stable_identity.endpoint_id
            || !ox_host_wire::remote::canonical_uuid(&self.startup_intent_id)
            || self.admission_ref.is_empty()
            || self.admission_ref.len() > 256
            || self.admission_ref.chars().any(char::is_control)
        {
            return Err(Error::Usage(
                "invalid explicit native remote startup intent".into(),
            ));
        }
        Ok(())
    }
}
pub(crate) struct RemoteStartupOptions {
    pub helper: AdmittedHelper,
    pub intent: NativeRemoteStartupIntent,
}

#[derive(serde::Deserialize)]
enum StartupFileSchema { #[serde(rename="ox.remote.launch.v1")] V1 }
#[derive(serde::Deserialize)]
struct StartupFile {
    schema:StartupFileSchema,
    helper:std::path::PathBuf,
    helper_sha256:String,
    admission_ref:String,
    startup_intent_id:String,
    expected_endpoint:EndpointRef,
    #[serde(default)]
    grant_storage:ox_host_wire::remote_launch::GrantStorage,
}
impl RemoteStartupOptions {
    pub(super) fn for_account(endpoint:EndpointRef,helper:std::path::PathBuf,startup_intent_id:String)->Result<Self,Error> {
        let admission_ref=ACCOUNT.to_owned();
        let intent=NativeRemoteStartupIntent {endpoint_id:endpoint.endpoint_id.clone(),expected_stable_identity:endpoint,
            startup_intent_id,admission_ref:admission_ref.clone()};
        intent.validate()?;
        Ok(Self {helper:AdmittedHelper::admit(super::remote_broker::HelperDescriptor {executable:helper,
            sha256:String::new(),admission_ref}),intent})
    }
    pub(crate) fn from_template_file(path:&std::path::Path)->Result<Self,Error> {
        let bytes=private_launch_bytes(path)?;
        let value=ox_host_wire::remote_launch::Template::from_slice(&bytes)
            .map_err(Error::Usage)?;
        let intent=template_intent(&value)?;
        let helper=AdmittedHelper::admit(super::remote_broker::HelperDescriptor {
            executable:std::path::PathBuf::from(value.helper),sha256:value.helper_sha256,
            admission_ref:value.admission_ref}).with_grant_storage(value.grant_storage)?;
        Ok(Self {helper,intent,
            })
    }
    pub(crate) fn from_file(path:&std::path::Path)->Result<Self,Error> {
        let bytes=private_launch_bytes(path)?;
        let value:StartupFile=ox_host_wire::remote::decode_request(&bytes)
            .map_err(|_|Error::Usage("invalid remote launch contract".into()))?;
        match value.schema {StartupFileSchema::V1=>{}}
        let intent=NativeRemoteStartupIntent {endpoint_id:value.expected_endpoint.endpoint_id.clone(),
            expected_stable_identity:value.expected_endpoint,startup_intent_id:value.startup_intent_id,
            admission_ref:value.admission_ref.clone()};
        intent.validate()?;
        let helper=AdmittedHelper::admit(super::remote_broker::HelperDescriptor {executable:value.helper,
            sha256:value.helper_sha256,admission_ref:value.admission_ref}).with_grant_storage(value.grant_storage)?;
        Ok(Self {helper,intent,
            })
    }
}
fn template_intent(value:&ox_host_wire::remote_launch::Template)->Result<NativeRemoteStartupIntent,Error> {
    value.validate().map_err(Error::Usage)?;
    let intent=NativeRemoteStartupIntent {endpoint_id:value.expected_endpoint.endpoint_id.clone(),
        expected_stable_identity:value.expected_endpoint.clone(),startup_intent_id:uuid::Uuid::new_v4().to_string(),
        admission_ref:value.admission_ref.clone()};
    intent.validate()?;Ok(intent)
}
fn private_launch_bytes(path:&std::path::Path)->Result<Vec<u8>,Error> {
        if !path.is_absolute() {
            return Err(Error::Usage("remote launch file must have an absolute path".into()));
        }
        let bytes=std::fs::read(path)?;
        if bytes.is_empty() {
            return Err(Error::Usage("remote launch file is empty".into()));
        }
        Ok(bytes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartupState {
    Starting,
    LifecycleReady,
    Registered,
    Held,
    Closed,
}
enum Pending {
    Children,
    ChildPrepare { child_id:String },
    ChildIncoming { request_id:String, request:ox_host_wire::remote_child_channel::ChildRequest },
    ChildRecord { request_id:String },
    RecoverUnsent { request_id:String },
    Rotate(RegistrationRotationRequest),
    RotationQuery(RegistrationRotationRequest),
    Snapshot,
    PairRecord(PairAttempt),
    PairQuery(PairAttempt),
    PairStage(PairStageObservation),
    PairCurrent { purpose: PairCurrentPurpose, attempt: PairAttempt, receipt: PairAttemptReceipt },
    PairAdmission { open_id: String, plan_digest: String },
    IncomingQuery { request_id: String, original: OriginalOperationRef },
    IncomingDelivery { request_id: String, original: OriginalOperationRef },
    Dispatch { origin: super::remote_pump::BrokerOrigin, request_id: String },
    Reconcile(super::remote_pump::MatchedResult),
}
impl Pending {
    fn replay_keyed(&self) -> bool {
        !matches!(self, Pending::Snapshot | Pending::Children | Pending::ChildPrepare {..}
            | Pending::ChildIncoming {..} | Pending::ChildRecord {..} | Pending::RecoverUnsent {..}
            | Pending::IncomingQuery {..} | Pending::IncomingDelivery {..})
    }
}

enum LanePort {
    Absent,
    Initial,
    Scoped(RemoteLane),
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProcessDisposition {
    NeverSpawned,
    Owned,
    Reaped,
    CustodyLost,
    CleanupUnknown,
}
struct Replacement {
    options: Option<RemoteStartupOptions>,
    request: Option<NativeGenerationRequest>,
    pending: Option<PendingGeneration>,
    canceled: bool,
    renewed_from: Option<String>,
    renewal_request: Option<String>,
}

pub(crate) struct RemoteStartup {
    renewal: Option<RemoteStartupOptions>,
    broker: Option<Broker>,
    seed: Option<StartupSeed>,
    authority: Option<StartupAuthority>,
    pending: BTreeMap<String, Pending>,
    seen: BTreeSet<String>,
    outgoing: VecDeque<HostToBroker>,
    initialized: bool,
    current: Option<HostBinding>,
    state: StartupState,
    pump: Option<Pump>,
    next_snapshot: Instant,
    last_pending_count: usize,
    lane: LanePort,
    process: ProcessDisposition,
    authority_created: bool,
    gate_revoked: bool,
    replacement: Option<Replacement>,
    snapshot_ready: bool,
    host_boot: String,
    actor_id: Option<RemoteLaneId>,
    registration: Option<(RegistrationRotationRequest, RegistrationRotationReceipt)>,
    pair: Option<NativePairOwner>,
    permit: Option<ChannelPermit>,
    outgoing_queries: BTreeMap<String, OriginalOperationRef>,
    query_results: VecDeque<BrokerToHost>,
    reconciliations: VecDeque<super::remote_pump::MatchedResult>,
    retained_query_results: VecDeque<super::remote_pump::MatchedResult>,
    next_reconcile: Instant,
    dispatches: VecDeque<super::remote_pump::Attempt>,
    snapshot_requested: u64,
    outbox_after: i64,
    incoming_backlog: VecDeque<(Request, Pending)>,
    child_pump:Option<super::remote_pump::ChildPump>,
    child_prepares:VecDeque<crate::journal::remote_children::Action>,
    child_records:VecDeque<ox_host_wire::remote_child_channel::ChildResponse>,
    unsent_children:BTreeMap<String,ox_host_wire::remote_child_execution::Submit>,
    children_asked:Option<Instant>,
    after_action:crate::journal::remote_children::ScanKey,
    after_result:String,
    next_child_record:Instant,
    child_record_backoff:u32,
    child_diagnostics:super::remote_child_diagnostics::Diagnostics,
    plan_refusals:u64,
}
impl RemoteStartup {
    fn empty(host_boot: String) -> Self {
        Self {
            renewal: None,
            broker: None,
            seed: None,
            authority: None,
            pending: BTreeMap::new(),
            seen: BTreeSet::new(),
            outgoing: VecDeque::new(),
            initialized: false,
            current: None,
            state: StartupState::Starting,
            pump: None,
            next_snapshot: Instant::now(),
            last_pending_count: 0,
            lane: LanePort::Initial,
            process: ProcessDisposition::NeverSpawned,
            authority_created: false,
            gate_revoked: false,
            replacement: None,
            snapshot_ready: false,
            host_boot,
            actor_id: None,
            registration: None, pair: None, permit: None, outgoing_queries: BTreeMap::new(),
            query_results: VecDeque::new(), reconciliations: VecDeque::new(),
            retained_query_results: VecDeque::new(), next_reconcile: Instant::now(),
            dispatches: VecDeque::new(),
            snapshot_requested: 0,
            outbox_after: 0,
            incoming_backlog: VecDeque::new(),
            child_pump:None,child_prepares:VecDeque::new(),child_records:VecDeque::new(),unsent_children:BTreeMap::new(),
            children_asked:None,after_action:Default::default(),after_result:String::new(),next_child_record:Instant::now(),child_record_backoff:0,
            child_diagnostics:Default::default(),plan_refusals:0,
        }
    }
    fn spawn(&mut self, options: &mut RemoteStartupOptions, seed: StartupSeed) -> Result<(), Error> {
        let bootstrap = BootstrapSeed {
            host: seed.desired_binding().clone(),
            store_incarnation: seed.store_incarnation().into(),
        };
        self.seed = Some(seed);
        self.process = ProcessDisposition::CleanupUnknown;
        let spawned = Broker::spawn(&options.helper, bootstrap);
        match spawned {
            Ok(broker) => {
                self.broker = Some(broker);
                self.process = ProcessDisposition::Owned;
                Ok(())
            }
            Err(SpawnFailure::NeverSpawned(error)) => {
                self.process = ProcessDisposition::NeverSpawned;
                Err(error)
            }
            Err(SpawnFailure::Uncertain(error)) => Err(error),
        }
    }
    pub(crate) fn launch(runtime: &mut Runtime, mut options: RemoteStartupOptions) -> Self {
        let mut owner = Self::empty(runtime.boot().to_owned());
        let result = (|| {
            let seed = runtime.remote_startup_seed(
                &options.intent.expected_stable_identity,
                &options.intent.startup_intent_id,
            )?;
            owner.spawn(&mut options, seed)
        })();
        if result.is_err() {
            owner.state = StartupState::Held;
        }
        owner.renewal = Some(options);
        owner
    }
    pub(super) fn fresh(actor: &Actor, mut options: RemoteStartupOptions, request_id: &str) -> Self {
        let mut owner = Self::empty(actor.control.boot().to_owned());
        owner.actor_id = Some(actor.initial_remote_id().clone());
        owner.lane = LanePort::Absent;
        owner.state = StartupState::Closed;
        let renewed_from = std::mem::replace(&mut options.intent.startup_intent_id, request_id.into());
        owner.replacement = Some(Replacement {
            options: Some(options),
            request: None,
            pending: None,
            canceled: false,
            renewed_from: Some(renewed_from),
            renewal_request: Some(request_id.to_owned()),
        });
        owner
    }
    pub(super) fn linked(&self) -> bool {
        self.permit.is_some() && self.state == StartupState::Registered && self.renewal.is_some()
    }
    pub(super) fn serves(&self, endpoint: &EndpointRef) -> bool {
        self.renewal.as_ref().or(self.replacement.as_ref().and_then(|replacement| replacement.options.as_ref()))
            .is_some_and(|options| options.intent.admission_ref == ACCOUNT
                && ox_host_wire::remote_continuation::stable_endpoint_eq(&options.intent.expected_stable_identity, endpoint))
    }
    pub(super) fn next(&mut self, actor: &Actor, request_id: &str) -> Option<Self> {
        let mut next = Self::fresh(actor, self.renewal.take()?, request_id);
        let peer = self.peer().map(|peer| peer.endpoint_id.clone());
        let (own, others) = std::mem::take(&mut self.unsent_children).into_iter().partition(|(_, submit)| {
            Some(&submit.proposal.contract.placement.target.endpoint_id) == peer.as_ref()
        });
        self.unsent_children = own;
        next.unsent_children = others;
        next.query_results = std::mem::take(&mut self.query_results);
        next.retained_query_results = std::mem::take(&mut self.retained_query_results);
        Some(next)
    }
    pub(super) fn peer(&self) -> Option<&EndpointRef> {
        let permit = self.permit.as_ref()?;
        let ready = permit.ready();
        Some(if permit.bootstrap().host == ready.source { &ready.target.endpoint } else { &ready.source.endpoint })
    }
    pub(super) fn absorb(&mut self, mut ended: Self) {
        self.unsent_children.append(&mut ended.unsent_children);
        self.query_results.append(&mut ended.query_results);
        self.retained_query_results.append(&mut ended.retained_query_results);
    }
    fn launch_prepared(
        mut options: RemoteStartupOptions,
        prepared: PreparedGeneration,
        pump: Option<Pump>,
    ) -> Self {
        let mut owner = Self::empty(prepared.seed.desired_binding().host_boot.clone());
        owner.actor_id = Some(prepared.actor_id);
        owner.lane = LanePort::Scoped(prepared.lane);
        owner.pump = pump;
        let result = (|| {
            if owner
                .actor_id
                .as_ref()
                .is_none_or(|id| id.boot() != owner.host_boot)
                || !matches!(&owner.lane,LanePort::Scoped(lane) if lane.id().boot()==owner.host_boot)
            {
                return Err(Error::Custody(
                    "prepared generation Actor context changed".into(),
                ));
            }
            if prepared.seed.startup_intent_id() != options.intent.startup_intent_id {
                return Err(Error::Custody(
                    "prepared generation startup intent changed".into(),
                ));
            }
            owner.spawn(&mut options, prepared.seed)
        })();
        if result.is_err() {
            owner.state = StartupState::Held;
        }
        owner.renewal = Some(options);
        owner
    }
    pub(super) fn poll_fd(&self) -> Option<ox_native::pollfd> {
        self.broker.as_ref()?.poll_fd(!self.outgoing.is_empty())
    }
    pub(crate) fn held(&self) -> bool {
        self.state == StartupState::Held
    }
    fn generation(&self) -> Option<&str> {
        match &self.seed {
            Some(seed) => Some(seed.startup_intent_id()),
            None if self.process == ProcessDisposition::NeverSpawned && !self.authority_created && self.broker.is_none()
                => self.renewal.as_ref().map(|options| options.intent.startup_intent_id.as_str()),
            None => None,
        }
    }
    pub(crate) fn pair_registration(&self) -> Option<(&HostBinding, &str, &str)> {
        let (rotation, receipt) = self.registration.as_ref()?;
        Some((&receipt.binding, &receipt.key_digest, &rotation.rotation_id))
    }
    pub(crate) fn request_pair(&mut self, actor: &Actor, plan: PairPlan, side: PairSide) -> Result<(), Error> {
        if !self.bind_actor(actor) || self.pair.is_some() || actor.control.stopping()
            || matches!(self.state, StartupState::Held | StartupState::Closed) { return Err(Error::Deny("native pair unavailable or already spent".into())); }
        if self.state != StartupState::Registered || actor.control.quiescing() { return Err(Error::Limited); }
        let (rotation, receipt) = self.registration.as_ref().ok_or(Error::Limited)?;
        let open = OpenPair { request_id: uuid::Uuid::new_v4().to_string(), local_rotation_id: rotation.rotation_id.clone(), side, plan };
        let pair = NativePairOwner::new(self.broker.as_ref().ok_or(Error::Limited)?,
            self.authority.as_ref().ok_or(Error::Limited)?, open.clone(), rotation.clone(), receipt.clone())?;
        self.pair = Some(pair);
        self.queue(HostToBroker::OpenPair { open })
    }
    fn requests_in_flight(&self) -> usize {
        self.pending.values().filter(|pending| match pending {
            Pending::Dispatch {origin,request_id}=>!self.pump.as_ref().is_some_and(|pump|pump.tracks(origin,request_id)),
            Pending::ChildPrepare {child_id}=>!self.child_pump.as_ref().is_some_and(|pump|pump.tracks_prepare(child_id)),
            Pending::ChildRecord {request_id}=>!self.child_pump.as_ref().is_some_and(|pump|pump.tracks_record(request_id)),
            Pending::IncomingQuery {..}|Pending::IncomingDelivery {..}|Pending::ChildIncoming {..}=>false,
            _=>true,
        }).count()
            + self.outgoing_queries.len() + self.reconciliations.len()
            + self.pump.as_ref().map_or(0, Pump::in_flight)
            + self.child_pump.as_ref().map_or(0,super::remote_pump::ChildPump::count)
    }
    pub(crate) fn request_original_query(&mut self, actor: &Actor, original: OriginalOperationRef) -> Result<String, Error> {
        if !self.matches_actor(actor) || actor.control.stopping() || actor.control.quiescing() {
            return Err(Error::Budget("native original-query capacity unavailable".into()));
        }
        let permit = self.permit.as_ref().ok_or_else(|| Error::Deny("native pair not admitted".into()))?;
        permit.validate_after_lock()?;
        if permit.bootstrap().host != permit.ready().source { return Err(Error::Deny("original query is source-side only".into())); }
        let request_id = uuid::Uuid::new_v4().to_string();
        let message = HostToBroker::QueryOriginalDecision { request_id: request_id.clone(), channel: permit.ready().channel.clone(), original: original.clone() };
        message.validate_for_channel(permit.ready()).map_err(|_| Error::Deny("query differs from pair".into()))?;
        self.outgoing_queries.insert(request_id.clone(), original);
        if let Err(error)=self.queue(message) {self.outgoing_queries.remove(&request_id);return Err(error);}
        Ok(request_id)
    }
    pub(crate) fn take_original_query(&mut self, request_id:&str) -> Option<BrokerToHost> {
        let index=self.query_results.iter().position(|result|match result {
            BrokerToHost::OriginalQueryResult{reply}=>reply.request_id==request_id,
            BrokerToHost::OriginalRequestFailed{request_id:id,..}=>id==request_id,
            _=>false,
        })?;
        self.query_results.remove(index)
    }
    pub(crate) fn observation(&self)->serde_json::Value {
        let state=match self.state {StartupState::Starting=>"starting",StartupState::LifecycleReady=>"lifecycle_ready",
            StartupState::Registered=>"registered",StartupState::Held=>"held",StartupState::Closed=>"closed"};
        let registration=self.pair_registration().map(|(binding,key_digest,rotation_id)|
            serde_json::json!({"binding":binding,"key_digest":key_digest,"rotation_id":rotation_id}));
        let channel=self.permit.as_ref().filter(|permit|permit.validate_after_lock().is_ok()).map(|permit|permit.ready());
        serde_json::json!({"schema":"ox.remote.transport-state.v1","configured":true,"state":state,
            "registration":registration,"channel":channel,"channel_admitted":channel.is_some(),
            "renewal_pending":self.replacement.is_some(),
            "delivery_plan":if self.plan_refusals==0 {serde_json::json!({"state":"current"})}
                else {serde_json::json!({"state":"degraded","consecutive_refusals":self.plan_refusals,"reason":"one or more pending rows could not be planned"})},
            "generation":self.generation(),
            "query_results":self.query_results.iter().filter_map(|result|match result {
                BrokerToHost::OriginalQueryResult{reply}=>Some(serde_json::json!({"request_id":reply.request_id,"result":"answered"})),
                BrokerToHost::OriginalRequestFailed{request_id,..}=>Some(serde_json::json!({"request_id":request_id,"result":"failed"})),
                _=>None,
            }).collect::<Vec<_>>(),
            "pair_requested":self.pair.is_some(),
            "remote_child_ready":false,"child_activity":self.child_diagnostics.observation()})
    }
    pub(crate) fn poll_retained_query_result(&mut self) -> Option<super::remote_pump::MatchedResult> { self.retained_query_results.pop_front() }
    fn retain_query_result(&mut self, matched: super::remote_pump::MatchedResult) {
        let decision=|outcome:&super::remote_pump::MatchedOutcome|match outcome {
            super::remote_pump::MatchedOutcome::Query(OriginalQueryOutcome::Recorded {decision})
            | super::remote_pump::MatchedOutcome::Decision(decision)=>Some(decision.clone()),
            _=>None,
        };
        if let Some(prior)=self.retained_query_results.iter().find(|prior|prior.attempt().original()==matched.attempt().original()) {
            if decision(prior.outcome()).is_none() || decision(prior.outcome())!=decision(matched.outcome()) {
                self.state=StartupState::Held;
            }
            return;
        }
        self.retained_query_results.push_back(matched);
    }
    fn observe_original(&mut self, message: BrokerToHost) -> Result<(), Error> {
        let permit=self.permit.as_ref().ok_or_else(||Error::Custody("original response without channel".into()))?;
        permit.validate_after_lock()?;
        message.validate_for_channel(permit.ready()).map_err(|_|Error::Custody("original response differs from pair".into()))?;
        let (request_id,original,query)=match &message {
            BrokerToHost::OriginalQueryResult {reply}=>(&reply.request_id,&reply.original,true),
            BrokerToHost::OriginalRequestFailed {request_id,original,request_kind,..}=>(request_id,original,*request_kind==OriginalRequestKind::Query),
            BrokerToHost::RemoteDecision {request_id,original,..}=>(request_id,original,false),
            _=>return Err(Error::Custody("unexpected original response kind".into())),
        };
        if query {
            if let Some(expected)=self.outgoing_queries.get(request_id) {
                if expected!=original {return Err(Error::Custody("original response correlation/capacity".into()));}
                self.outgoing_queries.remove(request_id);
                self.query_results.push_back(message);return Ok(());
            }
        }
        let origin=super::remote_pump::BrokerOrigin::from_bootstrap(permit.bootstrap());
        let matched=self.pump.as_mut().ok_or_else(||Error::Custody("source pump absent".into()))?.observe_broker(&origin,&message)?;
        if matches!(matched.outcome(),super::remote_pump::MatchedOutcome::Query(OriginalQueryOutcome::Recorded {..})
            | super::remote_pump::MatchedOutcome::Decision(_)) {
            self.reconciliations.push_back(matched);
        }
        Ok(())
    }
    fn matches_actor(&self, actor: &Actor) -> bool {
        self.host_boot == actor.control.boot()
            && self.actor_id.as_ref() == Some(actor.initial_remote_id())
            && self
                .seed
                .as_ref()
                .is_none_or(|seed| seed.desired_binding().host_boot == self.host_boot)
            && self
                .broker
                .as_ref()
                .is_none_or(|broker| broker.bootstrap().host.host_boot == self.host_boot)
    }
    fn bind_actor(&mut self, actor: &Actor) -> bool {
        if self.host_boot != actor.control.boot() {
            return false;
        }
        if self.actor_id.is_none() {
            self.actor_id = Some(actor.initial_remote_id().clone());
        }
        self.matches_actor(actor)
    }
    fn close_lane(&self, actor: &Actor) {
        if !self.matches_actor(actor) {
            return;
        }
        match &self.lane {
            LanePort::Absent => {}
            LanePort::Initial => actor.close_remote(),
            LanePort::Scoped(lane) => lane.close(),
        }
    }
    fn poll_lane(&self, actor: &Actor) -> Option<remote_ingress::Reply> {
        if !self.matches_actor(actor) {
            return None;
        }
        match &self.lane {
            LanePort::Absent => None,
            LanePort::Initial => actor.poll_remote(),
            LanePort::Scoped(lane) => lane.poll(),
        }
    }
    fn send_lane(&self, actor: &Actor, request: Request) -> Result<(), Request> {
        if !self.matches_actor(actor) || actor.control.stopping() || actor.control.quiescing() {
            return Err(request);
        }
        match &self.lane {
            LanePort::Absent => Err(request),
            LanePort::Initial => actor.send_remote(request),
            LanePort::Scoped(lane) => lane.send(request),
        }
    }
    fn close_generation(&mut self, actor: &Actor) {
        if !self.bind_actor(actor) {
            return;
        }
        if let Some(authority) = &self.authority {
            authority.close();
        }
        self.close_lane(actor);
        if let Some(broker) = self.broker.as_mut() {
            broker.cancel(CloseReason::LocalShutdown);
        }
        for (_,pending) in std::mem::take(&mut self.pending) {
            if let Pending::Reconcile(matched)=pending {self.retain_query_result(matched);}
        }
        let outstanding=std::mem::take(&mut self.reconciliations);
        for matched in outstanding {self.retain_query_result(matched);}
        for message in self.outgoing.drain(..) {
            if let HostToBroker::DispatchChild {request_id,request:ox_host_wire::remote_child_channel::ChildRequest::Submit {submit,..},..}=message {
                self.unsent_children.insert(request_id,submit);
            }
        }
        self.current = None;
        self.permit = None;
        self.outgoing_queries.clear();
        self.dispatches.clear();
        for (_,pending) in std::mem::take(&mut self.incoming_backlog) {
            if let Pending::Reconcile(matched)=pending {self.retain_query_result(matched);}
        }
        self.child_pump=None;self.child_prepares.clear();self.child_records.clear();
        self.snapshot_ready = false;
        if self.state != StartupState::Held {
            self.state = StartupState::Closed;
        }
    }
    pub(crate) fn close(&mut self, actor: &Actor) {
        if !self.bind_actor(actor) {
            return;
        }
        self.close_generation(actor);
        if let Some(replacement) = self.replacement.as_mut() {
            replacement.canceled = true;
            if let Some(pending) = replacement.pending.as_mut() {
                pending.cancel();
            }
        }
    }
    pub(crate) fn request_replacement(
        &mut self,
        actor: &Actor,
        options: RemoteStartupOptions,
    ) -> Result<(), RemoteStartupOptions> {
        if !self.bind_actor(actor)
            || self.replacement.is_some()
            || actor.control.stopping()
            || actor.control.quiescing()
            || matches!(
                self.process,
                ProcessDisposition::CustodyLost | ProcessDisposition::CleanupUnknown
            )
            || self
                .seed
                .as_ref()
                .is_some_and(|seed| seed.startup_intent_id() == options.intent.startup_intent_id)
        {
            return Err(options);
        }
        self.close_generation(actor);
        self.replacement = Some(Replacement {
            options: Some(options),
            request: None,
            pending: None,
            canceled: false,
            renewed_from: None, renewal_request: None,
        });
        Ok(())
    }
    pub(crate) fn renew(&mut self, actor:&Actor, request_id:&str)->Result<(),Error> {
        if !ox_host_wire::remote::canonical_uuid(request_id) {
            return Err(Error::Usage("invalid remote renewal identity".into()));
        }
        if self.generation()==Some(request_id)
            || self.replacement.as_ref().and_then(|r|r.options.as_ref())
                .is_some_and(|options|options.intent.startup_intent_id==request_id)
            || self.replacement.as_ref().is_some_and(|r|r.renewal_request.as_deref()==Some(request_id)) {
            return Ok(());
        }
        let unpaired=self.state==StartupState::Registered && self.pair.is_none() && self.permit.is_none();
        if (!matches!(self.state,StartupState::Closed|StartupState::Held) && !unpaired) || self.replacement.is_some() {
            return Err(Error::Budget("remote generation is live or renewal is pending".into()));
        }
        let mut options=self.renewal.take().ok_or_else(||Error::Deny("launcher renewal custody absent".into()))?;
        let renewed_from=std::mem::replace(&mut options.intent.startup_intent_id,request_id.into());
        if let Err(mut options)=self.request_replacement(actor,options) {
            options.intent.startup_intent_id=renewed_from;
            self.renewal=Some(options);
            return Err(Error::Deny("native retirement cannot authorize renewal".into()));
        }
        if let Some(replacement)=self.replacement.as_mut() {
            replacement.renewed_from=Some(renewed_from);
            replacement.renewal_request=Some(request_id.to_owned());
        }
        Ok(())
    }
    pub(super) fn retired(&self) -> bool {
        matches!(self.state, StartupState::Closed | StartupState::Held)
            && matches!(
                self.process,
                ProcessDisposition::Reaped | ProcessDisposition::NeverSpawned
            )
            && (!self.authority_created || self.gate_revoked)
    }
    fn advance_replacement(&mut self, actor: &Actor) {
        if !self.matches_actor(actor) {
            return;
        }
        let Some(mut replacement) = self.replacement.take() else {
            return;
        };
        if actor.control.stopping() || actor.control.quiescing() {
            replacement.canceled = true;
        }
        if replacement.canceled {
            if let Some(pending) = replacement.pending.as_mut() {
                pending.cancel();
                if !pending.detached() {
                    self.replacement = Some(replacement);
                    return;
                }
            }
            if !actor.control.stopping() && !actor.control.quiescing() && self.renewal.is_none() {
                let mut options = replacement.options.take();
                if let (Some(options), Some(original)) = (options.as_mut(), replacement.renewed_from.take()) {
                    options.intent.startup_intent_id = original;
                }
                self.renewal = options;
            }
            return;
        }
        if let Some(pending) = replacement.pending.as_mut() {
            match pending.try_complete() {
                Ok(Some(prepared)) => {
                    if actor.control.stopping() || actor.control.quiescing() {
                        drop(prepared);
                        replacement.canceled = true;
                        self.replacement = Some(replacement);
                        return;
                    }
                    let options = replacement
                        .options
                        .take()
                        .expect("replacement options retained");
                    let pump = self.pump.take();
                    for matched in std::mem::take(&mut self.reconciliations) {self.retain_query_result(matched);}
                    let query_results=std::mem::take(&mut self.query_results);
                    let retained_query_results=std::mem::take(&mut self.retained_query_results);
                    let diagnostics=std::mem::take(&mut self.child_diagnostics);
                    let unsent_children=std::mem::take(&mut self.unsent_children);
                    *self = Self::launch_prepared(options, prepared, pump);
                    self.unsent_children=unsent_children;
                    self.query_results=query_results;
                    self.retained_query_results=retained_query_results;
                    self.child_diagnostics=diagnostics;
                    return;
                }
                Ok(None) => {}
                Err(_) => {
                    pending.cancel();
                    replacement.canceled = true;
                    self.state = StartupState::Held;
                }
            }
        } else {
            if replacement.request.is_none() {
                if self.retired() {
                    let options = replacement
                        .options
                        .as_ref()
                        .expect("replacement options retained");
                    replacement.request = Some(NativeGenerationRequest::new(
                        &self.host_boot,
                        options.intent.expected_stable_identity.clone(),
                        options.intent.startup_intent_id.clone(),
                    ));
                }
            }
            if let Some(request) = replacement.request.take() {
                match actor.try_prepare_remote_generation(request) {
                    Ok(pending) => replacement.pending = Some(pending),
                    Err(request) => replacement.request = Some(request),
                }
            }
        }
        self.replacement = Some(replacement);
    }
    fn queue(&mut self, message: HostToBroker) -> Result<(), Error> {
        message
            .validate()
            .map_err(|_| Error::Custody("invalid private startup reply".into()))?;
        self.outgoing.push_back(message);
        Ok(())
    }
    fn issue(
        &mut self,
        actor: &Actor,
        id: String,
        command: Command,
        pending: Pending,
    ) -> Result<(), Error> {
        let external = pending.replay_keyed();
        if external && self.seen.contains(&id) {
            return Err(Error::Budget(
                "private helper request capacity or identity conflict".into(),
            ));
        }
        if external {
            self.seen.insert(id.clone());
        }
        let request = Request {
            id: id.clone(),
            command,
        };
        if !self.incoming_backlog.is_empty() {
            self.incoming_backlog.push_back((request, pending));
            return Ok(());
        }
        match self.send_lane(actor, request) {
            Ok(()) => {
                self.pending.insert(id, pending);
            }
            Err(request) => self.incoming_backlog.push_back((request, pending)),
        }
        Ok(())
    }
    fn incoming(&mut self, actor: &Actor, command: Command, pending: Pending) -> Result<(), Error> {
        let helper_id=match &pending {
            Pending::IncomingQuery {request_id,..} | Pending::IncomingDelivery {request_id,..} | Pending::ChildIncoming {request_id,..} => request_id.clone(),
            _ => return Err(Error::Custody("not an incoming peer request".into())),
        };
        for prior in self.pending.values().chain(self.incoming_backlog.iter().map(|(_,pending)|pending)) {
            if let Pending::IncomingQuery {request_id,..} | Pending::IncomingDelivery {request_id,..} | Pending::ChildIncoming {request_id,..} = prior {
                if *request_id==helper_id {return Err(Error::Custody("helper reused an in-flight request".into()));}
            }
        }
        let id=uuid::Uuid::new_v4().to_string();
        let request=Request {id:id.clone(),command};
        if !self.incoming_backlog.is_empty() {self.incoming_backlog.push_back((request,pending));return Ok(());}
        match self.send_lane(actor,request) {
            Ok(())=>{self.pending.insert(id,pending);},
            Err(request)=>self.incoming_backlog.push_back((request,pending)),
        }
        Ok(())
    }
    fn initialize(&mut self) -> Result<(), Error> {
        let seed = self
            .seed
            .as_ref()
            .ok_or_else(|| Error::Custody("native startup seed absent".into()))?;
        let broker = self
            .broker
            .as_ref()
            .ok_or_else(|| Error::Custody("native helper absent".into()))?;
        let authority = StartupAuthority::from_ready(broker, seed.clone())?;
        self.authority_created = true;
        self.authority = Some(authority);
        let init = HostToBroker::InitializeRegistration {
            startup_intent_id: seed.startup_intent_id().into(),
            original_endpoint: seed.previous_binding().endpoint.clone(),
            desired_host_boot: seed.desired_binding().host_boot.clone(),
            store_incarnation: seed.store_incarnation().into(),
            resident_revision: seed.resident_revision().into(),
            coverage: seed.coverage().clone(),
        };
        self.pump = Some(match self.pump.take() {
            Some(pump) => pump.rebind_after_retirement(broker.bootstrap()),
            None => Pump::new(broker.bootstrap()),
        });
        self.queue(init)?;
        self.state = StartupState::LifecycleReady;
        Ok(())
    }
    fn accept_current(
        &mut self,
        rotation: &RegistrationRotationRequest,
        current: Option<&RegistrationCurrentAdmission>,
    ) -> Result<(), Error> {
        self.current = None;
        self.state = StartupState::LifecycleReady;
        let Some(current) = current else {
            return Ok(());
        };
        let seed = self
            .seed
            .as_ref()
            .ok_or_else(|| Error::Custody("native startup seed absent".into()))?;
        let broker = self
            .broker
            .as_ref()
            .ok_or_else(|| Error::Custody("native helper absent".into()))?;
        if &current.binding != seed.desired_binding()
            || rotation.startup_intent_id != seed.startup_intent_id()
            || rotation.original_endpoint != seed.previous_binding().endpoint
        {
            return Err(Error::Custody(
                "current registration evidence differs from complete startup seed".into(),
            ));
        }
        broker.ready_custody()?.validate()?;
        self.current = Some(current.binding.clone());
        self.state = StartupState::Registered;
        Ok(())
    }
    fn reply(&mut self, reply: remote_ingress::Reply) -> Result<(), Error> {
        let pending = self
            .pending
            .remove(&reply.id)
            .ok_or_else(|| Error::Custody("uncorrelated private Actor reply".into()))?;
        match (pending,reply.result) {
            (Pending::Children,Ok(Response::Children(actions,after)))=>{
                if !actions.is_empty(){self.child_diagnostics.saw("snapshot_actions");}
                self.after_action=after;
                let available=MAX_PENDING.saturating_sub(self.requests_in_flight());
                if self.child_pump.is_none(){let permit=self.permit.as_ref().ok_or_else(||Error::Custody("child snapshot lost channel".into()))?;
                    self.child_pump=Some(super::remote_pump::ChildPump::new(permit.bootstrap()));}
                let pump=self.child_pump.as_mut().unwrap();
                let mut reserved = 0;
                for action in actions {
                    if reserved == available { break; }
                    if pump.reserve(&action.child_id) {
                        reserved += 1;
                        if matches!(action.kind,crate::journal::remote_children::ActionKind::DeliverResult) {
                            self.after_result.clone_from(&action.child_id);
                            self.child_diagnostics.saw("result_delivery_prepared");
                        }
                        self.child_prepares.push_back(action);
                    }
                }
                Ok(())
            },
            (Pending::Children,Err(error))=>{self.child_diagnostics.failed("snapshot_failed",&error);Ok(())},
            (Pending::ChildPrepare{child_id},Ok(Response::ChildPrepared(request)))=>{
                self.child_diagnostics.saw("prepared");
                if matches!(&request,ox_host_wire::remote_child_channel::ChildRequest::Query { .. }) {
                    self.child_diagnostics.saw("child_query_prepared");
                }
                let submit=match &request {
                    ox_host_wire::remote_child_channel::ChildRequest::Submit {submit,..}=>Some(submit.clone()),
                    _=>None,
                };
                let queued=(|| {
                    let permit=self.permit.as_ref().ok_or_else(||Error::Custody("child prepared without channel".into()))?.clone();
                    let pump=self.child_pump.as_mut().ok_or_else(||Error::Custody("child prepared without pump".into()))?;
                    let message=pump.prepared(&child_id,request,permit)?;
                    self.queue(message)
                })();
                if queued.is_err() {
                    if let Some(submit)=submit {self.unsent_children.insert(reply.id,submit);}
                }
                queued
            },
            (Pending::ChildPrepare{child_id},Ok(Response::ChildPredispatchRefused))=>{
                self.child_diagnostics.saw("predispatch_refused");
                if let Some(pump)=self.child_pump.as_mut(){pump.release_prepare(&child_id);}Ok(())
            },
            (Pending::ChildPrepare{child_id},Err(error))=>{self.child_diagnostics.failed("prepare_failed",&error);if let Some(pump)=self.child_pump.as_mut(){pump.release_prepare(&child_id);}Ok(())},
            (Pending::RecoverUnsent{request_id},Ok(Response::ChildRecorded))=>{
                self.unsent_children.remove(&request_id);
                self.child_diagnostics.saw("undispatched_submit_reconciled"); Ok(())
            },
            (Pending::RecoverUnsent{..},Err(error))=>{
                self.child_diagnostics.failed("undispatched_submit_reconcile_failed",&error);
                self.next_child_record=Instant::now()+Duration::from_millis(250); Ok(())
            },
            (Pending::ChildRecord{request_id},Ok(Response::ChildRecorded))=>{
                self.child_record_backoff=0;
                self.child_pump.as_mut().ok_or_else(||Error::Custody("child record lost pump".into()))?.recorded(&request_id)
            },
            (Pending::ChildRecord{request_id},Err(Error::Sqlite(_)|Error::Io(_)|Error::Transaction(_)))=>{
                if let Some(response)=self.child_pump.as_ref().and_then(|pump|pump.retry_record(&request_id)){
                    self.child_records.push_back(response);
                    self.child_record_backoff=self.child_record_backoff.saturating_add(1).min(5);
                    self.next_child_record=Instant::now()+Duration::from_millis(100u64<<self.child_record_backoff);
                }Ok(())
            },
            (Pending::ChildRecord{request_id},Err(error))=>{
                self.child_diagnostics.failed("child_record_failed",&error);
                if let Some(pump)=self.child_pump.as_mut(){pump.release_record(&request_id);}
                Ok(())
            },
            (Pending::ChildIncoming{request_id,request},result)=>{
                self.child_diagnostics.saw("incoming_replied");
                use ox_host_wire::remote_child_channel::{ChildReply,ChildResponse};
                let outcome=match result {Ok(Response::ChildReceived(outcome))=>outcome,Ok(_)=>return Err(Error::Custody("child receiver reply kind mismatch".into())),
                    Err(error)=>{self.child_diagnostics.failed("receiver_failed",&error);ChildReply::Failure{code:BrokerErrorCode::Unavailable,knowledge:Knowledge::DispatchedUnknown,
                        reason:request.contract().schema.account().map(|_|error.to_string())}}};
                let response=ChildResponse{request_id,channel:self.permit.as_ref().ok_or_else(||Error::Custody("child receiver lost channel".into()))?.ready().channel.clone(),
                    original:request.original().map_err(|_|Error::Custody("incoming child original invalid".into()))?,request_kind:request.request_kind(),outcome};
                self.queue(HostToBroker::ReturnChild{response})
            },
            (Pending::Rotate(rotation),Ok(Response::Rotation {receipt,current}))=>{
                receipt.validate_for(&rotation).map_err(|_| Error::Custody("rotation receipt differs from original request".into()))?;
                self.accept_current(&rotation,current.as_ref())?;
                self.registration=Some((rotation,receipt.clone()));
                self.queue(HostToBroker::RegistrationRotated {request_id:reply.id,receipt,current})
            },
            (Pending::RotationQuery(rotation),Ok(Response::RotationQuery {outcome,current}))=>{
                outcome.validate_for(&rotation).map_err(|_|Error::Custody("rotation query differs from pending native request".into()))?;
                if let RotationQueryOutcome::Recorded {receipt}=&outcome {self.accept_current(&rotation,current.as_ref())?;self.registration=Some((rotation.clone(),receipt.clone()));}
                else {
                    self.current=None;self.state=StartupState::LifecycleReady;
                }
                self.queue(HostToBroker::RegistrationRotationResult {request_id:reply.id,rotation,outcome,current})
            },
            (Pending::Rotate(rotation)|Pending::RotationQuery(rotation),Err(error))=>self.queue(HostToBroker::RegistrationRefused {
                request_id:reply.id,rotation_id:rotation.rotation_id.clone(),request_digest:rotation.digest().map_err(|_| Error::Custody("invalid original rotation digest".into()))?,code:BrokerErrorCode::Unavailable,
                knowledge:if matches!(&error,Error::Transaction(failure) if !failure.definite()) {Knowledge::DispatchedUnknown} else {Knowledge::NotDispatchedThisAttempt},
            }),
            (Pending::Snapshot,Ok(Response::Pending(snapshot)))=>{
                self.snapshot_ready=true;
                self.outbox_after=snapshot.next;
                self.last_pending_count=snapshot.len();
                let available=(MAX_PENDING-self.requests_in_flight().min(MAX_PENDING)).min((MAX_PENDING-2).saturating_sub(self.outgoing.len()));
                let mut planned=Vec::new();
                if let Some(pump)=self.pump.as_mut() {
                    let channels=self.permit.as_ref().filter(|permit|permit.bootstrap().host==permit.ready().source).map(std::slice::from_ref).unwrap_or(&[]);
                    let mut invalid = snapshot.skipped;
                    for action in pump.plan_available(&snapshot, channels, &snapshot.delivery_custody(), available) {
                        match action {
                            PumpAction::InvalidRow | PumpAction::Held { reason: super::remote_pump::HeldReason::InvalidCustody, .. } => invalid = true,
                            PumpAction::Held { .. } => {},
                            PumpAction::Query { message, .. } => planned.push(message),
                            PumpAction::MarkDispatch { attempt } => self.dispatches.push_back(attempt),
                        }
                    }
                    pump.settle_absent(&snapshot,self.snapshot_requested);
                    self.retained_query_results.retain(|matched|pump.knows(matched.attempt().original()));
                    self.plan_refusals=if invalid {self.plan_refusals.saturating_add(1)}else{0};
                }
                for message in planned {self.queue(message)?;}
                Ok(())
            },
            (Pending::PairRecord(attempt), Ok(Response::PairAttempt(receipt))) => {
                self.pair.as_mut().ok_or_else(||Error::Custody("pending pair absent".into()))?.recorded(&attempt,&receipt)?;
                self.queue(HostToBroker::PairAttemptRecorded { request_id: reply.id, attempt, receipt })
            },
            (Pending::PairQuery(attempt), Ok(Response::PairAttemptQuery(outcome))) => {
                if let PairAttemptQueryOutcome::Recorded {receipt,..}=&outcome {
                    self.pair.as_mut().ok_or_else(||Error::Custody("pending pair absent".into()))?.recorded(&attempt,receipt)?;
                }
                self.queue(HostToBroker::PairAttemptResult {request_id:reply.id,attempt,outcome})
            },
            (Pending::PairStage(observation),Ok(Response::PairStage(receipt))) => self.queue(HostToBroker::PairStageRecorded {request_id:reply.id,observation,receipt}),
            (Pending::PairCurrent {purpose,attempt,receipt},Ok(Response::PairCurrent(current))) => self.queue(HostToBroker::PairCurrentResult {request_id:reply.id,purpose,attempt,receipt,current}),
            (Pending::PairAdmission {..},Ok(Response::PairAdmission {opened,current})) => {
                let wire=opened.opened();
                let admission=PairAdmitted {request_id:wire.request_id.clone(),open_id:wire.open_id.clone(),plan_digest:wire.plan_digest.clone(),
                    attempt_receipt_digest:wire.attempt_receipt.receipt_digest.clone(),channel:wire.channel.channel.clone()};
                let permit=self.authority.as_ref().ok_or_else(||Error::Custody("startup absent".into()))?.admit_pair(opened,current)?;
                self.permit=Some(permit);
                self.queue(HostToBroker::PairAdmitted {admission})
            },
            (Pending::IncomingQuery {request_id,original},Ok(Response::Query(outcome))) => {
                let permit=self.permit.as_ref().ok_or_else(||Error::Custody("query channel closed".into()))?;
                permit.validate_after_lock()?;
                let reply=OriginalQueryReply {request_id,channel:permit.ready().channel.clone(),original,outcome};
                reply.validate_for_channel(permit.ready()).map_err(|_|Error::Custody("native query outcome differs from pair".into()))?;
                self.queue(HostToBroker::ReturnOriginalQuery {reply})
            },
            (Pending::IncomingQuery {request_id,original},Err(_)) => {
                let channel=self.permit.as_ref().ok_or_else(||Error::Custody("query channel closed".into()))?.ready().channel.clone();
                self.queue(HostToBroker::RequestFailed {request_id,channel,original,request_kind:OriginalRequestKind::Query,
                    code:BrokerErrorCode::HistoryUnavailable,knowledge:Knowledge::HistoryUnavailable})
            },
            (Pending::IncomingDelivery {request_id,original},Ok(Response::Decided(decision))) => {
                let permit=self.permit.as_ref().ok_or_else(||Error::Custody("delivery channel closed".into()))?;
                permit.validate_after_lock()?;
                let message=HostToBroker::ReturnDecision {request_id,channel:permit.ready().channel.clone(),original,decision};
                message.validate_for_channel(permit.ready()).map_err(|_|Error::Custody("native decision differs from pair".into()))?;
                self.queue(message)
            },
            (Pending::IncomingDelivery {request_id,original},Err(error)) => {
                let channel=self.permit.as_ref().ok_or_else(||Error::Custody("delivery channel closed".into()))?.ready().channel.clone();
                let (code,knowledge)=match &error {
                    Error::Transaction(failure) if !failure.definite()=>(BrokerErrorCode::Unavailable,Knowledge::DispatchedUnknown),
                    Error::Conflict(_)=>(BrokerErrorCode::IntentConflict,Knowledge::NotDispatchedThisAttempt),
                    Error::Budget(_)=>(BrokerErrorCode::Capacity,Knowledge::NotDispatchedThisAttempt),
                    _=>(BrokerErrorCode::Unavailable,Knowledge::NotDispatchedThisAttempt),
                };
                self.queue(HostToBroker::RequestFailed {request_id,channel,original,request_kind:OriginalRequestKind::Delivery,code,knowledge})
            },
            (Pending::Dispatch {origin,request_id},result) => {
                let committed=match result {
                    Ok(Response::Dispatch(entry))=>Ok(entry),
                    Ok(_)=>return Err(Error::Custody("private Actor reply kind mismatch".into())),
                    Err(error)=>Err(error),
                };
                let pump=self.pump.as_mut().ok_or_else(||Error::Custody("source pump absent".into()))?;
                match pump.dispatch_committed(&origin,&request_id,committed)? {
                    super::remote_pump::DispatchCompletion::Ready {message}=>{
                        if self.queue(message).is_err() {
                            self.pump.as_mut().ok_or_else(||Error::Custody("source pump absent".into()))?.send_failed(&origin,&request_id)?;
                        }
                        Ok(())
                    },
                    super::remote_pump::DispatchCompletion::Held {..}=>Ok(()),
                }
            },
            (Pending::Reconcile(matched),result) => {
                match result {
                    Ok(Response::Reconciled(decision)) => {
                        let result=self.pump.as_mut().ok_or_else(||Error::Custody("pump absent".into()))?.decision_reconciled(&matched,Ok(decision));
                        if result.is_err() {self.retain_query_result(matched);}
                        result
                    },
                    Ok(_)=>{self.retain_query_result(matched);Err(Error::Custody("private Actor reply kind mismatch".into()))},
                    Err(Error::Transaction(_)|Error::Budget(_))=>{
                        self.next_reconcile=Instant::now()+Duration::from_secs(1);self.reconciliations.push_back(matched);Ok(())
                    },
                    Err(_)=>{self.retain_query_result(matched);Ok(())},
                }
            },
            (pending @ (Pending::PairRecord(_) | Pending::PairQuery(_) | Pending::PairStage(_)
                | Pending::PairCurrent {..} | Pending::PairAdmission {..}), Err(error)) => {
                let (open_id,request_kind,request_digest)=match pending {
                    Pending::PairRecord(attempt)=>(attempt.open.plan.open_id.clone(),PairRequestKind::RecordAttempt,attempt.digest()),
                    Pending::PairQuery(attempt)=>(attempt.open.plan.open_id.clone(),PairRequestKind::QueryAttempt,attempt.digest()),
                    Pending::PairStage(stage)=>(stage.open_id.clone(),PairRequestKind::AppendStage,stage.digest()),
                    Pending::PairCurrent {attempt,..}=>(attempt.open.plan.open_id.clone(),PairRequestKind::Current,attempt.digest()),
                    Pending::PairAdmission {open_id,plan_digest}=>(open_id,PairRequestKind::Admit,Ok(plan_digest)),
                    _=>unreachable!(),
                };
                self.queue(HostToBroker::PairRequestFailed {failure:PairRequestFailure {request_id:reply.id,open_id,request_kind,
                    request_digest:request_digest.map_err(|_|Error::Custody("invalid pair failure digest".into()))?,code:BrokerErrorCode::Unavailable,
                    knowledge:if matches!(&error,Error::Transaction(failure) if !failure.definite()) {Knowledge::DispatchedUnknown} else {Knowledge::NotDispatchedThisAttempt}}})
            },
            (Pending::Snapshot,Err(_))=>Ok(()),
            _=>Err(Error::Custody("private Actor reply kind mismatch".into())),
        }
    }
    fn message(&mut self, actor: &Actor, message: BrokerToHost) -> Result<(), Error> {
        let authority = self
            .authority
            .as_ref()
            .ok_or_else(|| Error::Custody("helper message before native Ready".into()))?
            .clone();
        if !self.initialized {
            return Err(Error::Custody(
                "rotation arrived before native initializer".into(),
            ));
        }
        let pair_query=matches!(&message,BrokerToHost::QueryPairAttempt {..});
        match message {
            BrokerToHost::ChildTraffic {channel,sending,request_kind,bytes}=>{
                if self.permit.as_ref().is_some_and(|p|p.ready().channel==channel) {
                    self.child_diagnostics.traffic(sending,request_kind,bytes.0);
                }
                Ok(())
            },
            BrokerToHost::IncomingChild{request_id,channel,request,grant_proof_hash}=>{
                self.child_diagnostics.saw("incoming");
                if matches!(&request,ox_host_wire::remote_child_channel::ChildRequest::DeliverResult { .. }) {
                    self.child_diagnostics.saw("incoming_result_delivery");
                }
                let permit=self.permit.as_ref().ok_or_else(||Error::Deny("child without admitted channel".into()))?.clone();
                request.validate_for_channel(permit.ready(),&channel).map_err(|_|Error::Deny("incoming child channel changed".into()))?;
                permit.validate_after_lock()?;
                if request.requires_grant()!=grant_proof_hash.is_some(){return Err(Error::Deny("incoming child proof phase changed".into()));}
                self.incoming(actor,Command::ReceiveChild{permit,request:request.clone(),grant_proof_hash},
                    Pending::ChildIncoming{request_id,request})
            },
            BrokerToHost::ChildResponse{response}=>{
                self.child_diagnostics.peer_failure(&response);
                if matches!(&response.outcome,ox_host_wire::remote_child_channel::ChildReply::ResultRecorded { .. }) {
                    self.child_diagnostics.saw("result_recorded_reply");
                }
                if let Some(submit)=self.child_pump.as_ref().and_then(|pump|pump.unsent_submit(&response)) {
                    self.unsent_children.insert(response.request_id.clone(),submit);
                }
                let permit=self.permit.as_ref().ok_or_else(||Error::Deny("child response without admitted channel".into()))?;
                response.validate_for_channel(permit.ready()).map_err(|_|Error::Custody("child response differs from channel".into()))?;
                if let Some(matched)=self.child_pump.as_mut().ok_or_else(||Error::Custody("child response without native request".into()))?.observe(response)?{
                    self.child_records.push_back(matched);
                }Ok(())
            },
            BrokerToHost::RecordPairAttempt {request_id,attempt} | BrokerToHost::QueryPairAttempt {request_id,attempt} => {
                let query=pair_query;
                let pair=self.pair.as_mut().ok_or_else(||Error::Deny("no native operator pair".into()))?;
                let broker=self.broker.as_ref().ok_or_else(||Error::Custody("helper absent".into()))?;
                let handle=if query {pair.query_handle(broker,&attempt)?} else {pair.handle(broker,&attempt)?};
                let command=if query {Command::QueryPairAttempt {startup:authority,handle}} else {Command::RecordPairAttempt {startup:authority,handle}};
                let pending=if query {Pending::PairQuery(attempt)} else {Pending::PairRecord(attempt)};
                self.issue(actor,request_id,command,pending)
            },
            BrokerToHost::AppendPairStage {request_id,attempt_receipt,observation} => {
                let handle=self.pair.as_mut().ok_or_else(||Error::Deny("no native operator pair".into()))?
                    .retained_handle(self.broker.as_ref().ok_or_else(||Error::Custody("helper absent".into()))?,&attempt_receipt)?;
                observation.validate_for(&attempt_receipt).map_err(|_|Error::Custody("pair stage mismatch".into()))?;
                self.issue(actor,request_id,Command::AppendPairStage {startup:authority,handle,receipt:attempt_receipt,observation:observation.clone()},Pending::PairStage(observation))
            },
            BrokerToHost::ReobservePairCurrent {request_id,purpose,attempt,receipt} => {
                let pair=self.pair.as_mut().ok_or_else(||Error::Deny("no native operator pair".into()))?;
                let broker=self.broker.as_ref().ok_or_else(||Error::Custody("helper absent".into()))?;
                let handle=pair.retained_handle(broker,&receipt)?;
                if handle.attempt()!=&attempt {return Err(Error::Custody("pair current attempt changed".into()));}
                self.issue(actor,request_id,Command::ReobservePairCurrent {startup:authority,handle,receipt:receipt.clone(),purpose},
                    Pending::PairCurrent {purpose,attempt,receipt})
            },
            BrokerToHost::PairOpened {opened} => {
                let pending=Pending::PairAdmission {open_id:opened.open_id.clone(),plan_digest:opened.plan_digest.clone()};
                let request_id=opened.request_id.clone();
                let opened=self.pair.as_mut().ok_or_else(||Error::Deny("no native operator pair".into()))?
                    .opened(self.broker.as_ref().ok_or_else(||Error::Custody("helper absent".into()))?,opened)?;
                self.issue(actor,request_id,Command::AdmitEndpointPair {startup:authority,opened},pending)
            },
            BrokerToHost::PairRequestFailed {failure} => {
                let open=self.pair.as_ref().ok_or_else(||Error::Deny("no native operator pair".into()))?.open();
                if failure.request_id!=open.request_id || failure.open_id!=open.plan.open_id
                    || failure.request_kind!=PairRequestKind::Open {
                    return Err(Error::Custody("pair failure is uncorrelated".into()));
                }
                self.child_diagnostics.pair_failed(&failure.code,&failure.knowledge);
                self.close_generation(actor);Ok(())
            },
            BrokerToHost::RotateRegistration {
                request_id,
                rotation,
            } => self.issue(
                actor,
                request_id,
                Command::RotateRegistration {
                    startup: authority,
                    rotation: rotation.clone(),
                },
                Pending::Rotate(rotation),
            ),
            BrokerToHost::QueryRegistrationRotation {
                request_id,
                rotation,
            } => self.issue(
                actor,
                request_id,
                Command::QueryRotation {
                    startup: authority,
                    rotation: rotation.clone(),
                },
                Pending::RotationQuery(rotation),
            ),
            BrokerToHost::IncomingQuery {
                request_id,
                channel,
                original,
            } => {
                let permit=self.permit.as_ref().ok_or_else(||Error::Deny("query without admitted pair".into()))?.clone();
                BrokerToHost::IncomingQuery {request_id:request_id.clone(),channel,original:original.clone()}
                    .validate_for_channel(permit.ready()).map_err(|_|Error::Deny("incoming original differs from pair".into()))?;
                permit.validate_after_lock()?;
                let peer=VerifiedEndpointPeer::from_channel(&permit)?;
                self.incoming(actor,Command::QueryOriginal {permit,peer,original:original.clone()},
                    Pending::IncomingQuery {request_id,original})
            },
            message @ (BrokerToHost::OriginalQueryResult {..} | BrokerToHost::OriginalRequestFailed {..}
                | BrokerToHost::RemoteDecision {..}) => {
                self.observe_original(message)
            },
            BrokerToHost::ChannelClosed {channel,reason} => {
                if self.permit.as_ref().is_none_or(|permit|permit.ready().channel!=channel) {return Err(Error::Custody("foreign channel close".into()));}
                self.child_diagnostics.channel_closed(&reason);
                self.close_generation(actor);Ok(())
            },
            BrokerToHost::IncomingMessage {
                request_id,
                channel,
                intent,
                continuation,
                grant_proof_hash,
            } => {
                let permit=self.permit.as_ref().ok_or_else(||Error::Deny("delivery without admitted pair".into()))?.clone();
                let original=OriginalOperationRef::from_intent(&intent)
                    .map_err(|_| Error::Custody("invalid original helper message".into()))?;
                BrokerToHost::IncomingMessage {request_id:request_id.clone(),channel,intent:intent.clone(),
                    continuation:continuation.clone(),grant_proof_hash:grant_proof_hash.clone()}
                    .validate_for_channel(permit.ready()).map_err(|_|Error::Deny("incoming delivery differs from pair".into()))?;
                permit.validate_after_lock()?;
                let peer=crate::journal::remote::VerifiedRemotePeer::from_channel(&permit,&grant_proof_hash)?;
                self.incoming(actor,Command::DecideDelivery {permit,peer,intent,continuation},
                    Pending::IncomingDelivery {request_id,original})
            },
            BrokerToHost::Failure { .. } => Ok(()),
            _ => Err(Error::Deny(
                "authenticated helper channel construction is unavailable".into(),
            )),
        }
    }
    fn child_native_pending(&self)->usize{
        self.pending.values().filter(|pending|!matches!(pending,Pending::IncomingQuery{..}|Pending::IncomingDelivery{..}|Pending::ChildIncoming{..})).count()
    }
    fn advance_children(&mut self,actor:&Actor){
        if self.state!=StartupState::Registered{return}
        let Some(permit)=self.permit.clone()else{return};
        let peer=self.peer().map(|peer|peer.endpoint_id.clone());
        if Instant::now()>=self.next_child_record {
            let recover=self.unsent_children.iter().filter(|(id,submit)|
                Some(&submit.proposal.contract.placement.target.endpoint_id)==peer.as_ref() &&
                !self.pending.values().any(|p|matches!(p,Pending::RecoverUnsent{request_id} if request_id==*id)))
                .take(MAX_PENDING.saturating_sub(self.child_native_pending()))
                .map(|(id,submit)|(id.clone(),submit.clone())).collect::<Vec<_>>();
            for (request_id,submit) in recover {
                let id=uuid::Uuid::new_v4().to_string();
                let request=Request{id:id.clone(),command:Command::RecoverUnsentChild{permit:permit.clone(),submit}};
                if self.send_lane(actor,request).is_err(){break}
                self.pending.insert(id,Pending::RecoverUnsent{request_id});
            }
            while self.child_native_pending()<MAX_PENDING {
                let Some(response)=self.child_records.pop_front()else{break};let id=uuid::Uuid::new_v4().to_string();
                let request=Request{id:id.clone(),command:Command::RecordChildResponse{permit:permit.clone(),response:response.clone()}};
                if self.send_lane(actor,request).is_err(){self.child_records.push_front(response);break}
                self.pending.insert(id,Pending::ChildRecord{request_id:response.request_id});
            }
        }
        while self.child_native_pending()<MAX_PENDING {
            let Some(action)=self.child_prepares.pop_front()else{break};let id=uuid::Uuid::new_v4().to_string();
            let child_id=action.child_id.clone();
            let request=Request{id:id.clone(),command:Command::PrepareChild{permit:permit.clone(),child_id:child_id.clone(),kind:action.kind.clone()}};
            if self.send_lane(actor,request).is_err(){self.child_prepares.push_front(action);break}
            self.pending.insert(id,Pending::ChildPrepare{child_id});
        }
        if self.children_asked.is_none_or(|at|at.elapsed()>=actor.control.pause()) && self.requests_in_flight()<MAX_PENDING
            && !self.pending.values().any(|pending|matches!(pending,Pending::Children)) {
            self.children_asked=Some(Instant::now());
            let _=self.issue(actor,uuid::Uuid::new_v4().to_string(),Command::ChildSnapshot{permit,after_action:self.after_action.clone(),after_result:self.after_result.clone()},Pending::Children);
        }
    }
    pub(crate) fn step(&mut self, actor: &Actor) {
        if !self.bind_actor(actor) {
            return;
        }
        if self.held() {
            if let Some(permit)=&self.permit {
                if let Err(error)=permit.validate_after_lock(){self.child_diagnostics.failed("channel_validation_failed",&error);}
            }
            self.close_generation(actor);
        }
        for _ in 0..MAX_PENDING {
            if self.outgoing.len()>=MAX_PENDING-2 {break;}
            let Some(reply) = self.poll_lane(actor) else {
                break;
            };
            if let Err(error)=self.reply(reply) {
                self.child_diagnostics.failed("native_reply_failed",&error);
                self.close_generation(actor);
                break;
            }
        }
        self.advance_children(actor);
        for _ in 0..MAX_PENDING {
            let event = match self.broker.as_mut().map(Broker::poll) {
                Some(Ok(Some(event))) => event,
                Some(Err(error)) => {
                    self.child_diagnostics.failed("broker_poll_failed",&error);
                    self.close_generation(actor);
                    break;
                }
                _ => break,
            };
            let result = match event {
                BrokerEvent::Ready { .. } => self.initialize(),
                BrokerEvent::Message(message) => self.message(actor, message),
                BrokerEvent::ChannelClosed { .. } => {
                    self.close_generation(actor);
                    Ok(())
                }
                BrokerEvent::ProcessCustodyLost { .. } => {
                    self.process = ProcessDisposition::CustodyLost;
                    self.state = StartupState::Held;
                    self.close_generation(actor);
                    Ok(())
                }
                BrokerEvent::ProcessReaped { .. } => {
                    if self.process != ProcessDisposition::CustodyLost {
                        self.process = ProcessDisposition::Reaped;
                    }
                    self.close_generation(actor);
                    Ok(())
                }
            };
            if let Err(error)=result {
                self.child_diagnostics.failed("broker_event_failed",&error);
                self.close_generation(actor);
                break;
            }
        }
        if let Some(authority) = &self.authority {
            if matches!(self.state, StartupState::Closed | StartupState::Held) {
                if matches!(
                    authority.finalize_close(),
                    Ok(super::remote_permit::CloseProgress::Revoked { .. })
                ) {
                    self.gate_revoked = true;
                }
            }
        }
        self.advance_replacement(actor);
        if matches!(self.state, StartupState::Closed | StartupState::Held) {
            return;
        }
        for _ in 0..MAX_PENDING {
            let Some(message) = self.outgoing.pop_front() else {
                break;
            };
            let init = matches!(&message, HostToBroker::InitializeRegistration { .. });
            let unsent=match &message {
                HostToBroker::DispatchChild {request_id,request:ox_host_wire::remote_child_channel::ChildRequest::Submit {submit,..},..}
                    =>Some((request_id.clone(),submit.clone())),
                _=>None,
            };
            if self
                .broker
                .as_mut()
                .is_none_or(|broker| broker.try_send(message).is_err())
            {
                if let Some((id,submit))=unsent {self.unsent_children.insert(id,submit);}
                self.close_generation(actor);
                break;
            }
            if init {
                self.initialized = true;
            }
        }
        while let Some((request, pending)) = self.incoming_backlog.pop_front() {
            let id = request.id.clone();
            match self.send_lane(actor, request) {
                Ok(()) => {
                    self.pending.insert(id, pending);
                }
                Err(request) => {
                    self.incoming_backlog.push_front((request, pending));
                    break;
                }
            }
        }
        self.advance_children(actor);
        while let Some(attempt) = self.dispatches.pop_front() {
            if self.pending.len() >= MAX_PENDING {
                self.dispatches.push_front(attempt);
                break;
            }
            let id = uuid::Uuid::new_v4().to_string();
            let request = Request {
                id: id.clone(),
                command: Command::MarkDispatch {
                    permit: attempt.permit().clone(),
                    intent: attempt.intent().clone(),
                },
            };
            if self.send_lane(actor, request).is_err() {
                self.dispatches.push_front(attempt);
                break;
            }
            self.pending.insert(
                id,
                Pending::Dispatch {
                    origin: attempt.origin().clone(),
                    request_id: attempt.request_id().to_owned(),
                },
            );
        }
        if self.state == StartupState::Registered
            && Instant::now() >= self.next_snapshot
            && !self
                .pending
                .values()
                .any(|pending| matches!(pending, Pending::Snapshot))
        {
            self.next_snapshot = Instant::now() + Duration::from_secs(1);
            if let Some(startup) = self.authority.clone() {
                self.snapshot_requested = self.pump.as_mut().map_or(0, Pump::request_snapshot);
                let _ = self.issue(
                    actor,
                    uuid::Uuid::new_v4().to_string(),
                    Command::PendingSnapshot { startup, after:self.outbox_after },
                    Pending::Snapshot,
                );
            }
        }
        if self.requests_in_flight() <= MAX_PENDING && !self.reconciliations.is_empty() && Instant::now()>=self.next_reconcile {
            if let Some(matched)=self.reconciliations.pop_front() {
                let attempt=matched.attempt();
                let decision=match matched.outcome() {
                    super::remote_pump::MatchedOutcome::Query(OriginalQueryOutcome::Recorded {decision})
                    | super::remote_pump::MatchedOutcome::Decision(decision)=>decision.clone(),
                    _=>{self.retain_query_result(matched);return;},
                };
                let permit=attempt.permit().clone();
                let peer=match VerifiedEndpointPeer::from_channel(&permit) {Ok(peer)=>peer,Err(_)=>{self.retain_query_result(matched);return;}};
                let command=Command::ReconcileDecision {permit,peer,intent:attempt.intent().clone(),decision};
                let id=uuid::Uuid::new_v4().to_string();
                let request=Request {id:id.clone(),command};
                if self.pending.len()>=MAX_PENDING || self.send_lane(actor,request).is_err() {self.reconciliations.push_front(matched);}
                else {self.pending.insert(id,Pending::Reconcile(matched));}
            }
        }
    }
}

