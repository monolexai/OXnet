use super::{
    control::Control,
    progress::Progress,
    remote_ingress::{Reply as RemoteReply, Request as RemoteRequest},
    runtime::Runtime,
};
use crate::{journal::remote::broker::StartupSeed, Error};
use ox_host_wire::host::{Command, Failure};
use ox_host_wire::remote::EndpointRef;
use serde_json::Value;
use std::sync::atomic::AtomicU8;
use std::{
    cell::RefCell,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
        Arc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

const MAX_PRIVATE: usize = 8;
const GENERATION_QUEUED: u8 = 0;
const GENERATION_ATTACHED: u8 = 1;
const GENERATION_DETACHED: u8 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RemoteLaneId {
    generation: String,
    boot: String,
}
impl RemoteLaneId {
    pub(super) fn boot(&self) -> &str {
        &self.boot
    }
}

pub(super) struct RemoteLane {
    control:Control,
    id: RemoteLaneId,
    tx: SyncSender<RemoteRequest>,
    rx: RefCell<Option<Receiver<RemoteReply>>>,
    closed: Arc<AtomicBool>,
    state: Arc<AtomicU8>,
}
impl RemoteLane {
    pub(super) fn id(&self) -> &RemoteLaneId {
        &self.id
    }
    pub(super) fn send(&self, request: RemoteRequest) -> Result<(), RemoteRequest> {
        if self.closed.load(Ordering::SeqCst) || !request.accepting() {
            return Err(request);
        }
        let regular=request.regular();
        let result=self.tx.try_send(request).map_err(|error| match error {
            mpsc::TrySendError::Full(request) | mpsc::TrySendError::Disconnected(request) => {
                request
            }
        });
        if result.is_ok(){self.control.wake_for(regular);}result
    }
    pub(super) fn poll(&self) -> Option<RemoteReply> {
        if self.closed.load(Ordering::SeqCst) {
            self.rx.borrow_mut().take();
            return None;
        }
        {let reply=self.rx.borrow().as_ref()?.try_recv().ok();if reply.is_some(){self.control.nudge_coordinator();}reply}
    }
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);self.control.wake_coordinator();
        self.rx.borrow_mut().take();
    }
    pub(super) fn detached(&self) -> bool {
        self.state.load(Ordering::Acquire) == GENERATION_DETACHED
    }
}
impl Drop for RemoteLane {
    fn drop(&mut self) {
        self.close();
    }
}

struct ActiveRemoteLane {
    input: Receiver<RemoteRequest>,
    output: SyncSender<RemoteReply>,
    closed: Arc<AtomicBool>,
    state: Arc<AtomicU8>,
    pending: Option<RemoteReply>,
    adopted: Arc<AtomicBool>,
}
impl ActiveRemoteLane {
    fn close(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        self.pending = None;
        for _ in 0..MAX_PRIVATE {
            if self.input.try_recv().is_err() {
                break;
            }
        }
    }
    fn step(&mut self, runtime: &mut Runtime, stop: &Control) {
        if self.closed.load(Ordering::SeqCst) || stop.stopping() || stop.quiescing() {
            self.close();
            return;
        }
        if self.pending.is_none() {
            match self.input.try_recv() {
                Ok(request) => {
                    stop.set_busy(true);
                    self.pending = Some(runtime.remote_command(request));
                    stop.set_busy(false);
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.close();
                }
            }
        }
        if self.closed.load(Ordering::SeqCst) {
            self.pending = None;
        } else if let Some(reply) = self.pending.take() {
            match self.output.try_send(reply) {
                Ok(()) => {stop.wake_transport();}
                Err(mpsc::TrySendError::Full(reply)) => self.pending = Some(reply),
                Err(mpsc::TrySendError::Disconnected(_)) => self.close(),
            }
        }
    }
}
impl Drop for ActiveRemoteLane {
    fn drop(&mut self) {
        self.close();
        self.state.store(GENERATION_DETACHED, Ordering::Release);
    }
}

pub(super) struct NativeGenerationRequest {
    expected: EndpointRef,
    intent: String,
    id: RemoteLaneId,
}
impl NativeGenerationRequest {
    pub(super) fn new(boot: &str, expected: EndpointRef, intent: String) -> Self {
        let id = RemoteLaneId {
            generation: uuid::Uuid::new_v4().to_string(),
            boot: boot.into(),
        };
        Self {
            expected,
            intent,
            id,
        }
    }
}
struct GenerationReply {
    result: Result<StartupSeed, Error>,
}
struct GenerationEnvelope {
    request: NativeGenerationRequest,
    owner: ActiveRemoteLane,
    output: SyncSender<GenerationReply>,
}
pub(super) struct PreparedGeneration {
    pub(super) seed: StartupSeed,
    pub(super) lane: RemoteLane,
    pub(super) actor_id: RemoteLaneId,
}
pub(super) struct PendingGeneration {
    input: Receiver<GenerationReply>,
    lane: Option<RemoteLane>,
    state: Arc<AtomicU8>,
    closed: Arc<AtomicBool>,
    busy: Arc<AtomicBool>,
    adopted: Arc<AtomicBool>,
    actor_id: RemoteLaneId,
}
impl PendingGeneration {
    pub(super) fn cancel(&mut self) {
        if self.lane.is_none() {
            return;
        }
        self.closed.store(true, Ordering::SeqCst);
        if let Some(lane) = &self.lane {
            lane.close();
        }
    }
    pub(super) fn detached(&self) -> bool {
        self.state.load(Ordering::Acquire) == GENERATION_DETACHED
    }
    pub(super) fn try_complete(&mut self) -> Result<Option<PreparedGeneration>, Error> {
        if self.lane.is_none() {
            return Err(Error::Custody("native generation already consumed".into()));
        }
        let reply = match self.input.try_recv() {
            Ok(reply) => reply,
            Err(mpsc::TryRecvError::Empty) => return Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => {
                self.cancel();
                return Err(Error::Custody("native generation reply unavailable".into()));
            }
        };
        if self.closed.load(Ordering::SeqCst) {
            self.cancel();
            return Err(Error::Custody(
                "native generation reply is stale or canceled".into(),
            ));
        }
        let seed = reply.result?;
        let lane = self
            .lane
            .take()
            .ok_or_else(|| Error::Custody("native generation already consumed".into()))?;
        self.adopted.store(true, Ordering::Release);
        self.busy.store(false, Ordering::Release);
        Ok(Some(PreparedGeneration {
            seed,
            lane,
            actor_id: self.actor_id.clone(),
        }))
    }
}
impl Drop for PendingGeneration {
    fn drop(&mut self) {
        if self.lane.is_some() {
            self.cancel();
        }
    }
}

pub enum Message {
    Connect {
        client: u64,
    },
    ConnectPeer {client:u64,pid:u32,birth:String},
    Request {
        client: u64,
        connection: u64,
        command: Command,
    },
    Disconnect {
        client: u64,
        connection: u64,
    },
}
impl Message {
    fn regular(&self) -> bool {
        match self {
            Message::Connect { .. } | Message::ConnectPeer { .. } | Message::Disconnect { .. } => true,
            Message::Request { command, .. } => matches!(command,
                Command::RemoteManage { request: ox_host_wire::remote_management::Management::Observe {}, .. }),
        }
    }
}
pub struct Reply {
    pub client: u64,
    pub result: Result<Value, Failure>,
}
pub struct Actor {
    tx: SyncSender<Message>,
    rx: Receiver<Reply>,
    thread: Option<JoinHandle<Result<(), String>>>,
    remote_tx: SyncSender<RemoteRequest>,
    remote_rx: RefCell<Option<Receiver<RemoteReply>>>,
    remote_closed: Arc<AtomicBool>,
    initial_id: RemoteLaneId,
    generation_tx: SyncSender<GenerationEnvelope>,
    generation_busy: Arc<AtomicBool>,
    pub control: Control,
    pub progress: Progress,
}
impl Actor {
    pub fn start(mut runtime: Runtime, clients: usize) -> std::io::Result<Self> {
        let (tx, input) = mpsc::sync_channel::<Message>(32);
        let (output, rx) = mpsc::sync_channel(clients);
        let (remote_tx, remote_input) = mpsc::sync_channel::<RemoteRequest>(MAX_PRIVATE);
        let (remote_output, remote_rx) = mpsc::sync_channel::<RemoteReply>(MAX_PRIVATE);
        let remote_closed = Arc::new(AtomicBool::new(false));
        let initial_id = RemoteLaneId {
            generation: uuid::Uuid::new_v4().to_string(),
            boot: runtime.boot().into(),
        };
        let initial_owner = ActiveRemoteLane {
            input: remote_input,
            output: remote_output,
            closed: remote_closed.clone(),
            state: Arc::new(AtomicU8::new(GENERATION_ATTACHED)),
            pending: None,
            adopted: Arc::new(AtomicBool::new(true)),
        };
        let (generation_tx, generation_input) = mpsc::sync_channel::<GenerationEnvelope>(1);
        let generation_busy = Arc::new(AtomicBool::new(false));
        let worker_generation_busy = generation_busy.clone();
        let control = runtime.control();
        let progress = runtime.progress_source();
        let stop = control.clone();
        let thread = thread::Builder::new()
            .name("ox-coordinator".into())
            .spawn(move || {
                let _notify=super::wake::OnFinish(Some(stop.clone()));
                let mut failure = None;
                let mut active = vec![initial_owner];
                let mut heard=stop.stirs();
                while !stop.stopping() && !stop.quiesced() {
                    let epoch=stop.wake_epoch();
                    let stirs=stop.stirs();
                    if stirs!=heard {heard=stirs;runtime.stir();}
                    let mut received=false;
                    match input.try_recv() {
                        Ok(message) => {
                            received=true;
                            stop.wake_transport();
                            stop.set_busy(true);
                            let (client, result) = match message {
                                Message::ConnectPeer {client,pid,birth} => (client,runtime.connect_peer(pid,birth).map(|connection|serde_json::json!({"connection":connection}))),
                                Message::Connect { client } => (
                                    client,
                                    runtime.connect().map(
                                        |connection| serde_json::json!({"connection":connection}),
                                    ),
                                ),
                                Message::Request {
                                    client,
                                    connection,
                                    command,
                                } => (client, runtime.command(connection, command)),
                                Message::Disconnect { client, connection } => (
                                    client,
                                    runtime
                                        .disconnect(connection)
                                        .map(|_| serde_json::json!({})),
                                ),
                            };
                            let mut reply = Reply { client, result };
                            loop {
                                let reply_epoch=stop.wake_epoch();
                                match output.try_send(reply) {
                                    Ok(()) => {stop.wake_transport();break;},
                                    Err(mpsc::TrySendError::Full(value)) if !stop.stopping() => {
                                        reply = value;
                                        stop.wait_coordinator(reply_epoch,Duration::from_millis(100));
                                    }
                                    Err(mpsc::TrySendError::Full(_)) => break,
                                    Err(mpsc::TrySendError::Disconnected(_)) => {
                                        failure =
                                            Some("coordinator reply channel unavailable".into());
                                        if !stop.quiescing() {
                                            stop.request_stop();
                                        }
                                        break;
                                    }
                                }
                            }
                            if failure.is_some() {
                                break;
                            }
                            stop.set_busy(false);
                        }
                        Err(mpsc::TryRecvError::Empty) => {}
                        Err(mpsc::TryRecvError::Disconnected) => {
                            if !stop.quiescing() {
                                stop.request_stop();
                                break;
                            }
                        }
                    }
                    for lane in &mut active {
                        for _ in 0..MAX_PRIVATE {lane.step(&mut runtime, &stop);}
                    }
                    active.retain(|lane| {
                        let closed = lane.closed.load(Ordering::SeqCst);
                        if closed && !lane.adopted.load(Ordering::Acquire) {
                            worker_generation_busy.store(false, Ordering::Release);
                        }
                        !closed
                    });
                    if let Ok(mut envelope) = generation_input.try_recv() {
                        let request = &envelope.request;
                        let result = if envelope.owner.closed.load(Ordering::SeqCst)
                            || stop.stopping()
                            || stop.quiescing()
                        {
                            Err(Error::Custody(
                                "native generation canceled or Host closing".into(),
                            ))
                        } else {
                            stop.set_busy(true);
                            let result =
                                runtime.remote_startup_seed(&request.expected, &request.intent);
                            stop.set_busy(false);
                            result
                        };
                        let success = result.is_ok()
                            && !envelope.owner.closed.load(Ordering::SeqCst)
                            && !stop.stopping()
                            && !stop.quiescing();
                        let reply = GenerationReply {
                            result,
                        };
                        if success {
                            envelope
                                .owner
                                .state
                                .store(GENERATION_ATTACHED, Ordering::Release);
                            if envelope.output.try_send(reply).is_ok() {
                                active.push(envelope.owner);
                            } else {
                                worker_generation_busy.store(false, Ordering::Release);
                            }
                        } else {
                            envelope.owner.close();
                            drop(envelope.owner);
                            worker_generation_busy.store(false, Ordering::Release);
                            let _ = envelope.output.try_send(reply);
                        }
                        stop.wake_transport();
                    }
                    stop.set_busy(true);
                    runtime.tick();
                    stop.set_busy(false);
                    if !received && !stop.stopping() && !stop.quiesced() {
                        stop.wait_coordinator(epoch,runtime.next_wake());
                    }
                }
                active.clear();
                while let Ok(envelope) = generation_input.try_recv() {
                    drop(envelope);
                }
                worker_generation_busy.store(false, Ordering::Release);
                if !stop.quiescing() || stop.stopping() {
                    runtime.stop();
                }
                while !runtime.stopped() {
                    let epoch=stop.wake_epoch();runtime.tick();
                    if !runtime.stopped(){stop.wait_coordinator(epoch,Duration::from_millis(100));}
                }
                runtime.tick();
                stop.wake_transport();
                match failure {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            })?;
        Ok(Self {
            tx,
            rx,
            thread: Some(thread),
            remote_tx,
            remote_rx: RefCell::new(Some(remote_rx)),
            remote_closed,
            initial_id,
            generation_tx,
            generation_busy,
            control,
            progress,
        })
    }
    pub fn send(&self, message: Message) -> Result<(), Message> {
        if self.control.stopping() {
            return Err(message);
        }
        let regular=message.regular();
        let result=self.tx.try_send(message).map_err(|e| match e {
            mpsc::TrySendError::Full(m) | mpsc::TrySendError::Disconnected(m) => m,
        });
        if result.is_ok(){self.control.wake_for(regular);}result
    }
    pub fn poll(&self) -> Option<Reply> {
        let reply=self.rx.try_recv().ok();
        if reply.is_some(){self.control.nudge_coordinator();self.control.wake_transport();}reply
    }
    pub(super) fn initial_remote_id(&self) -> &RemoteLaneId {
        &self.initial_id
    }
    pub(super) fn try_prepare_remote_generation(
        &self,
        request: NativeGenerationRequest,
    ) -> Result<PendingGeneration, NativeGenerationRequest> {
        if self.control.stopping()
            || self.control.quiescing()
            || self
                .generation_busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return Err(request);
        }
        let (tx, input) = mpsc::sync_channel(MAX_PRIVATE);
        let (output, rx) = mpsc::sync_channel(MAX_PRIVATE);
        let closed = Arc::new(AtomicBool::new(false));
        let state = Arc::new(AtomicU8::new(GENERATION_QUEUED));
        let adopted = Arc::new(AtomicBool::new(false));
        let lane = RemoteLane {
            control:self.control.clone(),
            id: request.id.clone(),
            tx,
            rx: RefCell::new(Some(rx)),
            closed: closed.clone(),
            state: state.clone(),
        };
        let owner = ActiveRemoteLane {
            input,
            output,
            closed: closed.clone(),
            state: state.clone(),
            pending: None,
            adopted: adopted.clone(),
        };
        let (reply_output, reply_input) = mpsc::sync_channel(1);
        let pending = PendingGeneration {
            input: reply_input,
            lane: Some(lane),
            state,
            closed,
            busy: self.generation_busy.clone(),
            adopted,
            actor_id: self.initial_id.clone(),
        };
        let envelope = GenerationEnvelope {
            request,
            owner,
            output: reply_output,
        };
        match self.generation_tx.try_send(envelope) {
            Ok(()) => {self.control.wake_coordinator();Ok(pending)},
            Err(error) => {
                self.generation_busy.store(false, Ordering::Release);
                Err(match error {
                    mpsc::TrySendError::Full(envelope)
                    | mpsc::TrySendError::Disconnected(envelope) => envelope.request,
                })
            }
        }
    }
    pub(super) fn send_remote(&self, request: RemoteRequest) -> Result<(), RemoteRequest> {
        if self.control.stopping()
            || self.remote_closed.load(Ordering::SeqCst)
            || !request.accepting()
        {
            return Err(request);
        }
        let regular=request.regular();
        let result=self.remote_tx
            .try_send(request)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(request) | mpsc::TrySendError::Disconnected(request) => {
                    request
                }
            });
        if result.is_ok(){self.control.wake_for(regular);}result
    }
    pub(super) fn poll_remote(&self) -> Option<RemoteReply> {
        if self.remote_closed.load(Ordering::SeqCst) {
            self.remote_rx.borrow_mut().take();
            return None;
        }
        let reply=self.remote_rx.borrow().as_ref()?.try_recv().ok();
        if reply.is_some(){self.control.nudge_coordinator();}reply
    }
    pub(super) fn close_remote(&self) {
        self.remote_closed.store(true, Ordering::SeqCst);self.control.wake_coordinator();
        self.remote_rx.borrow_mut().take();
    }
    pub fn stopped(&self) -> bool {
        self.thread.as_ref().is_none_or(|t| t.is_finished())
    }
    pub fn stop(&self) {
        self.control.request_stop();
    }
    pub fn finish(&mut self) -> Result<(), crate::Error> {
        if !self.control.quiescing() {
            self.stop();
        }
        match self.thread.take().map(|thread| thread.join()) {
            Some(Ok(Err(error))) => Err(crate::Error::Custody(error)),
            Some(Err(_)) => Err(crate::Error::Custody("coordinator panicked".into())),
            _ => Ok(()),
        }
    }
}
impl Drop for Actor {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}
