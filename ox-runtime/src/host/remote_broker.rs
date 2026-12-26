use crate::Error;
use ox_host_wire::{
    remote::{DecimalU64, HostBinding},
    remote_broker::{self as wire, BrokerBootstrap, BrokerToHost, CloseReason, HostToBroker},
};
use ox_native::AsRawFd;
use ox_native::UnixStream;
#[cfg(unix)]
use std::{fs::File, os::{fd::FromRawFd, unix::process::CommandExt}};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::{
    collections::VecDeque,
    io::{Read, Write},
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    },
    time::{Duration, Instant},
};

#[cfg(unix)]
pub(crate) const HELPER_FD: i32 = 195;
const STOP_GRACE: Duration = Duration::from_millis(250);
const IO_TURN_BYTES: usize = 64 * 1024;
const IO_TURN_CALLS: usize = 16;

fn custody(reason: &str) -> Error {
    Error::Custody(format!("remote broker: {reason}"))
}

pub(crate) struct HelperDescriptor {
    pub executable: PathBuf,
    pub sha256: String,
    pub admission_ref: String,
}

pub(crate) struct AdmittedHelper {
    descriptor: HelperDescriptor,
    grant_storage:ox_host_wire::remote_launch::GrantStorage,
}

#[cfg(unix)]
fn opened(fd: i32) -> Result<File, Error> {
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

impl AdmittedHelper {
    pub(crate) fn admit(descriptor: HelperDescriptor) -> Self {
        Self {descriptor,grant_storage:Default::default()}
    }

    pub(crate) fn with_grant_storage(mut self,storage:ox_host_wire::remote_launch::GrantStorage)->Result<Self,Error>{
        if storage==ox_host_wire::remote_launch::GrantStorage::File && std::env::var_os("MONOLEX_FORCE_KEYCHAIN").is_some() {
            return Err(Error::Deny("file-backed grant custody conflicts with enforced keychain policy".into()));
        }
        self.grant_storage=storage;Ok(self)
    }
}

pub(crate) struct BootstrapSeed {
    pub host: HostBinding,
    pub store_incarnation: String,
}

#[derive(Clone, Debug)]
pub(crate) struct BrokerIdentity {
    pub process: wire::NativeProcessIdentity,
    pub bootstrap_id: String,
    pub broker_incarnation: String,
    pub helper_sha256: String,
    pub admission_ref: String,
}

#[derive(Clone)]
pub(crate) struct BrokerCancellation(Arc<AtomicBool>);
impl BrokerCancellation {
    pub(crate) fn ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
pub(crate) struct StartupReadyCustody {
    bootstrap: BrokerBootstrap,
    cancellation: BrokerCancellation,
}
impl StartupReadyCustody {
    pub(crate) fn bootstrap(&self) -> &BrokerBootstrap {
        &self.bootstrap
    }
    pub(crate) fn accepting(&self) -> bool {
        self.cancellation.ready()
    }
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !self.accepting() {
            return Err(custody("startup lifecycle owner closed"));
        }
        for process in [&self.bootstrap.host_process, &self.bootstrap.broker_process] {
            if process_identity(process.pid)? != *process {
                return Err(custody("startup native process changed"));
            }
        }
        Ok(())
    }
}

pub(crate) enum BrokerEvent {
    Ready {
        identity: BrokerIdentity,
    },
    Message(BrokerToHost),
    ChannelClosed {
        reason: CloseReason,
    },
    ProcessReaped {
        status: ExitStatus,
    },
    ProcessCustodyLost {
        process: wire::NativeProcessIdentity,
        reason: CustodyLoss,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CustodyLoss {
    NotAChild,
    UnsupportedReapPolicy,
    ProcessMismatch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Starting,
    Ready,
    Stopping,
    Reaped,
    CustodyLost,
}

enum ChildObservation {
    Running,
    Exited,
    Interrupted,
}

enum ProbeFailure {
    Lost(CustodyLoss),
    Unavailable,
}
#[cfg(unix)]
fn not_a_child(error: &std::io::Error) -> bool {
    error.raw_os_error() == Some(libc::ECHILD)
}

#[cfg(windows)]
fn not_a_child(_: &std::io::Error) -> bool {
    false
}

#[cfg(windows)]
fn observe_owned_child(
    child: &Child,
    _: Option<&wire::NativeProcessIdentity>,
) -> Result<ChildObservation, ProbeFailure> {
    match ox_native::watch(child).and_then(|child| child.exited()) {
        Ok(true) => Ok(ChildObservation::Exited),
        Ok(false) => Ok(ChildObservation::Running),
        Err(_) => Err(ProbeFailure::Unavailable),
    }
}

#[cfg(unix)]
fn observe_owned_child(
    child: &Child,
    birth: Option<&wire::NativeProcessIdentity>,
) -> Result<ChildObservation, ProbeFailure> {
    require_retaining_reap_policy()
        .map_err(|_| ProbeFailure::Lost(CustodyLoss::UnsupportedReapPolicy))?;
    let pid = child.id();
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc < 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ECHILD) {
            return Err(ProbeFailure::Lost(CustodyLoss::NotAChild));
        }
        if error.kind() == std::io::ErrorKind::Interrupted {
            return Ok(ChildObservation::Interrupted);
        }
        return Err(ProbeFailure::Unavailable);
    }
    match unsafe { info.si_pid() } {
        0 => {
            if let Some(expected) = birth {
                match process_identity(pid) {
                    Ok(current) if &current == expected => {}
                    Ok(_) => return Err(ProbeFailure::Lost(CustodyLoss::ProcessMismatch)),
                    Err(_) => return Ok(ChildObservation::Interrupted),
                }
            }
            Ok(ChildObservation::Running)
        }
        observed if observed == pid as i32 => Ok(ChildObservation::Exited),
        _ => Err(ProbeFailure::Lost(CustodyLoss::ProcessMismatch)),
    }
}

fn terminate_owned_child(
    child: &Child,
    birth: Option<&wire::NativeProcessIdentity>,
    attempts: &std::sync::atomic::AtomicUsize,
) -> Result<bool, ProbeFailure> {
    if matches!(
        observe_owned_child(child, birth)?,
        ChildObservation::Interrupted
    ) {
        return Ok(false);
    }
    attempts.fetch_add(1, Ordering::Relaxed);
    #[cfg(unix)]
    unsafe {
        libc::kill(-(child.id() as i32), libc::SIGKILL);
    }
    if matches!(
        observe_owned_child(child, birth)?,
        ChildObservation::Interrupted
    ) {
        return Ok(false);
    }
    attempts.fetch_add(1, Ordering::Relaxed);
    #[cfg(windows)]
    ox_native::end_process(child.id());
    #[cfg(unix)]
    unsafe {
        libc::kill(child.id() as i32, libc::SIGKILL);
    }
    Ok(true)
}

struct CleanupJob {
    child: Child,
    birth: Option<wire::NativeProcessIdentity>,
    signal_attempts: Arc<std::sync::atomic::AtomicUsize>,
}

fn cleanup_child(mut job: CleanupJob) {
    loop {
        match observe_owned_child(&job.child, job.birth.as_ref()) {
            Err(ProbeFailure::Lost(_)) => return,
            Err(ProbeFailure::Unavailable) | Ok(ChildObservation::Interrupted) => {}
            Ok(ChildObservation::Running | ChildObservation::Exited) => {
                match terminate_owned_child(&job.child, job.birth.as_ref(), &job.signal_attempts) {
                    Err(ProbeFailure::Lost(_)) => return,
                    Err(ProbeFailure::Unavailable) | Ok(false) => {}
                    Ok(true) => match job.child.try_wait() {
                        Ok(Some(_)) => return,
                        Err(error) if not_a_child(&error) => return,
                        _ => {}
                    },
                }
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(windows)]
fn require_retaining_reap_policy() -> Result<(), Error> {
    Ok(())
}

#[cfg(unix)]
fn require_retaining_reap_policy() -> Result<(), Error> {
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    if unsafe { libc::sigaction(libc::SIGCHLD, std::ptr::null(), &mut action) } != 0 {
        return Err(custody("SIGCHLD custody policy unavailable"));
    }
    if action.sa_sigaction == libc::SIG_IGN || action.sa_flags & libc::SA_NOCLDWAIT != 0 {
        return Err(custody(
            "SIGCHLD auto-reap policy cannot retain helper custody",
        ));
    }
    Ok(())
}

struct PendingWrite {
    bytes: Vec<u8>,
    offset: usize,
}

#[derive(Default)]
struct ReapState {
    closed: bool,
    child: Option<CleanupJob>,
}
struct Reaper {
    state: Arc<(Mutex<ReapState>, Condvar)>,
}
impl Reaper {
    fn new() -> Result<Self, Error> {
        let state = Arc::new((Mutex::new(ReapState::default()), Condvar::new()));
        let receiver = state.clone();
        std::thread::Builder::new()
            .name("ox-remote-broker-reaper".into())
            .spawn(move || {
                let (mutex, wake) = &*receiver;
                let mut state = mutex.lock().unwrap_or_else(|p| p.into_inner());
                while !state.closed {
                    state = wake.wait(state).unwrap_or_else(|p| p.into_inner());
                }
                let child = state.child.take();
                drop(state);
                if let Some(child) = child {
                    cleanup_child(child);
                }
            })?;
        Ok(Self { state })
    }
    fn handoff(&mut self, child: Option<CleanupJob>) {
        let (mutex, wake) = &*self.state;
        let mut state = mutex.lock().unwrap_or_else(|p| p.into_inner());
        state.child = child;
        state.closed = true;
        wake.notify_one();
    }
}

struct SpawnGuard {
    child: Option<CleanupJob>,
    reaper: Option<Reaper>,
}
impl Drop for SpawnGuard {
    fn drop(&mut self) {
        if let Some(reaper) = self.reaper.as_mut() {
            reaper.handoff(self.child.take());
        }
    }
}
impl Drop for Reaper {
    fn drop(&mut self) {
        let (mutex, wake) = &*self.state;
        let mut state = mutex.lock().unwrap_or_else(|p| p.into_inner());
        state.closed = true;
        wake.notify_one();
    }
}

pub(crate) struct Broker {
    child: Option<Child>,
    reaper: Reaper,
    socket: Option<UnixStream>,
    bootstrap: BrokerBootstrap,
    identity: BrokerIdentity,
    cancellation: BrokerCancellation,
    phase: Phase,
    stopping: Option<Instant>,
    signalled: bool,
    custody_loss: Option<CustodyLoss>,
    registration_initialized: bool,
    outgoing_sequence: u64,
    incoming_sequence: u64,
    outgoing: VecDeque<PendingWrite>,
    prefix: [u8; wire::LENGTH_PREFIX_BYTES],
    prefix_read: usize,
    body: Vec<u8>,
    body_length: Option<usize>,
    frame_started: Option<Instant>,
    events: VecDeque<BrokerEvent>,
    signal_attempts: Arc<std::sync::atomic::AtomicUsize>,
}

fn process_identity(pid: u32) -> Result<wire::NativeProcessIdentity, Error> {
    let result = wire::NativeProcessIdentity {
        pid,
        start_identity: super::process_identity::sample(pid)
            .map_err(|_| custody("native process birth unavailable"))?,
    };
    result
        .validate()
        .map_err(|_| custody("native process birth invalid"))?;
    Ok(result)
}

#[cfg(unix)]
fn high_descriptor(fd: i32) -> Result<File, Error> {
    opened(unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 200) })
}

#[derive(Debug)]
pub(crate) enum SpawnFailure {
    NeverSpawned(Error),
    Uncertain(Error),
}
impl From<Error> for SpawnFailure {
    fn from(error: Error) -> Self { SpawnFailure::Uncertain(error) }
}
impl From<SpawnFailure> for Error {
    fn from(failure: SpawnFailure) -> Self {
        match failure { SpawnFailure::NeverSpawned(error) | SpawnFailure::Uncertain(error) => error }
    }
}
fn never_spawned(error: impl Into<Error>) -> SpawnFailure { SpawnFailure::NeverSpawned(error.into()) }

impl Broker {
    pub(crate) fn spawn(helper: &AdmittedHelper, seed: BootstrapSeed) -> Result<Self, SpawnFailure> {
        Self::spawn_inner(helper, seed, None)
    }

    fn spawn_inner(
        helper: &AdmittedHelper,
        seed: BootstrapSeed,
        fixture: Option<&str>,
    ) -> Result<Self, SpawnFailure> {
        Self::spawn_checked(helper, seed, fixture, |_| Ok(()))
    }

    fn spawn_checked(
        helper: &AdmittedHelper,
        seed: BootstrapSeed,
        fixture: Option<&str>,
        after_spawn: impl FnOnce(&Child) -> Result<(), Error>,
    ) -> Result<Self, SpawnFailure> {
        Self::spawn_checked_inner(
            helper,
            seed,
            fixture,
            after_spawn,
        )
    }

    fn spawn_checked_inner(
        helper: &AdmittedHelper,
        seed: BootstrapSeed,
        fixture: Option<&str>,
        after_spawn: impl FnOnce(&Child) -> Result<(), Error>,
    ) -> Result<Self, SpawnFailure> {
        require_retaining_reap_policy().map_err(never_spawned)?;
        let host_process = process_identity(std::process::id()).map_err(never_spawned)?;
        let clock = crate::continuous_clock::broker_sample().map_err(never_spawned)?;
        clock
            .validate()
            .map_err(|_| never_spawned(custody("native clock domain unavailable")))?;
        let reaper = Reaper::new().map_err(never_spawned)?;
        let (parent, child_socket) = UnixStream::pair().map_err(never_spawned)?;
        parent.set_nonblocking(true).map_err(never_spawned)?;
        #[cfg(unix)]
        let inherited = high_descriptor(child_socket.as_raw_fd()).map_err(never_spawned)?;
        let mut command = Command::new(&helper.descriptor.executable);
        command
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        #[cfg(windows)]
        for name in ["SystemRoot", "SystemDrive", "ProgramData", "ProgramFiles", "USERPROFILE", "USERNAME", "HOMEDRIVE",
            "HOMEPATH", "APPDATA", "LOCALAPPDATA", "COMPUTERNAME", "TEMP", "TMP", "PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        #[cfg(unix)]
        {
        command.current_dir("/").process_group(0);
        if let Some(home) = std::env::var_os("HOME") {
            command.env("HOME", home);
        }
        command.env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin");
        }
        if helper.grant_storage==ox_host_wire::remote_launch::GrantStorage::File {
            command.env("OX_REMOTE_GRANT_FILE_STORAGE","1");
        }
        {
            let _ = fixture;
            command.arg("ox-remote-broker");
        }
        #[cfg(unix)]
        let raw = inherited.as_raw_fd();
        #[cfg(unix)]
        unsafe {
            command.pre_exec(move || {
                if libc::dup2(raw, HELPER_FD) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        #[cfg(windows)]
        let child = {
            command.stdin(Stdio::piped());
            let mut child = ox_native::quiet(&mut command).spawn().map_err(never_spawned)?;
            let given = ox_native::give(&child_socket, child.id())
                .and_then(|socket| child.stdin.take().ok_or(std::io::ErrorKind::BrokenPipe)?.write_all(&socket));
            if let Err(error) = given {
                let _ = child.kill();
                let _ = child.wait();
                return Err(never_spawned(error));
            }
            child
        };
        #[cfg(unix)]
        let child = command.spawn().map_err(never_spawned)?;
        drop(command);
        drop(child_socket);
        #[cfg(unix)]
        drop(inherited);
        let signal_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut pending = SpawnGuard {
            child: Some(CleanupJob {
                child,
                birth: None,
                signal_attempts: signal_attempts.clone(),
            }),
            reaper: Some(reaper),
        };
        let job = pending
            .child
            .as_mut()
            .ok_or_else(|| custody("spawn custody missing"))?;
        after_spawn(&job.child)?;
        let broker_process = process_identity(job.child.id())?;
        job.birth = Some(broker_process.clone());
        let identity = BrokerIdentity {
            process: broker_process.clone(),
            bootstrap_id: uuid::Uuid::new_v4().to_string(),
            broker_incarnation: uuid::Uuid::new_v4().to_string(),
            helper_sha256: helper.descriptor.sha256.clone(),
            admission_ref: helper.descriptor.admission_ref.clone(),
        };
        let bootstrap = BrokerBootstrap {
            schema: wire::BootstrapSchema::V1,
            bootstrap_id: identity.bootstrap_id.clone(),
            host: seed.host,
            store_incarnation: seed.store_incarnation,
            host_process,
            broker_process,
            broker_incarnation: identity.broker_incarnation.clone(),
            clock_domain: clock.domain,
        };
        bootstrap
            .validate()
            .map_err(|_| custody("invalid complete native broker bootstrap"))?;
        let job = pending
            .child
            .take()
            .ok_or_else(|| custody("spawn custody missing"))?;
        let mut owner = Self {
            identity,
            bootstrap,
            child: Some(job.child),
            reaper: pending
                .reaper
                .take()
                .ok_or_else(|| custody("spawn reaper missing"))?,
            socket: Some(parent),
            cancellation: BrokerCancellation(Arc::new(AtomicBool::new(false))),
            phase: Phase::Starting,
            stopping: None,
            signalled: false,
            custody_loss: None,
            registration_initialized: false,
            outgoing_sequence: 0,
            incoming_sequence: 0,
            outgoing: VecDeque::new(),
            prefix: [0; wire::LENGTH_PREFIX_BYTES],
            prefix_read: 0,
            body: Vec::new(),
            body_length: None,
            frame_started: None,
            events: VecDeque::new(),
            signal_attempts,
        };
        owner.check_process()?;
        owner.queue(HostToBroker::Bootstrap {
            bootstrap: owner.bootstrap.clone(),
            result_delivery: true,
        })?;
        Ok(owner)
    }

    pub(crate) fn identity(&self) -> &BrokerIdentity {
        &self.identity
    }
    pub(crate) fn cancellation(&self) -> BrokerCancellation {
        self.cancellation.clone()
    }
    pub(crate) fn bootstrap(&self) -> &BrokerBootstrap {
        &self.bootstrap
    }
    pub(crate) fn ready_custody(&self) -> Result<StartupReadyCustody, Error> {
        if self.phase != Phase::Ready || !self.cancellation.ready() {
            return Err(custody("exact lifecycle Ready has not been admitted"));
        }
        self.check_process()?;
        Ok(StartupReadyCustody {
            bootstrap: self.bootstrap.clone(),
            cancellation: self.cancellation.clone(),
        })
    }

    fn check_process(&self) -> Result<(), Error> {
        if process_identity(self.identity.process.pid)? != self.identity.process {
            return Err(custody("helper process incarnation changed"));
        }
        #[cfg(target_os = "linux")]
        {
            let namespace =
                std::fs::metadata(format!("/proc/{}/ns/time", self.identity.process.pid))?;
            let observed = format!("linux-time-ns:{}:{}", namespace.dev(), namespace.ino());
            if self.bootstrap.clock_domain.namespace_identity.as_deref() != Some(observed.as_str())
            {
                return Err(custody("helper time namespace differs from native Host"));
            }
        }
        Ok(())
    }

    fn queue(&mut self, message: HostToBroker) -> Result<(), Error> {
        let sequence = self
            .outgoing_sequence
            .checked_add(1)
            .ok_or_else(|| custody("outgoing sequence exhausted"))?;
        let frame = wire::IpcFrame {
            schema: wire::IpcSchema::V1,
            bootstrap_id: self.identity.bootstrap_id.clone(),
            broker_incarnation: self.identity.broker_incarnation.clone(),
            sequence: DecimalU64(sequence),
            message,
        };
        let bytes = wire::encode_host_frame(&frame)
            .map_err(|_| custody("invalid or oversized outbound frame"))?;
        self.outgoing.push_back(PendingWrite {
            bytes,
            offset: 0,
        });
        self.outgoing_sequence = sequence;
        Ok(())
    }

    pub(crate) fn try_send(&mut self, message: HostToBroker) -> Result<(), Error> {
        if self.phase != Phase::Ready || !self.cancellation.ready() {
            return Err(custody("helper is not ready"));
        }
        let initializing = matches!(&message, HostToBroker::InitializeRegistration { .. });
        if initializing && self.registration_initialized {
            return Ok(());
        }
        self.queue(message)?;
        if initializing {
            self.registration_initialized = true;
        }
        Ok(())
    }

    fn close(&mut self, reason: CloseReason) {
        if matches!(
            self.phase,
            Phase::Stopping | Phase::Reaped | Phase::CustodyLost
        ) {
            return;
        }
        self.cancellation.0.store(false, Ordering::Release);
        self.phase = Phase::Stopping;
        self.stopping = Some(Instant::now());
        if let Some(socket) = self.socket.take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
        self.outgoing.clear();
        self.body.clear();
        self.body_length = None;
        self.prefix_read = 0;
        self.frame_started = None;
        self.events.push_back(BrokerEvent::ChannelClosed { reason });
    }

    pub(crate) fn cancel(&mut self, reason: CloseReason) {
        if matches!(
            self.phase,
            Phase::Stopping | Phase::Reaped | Phase::CustodyLost
        ) {
            return;
        }
        if self.outgoing.is_empty() && self.phase == Phase::Ready {
            let _ = self.queue(HostToBroker::Shutdown {
                reason: reason.clone(),
            });
            let _ = self.flush();
        }
        self.close(reason);
    }

    fn flush(&mut self) -> Result<(), Error> {
        let mut remaining = IO_TURN_BYTES;
        let mut calls = 0;
        while remaining > 0 && calls < IO_TURN_CALLS {
            let Some(packet) = self.outgoing.front_mut() else {
                break;
            };
            let socket = self
                .socket
                .as_mut()
                .ok_or_else(|| custody("helper channel closed"))?;
            let count = (packet.bytes.len() - packet.offset).min(remaining);
            calls += 1;
            match socket.write(&packet.bytes[packet.offset..packet.offset + count]) {
                Ok(0) => return Err(custody("helper output closed")),
                Ok(written) => {
                    packet.offset += written;
                    remaining -= written;
                    if packet.offset == packet.bytes.len() {
                        self.outgoing
                            .pop_front()
                            .ok_or_else(|| custody("output owner missing"))?;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => break,
                Err(_) => return Err(custody("helper output failed")),
            }
        }
        Ok(())
    }

    fn receive(&mut self) -> Result<Option<BrokerEvent>, Error> {
        let mut remaining = IO_TURN_BYTES;
        let mut calls = 0;
        while remaining > 0 && calls < IO_TURN_CALLS {
            if self.body_length.is_none() && self.prefix_read == wire::LENGTH_PREFIX_BYTES {
                let length = u32::from_be_bytes(self.prefix) as usize;
                if length == 0 || length > wire::MAX_FRAME_BODY_BYTES {
                    return Err(custody("inbound frame length refused"));
                }
                self.body_length = Some(length);
                self.body = Vec::with_capacity(length);
            }
            if self
                .body_length
                .is_some_and(|length| self.body.len() == length)
            {
                let frame = wire::decode_broker_body(&self.body)
                    .map_err(|_| custody("invalid inbound frame"))?;
                self.prefix_read = 0;
                self.body_length = None;
                self.body.clear();
                self.frame_started = None;
                if let Some(event) = self.accept(frame)? {
                    return Ok(Some(event));
                }
                continue;
            }
            let mut bytes = [0u8; 8192];
            let needed = match self.body_length {
                Some(length) => length - self.body.len(),
                None => wire::LENGTH_PREFIX_BYTES - self.prefix_read,
            }
            .min(bytes.len())
            .min(remaining);
            let socket = self
                .socket
                .as_mut()
                .ok_or_else(|| custody("helper channel closed"))?;
            calls += 1;
            match socket.read(&mut bytes[..needed]) {
                Ok(0) => {
                    let reason = if self.frame_started.is_some() {
                        CloseReason::ProtocolViolation
                    } else {
                        CloseReason::TransportClosed
                    };
                    self.close(reason);
                    return Ok(None);
                }
                Ok(count) => {
                    self.frame_started.get_or_insert_with(Instant::now);
                    remaining -= count;
                    if self.body_length.is_some() {
                        self.body.extend_from_slice(&bytes[..count]);
                    } else {
                        self.prefix[self.prefix_read..self.prefix_read + count]
                            .copy_from_slice(&bytes[..count]);
                        self.prefix_read += count;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => break,
                Err(_) => return Err(custody("helper input failed")),
            }
        }
        Ok(None)
    }

    fn accept(&mut self, frame: wire::BrokerFrame) -> Result<Option<BrokerEvent>, Error> {
        let next = self
            .incoming_sequence
            .checked_add(1)
            .ok_or_else(|| custody("incoming sequence exhausted"))?;
        if frame.bootstrap_id != self.identity.bootstrap_id
            || frame.broker_incarnation != self.identity.broker_incarnation
            || frame.sequence.0 != next
        {
            return Err(custody("foreign or out-of-order helper envelope"));
        }
        self.check_process()?;
        let event = match (self.phase, frame.message) {
            (Phase::Starting, BrokerToHost::Ready { bootstrap }) if bootstrap == self.bootstrap => {
                self.cancellation.0.store(true, Ordering::Release);
                self.phase = Phase::Ready;
                Some(BrokerEvent::Ready {
                    identity: self.identity.clone(),
                })
            }
            (Phase::Ready, BrokerToHost::Ready { .. }) => None,
            (Phase::Ready, BrokerToHost::Stopped { .. }) => {
                return Err(custody("unsolicited helper stop"))
            }
            (
                Phase::Ready,
                BrokerToHost::RotateRegistration { .. }
                | BrokerToHost::QueryRegistrationRotation { .. },
            ) if !self.registration_initialized => None,
            (Phase::Ready, message) => Some(BrokerEvent::Message(message)),
            _ => {
                return Err(custody(
                    "helper frame precedes exact Ready or follows cancellation",
                ))
            }
        };
        self.incoming_sequence = next;
        Ok(event)
    }

    fn lose_custody(&mut self, reason: CustodyLoss) {
        if self.custody_loss.is_some() {
            return;
        }
        self.close(CloseReason::TransportClosed);
        self.custody_loss = Some(reason);
        self.phase = Phase::CustodyLost;
        self.child.take();
        self.events.push_back(BrokerEvent::ProcessCustodyLost {
            process: self.identity.process.clone(),
            reason,
        });
    }

    fn observe_child(&mut self) -> Result<Option<ChildObservation>, Error> {
        if self.custody_loss.is_some() || self.child.is_none() {
            return Ok(None);
        }
        let child = self
            .child
            .as_ref()
            .ok_or_else(|| custody("helper custody missing"))?;
        match observe_owned_child(child, Some(&self.identity.process)) {
            Ok(observation) => Ok(Some(observation)),
            Err(ProbeFailure::Lost(reason)) => {
                self.lose_custody(reason);
                Err(custody("helper parent or native process custody lost"))
            }
            Err(ProbeFailure::Unavailable) => Err(custody("owned helper exit observation failed")),
        }
    }

    fn signal_owned_group(&mut self) {
        if self.signalled || self.custody_loss.is_some() {
            return;
        }
        if let Some(child) = self.child.as_ref() {
            match terminate_owned_child(child, Some(&self.identity.process), &self.signal_attempts)
            {
                Ok(true) => self.signalled = true,
                Err(ProbeFailure::Lost(reason)) => self.lose_custody(reason),
                Err(ProbeFailure::Unavailable) | Ok(false) => {}
            }
        }
    }

    fn poll_child(&mut self) -> Result<(), Error> {
        if !matches!(self.observe_child()?, Some(ChildObservation::Exited)) {
            return Ok(());
        }
        self.close(CloseReason::TransportClosed);
        self.signal_owned_group();
        if self.custody_loss.is_some() {
            return Err(custody("helper custody lost before reap"));
        }
        if !self.signalled {
            return Ok(());
        }
        let Some(child) = self.child.as_mut() else {
            return Err(custody("helper custody missing"));
        };
        let status = match child.try_wait() {
            Ok(status) => status,
            Err(error) if not_a_child(&error) => {
                self.lose_custody(CustodyLoss::NotAChild);
                return Err(custody("helper parent custody lost during reap (ECHILD)"));
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => return Ok(()),
            Err(_) => return Err(custody("owned helper reap failed")),
        };
        if let Some(status) = status {
            self.child.take();
            self.phase = Phase::Reaped;
            self.events.push_back(BrokerEvent::ProcessReaped { status });
        }
        Ok(())
    }

    pub(super) fn poll_fd(&self, pending: bool) -> Option<ox_native::pollfd> {
        let socket = self.socket.as_ref()?;
        let writable = pending || !self.outgoing.is_empty();
        Some(ox_native::pollfd {
            fd: socket.as_raw_fd(),
            events: ox_native::POLLIN | if writable { ox_native::POLLOUT } else { 0 },
            revents: 0,
        })
    }

    pub(crate) fn poll(&mut self) -> Result<Option<BrokerEvent>, Error> {
        if let Err(error) = self.poll_child() {
            self.close(CloseReason::TransportClosed);
            self.signal_owned_group();
            return Err(error);
        }
        if !self.events.is_empty() {
            return Ok(self.events.pop_front());
        }
        if matches!(self.phase, Phase::Starting | Phase::Ready) {
            if self.flush().is_err() {
                self.close(CloseReason::TransportClosed);
            } else {
                match self.receive() {
                    Ok(Some(event)) => {
                        if let Err(error) = self.poll_child() {
                            self.close(CloseReason::TransportClosed);
                            self.signal_owned_group();
                            return Err(error);
                        }
                        if self.phase == Phase::Ready {
                            return Ok(Some(event));
                        }
                    }
                    Ok(None) => {}
                    Err(_) => self.close(CloseReason::ProtocolViolation),
                }
            }
        }
        if self.phase == Phase::Stopping
            && self
                .stopping
                .is_some_and(|start| start.elapsed() >= STOP_GRACE)
        {
            self.signal_owned_group();
        }
        if let Err(error) = self.poll_child() {
            self.close(CloseReason::TransportClosed);
            self.signal_owned_group();
            return Err(error);
        }
        Ok(self.events.pop_front())
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.cancel(CloseReason::LocalShutdown);
        self.signal_owned_group();
        self.reaper
            .handoff(self.child.take().map(|child| CleanupJob {
                child,
                birth: Some(self.identity.process.clone()),
                signal_attempts: self.signal_attempts.clone(),
            }));
    }
}

