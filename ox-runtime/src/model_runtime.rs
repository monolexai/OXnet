use crate::{host::worker::Config, model_request::ModelRequest, Error};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::process::{Command, Stdio};

#[cfg(target_os="linux")]
mod linux_listener;
#[cfg(target_os="linux")]
mod linux_maps;
#[cfg(target_os="macos")]
mod macos_proc;
mod observation_scope;

pub(crate) const LOCAL_PROVIDER: &str = "ox-local";
const MAX_DESCRIPTOR: u64 = 64 * 1024;
const MAX_PROPS: usize = 1024 * 1024;
const PROBE_MS: u64 = 750;

fn cache_unavailable() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static WARNED: AtomicBool = AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::Relaxed) {
        let _ = writeln!(std::io::stderr(), "Model readiness cache unavailable or malformed; fresh probe results remain usable and cache persistence may be missing");
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Artifact {
    pub path: PathBuf,
    pub sha256: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RuntimeOwner {
    pub executable: Artifact,
    pub pid_file: PathBuf,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LocalDescriptor {
    pub chat_template: Artifact,
    pub context_window: u64,
    pub endpoint: String,
    pub max_output_tokens: u64,
    pub model: String,
    pub model_artifact: Artifact,
    pub protocol: String,
    pub provider: String,
    pub runtime_owner: RuntimeOwner,
    pub schema: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WaitReason {
    LocalRuntimeUnavailable,
    ModelArtifactUnavailable,
    ModelUnavailable,
    AuthUnavailable,
    NetworkUnavailable,
    DescriptorDrift,
    UnsupportedRuntime,
}
impl WaitReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::LocalRuntimeUnavailable => "local_runtime_unavailable",
            Self::ModelArtifactUnavailable => "model_artifact_unavailable",
            Self::ModelUnavailable => "model_unavailable",
            Self::AuthUnavailable => "auth_unavailable",
            Self::NetworkUnavailable => "network_unavailable",
            Self::DescriptorDrift => "descriptor_drift",
            Self::UnsupportedRuntime => "unsupported_runtime",
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Readiness {
    Ready,
    Waiting {
        reason: WaitReason,
        retry_after_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Blocked {
        reason: WaitReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}
impl Readiness {
    pub(crate) fn wait_reason(&self) -> Option<&'static str> {
        match self {
            Self::Ready => None,
            Self::Waiting { reason, .. } | Self::Blocked { reason, .. } => Some(reason.as_str()),
        }
    }
    pub(crate) fn said(&self) -> String {
        match self {
            Self::Waiting { detail: Some(detail), .. } | Self::Blocked { detail: Some(detail), .. } => detail.clone(),
            _ => format!("model dependency unavailable: {}", self.wait_reason().unwrap_or("unknown")),
        }
    }
    pub(crate) fn ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
    pub(crate) fn retry_after_ms(&self) -> Option<u64> {
        match self {
            Self::Waiting { retry_after_ms, .. } => Some(*retry_after_ms),
            _ => None,
        }
    }
}
fn waiting(reason: WaitReason) -> Readiness {
    Readiness::Waiting {
        reason,
        retry_after_ms: 5_000,
        detail: None,
    }
}
fn drift() -> Readiness {
    Readiness::Blocked {
        reason: WaitReason::DescriptorDrift,
        detail: None,
    }
}
fn identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/".contains(&b))
}
fn hash_valid(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn absolute(path: &Path) -> bool {
    path.is_absolute()
        && path.to_str().is_some_and(|p| {
            p.len() <= 4096 && !p.bytes().any(|b| b == 0 || b == b'\n' || b == b'\r')
        })
}
fn endpoint(raw: &str) -> Result<SocketAddr, Error> {
    let authority = raw
        .strip_prefix("http://")
        .and_then(|s| s.strip_suffix("/v1"))
        .ok_or_else(|| {
            Error::Usage(
                "local endpoint must be an explicit HTTP loopback address ending in /v1".into(),
            )
        })?;
    let address: SocketAddr = authority.parse().map_err(|_| {
        Error::Usage("local endpoint requires an IP literal and explicit port".into())
    })?;
    if !address.ip().is_loopback() || address.port() == 0 || format!("http://{address}/v1") != raw {
        return Err(Error::Usage(
            "local endpoint is not canonical loopback HTTP".into(),
        ));
    }
    Ok(address)
}
impl LocalDescriptor {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.protocol != "llama_cpp_openai_v1"
            || self.provider != LOCAL_PROVIDER
            || !identity(&self.model)
            || self.context_window == 0
            || self.context_window > 16_777_216
            || self.max_output_tokens == 0
            || self.max_output_tokens >= self.context_window
        {
            return Err(Error::Usage(
                "invalid versioned local runtime descriptor".into(),
            ));
        }
        endpoint(&self.endpoint)?;
        for artifact in [
            &self.model_artifact,
            &self.chat_template,
            &self.runtime_owner.executable,
        ] {
            if !absolute(&artifact.path) || !hash_valid(&artifact.sha256) {
                return Err(Error::Usage(
                    "local artifacts require absolute paths and lowercase SHA-256".into(),
                ));
            }
        }
        if !absolute(&self.runtime_owner.pid_file) {
            return Err(Error::Usage(
                "local runtime owner requires an absolute PID file".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn validate_pair(&self, provider: &str, model: &str) -> Result<(), Error> {
        if provider != self.provider || model != self.model {
            return Err(Error::Custody(
                "local descriptor does not own the exact provider/model pair".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn digest(&self) -> Result<String, Error> {
        Ok(format!(
            "sha256:{:x}",
            Sha256::digest(serde_json::to_vec(self)?)
        ))
    }
}
pub(crate) fn load_descriptor(path: &Path) -> Result<LocalDescriptor, Error> {
    let file = std::fs::File::open(path)?;
    if file.metadata()?.len() > MAX_DESCRIPTOR {
        return Err(Error::Budget(
            "local runtime descriptor exceeds bound".into(),
        ));
    }
    let mut raw = Vec::new();
    file.take(MAX_DESCRIPTOR + 1).read_to_end(&mut raw)?;
    if raw.len() > MAX_DESCRIPTOR as usize {
        return Err(Error::Budget(
            "local runtime descriptor exceeds bound".into(),
        ));
    }
    let descriptor: LocalDescriptor = serde_json::from_slice(&raw)
        .map_err(|_| Error::Usage("invalid local runtime descriptor JSON".into()))?;
    descriptor.validate()?;
    Ok(descriptor)
}
pub(crate) fn validate_config(config: &Config) -> Result<(), Error> {
    match &config.local_runtime {
        Some(local) => {
            local.validate_pair(&config.provider, &config.model)?;
            if config.request_settings.transport == "websocket"
                || !matches!(config.thinking.as_str(), "" | "off")
            {
                return Err(Error::Usage(
                    "local runtime requires SSE and thinking off; template owns reasoning".into(),
                ));
            }
            if !config.auth_policy.is_default() {
                return Err(Error::Usage(
                    "local runtime has no cloud account policy".into(),
                ));
            }
            Ok(())
        }
        None if config.provider == LOCAL_PROVIDER => Err(Error::Usage(
            "ox-local requires an explicit local runtime descriptor".into(),
        )),
        None => Ok(()),
    }
}
pub(crate) fn permits_model(config: &Config, provider: &str, model: &str) -> bool {
    match &config.local_runtime {
        Some(local) => local.validate_pair(provider, model).is_ok(),
        None => provider != LOCAL_PROVIDER,
    }
}
pub(crate) fn compatibility(config: &Config) -> Result<Value, Error> {
    if let Some(local) = &config.local_runtime {
        Ok(
            json!({"schema":"oxv1.model-runtime-compatibility.v1","kind":"local",
        "descriptor":local,"descriptor_digest":local.digest()?}),
        )
    } else {
        Ok(
            json!({"schema":"oxv1.model-runtime-compatibility.v1","kind":"cloud","provider":config.provider,"model":config.model,
            "request_entry":"osox.native_stream_turn","adapter_revision":"5033636fa1e43042b97f820335c5f4662b9df921",
            "weights_authority":"remote_provider"}),
        )
    }
}

pub(crate) fn remote_child_identity(config:&Config)->Result<ox_host_wire::remote_child::Model,Error> {
    let hash=|value:&Value|->Result<String,Error>{Ok(format!("sha256:{:x}",Sha256::digest(serde_json::to_vec(value)?)))};
    if let Some(local)=&config.local_runtime {
        Ok(ox_host_wire::remote_child::Model::Local {
            runtime_digest:format!("sha256:{}",local.runtime_owner.executable.sha256),
            model_digest:hash(&json!({"schema":"ox.remote.local-model.v1","model":local.model,
                "protocol":local.protocol,"chat_template":local.chat_template.sha256}))?,
            tokenizer_digest:hash(&json!({"schema":"ox.remote.gguf-tokenizer.v1","artifact":local.model_artifact.sha256}))?,
            weights_digest:format!("sha256:{}",local.model_artifact.sha256),
            effect_profile_digest:hash(&json!({"schema":"ox.remote.local-effect-profile.v1","context_window":local.context_window,
                "max_output_tokens":local.max_output_tokens,"request_settings":config.request_settings}))?,
        })
    } else {
        Ok(ox_host_wire::remote_child::Model::Cloud {provider:config.provider.clone(),model:config.model.clone(),
            request_profile_digest:hash(&json!({"schema":"ox.remote.cloud-request-profile.v1",
                "compatibility":compatibility(config)?,"request_settings":config.request_settings}))?})
    }
}
pub(crate) fn capture(provider: &str, model: &str) -> Result<Option<LocalDescriptor>, Error> {
    let local = crate::host::worker::current().and_then(|config| config.local_runtime.clone());
    if let Some(local) = &local {
        local.validate_pair(provider, model)?;
    } else if provider == LOCAL_PROVIDER {
        return Err(Error::Custody(
            "local model request has no accepted descriptor".into(),
        ));
    }
    Ok(local)
}
#[derive(Clone, Copy, PartialEq, Eq)]
struct ArtifactStamp {
    dev: u64,
    inode: u64,
    bytes: u64,
    modified: i64,
    modified_ns: i64,
    changed: i64,
    changed_ns: i64,
}
fn artifact_stamp(metadata: &ox_native::Metadata) -> ArtifactStamp {
    use ox_native::MetadataExt;
    ArtifactStamp {
        dev: metadata.dev(),
        inode: metadata.ino(),
        bytes: metadata.len(),
        modified: metadata.mtime(),
        modified_ns: metadata.mtime_nsec(),
        changed: metadata.ctime(),
        changed_ns: metadata.ctime_nsec(),
    }
}
static VERIFIED_ARTIFACTS: std::sync::Mutex<
    std::collections::BTreeMap<(PathBuf, String), ArtifactStamp>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());
fn cached_artifacts_current(local: &LocalDescriptor) -> bool {
    let Ok(cache) = VERIFIED_ARTIFACTS.lock() else {
        return false;
    };
    [
        &local.model_artifact,
        &local.chat_template,
        &local.runtime_owner.executable,
    ]
    .into_iter()
    .all(|artifact| {
        let key = (artifact.path.clone(), artifact.sha256.clone());
        std::fs::canonicalize(&artifact.path).ok().as_ref() == Some(&artifact.path)
            && ox_native::metadata(&artifact.path)
                .ok()
                .is_some_and(|metadata| cache.get(&key) == Some(&artifact_stamp(&metadata)))
    })
}
fn hash_file(artifact: &Artifact) -> Result<Option<ArtifactStamp>, std::io::Error> {
    let mut file = std::fs::File::open(&artifact.path)?;
    let metadata = ox_native::file_metadata(&file)?;
    if !metadata.is_file() || metadata.len() > 512 * 1024 * 1024 * 1024 {
        return Ok(None);
    }
    let stamp = artifact_stamp(&metadata);
    let key = (artifact.path.clone(), artifact.sha256.clone());
    if VERIFIED_ARTIFACTS
        .lock()
        .ok()
        .is_some_and(|cache| cache.get(&key) == Some(&stamp))
    {
        return Ok(Some(stamp));
    }
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if Instant::now() > deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "local artifact hash time bound exceeded",
            ));
        }
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    let valid = format!("{:x}", hash.finalize()) == artifact.sha256;
    if valid {
        if let Ok(mut cache) = VERIFIED_ARTIFACTS.lock() {
            if cache.len() < 256 {
                cache.insert(key, stamp);
            }
        }
    }
    Ok(valid.then_some(stamp))
}
#[cfg(target_os = "macos")]
fn process_path(pid: u32) -> Option<PathBuf> {
    #[link(name = "proc")]
    unsafe extern "C" {
        fn proc_pidpath(
            pid: libc::c_int,
            buffer: *mut libc::c_void,
            buffersize: u32,
        ) -> libc::c_int;
    }
    let mut path = [0u8; 4096];
    let count = unsafe {
        proc_pidpath(
            i32::try_from(pid).ok()?,
            path.as_mut_ptr().cast(),
            path.len() as u32,
        )
    };
    if count <= 0 {
        return None;
    }
    let end = path.iter().position(|b| *b == 0)?;
    Some(PathBuf::from(std::str::from_utf8(&path[..end]).ok()?))
}
struct ProcessStart { wall_ns: u128, identity: u128 }

#[cfg(target_os = "macos")]
fn process_start(pid: u32) -> Option<ProcessStart> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let expected = std::mem::size_of::<libc::proc_bsdinfo>();
    let bytes = unsafe {
        libc::proc_pidinfo(
            i32::try_from(pid).ok()?,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            i32::try_from(expected).ok()?,
        )
    };
    if usize::try_from(bytes).ok() != Some(expected) {
        return None;
    }
    let info = unsafe { info.assume_init() };
    let wall_ns = u128::from(info.pbi_start_tvsec) * 1_000_000_000 + u128::from(info.pbi_start_tvusec) * 1_000;
    Some(ProcessStart { wall_ns, identity: wall_ns })
}
#[cfg(target_os = "linux")]
fn process_start(pid: u32) -> Option<ProcessStart> {
    let ticks = u128::from(linux_maps::process_start_ticks(pid).ok()?);
    let hz = u128::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
    if hz == 0 {
        return None;
    }
    let mut wall = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let mut boot = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut wall) } != 0
        || unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut boot) } != 0
    {
        return None;
    }
    let wall =
        u128::try_from(wall.tv_sec).ok()? * 1_000_000_000 + u128::try_from(wall.tv_nsec).ok()?;
    let boot =
        u128::try_from(boot.tv_sec).ok()? * 1_000_000_000 + u128::try_from(boot.tv_nsec).ok()?;
    Some(ProcessStart { wall_ns: wall.checked_sub(boot)? + ticks * 1_000_000_000 / hz, identity: ticks })
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn process_start(_pid: u32) -> Option<ProcessStart> {
    None
}
fn mapped_artifacts_predate_process(artifacts: &[(&Artifact, ArtifactStamp)], started_ns: u128) -> bool {
    artifacts.iter().all(|(_, stamp)| {
        u128::try_from(stamp.modified).ok().zip(u128::try_from(stamp.modified_ns).ok())
            .is_some_and(|(seconds, nanos)| seconds * 1_000_000_000 + nanos <= started_ns)
    })
}
#[cfg(target_os = "linux")]
fn process_path(pid: u32) -> Option<PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/exe")).ok()
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn process_path(_pid: u32) -> Option<PathBuf> {
    None
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[cfg(windows)]
fn lsof(_: &[&str]) -> std::io::Result<(std::process::ExitStatus, String)> {
    Err(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "native process observation unavailable",
    ))
}
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn lsof(args: &[&str]) -> std::io::Result<(std::process::ExitStatus, String)> {
    let executable = ["/usr/sbin/lsof", "/usr/bin/lsof"]
        .iter()
        .find(|p| Path::new(p).is_file())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "native process observation unavailable",
            )
        })?;
    let mut child = Command::new(executable)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let pid = child.id() as libc::id_t;
    let stdout = child.stdout.take().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let observe = move || -> std::io::Result<String> {
            let mut raw = String::new();
            stdout.take(65537).read_to_string(&mut raw)?;
            loop {
                let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
                if unsafe { libc::waitid(libc::P_PID, pid, info.as_mut_ptr(), libc::WEXITED | libc::WNOWAIT) } == 0 {
                    return Ok(raw);
                }
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted { return Err(error); }
            }
        };
        let output = std::thread::Builder::new().spawn_scoped(scope, move || {
            let _ = send.send(observe());
        }).and_then(|_| {
            receive.recv_timeout(Duration::from_millis(PROBE_MS))
                .map_err(|error| match error {
                    std::sync::mpsc::RecvTimeoutError::Timeout => std::io::Error::new(std::io::ErrorKind::TimedOut, "native process observation timed out"),
                    std::sync::mpsc::RecvTimeoutError::Disconnected => std::io::Error::other("native process observation ended"),
                })?
        });
        if output.is_err() { let _ = child.kill(); }
        let status = child.wait()?;
        Ok((status, output?))
    })
}
#[cfg(target_os = "macos")]
fn listener_owned(pid: u32, address: SocketAddr) -> Result<bool, std::io::Error> {
    Ok(macos_proc::listening(pid, address))
}
#[cfg(target_os = "linux")]
fn listener_owned(pid: u32, address: SocketAddr) -> Result<bool, std::io::Error> {
    Ok(linux_listener::listening(pid, address))
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn listener_owned(pid: u32, address: SocketAddr) -> Result<bool, std::io::Error> {
    let raw = match lsof(&["-nP", "-a", "-p", &pid.to_string(), &format!("-iTCP:{}", address.port()), "-sTCP:LISTEN", "-Fn"]) {
        Ok((_, raw)) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::TimedOut => return Ok(false),
        Err(error) => return Err(error),
    };
    if raw.len() > 65536 {
        return Ok(false);
    }
    Ok(raw.lines().any(|line| line == format!("n{address}")))
}
#[cfg(target_os = "linux")]
fn mapped_artifacts_at(pid: u32, start_ticks:u64, artifacts: &[(&Artifact, ArtifactStamp)]) -> Result<bool, std::io::Error> {
    let expected = artifacts
        .iter()
        .map(|(artifact, stamp)| {
            linux_maps::Identity {
                path: artifact.path.clone(),
                device_major: u64::from(libc::major(stamp.dev)),
                device_minor: u64::from(libc::minor(stamp.dev)),
                inode: stamp.inode,
            }
        })
        .collect::<Vec<_>>();
    linux_maps::mapped(pid, start_ticks, &expected)
}
#[cfg(target_os = "macos")]
fn mapped_artifacts_owned(pid: u32, artifacts: &[(&Artifact, ArtifactStamp)]) -> Result<bool, std::io::Error> {
    let expected = artifacts
        .iter()
        .map(|(artifact,stamp)| (artifact.path.to_string_lossy().into_owned(),stamp.inode))
        .collect::<Vec<_>>();
    macos_proc::mapped(pid, &expected)
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn mapped_artifacts_owned(pid: u32, artifacts: &[(&Artifact, ArtifactStamp)]) -> Result<bool, std::io::Error> {
    let (status, raw) = lsof(&["-nP", "-a", "-p", &pid.to_string(), "-Ffin"])?;
    if raw.len() > 65536 {
        return Err(std::io::Error::other("native map observation exceeded its bound"));
    }
    if !status.success() {
        return Err(std::io::Error::other("native map observation failed"));
    }
    let expected = artifacts
        .iter()
        .map(|(artifact,stamp)| (artifact.path.to_string_lossy().into_owned(),stamp.inode))
        .collect::<Vec<_>>();
    Ok(mapped_records_match(&raw, &expected))
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn mapped_records_match(raw: &str, expected: &[(String, u64)]) -> bool {
    let mut found = vec![false; expected.len()];
    let mut mapped = false;
    let mut inode = None;
    for line in raw.lines() {
        if let Some(fd) = line.strip_prefix('f') {
            mapped = matches!(fd, "txt" | "mem");
            inode = None;
        } else if let Some(value) = line.strip_prefix('i') {
            inode = value.parse::<u64>().ok();
        } else if let Some(path) = line.strip_prefix('n') {
            if mapped {
                for (index, (want_path, want_inode)) in expected.iter().enumerate() {
                    if path == want_path && inode == Some(*want_inode) {
                        found[index] = true;
                    }
                }
            }
        }
    }
    found.into_iter().all(|value| value)
}
thread_local! {
    static PROPS_SOCKET: std::cell::RefCell<Option<((SocketAddr, u32, u128), TcpStream)>> =
        const { std::cell::RefCell::new(None) };
}

fn props_headers(raw: &[u8]) -> Result<(Option<usize>, bool), ()> {
    let mut lines = std::str::from_utf8(raw).map_err(|_| ())?.lines();
    let mut persistent = match lines.next() {
        Some("HTTP/1.1 200 OK") => true,
        Some("HTTP/1.0 200 OK") => false,
        _ => return Err(()),
    };
    let mut length = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else { continue; };
        if name.eq_ignore_ascii_case("transfer-encoding") { return Err(()); }
        if name.eq_ignore_ascii_case("content-length") {
            let size = value.trim().parse::<usize>().map_err(|_| ())?;
            if size > MAX_PROPS || length.is_some_and(|previous| previous != size) { return Err(()); }
            length = Some(size);
        }
        if name.eq_ignore_ascii_case("connection")
            && value.split(',').any(|token| token.trim().eq_ignore_ascii_case("close")) {
            persistent = false;
        }
    }
    Ok((length, persistent && length.is_some()))
}

fn read_props(socket: &mut TcpStream, address: SocketAddr, deadline: Instant, answered: &mut bool)
    -> Result<(Value, bool), ()> {
    let remaining = || deadline.checked_duration_since(Instant::now()).ok_or(());
    socket.set_write_timeout(Some(remaining()?)).map_err(|_| ())?;
    socket.write_all(format!("GET /props HTTP/1.1\r\nHost: {address}\r\n\r\n").as_bytes()).map_err(|_| ())?;
    let mut raw = Vec::new();
    let mut head = None;
    let mut buf = [0u8; 4096];
    loop {
        socket.set_read_timeout(Some(remaining()?)).map_err(|_| ())?;
        let count = socket.read(&mut buf).map_err(|_| ())?;
        if count == 0 { break; }
        *answered = true;
        let scan = raw.len().saturating_sub(3);
        raw.extend_from_slice(&buf[..count]);
        if head.is_none() {
            if let Some(index) = raw[scan..].windows(4).position(|w| w == b"\r\n\r\n") {
                let split = scan + index;
                if split > 32768 { return Err(()); }
                let (length, persistent) = props_headers(&raw[..split])?;
                head = Some((split + 4, length, persistent));
            } else if raw.len() > 32771 {
                return Err(());
            }
        }
        if let Some((start, length, _)) = head {
            let size = raw.len() - start;
            if size > length.unwrap_or(MAX_PROPS) { return Err(()); }
            if Some(size) == length { break; }
        }
    }
    let (start, length, persistent) = head.ok_or(())?;
    let body = &raw[start..];
    if length.is_some_and(|size| size != body.len()) { return Err(()); }
    Ok((serde_json::from_slice(body).map_err(|_| ())?, persistent))
}

type LocalPeer = (SocketAddr,u32,u128);

fn props(peer: LocalPeer) -> Result<Value,()> {
    let address=peer.0;
    let mut idle=PROPS_SOCKET.with(|saved|saved.borrow_mut().take())
        .filter(|(owner,_)|*owner==peer).map(|(_,socket)|socket);
    loop {
        let reused = idle.is_some();
        let deadline = Instant::now() + Duration::from_millis(PROBE_MS);
        let mut socket = match idle.take() {
            Some(socket) => socket,
            None => TcpStream::connect_timeout(&address, deadline.checked_duration_since(Instant::now()).ok_or(())?).map_err(|_| ())?,
        };
        let mut answered = false;
        match read_props(&mut socket,address,deadline,&mut answered) {
            Ok((value, persistent)) => {
                if persistent { PROPS_SOCKET.with(|saved| *saved.borrow_mut() = Some((peer,socket))); }
                return Ok(value);
            }
            Err(()) if reused && !answered => continue,
            Err(()) => return Err(()),
        }
    }
}
fn local_peer(local: &LocalDescriptor) -> Result<LocalPeer, Readiness> {
    let verify = |artifact: &Artifact| hash_file(artifact)
        .map_err(|_| waiting(WaitReason::ModelArtifactUnavailable))?.ok_or_else(drift);
    let model = verify(&local.model_artifact)?;
    verify(&local.chat_template)?;
    let executable = verify(&local.runtime_owner.executable)?;
    let mapped = [(&local.model_artifact, model), (&local.runtime_owner.executable, executable)];
    let pid_raw = match std::fs::File::open(&local.runtime_owner.pid_file).and_then(|file| {
        let mut value = String::new();
        file.take(33).read_to_string(&mut value)?;
        Ok(value)
    }) {
        Ok(raw) => raw,
        Err(_) => return Err(waiting(WaitReason::LocalRuntimeUnavailable)),
    };
    let pid = match pid_raw
        .strip_suffix('\n')
        .unwrap_or(&pid_raw)
        .parse::<u32>()
    {
        Ok(pid) if pid > 0 && pid_raw.len() <= 32 => pid,
        _ => return Err(waiting(WaitReason::LocalRuntimeUnavailable)),
    };
    let Some(path) = process_path(pid) else {
        return Err(waiting(WaitReason::LocalRuntimeUnavailable));
    };
    if std::fs::canonicalize(path).ok().as_ref() != Some(&local.runtime_owner.executable.path) {
        return Err(drift());
    }
    let Some(start) = process_start(pid) else {
        return Err(waiting(WaitReason::LocalRuntimeUnavailable));
    };
    if !mapped_artifacts_predate_process(&mapped, start.wall_ns) {
        return Err(drift());
    }
    let observation_error = |error: std::io::Error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            Readiness::Blocked { reason: WaitReason::UnsupportedRuntime, detail: None }
        } else { waiting(WaitReason::LocalRuntimeUnavailable) }
    };
    #[cfg(target_os="linux")]
    let observed=mapped_artifacts_at(pid,u64::try_from(start.identity).map_err(|_|drift())?,&mapped);
    #[cfg(not(target_os="linux"))]
    let observed=mapped_artifacts_owned(pid,&mapped);
    if !observed.map_err(observation_error)? { return Err(drift()); }
    let address = endpoint(&local.endpoint).map_err(|_| drift())?;
    if !listener_owned(pid, address).map_err(observation_error)? {
        return Err(waiting(WaitReason::LocalRuntimeUnavailable));
    }
    Ok((address,pid,start.identity))
}

pub(crate) struct PreparedPeer(std::sync::mpsc::Receiver<(LocalDescriptor, Result<LocalPeer, Readiness>)>);

struct ObservedProperties {
    peer: LocalPeer,
    result: Result<(), Readiness>,
    started: Instant,
}

pub(crate) struct LocalObservation(std::sync::mpsc::Receiver<Option<ObservedProperties>>);

impl PreparedPeer {
    pub(crate) fn start(local: LocalDescriptor) -> Option<Self> {
        crate::host::worker_io::prepare(move || {
            let peer = local_peer(&local);
            (local, peer)
        }).map(Self)
    }

    pub(crate) fn properties(self) -> Option<LocalObservation> {
        crate::host::worker_io::prepare(move || {
            let (local, peer) = self.0.recv().ok()?;
            let peer = peer.ok()?;
            let started = Instant::now();
            let result = confirm_properties(&local, peer);
            Some(ObservedProperties {peer, result, started})
        }).map(LocalObservation)
    }
}

fn confirm_properties(local: &LocalDescriptor, peer: LocalPeer) -> Result<(),Readiness> {
    let observed=props(peer).map_err(|_| waiting(WaitReason::LocalRuntimeUnavailable))?;
    if observed["model_alias"].as_str() != Some(local.model.as_str()) {
        return Err(drift());
    }
    let observed_path = observed["default_generation_settings"]["model_path"]
        .as_str()
        .or_else(|| observed["model_path"].as_str());
    if observed_path
        .and_then(|path| std::fs::canonicalize(path).ok())
        .as_ref()
        != Some(&local.model_artifact.path)
    {
        return Err(drift());
    }
    let Some(template) = observed["chat_template"].as_str() else {
        return Err(drift());
    };
    if format!("{:x}", Sha256::digest(template.as_bytes())) != local.chat_template.sha256 {
        return Err(drift());
    }
    Ok(())
}

fn verified_local_peer(local: &LocalDescriptor) -> Result<LocalPeer,Readiness> {
    let peer = local_peer(local)?;
    confirm_properties(local,peer)?;
    Ok(peer)
}

pub(crate) fn init(db: &rusqlite::Connection) -> Result<(), Error> {
    if db.execute_batch(
        "CREATE TABLE IF NOT EXISTS host_model_readiness(
        identity TEXT PRIMARY KEY,provider TEXT NOT NULL,model TEXT NOT NULL,
        observation TEXT NOT NULL,observed_at_ms INTEGER NOT NULL,
        next_probe_ms INTEGER,retry_count INTEGER NOT NULL)",
    ).is_err() { cache_unavailable(); }
    Ok(())
}
fn unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn observation_identity(config: &Config) -> Result<String, Error> {
    Ok(format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(
            &json!({"provider":config.provider,"model":config.model,
        "local_runtime":config.local_runtime,"auth_policy":config.auth_policy})
        )?)
    ))
}
pub(crate) fn observe(db: &rusqlite::Connection, config: &Config) -> Result<Readiness, Error> {
    observe_with(db, config, unix_ms(), || readiness(config))
}
fn observe_with(
    db: &rusqlite::Connection,
    config: &Config,
    now: i64,
    probe: impl FnOnce() -> Readiness,
) -> Result<Readiness, Error> {
    let context = observation_scope::capture(db, config)?;
    observe_with_context(db, config, now, &context, probe)
}
fn observe_with_context(
    db: &rusqlite::Connection,
    config: &Config,
    now: i64,
    context: &observation_scope::Context,
    probe: impl FnOnce() -> Readiness,
) -> Result<Readiness, Error> {
    use rusqlite::OptionalExtension;
    let identity = observation_identity(config)?;
    let existing: Option<(String, Option<i64>, u32)> = db
        .query_row(
            "SELECT CASE WHEN typeof(observation)='text' THEN observation ELSE '' END,next_probe_ms,retry_count FROM host_model_readiness
        WHERE identity=?1",
            [&identity],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional().unwrap_or_else(|_| { cache_unavailable(); None });
    let mut count = 0u32;
    if let Some((raw, next, previous)) = existing {
        let cached = if previous > 1_000_000 {
            cache_unavailable(); None
        } else {
            observation_scope::decode(&raw, context).unwrap_or_else(|_| { cache_unavailable(); None })
        };
        if let Some(cached) = cached {
            match &cached {
                Readiness::Ready
                    if next.is_some_and(|next| next > now && next.saturating_sub(now) <= 1_000)
                        && config
                            .local_runtime
                            .as_ref()
                            .is_none_or(cached_artifacts_current) =>
                {
                    return Ok(cached);
                }
                Readiness::Waiting { .. }
                    if next
                        .is_some_and(|next| next > now && next.saturating_sub(now) <= 60_000) =>
                {
                    return Ok(cached);
                }
                _ => count = previous,
            }
        }
    }
    let mut observed = probe();
    let (next, new_count) = match &mut observed {
        Readiness::Ready => (Some(now.saturating_add(1_000)), 0),
        Readiness::Blocked { .. } => (None, count),
        Readiness::Waiting { retry_after_ms, .. } => {
            *retry_after_ms = 5_000u64.saturating_mul(1u64 << count.min(4)).min(60_000);
            (
                Some(now.saturating_add(*retry_after_ms as i64)),
                count.saturating_add(1).min(1_000_000),
            )
        }
    };
    let persisted = (|| -> Result<(), Error> {
        let encoded = observation_scope::encode(context, &observed)?;
        let tx = db.unchecked_transaction()?;
        tx.execute("DELETE FROM host_model_readiness WHERE identity<>?1 AND identity NOT IN
            (SELECT identity FROM host_model_readiness WHERE identity<>?1 ORDER BY observed_at_ms DESC,identity LIMIT 255)", [&identity])?;
        tx.execute("INSERT INTO host_model_readiness(identity,provider,model,observation,observed_at_ms,next_probe_ms,retry_count)
        VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(identity) DO UPDATE SET observation=excluded.observation,
        observed_at_ms=excluded.observed_at_ms,next_probe_ms=excluded.next_probe_ms,retry_count=excluded.retry_count",
        rusqlite::params![identity,config.provider,config.model,encoded,now,next,new_count])?;
        tx.commit()?;
        Ok(())
    })();
    if persisted.is_err() { cache_unavailable(); }
    Ok(observed)
}
pub(crate) fn cached_readiness(db: &rusqlite::Connection) -> Result<Value, Error> {
    let projection = (|| -> Result<Value, Error> {
    #[cfg(target_os = "linux")]
    let boots = observation_scope::current_boots(db)?;
    #[cfg(not(target_os = "linux"))]
    let boots = None;
        cached_readiness_with_scope(db, cfg!(target_os = "linux"), boots.as_ref())
    })();
    Ok(projection.unwrap_or_else(|_| json!({"schema":"oxv1.cached-model-readiness.v1",
        "observations":[],"truncated":false,"partial":true,"unavailable":true,
        "error":"model_readiness_cache_unavailable"})))
}
fn cached_readiness_with_scope(
    db: &rusqlite::Connection,
    filter_local: bool,
    boots: Option<&(String, String)>,
) -> Result<Value, Error> {
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='host_model_readiness')",[],|r|r.get(0))?;
    if !exists {
        return Ok(
            json!({"schema":"oxv1.cached-model-readiness.v1","observations":[],"truncated":false,
                "partial":true,"unavailable":true,"error":"model_readiness_cache_not_initialized"}),
        );
    }
    let mut statement=db.prepare("SELECT CASE WHEN typeof(identity)='text' THEN identity ELSE '' END,CASE WHEN typeof(provider)='text' THEN provider ELSE '' END,CASE WHEN typeof(model)='text' THEN model ELSE '' END,CASE WHEN typeof(observation)='text' THEN observation ELSE '' END,observed_at_ms,next_probe_ms FROM host_model_readiness
        WHERE ?2=0 OR provider<>?1 OR CASE WHEN typeof(observation)='text' THEN CASE WHEN json_valid(observation) THEN
        json_extract(observation,'$.schema')=?3 AND json_extract(observation,'$.scope.verifier_abi')=?4 AND
        json_extract(observation,'$.scope.os_boot')=?5 AND json_extract(observation,'$.scope.host_boot')=?6
        ELSE 0 END ELSE 0 END ORDER BY observed_at_ms DESC LIMIT 129")?;
    let (os, host) = boots
        .map(|(os, host)| (os.as_str(), host.as_str()))
        .unwrap_or(("", ""));
    let rows = statement.query_map(
        rusqlite::params![
            LOCAL_PROVIDER,
            filter_local,
            observation_scope::SCHEMA,
            observation_scope::ABI,
            os,
            host
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
            ))
        },
    )?;
    let mut observations = Vec::new();
    let mut truncated = false;
    let mut skipped = 0usize;
    for (index, row) in rows.enumerate() {
        if index == 128 {
            truncated = true;
            break;
        }
        let (identity, provider, model, raw, observed, next) = match row {
            Ok(row) => row,
            Err(_) => { skipped += 1; continue; }
        };
        if identity.is_empty()
            || provider.is_empty()
            || model.is_empty()
        {
            skipped += 1; continue;
        }
        let readiness = if filter_local && provider == LOCAL_PROVIDER {
            observation_scope::project(&raw, boots.map(|(os, host)| (os.as_str(), host.as_str())))
        } else {
            serde_json::from_str(&raw)
                .map_err(|_| Error::Custody("cached readiness observation is malformed".into()))
        };
        let readiness = match readiness { Ok(readiness) => readiness, Err(_) => { skipped += 1; continue; } };
        observations.push(json!({"identity":identity,"provider":provider,"model":model,"readiness":readiness,"observed_at_ms":observed,"next_probe_ms":next}));
    }
    Ok(
        json!({"schema":"oxv1.cached-model-readiness.v1","observations":observations,"truncated":truncated,
            "partial":skipped>0 || truncated,"skipped":skipped,"unavailable":false}),
    )
}

pub(crate) fn readiness(config: &Config) -> Readiness {
    if let Some(local) = &config.local_runtime {
        return verified_local_peer(local).map_or_else(|readiness| readiness, |_| Readiness::Ready);
    }
    if config.provider == "amazon-bedrock" {
        return match monolex_auth::probe_for_request(&config.provider) {
            Ok(Some(_)) => Readiness::Ready,
            _ => waiting(WaitReason::AuthUnavailable),
        };
    }
    match monolex_auth::probe_dispatch_ticket(&config.provider) {
        Ok(Some(ticket)) if config.auth_policy.check(&ticket).is_ok() => Readiness::Ready,
        _ => waiting(WaitReason::AuthUnavailable),
    }
}
pub(crate) struct LocalDispatch<'a> {
    descriptor: &'a LocalDescriptor,
    peer: Option<(SocketAddr, u32, u128)>,
    properties: Option<LocalObservation>,
    pending: Option<std::sync::Arc<crate::journal::PendingAttempt>>,
}

impl<'a> LocalDispatch<'a> {
    pub(crate) fn new(descriptor: &'a LocalDescriptor) -> Self {
        Self {
            descriptor,
            peer: None,
            properties: None,
            pending: None,
        }
    }

    pub(crate) fn with_pending(mut self, pending: Option<std::sync::Arc<crate::journal::PendingAttempt>>) -> Self {
        self.pending = pending;
        self
    }

    fn confirm(&mut self) -> Result<(SocketAddr, u32, u128), Readiness> {
        if let Some(peer) = self.peer { return Ok(peer); }
        let observed = self.properties.take().and_then(|query|query.0.recv().ok().flatten());
        let peer = local_peer(self.descriptor)?;
        match observed {
            Some(check) if check.peer==peer && check.started.elapsed()<Duration::from_millis(PROBE_MS) => check.result?,
            _ => confirm_properties(self.descriptor,peer)?,
        }
        self.peer=Some(peer);
        Ok(peer)
    }

    pub(crate) fn with_properties(mut self, properties: Option<LocalObservation>) -> Self {
        self.properties=properties;
        self
    }
}

pub(crate) fn prepare_request_runtime(
    request: &ModelRequest,
) -> Result<Option<LocalDispatch<'_>>, Readiness> {
    if let Some(local) = &request.local_runtime {
        if local
            .validate_pair(&request.provider, &request.model)
            .is_err()
        {
            return Err(drift());
        }
        let mut dispatch = LocalDispatch::new(local);
        dispatch.confirm()?;
        return Ok(Some(dispatch));
    }
    if request.provider == LOCAL_PROVIDER {
        return Err(drift());
    }
    Ok(None)
}
pub(crate) fn stream_local(
    mut dispatch: LocalDispatch<'_>,
    session: &str,
    messages: &[monolex_ai::LlmMsg],
    tools: &[monolex_ai::ToolSpec],
    attempt: Option<&str>,
    mut context: monolex_ai::execution::ExecutionContext,
    mut on_event: impl FnMut(&monolex_ai::StreamEvent),
) -> Result<monolex_ai::AssistantTurn, Error> {
    let (address, pid, birth) = dispatch.confirm().map_err(Error::Dependency)?;
    let local = dispatch.descriptor;
    crate::journal::auth_dispatch::bind_local(local, attempt, dispatch.pending.as_deref())?;
    context.policy.idle_timeout = Some(Duration::from_millis(PROBE_MS.max(60_000)));
    context = context.with_direct_http_peer(format!("{address}/{pid}/{birth}"));
    let prepared = monolex_ai::runtime_turn::PreparedTurn {
        origin: monolex_ai::ProviderOrigin::new(
            &local.provider,
            &local.model,
            monolex_ai::Api::OpenaiCompletions,
        ),
        base_url: local.endpoint.clone(),
        catalog: None,
        thinking: None,
        codex_thinking_levels: None,
        max_output_tokens: Some(local.max_output_tokens),
        session_id: Some(session.into()),
        anthropic_options: None,
        anthropic_endpoint: None,
        websocket: false,
    };
    let envelope = local_envelope(&local.provider);
    if let (Some(pending), Some(worker)) = (dispatch.pending, crate::host::worker::current()) {
        let result = prepared.stream_blocking(&envelope, messages, tools, context.clone(), &mut on_event);
        if !matches!(&result, Err(monolex_ai::Error::Limited(reason)) if reason.starts_with("provider raw backing:"))
            || !pending.release_request_memory(&worker.root)?
        {
            return result.map_err(Error::from);
        }
    }
    prepared
        .stream_blocking(&envelope, messages, tools, context, on_event)
        .map_err(Error::from)
}

fn local_envelope(provider: &str) -> monolex_auth::RequestAuth {
    monolex_auth::RequestAuth {
        provider_id: provider.to_owned(),
        source: monolex_auth::AuthSource::DefaultCredential {
            name: "local_unauthenticated_transport".into(),
        },
        kind: monolex_auth::CredentialKind::Ambient,
        scheme: monolex_auth::AuthScheme::Bearer,
        secret: None,
        headers: Default::default(),
        base_url: None,
        ambient: None,
        refresh_required: false,
    }
}

