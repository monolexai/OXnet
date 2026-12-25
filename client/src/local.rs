use crate::{err, host_process::{hung, outlast, HostProcess, Stopping}, wire::Wire, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use ox_native::{DirBuilderExt, MetadataExt, OpenOptionsExt};
#[cfg(unix)]
use std::os::unix::{io::AsRawFd, net::UnixStream, process::CommandExt};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};
pub fn private_dir(path: &Path) -> Result<()> {
    if !path.is_absolute(){return Err(err("private directory path must be absolute"));}
    if !path.exists() {
        let mut b = DirBuilder::new();
        b.recursive(true).mode(0o700);
        b.create(path)?;
    }
    if !fs::metadata(path)?.file_type().is_dir() {
        return Err(err(format!("not a directory: {}", path.display())));
    }
    Ok(())
}

pub fn read(path: &Path) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}
pub fn write(path: &Path, value: &Value) -> Result<()> {
    let tmp = path.with_extension(uuid::Uuid::new_v4().to_string());
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?
        .write_all(&serde_json::to_vec(value)?)?;
    Ok(fs::rename(tmp, path)?)
}
pub fn update_pending(path: &Path, session: &str, next: Option<&str>) -> Result<()> {
    let _guard = Lock::acquire(&path.with_extension("lock"))?;
    let old = match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => json!({"version":1,"session":session,"pending":null}),
        Err(e) => return Err(e.into()),
    };
    if old["session"] != session {
        return Ok(());
    }
    if next.is_none() && old["pending"].is_null() {
        return Ok(());
    }
    let mut updated=old;
    updated["pending"]=json!(next);
    write(path, &updated)
}
thread_local! {static HELD: std::cell::RefCell<Vec<(u64, u64)>> = const { std::cell::RefCell::new(Vec::new()) };}
pub struct Lock(File, Option<(u64, u64)>);
impl Lock {
    pub fn acquire(path: &Path) -> Result<Self> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        let m = ox_native::file_metadata(&f)?;
        let key = (m.dev(), m.ino());
        if HELD.with(|held| held.borrow().contains(&key)) {
            return Ok(Self(f, None));
        }
        #[cfg(windows)]
        f.lock().map_err(|_| err("the control record lock could not be taken"))?;
        #[cfg(unix)]
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } != 0 {
            return Err(err("the control record lock could not be taken"));
        }
        HELD.with(|held| held.borrow_mut().push(key));
        Ok(Self(f, Some(key)))
    }
}
impl Drop for Lock {
    fn drop(&mut self) {
        let Some(key) = self.1 else { return };
        HELD.with(|held| held.borrow_mut().retain(|k| *k != key));
        #[cfg(windows)]
        let _ = self.0.unlock();
        #[cfg(unix)]
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}
fn own_place(home: &Path) -> Option<PathBuf> {
    let usual = home.join(".ox");
    ["OX_CODING_AGENT_SESSION_DIR", "OX_CODING_AGENT_DIR", "OX_HOME"].into_iter()
        .filter_map(|name| std::env::var_os(name).filter(|value| !value.is_empty()))
        .filter_map(|place| std::path::absolute(place).ok())
        .find(|place| *place != usual && *place != usual.join("sessions"))
        .map(|place| place.join("host"))
}
pub fn root() -> Result<PathBuf> {
    if let Some(root) = ox_native::setting("HOST_ROOT") { return Ok(root.into()); }
    let home = PathBuf::from(ox_native::home().ok_or_else(|| err("HOME missing"))?);
    let own = if cfg!(feature = "whole") { own_place(&home) } else { None };
    Ok(own.unwrap_or_else(|| ox_native::store(&home)))
}
pub(crate) fn program_name(name: &str) -> String {
    format!("{name}{}", std::env::consts::EXE_SUFFIX)
}
pub(crate) fn adjacent_runtime(bins: &Path) -> PathBuf {
    if cfg!(feature = "whole") {
        if let Ok(own) = std::env::current_exe() { return own; }
    }
    ["oxnet-runtime", "oxv1-runtime"].into_iter().map(|name| bins.join(program_name(name))).find(|beside| beside.is_file())
        .or_else(|| installed("ox-runtime")).or_else(|| installed("oxnet-runtime"))
        .unwrap_or_else(|| bins.join(program_name("ox-runtime")))
}
fn installed(name: &str) -> Option<PathBuf> {
    let program = PathBuf::from(ox_native::home()?).join(".openclis/bin").join(program_name(name));
    program.is_file().then_some(program)
}
fn version(program: &Path) -> Option<Vec<u64>> {
    let output = ox_native::quiet(Command::new(program).arg("--version")).stdin(Stdio::null()).stderr(Stdio::null()).output().ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    text.split_whitespace().find_map(|word| word.split('.').map(|part| part.parse().ok()).collect::<Option<Vec<u64>>>().filter(|parts| parts.len() == 3))
}
pub(crate) fn newer(selected: &Path, running: &Path) -> bool {
    match (version(selected), version(running)) {
        (Some(selected), Some(running)) => selected > running,
        _ => true,
    }
}
pub fn profile(root: &Path, cwd: &Path) -> PathBuf {
    root.join("clients").join(format!(
        "{:x}.json",
        Sha256::digest(cwd.as_os_str().as_encoded_bytes())
    ))
}
fn parse_worker_executor(value:Option<&str>)->Result<Option<&'static str>> {
    match value {
        None=>Ok(None),Some("in_process")=>Ok(Some("in_process")),Some("subprocess")=>Ok(Some("subprocess")),
        _=>Err(err("OX_WORKER_EXECUTOR must be in_process or subprocess")),
    }
}
pub(crate) fn selected_worker_executor()->Result<Option<&'static str>> {
    parse_worker_executor(ox_native::setting("WORKER_EXECUTOR").as_ref().map(|value|value.to_str().unwrap_or_default()))
}
fn manual_host_command(runtime: &Path, root: &Path, socket: &Path, context: &Value,
    fresh: Option<&ox_host_wire::fresh::Descriptor>, model: Option<&str>, executor: Option<&str>) -> Result<Command> {
    let mut command = Command::new(runtime);
    command.current_dir(root).arg("host").arg("--root").arg(root).arg("--socket").arg(socket)
        .args(["--workers", "2"]);
    crate::auth::clear_invocation(&mut command);
    crate::auth::bind_context(&mut command, context);
    for key in ["MONOLEX_PTY_SESSION", "MONOLEX_PTY_DAEMON_BOOT_ID", "MONOLEX_PTY_SESSION_GENERATION"].into_iter().chain(crate::limits::variables()) {
        command.env_remove(key);
    }
    if let Some(model) = model { command.arg("--model").arg(model); }
    if let Some(executor) = executor { command.arg("--worker-executor").arg(executor); }
    if let Some(descriptor) = fresh {
        let settings = &descriptor.settings;
        command.env("OX_CODING_AGENT_DIR", &settings.agent_dir)
            .env("OXV1_RUNTIME_ROOT", &settings.session_dir)
            .arg("--provider").arg(&settings.provider);
        if let Some(thinking) = &settings.thinking { command.arg("--thinking").arg(thinking); }
    }
    Ok(command)
}

#[cfg(windows)]
fn start_manual_host(mut command: Command, ready: &Path, errors: &Path) -> Result<Option<HostProcess>> {
    let log = |path: &Path| OpenOptions::new().write(true).create_new(true).open(path);
    command.stdin(Stdio::null()).stdout(log(ready)?).stderr(log(errors)?);
    Ok(i32::try_from(ox_native::spawn_detached(&mut command)?.id()).ok().and_then(HostProcess::of))
}

#[cfg(unix)]
fn start_manual_host(mut command: Command, ready: &Path, errors: &Path) -> Result<Option<HostProcess>> {
    let log = |path: &Path| OpenOptions::new().write(true).create_new(true).mode(0o600).open(path);
    command.stdin(Stdio::null()).stdout(log(ready)?).stderr(log(errors)?);
    let (mut launched, tell) = UnixStream::pair()?;
    let told = tell.as_raw_fd();
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() == -1 { return Err(std::io::Error::last_os_error()); }
            match libc::fork() {
                -1 => return Err(std::io::Error::last_os_error()),
                0 => { libc::umask(0o077); }
                _ => libc::_exit(0),
            }
            let pid = libc::getpid().to_ne_bytes();
            if libc::write(told, pid.as_ptr().cast(), pid.len()) < 0 { return Err(std::io::Error::last_os_error()); }
            Ok(())
        });
    }
    let status = command.status()?;
    if !status.success() { return Err(err(format!("manual Host launcher exited with {status}"))); }
    drop(tell);
    let mut pid = [0; 4];
    launched.read_exact(&mut pid)?;
    Ok(HostProcess::of(i32::from_ne_bytes(pid)))
}
pub(crate) fn inside(root: &Path, stored: &str) -> PathBuf {
    root.join(Path::new(stored).file_name().unwrap_or_default())
}
pub(crate) fn ready(root: &Path, record: &Value) -> Result<Value> {
    ready_hello(root, record).map(|(value, _)| value)
}
fn ready_hello(root: &Path, record: &Value) -> Result<(Value, Value)> {
    let path = inside(root, record["ready"].as_str().ok_or_else(|| err("ready path missing"))?);
    let mut value = read(&path)?;
    let socket = inside(root, value["socket"].as_str().ok_or_else(|| err("socket missing"))?);
    let hello = Wire::connect(&socket)?.call(json!({"type":"hello"}))?;
    value["socket"] = json!(socket);
    value["boot"] = hello["boot"].clone();
    if !hello["pid"].is_null() && hello["pid"] != value["pid"] {
        value["pid"] = hello["pid"].clone();
        value["birth"] = Value::Null;
    }
    if hello["stopping"] == true {
        return Err(Box::new(Stopping));
    }
    Ok((value, hello))
}
const FOLLOW_STOP: Duration = Duration::from_secs(20);
pub(crate) fn process_image(pid: i32) -> Option<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::OsStringExt;
        let mut buffer = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
        let length = unsafe { libc::proc_pidpath(pid, buffer.as_mut_ptr().cast(), buffer.len() as u32) };
        if length <= 0 {
            return None;
        }
        buffer.truncate(length as usize);
        Some(PathBuf::from(std::ffi::OsString::from_vec(buffer)))
    }
    #[cfg(windows)]
    {
        ox_native::process_image(u32::try_from(pid).ok()?)
    }
    #[cfg(target_os = "linux")]
    {
        fs::read_link(format!("/proc/{pid}/exe")).ok()
    }
}
fn zero(value: &Value) -> bool {
    value.as_u64() == Some(0)
}
pub(crate) fn at_rest(hello: &Value) -> bool {
    hello["stopping"] == false
        && hello["at_rest"] != false
        && ["active", "pending", "uncertain"].iter().all(|key| zero(&hello["residency"][*key]))
        && ["pending_write", "task", "approval", "checkpoint"].iter().all(|key| zero(&hello["residency_pins"][*key]))
        && hello["capabilities"].as_array().is_some_and(|names| names.iter().any(|name| name == "host_stop"))
}
pub(crate) fn idle(hello: &Value) -> bool {
    at_rest(hello) && zero(&hello["residency"]["resident"]) && hello["connections"].as_u64().is_some_and(|n| n <= 1)
}
#[derive(Debug, PartialEq)]
pub(crate) enum Standing {
    Current,
    Superseded { image: PathBuf, selected: PathBuf },
    Unknown,
}
pub(crate) fn standing(ready: &Value, hello: &Value, bins: &Path) -> Standing {
    let Some(pid) = ready["pid"].as_u64().filter(|pid| *pid > 1 && hello["pid"].as_u64() == Some(*pid))
        .and_then(|pid| i32::try_from(pid).ok()) else { return Standing::Unknown };
    let Some(image) = process_image(pid).map(|image| ox_native::canonicalize(&image).unwrap_or(image)) else {
        return Standing::Unknown;
    };
    let Ok(selected) = ox_native::canonicalize(adjacent_runtime(bins)) else { return Standing::Unknown };
    if image == selected || !newer(&selected, &image) {
        return Standing::Current;
    }
    Standing::Superseded { image, selected }
}
pub(crate) fn follow(root: &Path, bins: &Path, timeout: Duration) -> Result<Value> {
    if crate::resident_service::owns(root)? {
        return crate::resident_service::follow_with_timeout(root, bins, false, timeout);
    }
    let active = root.join("host.json");
    if root.join("launch-intent.json").exists() {
        return Ok(json!({"state":"launching","root":root}));
    }
    if !active.exists() {
        return Ok(json!({"state":"not_started","root":root}));
    }
    let Ok((value, hello)) = ready_hello(root, &read(&active)?) else {
        return Ok(json!({"state":"not_running","root":root}));
    };
    Ok(match standing(&value, &hello, bins) {
        Standing::Current => json!({"state":"current","root":root,"pid":value["pid"]}),
        Standing::Unknown => json!({"state":"unknown","root":root,"pid":value["pid"]}),
        Standing::Superseded { image, selected } if !idle(&hello) => {
            json!({"state":"busy","root":root,"pid":value["pid"],"image":image,"selected":selected})
        }
        Standing::Superseded { image, selected } => {
            crate::management::stop(root, timeout)?;
            json!({"state":"stopped","root":root,"pid":value["pid"],"image":image,"selected":selected})
        }
    })
}
pub(crate) fn live_socket(root: &Path) -> Result<PathBuf> {
    if let Some(socket) = crate::resident_service::endpoint(root)? { return Ok(socket); }
    let record = read(&root.join("host.json")).map_err(|_| {
        err(format!(
            "the service of OX does not run under {}: start it with `ox start`, or name its socket with OX_HOST_SOCKET",
            root.display()
        ))
    })?;
    let value = ready(root, &record)?;
    Ok(PathBuf::from(
        value["socket"].as_str().ok_or_else(|| err("socket missing"))?,
    ))
}
pub fn ensure_host(root: &Path, bins: &Path) -> Result<Value> {
    selected_worker_executor()?;
    crate::resident_service::follow_when_idle(root, bins);
    if let Some(ready) = crate::resident_service::available(root)? {
        return Ok(ready);
    }
    private_dir(root)?;
    let _lock = Lock::acquire(&root.join("launch.lock"))?;
    ensure_host_locked(root, bins)
}
fn ensure_fresh_host(root:&Path,bins:&Path,descriptor:&ox_host_wire::fresh::Descriptor)->Result<Value> {
    private_dir(root)?;
    let _guard=Lock::acquire(&root.join("launch.lock"))?;
    ensure_host_scoped(root,bins,Some(descriptor))
}
pub(crate) fn ensure_host_locked(root: &Path, bins: &Path) -> Result<Value> {
    ensure_host_scoped(root,bins,None)
}
fn launch_ready(root: &Path, record: &Value, socket: &Path) -> Result<Value> {
    match ready(root, record) {
        Ok(value) => return Ok(value),
        Err(error) if hung(error.as_ref()).is_some() => return Err(error),
        Err(_) => {}
    }
    let mut value = existing_host(socket)?;
    if let Some(pid) = value["pid"].as_u64().and_then(|n| u32::try_from(n).ok()) {
        value["birth"] = json!(crate::process_identity::sample(pid).ok());
    }
    let path = inside(root, record["ready"].as_str().ok_or_else(|| err("launch readiness path missing"))?);
    write(&path, &value)?;
    Ok(value)
}
fn ensure_host_scoped(root:&Path,bins:&Path,fresh:Option<&ox_host_wire::fresh::Descriptor>)->Result<Value> {
    if let Some(ready) = crate::resident_service::available(root)? {
        return Ok(ready);
    }
    let requested=selected_worker_executor()?;
    let active = root.join("host.json");
    let intent = root.join("launch-intent.json");
    if let Ok(record) = read(&active) {
        match ready_hello(root, &record) {
            Ok((value, hello)) => {
                if !at_rest(&hello) || !matches!(standing(&value, &hello, bins), Standing::Superseded { .. })
                    || !crate::management::step_down(root, FOLLOW_STOP)? {
                    return Ok(value);
                }
            }
            Err(error) => {
                let old = read(&inside(root, record["ready"].as_str().unwrap_or(""))).ok();
                if let Some(value) = outlast(error, old, || ready(root, &record)) {
                    return Ok(value);
                }
            }
        }
    }
    let id = uuid::Uuid::new_v4().simple().to_string();
    let mut socket = read(&active).ok().and_then(|last| last["socket"].as_str().map(PathBuf::from))
        .filter(|last| last.parent() == Some(root) && matches!(crate::resident_service::endpoint_held(last), Ok(false)))
        .unwrap_or_else(|| root.join(format!("h-{}.sock", &id[..8])));
    if let Ok(record) = read(&intent) {
        let log = record["ready"].as_str().map(Path::new).filter(|path| path.parent() == Some(root));
        if let Some(path) = record["socket"].as_str().map(Path::new).filter(|path| path.parent() == Some(root)) {
            socket = path.to_owned();
        } else if let Some(attempt) = log.and_then(Path::file_stem).and_then(|s|s.to_str())
            .and_then(|s|s.strip_prefix("ready-")).and_then(|s|uuid::Uuid::parse_str(s).ok()) {
            socket = root.join(format!("h-{}.sock", &attempt.simple().to_string()[..8]));
        }
        match launch_ready(root, &record, &socket) {
            Ok(value) => {
                write(&active, &record)?;
                fs::remove_file(&intent)?;
                return Ok(value);
            }
            Err(error) => if let Some(host) = hung(error.as_ref()) { host.end(); },
        }
    }
    let log = root.join(format!("ready-{id}.jsonl"));
    let runtime = adjacent_runtime(bins);
    if !runtime.is_file() {
        return Err(err("the engine of OX is missing. Install it with: openclis install ox-runtime"));
    }
    let context=match fresh {Some(d)=>json!({"version":1,"backend":"file","auth_path":d.settings.auth_dir.join("auth.json")}),None=>Value::Null};
    let model=fresh.map(|d|d.settings.model.clone()).or_else(||["OXV1_MODEL","OX_HOST_MODEL"].into_iter().find_map(|name|std::env::var(name).ok().filter(|model|!model.is_empty())));
    let errors = root.join(format!("host-{id}.log"));
    let command = manual_host_command(&runtime, root, &socket, &context, fresh, model.as_deref(), requested)?;
    let record = json!({"ready":log,"socket":socket});
    write(&intent, &record)?;
    let host = start_manual_host(command, &log, &errors)?;
    loop {
        let running = host.as_ref().is_some_and(HostProcess::alive);
        match launch_ready(root, &record, &socket) {
            Ok(value) => {
                write(&active, &record)?;
                fs::remove_file(&intent)?;
                return Ok(value);
            }
            Err(error) if hung(error.as_ref()).is_some() => return Err(error),
            Err(_) if !running => {
                return Err(err(format!("the host ended before it was ready; inspect {}", errors.display())));
            }
            Err(_) => std::thread::sleep(Duration::from_millis(2)),
        }
    }
}
fn runtime_socket_paths(root:&Path,inherited:Option<std::ffi::OsString>)->Result<std::ffi::OsString> {
    discovery_paths(&crate::root_paths::Locations::configured(root)?,inherited)
}
fn discovery_paths(locations:&crate::root_paths::Locations,inherited:Option<std::ffi::OsString>)->Result<std::ffi::OsString> {
    let mut paths=inherited.as_ref().map(|v|std::env::split_paths(v).collect::<Vec<_>>()).unwrap_or_default();
    for own in locations.discovery_directories() {
        if !paths.contains(&own) {paths.push(own);}
    }
    std::env::join_paths(paths).map_err(Into::into)
}

fn existing_host(socket: &Path) -> Result<Value> {
    let mut wire = Wire::connect(socket)?;
    let hello = wire.call(json!({"type":"hello"}))?;
    let boot = hello["boot"].as_str()
        .ok_or_else(|| err("named Host did not confirm its native boot"))?;
    if hello["stopping"] == true { return Err(err("named Host is stopping; no alternate Host was started")); }
    Ok(json!({"socket":socket,"boot":boot,"pid":hello["pid"]}))
}
fn painter_binary(bins:&Path, selected:Option<std::ffi::OsString>)->PathBuf {
    if let Some(selected) = selected { return selected.into(); }
    let painter = bins.join(program_name("ox-tui"));
    if painter.is_file() { painter } else { installed("ox-tui").or_else(|| installed("ox")).unwrap_or(painter) }
}
pub fn launch(mut args: Vec<String>) -> Result<()> {
    if args.first().is_some_and(|s|s=="remote") {return crate::remote::run(&args[1..]);}
    if args.first().is_some_and(|s|s=="role") {return crate::roles::run(&args[1..]);}
    if let Some(auth) = auth_arguments(&args) { return crate::auth::forward_standalone(&auth); }
    let bins = std::env::current_exe()?
        .parent()
        .ok_or_else(|| err("missing executable dir"))?
        .to_path_buf();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{}", include_str!("initiate/initiate.md"));
        return Ok(());
    }
    if args.first().is_some_and(|a| a == "--version") {
        println!("ox client {}", env!("CARGO_PKG_VERSION"));
        if !Command::new(painter_binary(&bins,ox_native::setting("PAINTER_BIN")))
            .arg("--version")
            .status()?
            .success()
        {
            return Err(err("the pinned painter did not report its version"));
        }
        return Ok(());
    }
    let new = args.first().is_some_and(|arg| arg == "--new");
    if new && args.iter().skip(1).any(|arg| arg == "--session" || arg.starts_with("--session=") || arg == "--fresh-root-descriptor" || arg == "--new") {
        return Err(err("--new cannot be combined with another session selection"));
    }
    let fresh=crate::fresh::descriptor(&args)?;
    let root = fresh.as_ref().map(|d|d.settings.session_dir.clone()).map_or_else(root,Ok)?;
    if crate::resident_service::run(&args, &root, &bins)? || crate::resident_service::management(&args, &root, &bins)? { return Ok(()); }
    if crate::management::run(&args, &root, &bins)? {
        return Ok(());
    }
    crate::limits::check()?;
    if let Some((session, prompt)) = crate::once::prompt(&args) { return crate::once::run(&session, &prompt); }
    let painter=if args.first().is_some_and(|a|a=="--sessions") {None}
        else {Some(painter_binary(&bins,ox_native::setting("PAINTER_BIN")))};
    let discovery = runtime_socket_paths(&root, std::env::var_os("OX_RUNTIME_SOCKETS"))?;
    let named = ox_native::setting("HOST_SOCKET").filter(|value|!value.is_empty());
    let ready = match &fresh {
        Some(d)=>ensure_fresh_host(&root,&bins,d)?,
        None=>match named {
            Some(_)=>existing_host(&crate::rpc_startup::socket(&root,false)?)?,
            None=>ensure_host(&root,&bins)?,
        },
    };
    if args.first().is_some_and(|a| a == "--sessions") {
        let mut wire = Wire::connect(Path::new(ready["socket"].as_str().unwrap()))?;
        println!(
            "{}",
            serde_json::to_string_pretty(
                &wire.call(json!({"type":"session_list","after":null,"limit":32}))?
            )?
        );
        return Ok(());
    }
    if new {
        args.remove(0);
        let cwd = ox_native::canonicalize(std::env::current_dir()?)?;
        let mut wire = Wire::connect(Path::new(ready["socket"].as_str().ok_or_else(||err("ready socket missing"))?))?;
        let hello = wire.call(json!({"type":"hello"}))?;
        if hello["boot"] != ready["boot"] || hello["stopping"] == true {
            return Err(err("host changed before new session creation"));
        }
        let created = wire.call(json!({"type":"session_create","cwd":cwd}))?;
        let session = created["session"].as_str().filter(|session|crate::identity(session))
            .ok_or_else(||err("new session receipt is invalid; creation outcome unknown, no retry"))?;
        args.splice(0..0, ["--session".into(), session.to_owned()]);
    }
    let one_shot = args.first().is_some_and(|arg| arg == "--once");
    let asks_nobody = args.iter().any(|arg| arg == "--once");
    let mut cmd = Command::new(painter.ok_or_else(||err("missing painter selection"))?);
    cmd.args(args)
        .env("OX_RUNTIME_BIN", std::env::current_exe()?)
        .env("OXV1_HOST_SOCKET", ready["socket"].as_str().unwrap())
        .env("OXV1_HOST_ROOT", &root)
        .env("OX_RUNTIME_SOCKETS", discovery)
        .env_remove("OXV1_NEW_SESSION")
        .env_remove("OX_ONCE");
    if one_shot { cmd.env("OXV1_NEW_SESSION", "1"); }
    if asks_nobody { cmd.env("OX_ONCE", "1"); }
    if let Some(d)=&fresh {cmd.env("OX_CODING_AGENT_DIR",&d.settings.agent_dir).env("OX_AUTH_DIR",&d.settings.auth_dir).env("OX_AUTH_BACKEND","file").env("OXV1_RUNTIME_ROOT",&d.settings.session_dir);}
    Err(ox_native::become_program(&mut cmd).into())
}

fn auth_arguments(args:&[String])->Option<Vec<String>> {
    let first = args.first()?;
    if crate::auth::is_command(first) { return Some(args.to_vec()); }
    let verb = match first.as_str() { "--login"=>"login", "--logout"=>"logout", _=>return None };
    let mut forwarded = args.to_vec();
    forwarded[0] = verb.into();
    Some(forwarded)
}
