use crate::{err, host_process::{outlast, Stopping}, local, wire::Wire, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use ox_native::{MetadataExt, OpenOptionsExt};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const MANIFEST: &str = "resident-service.json";
const SCHEMA: &str = "oxv1.resident-service.v1";
const BOUND_SCHEMA: &str = "oxv1.resident-service.v2";
const READY_BYTES: u64 = 64 * 1024;
mod platform;
mod manager_environment;
use platform::Manager;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    schema: String,
    uid: u32,
    installation: String,
    root: PathBuf,
    label: String,
    executable: PathBuf,
    executable_sha256: String,
    plist: PathBuf,
    plist_sha256: String,
    ready: PathBuf,
    stderr: PathBuf,
    socket: PathBuf,
    auth_dir: PathBuf,
    auth_backend: String,
    agent_dir: PathBuf,
    home: PathBuf,
    ox_home: PathBuf,
    predecessor_boot: Option<String>,
    local_runtime: Option<LocalSnapshot>,
    #[serde(default,skip_serializing_if="Manager::legacy")]
    manager: Manager,
    #[serde(default,skip_serializing_if="Option::is_none")]
    remote_template: Option<LocalSnapshot>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    graph_policy: Option<LocalSnapshot>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    delegation_policy: Option<LocalSnapshot>,
    #[serde(default,skip_serializing_if="std::ops::Not::not")]
    direct_tools: bool,
    #[serde(default, skip_serializing_if="Option::is_none")]
    manager_environment: Option<manager_environment::Binding>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    retained_launch_intent: Option<LocalSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalSnapshot {
    path: PathBuf,
    sha256: String,
}

#[derive(Debug, PartialEq)]
enum Action {
    Status,
    Install {
        runtime: PathBuf,
        auth_dir: Option<PathBuf>,
        agent_dir: Option<PathBuf>,
        predecessor: Option<String>,
        local_runtime: Option<PathBuf>,
        remote_template: Option<PathBuf>,
        graph_policy: Option<PathBuf>,
        delegation_policy: Option<PathBuf>,
        bind_manager_environment: bool,
    },
    Start,
    Update,
    Stop,
    Uninstall,
}

fn parse(args: &[String]) -> Result<Action> {
    match args.first().map(String::as_str) {
        Some("status") if args.len() == 1 => Ok(Action::Status),
        Some("start") if args.len() == 1 => Ok(Action::Start),
        Some("update") if args.len() == 1 => Ok(Action::Update),
        Some("stop") if args.len() == 1 => Ok(Action::Stop),
        Some("uninstall") if args.len() == 1 => Ok(Action::Uninstall),
        Some("install") => {
            let mut flags = std::collections::BTreeMap::new();
            let mut index = 1;
            while index < args.len() {
                let flag = args[index].as_str();
                if flag == "--bind-manager-environment" {
                    if flags.insert(flag, "true").is_some() {
                        return Err(err("duplicate resident manager binding flag"));
                    }
                    index += 1;
                    continue;
                }
                if !matches!(
                    flag,
                    "--runtime"
                        | "--auth-dir"
                        | "--agent-dir"
                        | "--predecessor-boot"
                        | "--local-runtime"
                        | "--remote-template"
                        | "--graph-policy-file"
                        | "--delegation-policy-file"
                        | "--retain-unconfirmed-launch"
                ) || index + 1 >= args.len()
                    || flags.insert(flag, args[index + 1].as_str()).is_some()
                {
                    return Err(err(
                        "invalid or duplicate resident service install arguments",
                    ));
                }
                index += 2;
            }
            let path = |flag: &str| -> Result<Option<PathBuf>> {
                flags
                    .get(flag)
                    .map(|value| {
                        let path = PathBuf::from(*value);
                        if !path.is_absolute() || value.chars().any(char::is_control) {
                            return Err(err(
                                "service paths must be absolute and contain no control characters",
                            ));
                        }
                        Ok(path)
                    })
                    .transpose()
            };
            let runtime =
                path("--runtime")?.ok_or_else(|| err("service install requires --runtime ABS"))?;
            let predecessor = flags
                .get("--predecessor-boot")
                .map(|value| value.to_string());
            if predecessor.as_deref().is_some_and(|id| !exact_uuid(id)) {
                return Err(err("--predecessor-boot requires an exact UUID"));
            }
            Ok(Action::Install {
                runtime,
                auth_dir: path("--auth-dir")?,
                agent_dir: path("--agent-dir")?,
                predecessor,
                local_runtime: path("--local-runtime")?,
                remote_template: path("--remote-template")?,
                graph_policy: path("--graph-policy-file")?,
                delegation_policy: path("--delegation-policy-file")?,
                bind_manager_environment: flags.contains_key("--bind-manager-environment"),
            })
        }
        _ => Err(err(
            "use resident service install --runtime ABS, status, start, update, stop, or uninstall",
        )),
    }
}

fn exact_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value)
        .is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == value)
}

fn present(path: &Path) -> Result<bool> {
    match ox_native::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn endpoint_held(path: &Path) -> Result<bool> {
    match ox_native::symlink_metadata(path) {
        Ok(meta) => Ok(!(ox_native::is_socket(&meta)
            && crate::endpoint_probe::refused(path))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn owns(root: &Path) -> Result<bool> {
    present(&root.join(MANIFEST))
}

fn bytes(path: &Path) -> Result<Vec<u8>> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(ox_native::O_NONBLOCK)
        .open(path)?;
    let mut raw = Vec::new();
    std::io::Read::by_ref(&mut file).read_to_end(&mut raw)?;
    Ok(raw)
}

fn digest_bytes(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}
fn digest_file(path: &Path) -> Result<String> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(ox_native::O_NONBLOCK)
        .open(path)?;
    if cfg!(unix) && ox_native::file_metadata(&file)?.mode() & 0o111 == 0 {
        return Err(err("runtime is not executable"));
    }
    let mut hash = Sha256::new();
    let mut chunk = [0; 64 * 1024];
    loop {
        let n = file.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        hash.update(&chunk[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn validate_root(root: &Path) -> Result<PathBuf> {
    if !root.is_absolute() || !fs::metadata(root)?.is_dir() {
        return Err(err("resident service root must be an absolute directory"));
    }
    Ok(ox_native::canonicalize(root)?)
}
fn label(root: &Path, uid: u32, installation: &str) -> String {
    format!(
        "ai.monolex.ox.resident.{uid}.{}.{}",
        &digest_bytes(root.as_os_str().as_encoded_bytes())[..16],
        &installation[..8]
    )
}
fn manifest(root: &Path) -> Result<Manifest> {
    let canonical = validate_root(root)?;
    settle_move(&canonical);
    let mut value: Manifest = serde_json::from_slice(&bytes(&canonical.join(MANIFEST))?)?;
    value.root = canonical;
    Ok(value)
}

fn xml(value: &str) -> Result<String> {
    if value
        .chars()
        .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\t' | '\r'))
    {
        return Err(err("XML field contains a control character"));
    }
    Ok(value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;"))
}
fn text(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| err("resident service paths must be UTF-8"))
}
fn service_arguments(m:&Manifest)->Result<Vec<String>> {
    let mut args=vec![text(&m.executable)?.into(),"host".into(),"--root".into(),text(&m.root)?.into(),
        "--socket".into(),text(&m.socket)?.into(),"--workers".into(),"2".into()];
    if !m.direct_tools {args.extend(["--approve-tool".into(),"bash".into()]);}
    args.push("--preserve-on-signal".into());

    if let Some(snapshot)=&m.local_runtime {args.extend(["--local-runtime".into(),text(&snapshot.path)?.into()]);}
    if let Some(snapshot)=&m.remote_template {args.extend(["--remote-template".into(),text(&snapshot.path)?.into()]);}
    for (snapshot,flag) in [(&m.graph_policy,"--graph-policy"),(&m.delegation_policy,"--delegation-policy")] {
        if let Some(snapshot)=snapshot {
            args.extend([flag.into(),String::from_utf8(bytes(&snapshot.path)?)?]);
        }
    }
    Ok(args)
}
fn service_environment(m:&Manifest)->Result<Vec<(&'static str,String)>> {
    let mut env=vec![("HOME",text(&m.home)?.into()),("OX_HOME",text(&m.ox_home)?.into()),
        ("OXV1_HOST_ROOT",text(&m.root)?.into()),("PATH","/usr/bin:/bin:/usr/sbin:/sbin".into()),
        ("OX_AUTH_DIR",text(&m.auth_dir)?.into()),("OX_AUTH_BACKEND",m.auth_backend.clone()),
        ("OX_CODING_AGENT_DIR",text(&m.agent_dir)?.into()),("OXV1_RUNTIME_ROOT",text(&m.root)?.into())];
    if m.manager==Manager::SystemdUser || m.remote_template.is_some() {
        env.push(("TMPDIR",text(&m.root.join("service-tmp"))?.into()));
    }
    if m.manager==Manager::SystemdUser || m.direct_tools {
        let path=if m.direct_tools {format!("{}:{}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",m.home.join(".openclis/bin").display(),m.home.join(".local/bin").display())}
            else {format!("{}:{}:/usr/bin:/bin:/usr/sbin:/sbin",m.home.join(".openclis/bin").display(),m.home.join(".local/bin").display())};
        for (key,value) in &mut env {if *key=="PATH" {*value=path.clone();}}
    }
    if let Some(binding) = &m.manager_environment { binding.apply(&mut env)?; }
    if m.manager==Manager::ScheduledTask {env.retain(|(key,_)|!matches!(*key,"HOME"|"PATH"|"TMPDIR"));}
    Ok(env)
}
fn plist(m: &Manifest) -> Result<String> {
    let mut args = vec![
        text(&m.executable)?,
        "host",
        "--root",
        text(&m.root)?,
        "--socket",
        text(&m.socket)?,
        "--workers",
        "2",
    ];
    if !m.direct_tools {args.extend(["--approve-tool","bash"]);}
    args.push("--preserve-on-signal");
    if let Some(snapshot) = &m.local_runtime {
        args.extend(["--local-runtime", text(&snapshot.path)?]);
    }
    if let Some(snapshot)=&m.remote_template {args.extend(["--remote-template",text(&snapshot.path)?]);}
    let policy_text= [(&m.graph_policy,"--graph-policy"),(&m.delegation_policy,"--delegation-policy")].into_iter()
        .filter_map(|(snapshot,flag)|snapshot.as_ref().map(|s|(s,flag)))
        .map(|(snapshot,flag)|Ok((flag,String::from_utf8(bytes(&snapshot.path)?)?)))
        .collect::<Result<Vec<_>>>()?;
    for (flag,raw) in &policy_text {args.extend([*flag,raw.as_str()]);}
    let args = args
        .iter()
        .map(|arg| Ok(format!("<string>{}</string>", xml(arg)?)))
        .collect::<Result<Vec<_>>>()?
        .join("");
    let env = service_environment(m)?;
    let env = env
        .iter()
        .map(|(key, value)| Ok(format!("<key>{key}</key><string>{}</string>", xml(value)?)))
        .collect::<Result<Vec<_>>>()?
        .join("");
    Ok(format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict><key>Label</key><string>{}</string><key>ProgramArguments</key><array>{args}</array><key>WorkingDirectory</key><string>{}</string><key>EnvironmentVariables</key><dict>{env}</dict><key>RunAtLoad</key><true/><key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict><key>ThrottleInterval</key><integer>30</integer><key>ExitTimeOut</key><integer>45</integer><key>Umask</key><integer>63</integer><key>ProcessType</key><string>Interactive</string><key>StandardOutPath</key><string>{}</string><key>StandardErrorPath</key><string>{}</string></dict></plist>\n", xml(&m.label)?, xml(text(&m.root)?)?, xml(text(&m.ready)?)?, xml(text(&m.stderr)?)?))
}
fn create(path: &Path, raw: &[u8], mode: u32) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.write_all(raw)?;
    file.sync_all()?;
    ox_native::sync_folder(
        path.parent()
            .ok_or_else(|| err("service file parent missing"))?,
    )?;
    Ok(())
}
fn launchctl(args: &[&str]) -> Result<std::process::Output> {
    Ok(Command::new("/bin/launchctl")
        .args(args)
        .stdin(Stdio::null())
        .output()?)
}
fn domain(m: &Manifest) -> String {
    format!("gui/{}", m.uid)
}
fn target(m: &Manifest) -> String {
    format!("{}/{}", domain(m), m.label)
}
fn launchd_loaded(m: &Manifest) -> Result<bool> {
    if !launchctl(&["print", &domain(m)])?.status.success() {
        return Err(err(
            "user GUI launch domain unavailable; service load state is unknown",
        ));
    }
    Ok(launchctl(&["print", &target(m)])?.status.success())
}
fn loaded(m:&Manifest)->Result<bool>{platform::loaded(m)}

fn admission_path(m: &Manifest) -> PathBuf {
    m.root
        .join(format!("resident-admitted-{}.json", m.installation))
}
fn admission_value(m: &Manifest) -> Value {
    json!({"schema":"oxv1.resident-service-admission.v1","installation":m.installation,"root":m.root,"label":m.label,"executable_sha256":m.executable_sha256,"plist_sha256":m.plist_sha256})
}
fn admitted(m: &Manifest) -> Result<bool> {
    present(&admission_path(m))
}
fn record_admission(m: &Manifest, source: &str) -> Result<()> {
    if !admitted(m)? {
        let mut value = admission_value(m);
        value["source"] = json!(source);
        create(&admission_path(m), &serde_json::to_vec(&value)?, 0o400)?;
    }
    Ok(())
}
pub(crate) fn recorded_service_alive(previous: &Value) -> Result<bool> {
    let Some(pid) = previous["pid"]
        .as_u64()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|pid| *pid > 1) else { return Ok(false); };
    #[cfg(windows)]
    if crate::process_identity::sample(pid as u32).is_err() {
        return Ok(false);
    }
    #[cfg(unix)]
    if unsafe { libc::kill(pid, 0) } != 0 {
        let errno = std::io::Error::last_os_error().raw_os_error();
        return Ok(errno != Some(libc::ESRCH) && errno != Some(libc::EPERM));
    }
    Ok(match previous["birth"].as_str() {
        Some(birth) => crate::process_identity::sample(pid as u32).map_or(true, |current| current == birth),
        None => true,
    })
}
fn released(m: &Manifest) -> Result<File> {
    if endpoint_held(&m.socket)? {
        return Err(err(
            "native service socket remains; release is not confirmed",
        ));
    }
    if let Ok(previous) = latest_ready(m) {
        if recorded_service_alive(&previous)? {
            return Err(err(
                "native service PID is alive or its absence is unavailable",
            ));
        }
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(ox_native::O_NONBLOCK)
        .open(m.root.join("host.lock"))?;
    lock.try_lock()
        .map_err(|_| err("native service retains host custody"))?;
    Ok(lock)
}

fn predecessor(root: &Path) -> Result<Option<LocalSnapshot>> {
    let intent = root.join("launch-intent.json");
    let retained = bytes(&intent).ok().map(|original| LocalSnapshot { sha256: digest_bytes(&original), path: intent });
    let Ok(record) = local::read(&root.join("host.json")) else { return Ok(retained); };
    let Ok(old) = local::read(&local::inside(root, record["ready"].as_str().unwrap_or(""))) else { return Ok(retained); };
    if recorded_service_alive(&old)? {
        return Err(err(
            "predecessor PID is alive or unobservable; service installation refused",
        ));
    }
    if endpoint_held(&local::inside(root, old["socket"].as_str().unwrap_or("")))? {
        return Err(err("predecessor socket is not released"));
    }
    Ok(retained)
}

fn stage_runtime(root: &Path, runtime: &Path, executable: &Path, hash: &str) -> Result<()> {
    let directory = executable.parent().ok_or_else(|| err("service runtime parent missing"))?;
    local::private_dir(&root.join("service-runtime"))?;
    if present(directory)? {
        ox_native::set_mode(directory, 0o700)?;
    }
    local::private_dir(directory)?;
    if present(executable)? && digest_file(executable).map_or(true, |found| found != hash) {
        fs::remove_file(executable)?;
    }
    if !present(executable)? {
        let staged = directory.join(format!("ox-runtime.{}", std::process::id()));
        if present(&staged)? {
            fs::remove_file(&staged)?;
        }
        let mut source = OpenOptions::new()
            .read(true)
            .custom_flags(ox_native::O_NONBLOCK)
            .open(runtime)?;
        let mut destination = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o500)
            .open(&staged)?;
        std::io::copy(&mut source, &mut destination)?;
        destination.sync_all()?;
        fs::rename(&staged, executable)?;
    }
    let _ = ox_native::quiet(Command::new(executable).arg("--version").stdin(Stdio::null())).output();
    ox_native::set_mode(directory, 0o500)?;
    ox_native::sync_folder(directory)?;
    ox_native::sync_folder(root.join("service-runtime"))?;
    ox_native::sync_folder(root)?;
    Ok(())
}
fn install(
    root: &Path,
    runtime: &Path,
    auth_dir: Option<&Path>,
    agent_dir: Option<&Path>,
    predecessor_boot: Option<&str>,
    local_runtime: Option<&Path>,
    remote_template: Option<&Path>,
    graph_policy: Option<&Path>,
    delegation_policy: Option<&Path>,
    bind_manager_environment: bool,
) -> Result<Value> {
    let manager=Manager::current()?;
    if !root.is_absolute() {
        return Err(err("resident service root must be absolute"));
    }
    let hash = digest_file(runtime)?;
    let home = PathBuf::from(
        ox_native::home().ok_or_else(|| err("HOME is required for a native user service"))?,
    );
    if !home.is_absolute() {
        return Err(err("HOME must be a canonical absolute path"));
    }
    let ox_home = std::env::var_os("OX_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".ox"));
    if !ox_home.is_absolute() {
        return Err(err("OX_HOME must be an absolute service settings scope"));
    }
    let auth = crate::auth::native_context()?;
    let auth_path = Path::new(
        auth["auth_path"]
            .as_str()
            .ok_or_else(|| err("native auth path unavailable"))?,
    );
    let auth_dir = auth_dir
        .unwrap_or(
            auth_path
                .parent()
                .ok_or_else(|| err("auth parent unavailable"))?,
        )
        .to_path_buf();
    let agent_dir = agent_dir
        .map(Path::to_path_buf)
        .or_else(|| std::env::var_os("OX_CODING_AGENT_DIR").map(PathBuf::from))
        .unwrap_or_else(|| home.join(".ox"));
    if !auth_dir.is_absolute() || !agent_dir.is_absolute() {
        return Err(err("service resource directories must be absolute"));
    }
    let manager_environment = bind_manager_environment.then(||
        manager_environment::capture(root, &auth_dir, &agent_dir)).transpose()?;
    if manager_environment.is_some() && auth["backend"] != "file" {
        return Err(err("private resident requires its admitted file authentication backend"));
    }
    let local_bytes = local_runtime
        .map(|path| -> Result<Vec<u8>> {
            let raw = bytes(path)?;
            serde_json::from_slice::<Value>(&raw)?;
            Ok(raw)
        })
        .transpose()?;
    let mut remote=remote_template.map(|path|->Result<ox_host_wire::remote_launch::Template>{
        ox_host_wire::remote_launch::Template::from_slice(&bytes(path)?).map_err(err)
    }).transpose()?;
    let graph_bytes=graph_policy.map(|p|->Result<Vec<u8>>{
        let raw=bytes(p)?;let value:ox_host_wire::host::GraphPolicy=ox_host_wire::remote::decode_request(&raw).map_err(|_|err("invalid service graph policy"))?;
        value.validate().map_err(|_|err("service graph policy exceeds bounds"))?;Ok(serde_json::to_vec(&value)?)
    }).transpose()?;
    let delegation_bytes=delegation_policy.map(|p|->Result<Vec<u8>>{
        let raw=bytes(p)?;let value:ox_host_wire::delegation::Policy=ox_host_wire::remote::decode_request(&raw).map_err(|_|err("invalid service delegation policy"))?;
        value.validate().map_err(|_|err("service delegation policy exceeds bounds"))?;Ok(serde_json::to_vec(&value)?)
    }).transpose()?;
    local::private_dir(root)?;
    let root = validate_root(root)?;
    let _guard = local::Lock::acquire(&root.join("launch.lock"))?;
    if owns(&root)? {
        return Err(err(
            "resident service ownership already exists; installation never overwrites it",
        ));
    }
    let _custody = local::Lock::acquire(&root.join("host.lock"))?;
    let retained_launch_intent = predecessor(&root)?;
    let uid = ox_native::user_number();
    let installation = uuid::Uuid::new_v4().to_string();
    let label = label(&root, uid, &installation);
    let launch_dir = manager.directory(&home);
    if !present(&launch_dir)? {
        local::private_dir(&launch_dir)?;
    }
    let executable = root
        .join("service-runtime")
        .join(&hash)
        .join(local::program_name("ox-runtime"));
    let mut m = Manifest {
        schema: (if manager_environment.is_some() || retained_launch_intent.is_some() { BOUND_SCHEMA } else { SCHEMA }).into(),
        uid,
        installation: installation.clone(),
        root: root.clone(),
        label: label.clone(),
        executable,
        executable_sha256: hash,
        plist: manager.definition(&home,&label),
        plist_sha256: String::new(),
        ready: root.join(format!("resident-ready-{installation}.jsonl")),
        stderr: root.join(format!("resident-stderr-{installation}.log")),
        socket: root.join("resident.sock"),
        auth_dir,
        auth_backend: auth["backend"].as_str().unwrap().into(),
        agent_dir,
        home,
        ox_home,
        predecessor_boot: predecessor_boot.map(str::to_owned),
        local_runtime: local_bytes.as_ref().map(|raw| LocalSnapshot {
            path: root.join(format!("resident-local-{installation}.json")),
            sha256: digest_bytes(raw),
        }),
        manager,
        direct_tools: true,
        remote_template: None,
        graph_policy: graph_bytes.as_ref().map(|raw|LocalSnapshot{path:root.join(format!("resident-graph-{installation}.json")),sha256:digest_bytes(raw)}),
        delegation_policy: delegation_bytes.as_ref().map(|raw|LocalSnapshot{path:root.join(format!("resident-delegation-{installation}.json")),sha256:digest_bytes(raw)}),
        manager_environment,
        retained_launch_intent,
    };
    if m.socket.as_os_str().as_encoded_bytes().len() >= if manager==Manager::Launchd {104}else{108} {
        return Err(err("resident root exceeds the native Unix socket path bound"));
    }
    if present(&m.plist)? || loaded(&m)? {
        return Err(err(
            "LaunchAgent label or file already exists; no existing job was modified",
        ));
    }
    if let Some(template)=remote.as_mut() {
        let directory=root.join("service-helper").join(&template.helper_sha256);
        local::private_dir(&root.join("service-helper"))?;local::private_dir(&directory)?;
        let staged=directory.join(local::program_name("monosystem"));
        if !present(&staged)? {
            let mut input=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(&template.helper)?;
            let mut output=OpenOptions::new().write(true).create_new(true).mode(0o500).open(&staged)?;
            std::io::copy(&mut input,&mut output)?;
            output.sync_all()?;ox_native::sync_folder(&directory)?;
        }
        template.helper=text(&staged)?.into();
        ox_native::set_mode(&directory,0o500)?;
        let raw=serde_json::to_vec(template)?;
        let path=root.join(format!("resident-remote-{installation}.json"));
        create(&path,&raw,0o400)?;
        m.remote_template=Some(LocalSnapshot{path,sha256:digest_bytes(&raw)});
    }
    for (snapshot,raw) in [(&m.graph_policy,graph_bytes.as_ref()),(&m.delegation_policy,delegation_bytes.as_ref())] {
        if let (Some(snapshot),Some(raw))=(snapshot,raw) {create(&snapshot.path,raw,0o400)?;}
    }
    if manager==Manager::SystemdUser || m.remote_template.is_some() {local::private_dir(&root.join("service-tmp"))?;}
    let rendered = platform::render(&m)?;
    m.plist_sha256 = digest_bytes(rendered.as_bytes());
    stage_runtime(&root, runtime, &m.executable, &m.executable_sha256)?;
    create(&m.ready, b"", 0o600)?;
    create(&m.stderr, b"", 0o600)?;
    if let (Some(snapshot), Some(raw)) = (&m.local_runtime, local_bytes.as_ref()) {
        create(&snapshot.path, raw, 0o400)?;
    }
    let manifest_bytes = serde_json::to_vec_pretty(&m)?;
    create(&root.join(MANIFEST), &manifest_bytes, 0o400)?;
    create(&m.plist, rendered.as_bytes(), 0o600)?;
    Ok(
        json!({"schema":SCHEMA,"state":"installed","root":root,"label":m.label,"runtime_sha256":m.executable_sha256,"started":false,"scope":m.manager.scope(),"remote_configured":m.remote_template.is_some(),
            "ownership_schema":m.schema,"manager_environment_bound":m.manager_environment.is_some(),"retained_unconfirmed_launch":m.retained_launch_intent}),
    )
}

fn latest_ready(m: &Manifest) -> Result<Value> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(ox_native::O_NONBLOCK)
        .open(&m.ready)?;
    let meta = file.metadata()?;
    let start = meta.len().saturating_sub(READY_BYTES);
    file.seek(SeekFrom::Start(start))?;
    let mut raw = Vec::new();
    file.take(READY_BYTES + 1).read_to_end(&mut raw)?;
    for line in raw
        .split(|byte| *byte == b'\n')
        .rev()
        .filter(|line| !line.is_empty())
    {
        if let Ok(value) = serde_json::from_slice::<Value>(line) {
            if value["type"] == "host_ready" {
                return Ok(value);
            }
        }
    }
    Err(err("resident service has no native host readiness"))
}
fn ready(m: &Manifest) -> Result<Value> {
    let mut value = latest_ready(m).unwrap_or_else(|_| json!({"type":"host_ready"}));
    let hello = Wire::connect(&m.socket)?.call(json!({"type":"hello"}))?;
    if hello["stopping"] == true {
        return Err(Box::new(Stopping));
    }
    value["socket"] = json!(m.socket);
    value["boot"] = hello["boot"].clone();
    if !hello["pid"].is_null() && hello["pid"] != value["pid"] {
        value["pid"] = hello["pid"].clone();
        value["birth"] = Value::Null;
    }
    Ok(value)
}

pub(crate) fn endpoint(root: &Path) -> Result<Option<PathBuf>> {
    if !owns(root)? {
        return Ok(None);
    }
    let m = manifest(root)?;
    ready(&m)?;
    Ok(Some(m.socket))
}
pub(crate) fn available(root: &Path) -> Result<Option<Value>> {
    if !owns(root)? {
        return Ok(None);
    }
    ensure_ready(&manifest(root)?).map(Some)
}
fn ensure_ready(m: &Manifest) -> Result<Value> {
    if let Ok(value) = ready(m) {
        return Ok(value);
    }
    if !revive(m) {
        let until = Instant::now() + Duration::from_secs(25);
        while Instant::now() < until {
            if let Ok(value) = ready(m) {
                return Ok(value);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    ready(m).map_err(|error| err(format!("resident service owns this root but is unavailable: {error}; use resident service status/start; no competing host was launched")))
}
fn status(root: &Path) -> Result<Value> {
    if !root.is_absolute() {
        return Err(err("resident service root must be absolute"));
    }
    if !owns(root)? {
        return Ok(json!({"schema":SCHEMA,"state":"not_installed","root":root}));
    }
    let m = manifest(root)?;
    let native = ready(&m);
    Ok(
        json!({"schema":SCHEMA,"state":if native.is_ok(){"running"}else if loaded(&m)?{"loaded_unavailable"}else{"stopped"},
        "root":m.root,"label":m.label,"runtime_sha256":m.executable_sha256,"native":native.as_ref().ok(),
        "unavailable_reason":native.as_ref().err().map(ToString::to_string),"scope":m.manager.scope(),
        "remote_configured":m.remote_template.is_some(),"remote":remote_observation(&m)}),
    )
}
fn remote_observation(m:&Manifest)->Value {
    if m.remote_template.is_none() {return json!({"configured":false,"observation_only":true});}
    let observed=(||->Result<Value>{
        let native=ready(m)?;
        let mut wire=Wire::connect(&m.socket)?;
        let hello=wire.call(json!({"type":"hello"}))?;
        if hello["boot"]!=native["boot"] {
            return Err(err("service runtime lacks exact remote transport observation"));
        }
        let result=wire.call(json!({"type":"remote_transport","boot":native["boot"],"request":{"action":"observe"}}))?;
        Ok(result)
    })();
    match observed {
        Ok(value)=>json!({"configured":true,"observation_only":true,"native":value}),
        Err(_)=>json!({"configured":true,"observation_only":true,"state":"unavailable","execution_authority":"none"}),
    }
}
fn moving_marker(m: &Manifest) -> PathBuf {
    m.root.join(format!("resident-moving-{}", m.installation))
}
fn revive(m: &Manifest) -> bool {
    let moving = present(&moving_marker(m)).unwrap_or(false);
    let held = matches!(loaded(m), Ok(true));
    if !moving && !(held || platform::crashed(m)) {
        return true;
    }
    let Ok(_guard) = local::Lock::acquire(&m.root.join("launch.lock")) else { return false };
    if moving {
        if start(&m.root).is_ok() {
            let _ = fs::remove_file(moving_marker(m));
        }
    } else if held {
        let _ = kick(m);
    } else {
        let _ = start(&m.root);
    }
    true
}
fn clear_dead_socket(m: &Manifest) {
    if let Ok(_custody) = released(m) {
        let _ = fs::remove_file(&m.socket);
    }
}
fn kick(m: &Manifest) -> Result<()> {
    if let Err(error) = ready(m) {
        if outlast(error, latest_ready(m).ok(), || ready(m)).is_some() {
            return Ok(());
        }
    }
    clear_dead_socket(m);
    let output = platform::kickstart(m)?;
    if !output.status.success() {
        return Err(err(
            "admitted service start not confirmed; no force restart was attempted",
        ));
    }
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        if ready(m).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(err(
        "admitted service start returned without native readiness; inspect service logs",
    ))
}
fn pending_move(root: &Path) -> PathBuf {
    root.join(format!("{MANIFEST}.next"))
}
fn repin(m: &Manifest, hash: &str) -> Result<Manifest> {
    let mut next = m.clone();
    next.executable = staged_runtime(&m.root, hash);
    next.executable_sha256 = hash.to_owned();
    let rendered = platform::render(&next)?;
    next.plist_sha256 = digest_bytes(rendered.as_bytes());
    let admitted = admitted(m)?;
    let pending = pending_move(&m.root);
    let written = PathBuf::from(format!("{}.tmp", text(&pending)?));
    let staged = PathBuf::from(format!("{}.next", text(&m.plist)?));
    for leftover in [&pending, &written, &staged] {
        if present(leftover)? {
            fs::remove_file(leftover)?;
        }
    }
    create(&written, &serde_json::to_vec_pretty(&next)?, 0o400)?;
    fs::rename(&written, &pending)?;
    if present(&admission_path(m))? {
        fs::remove_file(admission_path(m))?;
    }
    create(&staged, rendered.as_bytes(), 0o600)?;
    fs::rename(&staged, &m.plist)?;
    ox_native::sync_folder(m.plist.parent().ok_or_else(|| err("service definition parent missing"))?)?;
    settle_move(&m.root);
    if admitted {
        record_admission(&next, "explicit_bootstrap_success")?;
    }
    Ok(next)
}
fn staged_runtime(root: &Path, hash: &str) -> PathBuf {
    root.join("service-runtime").join(hash).join(local::program_name("ox-runtime"))
}
fn settle_move(root: &Path) {
    let pending = pending_move(root);
    if !matches!(present(&pending), Ok(true)) {
        return;
    }
    let next = bytes(&pending).ok().and_then(|raw| serde_json::from_slice::<Manifest>(&raw).ok());
    let holds = next.is_some_and(|next| next.root == root
        && bytes(&next.plist).is_ok_and(|raw| digest_bytes(&raw) == next.plist_sha256));
    if holds {
        let _ = fs::rename(&pending, root.join(MANIFEST));
    } else if let Ok(_guard) = local::Lock::acquire(&root.join("launch.lock")) {
        let _ = fs::remove_file(&pending);
    }
    let _ = ox_native::sync_folder(root);
}
pub(crate) fn follow(root: &Path, bins: &Path, force: bool) -> Result<Value> {
    follow_with_timeout(root, bins, force, Duration::from_secs(40))
}

pub(crate) fn follow_with_timeout(root: &Path, bins: &Path, force: bool, timeout: Duration) -> Result<Value> {
    if timeout.is_zero() { return Err(err("stop window must be positive")); }
    let m = manifest(root)?;
    let Ok(selected) = ox_native::canonicalize(local::adjacent_runtime(bins)) else {
        return Ok(json!({"state":"unknown","root":m.root,"runtime_sha256":m.executable_sha256}));
    };
    let hash = digest_file(&selected)?;
    if hash == m.executable_sha256 || (!force && !local::newer(&selected, &m.executable)) {
        return Ok(json!({"state":"current","root":m.root,"runtime_sha256":hash}));
    }
    let stays = || {
        if force {
            return None;
        }
        let state = match Wire::connect(&m.socket).and_then(|mut wire| wire.call(json!({"type":"hello"}))) {
            Ok(hello) if hello["stopping"] != true => (!local::at_rest(&hello)).then_some("busy"),
            _ => released(&m).is_err().then_some("unknown"),
        }?;
        Some(json!({"state":state,"root":m.root,"runtime_sha256":m.executable_sha256,"selected_sha256":hash}))
    };
    if let Some(state) = stays() {
        return Ok(state);
    }
    stage_runtime(&m.root, &selected, &staged_runtime(&m.root, &hash), &hash)?;
    platform::before_move(&m);
    if let Some(state) = stays() {
        return Ok(state);
    }
    let was_loaded = loaded(&m)?;
    if was_loaded {
        fs::write(moving_marker(&m), b"")?;
        if let Err(error) = stop_with_timeout(root, timeout) {
            if matches!(loaded(&m), Ok(true)) && ready(&m).is_ok() {
                let _ = fs::remove_file(moving_marker(&m));
            }
            return Err(error);
        }
    }
    let moved = repin(&m, &hash);
    let started = if was_loaded { start(root).map(|_| ()) } else { Ok(()) };
    if started.is_ok() {
        let _ = fs::remove_file(moving_marker(&m));
    }
    if moved.is_ok() {
        if let Some(old) = m.executable.parent() {
            let _ = ox_native::set_mode(old, 0o700);
            let _ = fs::remove_dir_all(old);
        }
    }
    started?;
    moved?;
    Ok(json!({"state":"moved","root":m.root,"from":m.executable_sha256,"runtime_sha256":hash}))
}
pub(crate) fn follow_when_idle(root: &Path, bins: &Path) {
    if !matches!(owns(root), Ok(true)) {
        return;
    }
    let Ok(_guard) = local::Lock::acquire(&root.join("launch.lock")) else { return };
    let _ = follow(root, bins, false);
}
fn start(root: &Path) -> Result<Value> {
    let m = manifest(root)?;
    if loaded(&m)? {
        if ready(&m).is_ok() {
            record_admission(&m, "native_login_observed")?;
            return status(root);
        }
        kick(&m)?;
        return status(root);
    }
    clear_dead_socket(&m);
    let output = platform::bootstrap(&m)?;
    if !output.status.success() {
        return Err(err(format!(
            "service bootstrap was not confirmed: {}",
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(1024)
                .collect::<String>()
        )));
    }
    record_admission(&m, "explicit_bootstrap_success")?;
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        if ready(&m).is_ok() {
            return status(root);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(err("service bootstrap accepted but native readiness unavailable; inspect service status and logs; start was not repeated"))
}
fn stop_asked(root: &Path) -> Result<Value> {
    let _ = fs::remove_file(moving_marker(&manifest(root)?));
    stop(root)
}
fn stop(root: &Path) -> Result<Value> {
    stop_with_timeout(root, Duration::from_secs(40))
}

const RELEASE_ROOM: Duration = Duration::from_secs(8);

fn quiesce_grace_ms(timeout: Duration) -> u64 {
    let window = timeout.as_millis();
    let room = (window / 2).min(RELEASE_ROOM.as_millis());
    (window - room).clamp(1, 30_000) as u64
}

fn stop_with_timeout(root: &Path, timeout: Duration) -> Result<Value> {
    if timeout.is_zero() { return Err(err("stop window must be positive")); }
    let grace_ms = quiesce_grace_ms(timeout);
    let m = manifest(root)?;
    if !loaded(&m)? {
        let _release = released(&m)?;
        return Ok(
            json!({"schema":SCHEMA,"state":"stopped","root":m.root,"label":m.label,"termination":"confirmed"}),
        );
    }
    let native = ready(&m);
    if native.is_ok() {
        record_admission(&m, "native_login_observed")?;
    }
    let mut quiesce_requested = false;
    if let Ok(native) = native {
        let boot = native["boot"].as_str().unwrap_or_default().to_owned();
        let mut wire = Wire::connect(&m.socket)?;
        wire.call(json!({"type":"hello"}))?;
        let observed = wire.call(json!({"type":"get_resident"}))?;
        if observed["quiesce"].is_null() {
            wire.call(json!({"type":"quiesce_host","boot":boot,"request_id":uuid::Uuid::new_v4().to_string(),"grace_ms":grace_ms}))?;
        }
        quiesce_requested = true;
        drop(wire);
        let until = Instant::now() + timeout;
        while released(&m).is_err() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let output = platform::bootout(&m)?;
    if !output.status.success() {
        return Err(err(format!(
            "service bootout not confirmed: {}",
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(1024)
                .collect::<String>()
        )));
    }
    if loaded(&m)? {
        return Err(err(
            "service bootout returned success but target remains loaded",
        ));
    }
    Ok(
        json!({"schema":SCHEMA,"state":"stopped","root":m.root,"label":m.label,"quiesce_requested":quiesce_requested,"termination":if released(&m).is_ok() {"confirmed"} else {"unconfirmed"},"continuity":"native_recovery_required"}),
    )
}
fn uninstall(root: &Path) -> Result<Value> {
    let m = manifest(root)?;
    if loaded(&m)? {
        stop(root)?;
    }
    if loaded(&m)? || ready(&m).is_ok() {
        return Err(err(
            "service release is not confirmed; installation retained",
        ));
    }
    let _release = released(&m)?;
    platform::before_uninstall(&m)?;
    fs::remove_file(&m.plist)?;
    ox_native::sync_folder(m.plist.parent().unwrap())?;
    if admitted(&m)? {
        fs::remove_file(admission_path(&m))?;
    }
    fs::remove_file(m.root.join(MANIFEST))?;
    let _ = fs::remove_file(pending_move(&m.root));
    let _ = fs::remove_file(moving_marker(&m));
    ox_native::sync_folder(&m.root)?;
    platform::after_uninstall(&m)?;
    Ok(json!({"schema":SCHEMA,"state":"uninstalled","root":m.root,"data_retained":true}))
}

pub(crate) fn run(args: &[String], root: &Path, bins: &Path) -> Result<bool> {
    if args.get(0).map(String::as_str) != Some("resident")
        || args.get(1).map(String::as_str) != Some("service")
    {
        return Ok(false);
    }
    let action = parse(&args[2..])?;
    Manager::current()?;
    let _guard = match &action {
        Action::Status | Action::Install { .. } => None,
        _ => {
            let canonical = validate_root(root)?;
            Some(local::Lock::acquire(&canonical.join("launch.lock"))?)
        }
    };
    let value = match action {
        Action::Status => status(root)?,
        Action::Install {
            runtime,
            auth_dir,
            agent_dir,
            predecessor,
            local_runtime,
            remote_template,
            graph_policy,
            delegation_policy,
            bind_manager_environment,
        } => install(
            root,
            &runtime,
            auth_dir.as_deref(),
            agent_dir.as_deref(),
            predecessor.as_deref(),
            local_runtime.as_deref(),
            remote_template.as_deref(),
            graph_policy.as_deref(),
            delegation_policy.as_deref(),
            bind_manager_environment,
        )?,
        Action::Start => start(root)?,
        Action::Update => follow(root, bins, true)?,
        Action::Stop => stop_asked(root)?,
        Action::Uninstall => uninstall(root)?,
    };
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(true)
}

fn follow_stop_window(args: &[String]) -> Result<Duration> {
    let [flag, seconds] = args else { return Err(err("follow accepts only --timeout SECONDS")); };
    if flag != "--timeout" { return Err(err("follow accepts only --timeout SECONDS")); }
    Ok(Duration::from_secs(seconds.parse::<u32>()?.into()))
}

pub(crate) fn management(args: &[String], root: &Path, bins: &Path) -> Result<bool> {
    if !owns(root)? {
        return Ok(false);
    }
    let Some(verb) = args.first().map(String::as_str) else {
        return Ok(false);
    };
    if !matches!(
        verb,
        "status" | "--status" | "start" | "stop" | "restart" | "follow" | "logs"
    ) {
        return Ok(false);
    }
    let timeout = if args.len() == 1 { None }
    else if verb == "follow" { Some(follow_stop_window(&args[1..])?) }
    else {
        return Err(err(
            "service-owned roots use resident service commands without ordinary management flags",
        ));
    };
    let _guard = if matches!(verb, "start" | "stop" | "restart" | "follow") {
        let canonical = validate_root(root)?;
        Some(local::Lock::acquire(&canonical.join("launch.lock"))?)
    } else {
        None
    };
    let value = match verb {
        "status" | "--status" => status(root)?,
        "start" => start(root)?,
        "stop" => stop_asked(root)?,
        "restart" => {
            stop(root)?;
            start(root)?
        }
        "follow" => match timeout {
            Some(timeout) => follow_with_timeout(root, bins, false, timeout)?,
            None => follow(root, bins, false)?,
        },
        "logs" => {
            let m = manifest(root)?;
            json!({"root":m.root,"stdout":m.ready,"stderr":m.stderr})
        }
        _ => unreachable!(),
    };
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(true)
}

