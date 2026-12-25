use crate::{err, host_process::{hung, HostProcess}, local, wire::Wire, Result};
use ox_native::OpenOptionsExt;
use serde_json::{json, Value};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const LOG_BYTES: u64 = 256 * 1024;

#[derive(Debug)]
enum ResidentCommand {
    Status,
    Export,
    Quiesce { request_id:String, grace_ms:u64 },
    Enroll,
    Mode {
        agent_id: String,
        expected_revision: u64,
        mode: ox_host_wire::host::ResidentMode,
    },
}

fn resident_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value)
        .is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == value)
}

fn resident_command(args: &[String]) -> Result<ResidentCommand> {
    match args.first().map(String::as_str) {
        Some("status") if args.len() == 1 => Ok(ResidentCommand::Status),
        Some("enroll") if args.len() == 1 => Ok(ResidentCommand::Enroll),
        Some("export") if args.len() == 1 => Ok(ResidentCommand::Export),
        Some("quiesce") => {
            let mut request_id=None;let mut grace_ms=30_000;let mut seen=std::collections::BTreeSet::new();
            let mut i=1;
            while i<args.len() {
                let key=args[i].as_str();
                if i+1>=args.len() || !seen.insert(key) {return Err(err("invalid or duplicate quiesce selector"));}
                match key {
                    "--request"=> {if !resident_id(&args[i+1]) {return Err(err("quiesce request must be a canonical UUID"));}request_id=Some(args[i+1].clone());},
                    "--grace-ms"=> {grace_ms=args[i+1].parse::<u64>()?;if !(1..=300_000).contains(&grace_ms) {return Err(err("quiesce grace must be 1..300000 ms"));}},
                    _=>return Err(err("unknown quiesce selector")),
                }i+=2;
            }
            Ok(ResidentCommand::Quiesce {request_id:request_id.unwrap_or_else(||uuid::Uuid::new_v4().to_string()),grace_ms})
        },
        Some("mode") => {
            let mode = match args.get(1).map(String::as_str) {
                Some("enabled") => ox_host_wire::host::ResidentMode::Enabled,
                Some("paused") => ox_host_wire::host::ResidentMode::Paused,
                Some("retired") => ox_host_wire::host::ResidentMode::Retired,
                _ => return Err(err("resident mode requires enabled, paused or retired")),
            };
            let mut flags = std::collections::BTreeMap::new();
            let mut index = 2;
            while index < args.len() {
                let flag = args[index].as_str();
                if !matches!(flag, "--agent" | "--expected-revision")
                    || index + 1 >= args.len()
                    || flags.insert(flag, args[index + 1].as_str()).is_some()
                {
                    return Err(err("invalid or duplicate resident arguments; use ox-runtime --help"));
                }
                index += 2;
            }
            let agent_id = *flags.get("--agent").ok_or_else(|| err("--agent UUID is required"))?;
            if !resident_id(agent_id) {
                return Err(err("--agent must be a canonical resident UUID"));
            }
            let revision = *flags.get("--expected-revision")
                .ok_or_else(|| err("--expected-revision is required"))?;
            if revision.is_empty() || !revision.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(err("resident revision must be a positive integer"));
            }
            let expected_revision = revision.parse::<u64>()?;
            if expected_revision == 0 || expected_revision > i64::MAX as u64 {
                return Err(err("resident revision is outside the native range"));
            }
            Ok(ResidentCommand::Mode { agent_id: agent_id.to_owned(), expected_revision, mode })
        }
        _ => Err(err("use resident status, resident enroll, or resident mode MODE --agent UUID --expected-revision N")),
    }
}

fn resident_call(request: &ResidentCommand, mut call: impl FnMut(Value) -> Result<Value>) -> Result<Value> {
    let hello = call(json!({"type":"hello"}))?;
    let boot = hello["boot"].as_str()
        .ok_or_else(|| err("host boot proof is unavailable"))?;
    let command = match request {
        ResidentCommand::Status => ox_host_wire::host::Command::GetResident {},
        ResidentCommand::Export => ox_host_wire::host::Command::GetResidentExport {},
        ResidentCommand::Quiesce {request_id,grace_ms} => ox_host_wire::host::Command::QuiesceHost {boot:boot.to_owned(),request_id:request_id.clone(),grace_ms:*grace_ms},
        ResidentCommand::Enroll => ox_host_wire::host::Command::EnrollResident { boot: boot.to_owned() },
        ResidentCommand::Mode { agent_id, expected_revision, mode } => ox_host_wire::host::Command::SetResidentMode {
            boot: boot.to_owned(), agent_id: agent_id.clone(), expected_revision: *expected_revision, mode: *mode,
        },
    };
    call(serde_json::to_value(command)?)
}

fn resident_record(path: &Path) -> Result<Value> {
    let mut file = checked_file(path)?;
    let mut raw = Vec::new();
    std::io::Read::by_ref(&mut file).read_to_end(&mut raw)?;
    Ok(serde_json::from_slice(&raw)?)
}

fn resident_endpoint(root: &Path) -> Result<PathBuf> {
    if let Some(socket)=crate::resident_service::endpoint(root)? {return Ok(socket);}
    if !root.is_absolute() {
        return Err(err("host root must be absolute"));
    }
    let active = resident_record(&root.join("host.json"))
        .or_else(|_| resident_record(&root.join("launch-intent.json")))?;
    let ready = resident_record(&local::inside(root, active["ready"].as_str().ok_or_else(|| err("host ready path missing"))?))?;
    Ok(local::inside(root, ready["socket"].as_str().ok_or_else(|| err("host socket missing"))?))
}

fn resident_result(request: &ResidentCommand, root: &Path) -> Result<Value> {
    let observed = (|| {
        let socket = resident_endpoint(root)?;
        let mut wire = Wire::connect(&socket)?;
        resident_call(request, |command| wire.call(command))
    })();
    match observed {
        Err(error) if matches!(request, ResidentCommand::Status) => Ok(json!({
            "schema":"oxv1.resident-unavailable.v1", "state":"unavailable", "root":root,
            "observation_available":false, "error":error.to_string(),
        })),
        result => result,
    }
}

fn resident(args: &[String], root: &Path) -> Result<()> {
    let request = resident_command(args)?;
    println!("{}", serde_json::to_string_pretty(&resident_result(&request, root)?)?);
    Ok(())
}

#[derive(Debug)]
struct AgentCommand {socket:PathBuf,session:String,command:Value,mutation:bool}
fn agent_command(args:&[String])->Result<AgentCommand> {
    let name=args.first().map(String::as_str).ok_or_else(||err("missing agent command"))?;
    if !matches!(name,"graph"|"stop-agent"|"open-agent"|"close-agent") {return Err(err("unknown agent command"));}
    let mut flags=std::collections::BTreeMap::new();
    let mut i=1;
    while i<args.len() {
        let flag=args[i].as_str();
        let allowed=matches!(flag,"--socket"|"--session")
            || (name=="graph" && matches!(flag,"--operation"|"--after"|"--limit"))
            || (matches!(name,"open-agent"|"close-agent") && flag=="--expected-revision");
        if !allowed || i+1>=args.len() || flags.insert(flag,args[i+1].as_str()).is_some() {
            return Err(err("invalid or duplicate agent selector; use --help"));
        }i+=2;
    }
    let socket=PathBuf::from(*flags.get("--socket").ok_or_else(||err("--socket ABS is required; host is never auto-started"))?);
    if !socket.is_absolute() {return Err(err("--socket must be absolute"));}
    let session=flags.get("--session").ok_or_else(||err("--session is required"))?.to_string();
    ox_host_wire::host::PeerRef{session:session.clone(),operation:"selector".into()}.validate().map_err(|_|err("invalid session selector"))?;
    let command=if name=="graph" {
        let operation=flags.get("--operation").ok_or_else(||err("--operation is required"))?.to_string();
        ox_host_wire::host::PeerRef{session:session.clone(),operation:operation.clone()}.validate().map_err(|_|err("invalid operation selector"))?;
        let after=flags.get("--after").unwrap_or(&"0").parse::<i64>()?;
        let limit=flags.get("--limit").unwrap_or(&"32").parse::<u16>()?;
        if after<0 || !(1..=64).contains(&limit) {return Err(err("graph requires after>=0 and limit1..64"));}
        json!({"type":"get_graph","session":session,"operation":operation,"after":after,"limit":limit})
    }else if name=="stop-agent" {json!({"type":"stop_agent"})}
    else {
        let revision=flags.get("--expected-revision").ok_or_else(||err("--expected-revision is required"))?.parse::<u64>()?;
        if revision>=i64::MAX as u64 {return Err(err("agent revision exceeds native range"));}
        json!({"type":"set_agent_open","open":name=="open-agent","expected_revision":revision})
    };
    Ok(AgentCommand{socket,session,command,mutation:name!="graph"})
}
fn agent_call(request:&AgentCommand,mut call:impl FnMut(Value)->Result<Value>)->Result<Value> {
    call(json!({"type":"attach","session":request.session}))?;
    let mut command=request.command.clone();
    if request.mutation {
        let granted=call(json!({"type":"acquire_writer","session":request.session,"ttl_ms":60000}))?;
        command["writer"]=granted["writer"].clone();
    }
    call(command)
}
pub(crate) fn agent(args:&[String])->Result<()> {
    let request=agent_command(args)?;
    let mut wire=Wire::connect(&request.socket)?;
    let result=agent_call(&request,|command|wire.call(command))?;
    println!("{}",serde_json::to_string_pretty(&result)?);Ok(())
}
fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
fn checked_file(path: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(ox_native::O_NONBLOCK)
        .open(path)?;
    Ok(f)
}
fn alive(v: &Value) -> Result<bool> {
    crate::resident_service::recorded_service_alive(v)
}
fn record(root: &Path) -> Result<Option<(Value, Value)>> {
    let active = root.join("host.json");
    let intent = root.join("launch-intent.json");
    let r = if exists(&active)? { local::read(&active)? }
        else if exists(&intent)? {
            let r = local::read(&intent)?;
            if local::ready(root, &r).is_err() { return Ok(None); }
            r
        } else { return Ok(None); };
    let path = local::inside(root, r["ready"].as_str().ok_or_else(|| err("missing ready path"))?);
    let mut v = local::read(&path)?;
    let sock = local::inside(root, v["socket"].as_str().ok_or_else(|| err("missing socket"))?);
    v["socket"] = json!(sock);
    Ok(Some((r, v)))
}
fn released(root: &Path, v: &Value) -> Result<bool> {
    if alive(v)? || crate::resident_service::endpoint_held(Path::new(v["socket"].as_str().unwrap()))? {
        return Ok(false);
    }
    let f = checked_file(&root.join("host.lock"))?;
    match f.try_lock() {
        Ok(()) => {
            f.unlock()?;
            Ok(true)
        }
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(e) => Err(err(e.to_string())),
    }
}
fn status(root: &Path, bins: Option<&Path>) -> Result<Value> {
    if !root.is_absolute() {
        return Err(err("host root must be absolute"));
    }
    if !exists(root)? {
        return Ok(json!({"state":"not_started","root":root}));
    }
    local::private_dir(root)?;
    let Some((_r, v)) = record(root)? else {
        if exists(&root.join("launch-intent.json"))? {
            return Ok(json!({"state":"launch_unconfirmed","root":root,"observation_only":true}));
        }
        return Ok(json!({"state":"not_started","root":root}));
    };
    if released(root, &v)? {
        return Ok(json!({"state":"stopped","boot":v["boot"],"pid":v["pid"],"root":root}));
    }
    let observed = Wire::connect(Path::new(v["socket"].as_str().unwrap()))
        .and_then(|mut wire| wire.call(json!({"type":"hello"})));
    let hello = match observed {
        Ok(v) => v,
        Err(e) => {
            return Ok(
                json!({"state":"unavailable","root":root,"recorded_boot":v["boot"],
            "recorded_pid":v["pid"],"pid_present":alive(&v)?,"completion_confirmed":false,"error":e.to_string()}),
            )
        }
    };
    let mut v = v;
    v["boot"] = hello["boot"].clone();
    if !hello["pid"].is_null() { v["pid"] = hello["pid"].clone(); }
    let runtime = bins.map(|bins| match local::standing(&v, &hello, bins) {
        local::Standing::Current => json!({"current":true}),
        local::Standing::Superseded { image, selected } => {
            json!({"current":false,"image":image,"selected":selected,"idle":local::idle(&hello)})
        }
        local::Standing::Unknown => json!({"current":null}),
    });
    Ok(
        json!({"state":if hello["stopping"]==true {"stopping"}else{"running"},
        "root":root,"pid":v["pid"],"socket":v["socket"],"boot":v["boot"],
        "other_connections":hello["connections"].as_u64().map(|n|n.saturating_sub(1)),
        "runtime":runtime,"observation_only":true,"host":hello}),
    )
}
pub(crate) fn stop(root: &Path, timeout: Duration) -> Result<()> {
    leave(root, timeout, |hello| Some(json!({"type":"stop_host","boot":hello["boot"]}))).map(|_| ())
}
pub(crate) fn step_down(root: &Path, timeout: Duration) -> Result<bool> {
    let left = leave(root, timeout, |hello| local::at_rest(hello).then(|| {
        if hello["capabilities"].as_array().is_some_and(|names| names.iter().any(|name| name == "resident_quiesce_v1")) {
            json!({"type":"quiesce_host","boot":hello["boot"],"request_id":uuid::Uuid::new_v4().to_string(),"grace_ms":1000})
        } else {
            json!({"type":"stop_host","boot":hello["boot"]})
        }
    }));
    match left {
        Err(error) if crate::wire::refusal(error.as_ref()).is_some() => Ok(false),
        left => left,
    }
}
fn leave(root: &Path, timeout: Duration, asked: impl Fn(&Value) -> Option<Value>) -> Result<bool> {
    let Some((_r, v)) = record(root)? else {
        return Err(err("no host identity; refusing to infer stopped state"));
    };
    if released(root, &v)? {
        return Ok(true);
    }
    let reached = Wire::connect(Path::new(v["socket"].as_str().unwrap()))
        .and_then(|mut wire| wire.call(json!({"type":"hello"})).map(|hello| (wire, hello)));
    let (mut wire, hello) = match reached {
        Ok(reached) => reached,
        Err(error) => {
            let host = hung(error.as_ref()).or_else(|| HostProcess::recorded(&v)).ok_or(error)?;
            host.end();
            return Ok(true);
        }
    };
    let Some(request) = asked(&hello) else { return Ok(false) };
    let mut v = v;
    v["boot"] = hello["boot"].clone();
    if !hello["pid"].is_null() && hello["pid"] != v["pid"] {
        v["pid"] = hello["pid"].clone();
        v["birth"] = Value::Null;
    }
    let deadline = Instant::now() + timeout;
    if let Err(e) = wire.call(request) {
        if crate::wire::refusal(e.as_ref()).is_some() {
            return Err(e);
        }
        eprintln!("stop acknowledgement unavailable: {e}; verifying exit without retry");
    }
    drop(wire);
    loop {
        if released(root, &v)? {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            if let Some(host) = HostProcess::recorded(&v) { host.end(); }
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}
fn log_path(root: &Path) -> Result<PathBuf> {
    let pointer = if exists(&root.join("host.json"))? {
        root.join("host.json")
    } else {
        root.join("launch-intent.json")
    };
    let r = local::read(&pointer)?;
    let ready = Path::new(
        r["ready"]
            .as_str()
            .ok_or_else(|| err("missing log identity"))?,
    );
    let id = ready
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| s.strip_prefix("ready-"))
        .and_then(|s| s.strip_suffix(".jsonl"))
        .ok_or_else(|| err("invalid log identity"))?;
    Ok(root.join(format!("host-{id}.log")))
}
fn tail(f: &mut File, lines: usize) -> Result<Vec<u8>> {
    let len = f.metadata()?.len();
    let mut window = LOG_BYTES;
    loop {
        let start = len.saturating_sub(window);
        f.seek(SeekFrom::Start(start))?;
        let mut bytes = Vec::new();
        Read::by_ref(f).take(len - start).read_to_end(&mut bytes)?;
        let end = bytes.len();
        let from = (0..end).rev().filter(|i| bytes[*i] == b'\n' && i + 1 < end).nth(lines.saturating_sub(1)).map(|i| i + 1);
        if from.is_some() || start == 0 {
            return Ok(bytes.split_off(from.unwrap_or(0)));
        }
        window = window.saturating_mul(2);
    }
}
fn logs(root: &Path, lines: usize, follow: bool) -> Result<()> {
    if !root.is_absolute() || !exists(root)? {
        return Err(err("host root does not exist"));
    }
    local::private_dir(root)?;
    let path = log_path(root)?;
    let mut f = checked_file(&path)?;
    eprintln!(
        "{}{}",
        path.display(),
        if follow {
            " (following this host only; Ctrl+C exits)"
        } else {
            ""
        }
    );
    let out = std::io::stdout();
    let mut out = out.lock();
    out.write_all(&tail(&mut f, lines)?)?;
    out.flush()?;
    if !follow {
        return Ok(());
    }
    let mut buf = [0; 8192];
    loop {
        if f.metadata()?.len() < f.stream_position()? {
            f.seek(SeekFrom::Start(0))?;
        }
        let n = f.read(&mut buf)?;
        if n == 0 {
            std::thread::sleep(Duration::from_millis(200));
        } else {
            out.write_all(&buf[..n])?;
            out.flush()?;
        }
    }
}
pub fn run(args: &[String], root: &Path, bins: &Path) -> Result<bool> {
    let Some(name) = args.first().map(String::as_str) else {
        return Ok(false);
    };
    if name == "resident" {
        if crate::resident_service::run(args,root,bins)? {return Ok(true);}
        resident(&args[1..], root)?;
        return Ok(true);
    }
    if matches!(name,"graph"|"stop-agent"|"open-agent"|"close-agent") {agent(args)?;return Ok(true);}
    if !matches!(
        name,
        "status" | "--status" | "start" | "stop" | "restart" | "logs" | "follow"
    ) {
        return Ok(false);
    }
    let mut timeout = 30u32;
    let mut lines = 100;
    let mut follow = false;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--timeout" if matches!(name, "stop" | "restart" | "follow") && i + 1 < args.len() => {
                timeout = args[i + 1].parse::<u32>()?;
                i += 2;
            }
            "--lines" if name == "logs" && i + 1 < args.len() => {
                lines = args[i + 1].parse::<usize>()?;
                i += 2;
            }
            "--follow" if name == "logs" && !follow => {
                follow = true;
                i += 1;
            }
            _ => return Err(err("invalid management arguments; use ox-runtime --help")),
        }
    }
    if matches!(name, "status" | "--status") {
        println!("{}", serde_json::to_string_pretty(&status(root, Some(bins))?)?);
        return Ok(true);
    }
    if name == "follow" {
        if !root.is_absolute() {
            return Err(err("host root must be absolute"));
        }
        let value = if exists(root)? {
            local::private_dir(root)?;
            let _lock = local::Lock::acquire(&root.join("launch.lock"))?;
            local::follow(root, bins, Duration::from_secs(timeout.into()))?
        } else {
            json!({"state":"not_started","root":root})
        };
        println!("{}", serde_json::to_string(&value)?);
        return Ok(true);
    }
    if name == "logs" {
        logs(root, lines, follow)?;
        return Ok(true);
    }
    if !root.is_absolute() {
        return Err(err("host root must be absolute"));
    }
    if matches!(name,"start"|"restart"){local::selected_worker_executor()?;}
    if name == "stop" && !exists(root)? {
        println!("Host not started");
        return Ok(true);
    }
    local::private_dir(root)?;
    let _lock = local::Lock::acquire(&root.join("launch.lock"))?;
    if matches!(name, "stop" | "restart")
        && (exists(&root.join("host.json"))? || exists(&root.join("launch-intent.json"))?)
    {
        stop(root, Duration::from_secs(timeout.into()))?;
    } else if name == "stop" {
        return Err(err("no host identity; stopped state unavailable"));
    }
    if name != "stop" {
        println!(
            "{}",
            serde_json::to_string_pretty(&local::ensure_host_locked(root, bins)?)?
        );
    } else {
        println!(
            "Host stopped: PID absent, socket removed, custody released. Session data retained."
        );
    }
    Ok(true)
}

