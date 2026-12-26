mod calls;
mod listing;
mod process_tools;

pub(crate) use calls::{hooked, rehooked, run, unpacked, CALL, LOOK};
pub(crate) use listing::command;
pub(crate) use process_tools::{serve as process_tools, NAME as PROCESS_TOOLS};

use crate::{host::environment::{self, Variables}, tools};
use ox_mcp::{Caller, Connection, Failure, Tool};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex, MutexGuard, TryLockError},
    thread,
    time::{Duration, Instant},
};

const START: Duration = Duration::from_secs(30);
const FIRST_START: Duration = Duration::from_secs(120);
const ONE_CALL: Duration = Duration::from_secs(600);
const IDLE: Duration = Duration::from_secs(30 * 60);
const AGAIN: Duration = Duration::from_secs(5 * 60);

static IN_TERMINAL: AtomicBool = AtomicBool::new(false);

#[derive(Clone)]
struct Server {
    name: String,
    way: Way,
    folder: Option<PathBuf>,
    limit: Duration,
    id: String,
    place: String,
    path: Option<String>,
    variables: Option<Arc<Variables>>,
}

#[derive(Clone, Debug)]
enum Way {
    Program { command: String, args: Vec<String>, env: BTreeMap<String, String> },
    Address { url: String, headers: BTreeMap<String, String> },
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Known {
    id: String,
    tools: Vec<Tool>,
    about: Option<String>,
    trouble: Option<String>,
    path: Option<String>,
}

struct Slot {
    open: Mutex<Option<Arc<Connection>>>,
    used: Mutex<Instant>,
}

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn settings() -> Result<Value, String> {
    let mut settings = crate::hooks::settings()?;
    let path = crate::system_prompt::agent_dir().join("mcp-servers.json");
    let older: Value = match ox_resources::read(&path)? {
        Some(text) => serde_json::from_str(&text).map_err(|error| format!("{} cannot be read: {error}", path.display()))?,
        None => Value::Null,
    };
    let mut servers = settings["mcpServers"].as_object().cloned().unwrap_or_default();
    let tools = path.with_file_name(process_tools::FILE);
    if let Some(own) = std::env::current_exe().ok().filter(|_| tools.is_file()) {
        servers.entry(process_tools::NAME).or_insert_with(|| json!({"command": own, "args": [process_tools::NAME, tools]}));
    }
    for entry in older["servers"].as_array().into_iter().flatten() {
        let Some(name) = entry["name"].as_str() else { continue };
        let mut entry = entry.clone();
        entry["timeout"] = entry["callTimeoutMs"].clone();
        servers.entry(name).or_insert(entry);
    }
    settings["mcpServers"] = servers.into();
    Ok(settings)
}

fn entries(settings: &Value) -> Vec<(String, Result<Server, String>)> {
    settings["mcpServers"].as_object().into_iter().flatten().map(|(name, entry)| (name.clone(), server(name, entry))).collect()
}

fn switched_off(entry: &Value) -> bool {
    entry["disabled"] == true || entry["enabled"] == false
}

fn wanted() -> Vec<(String, Result<Server, String>)> {
    let settings = settings().or_else(|_| crate::hooks::settings()).unwrap_or_default();
    entries(&settings).into_iter().filter(|(name, _)| !switched_off(&settings["mcpServers"][name])).collect()
}

pub(crate) fn connected() -> bool {
    !wanted().is_empty()
}

fn server(name: &str, entry: &Value) -> Result<Server, String> {
    if switched_off(entry) {
        return Err("it is switched off".into());
    }
    let (path, variables) = (crate::host::search_path::current(), environment::current());
    let variable = |name: &str| {
        let own = if name == "PATH" { path.clone() } else { variables.as_ref().and_then(|variables| variables.get(name).cloned()) };
        own.or_else(|| std::env::var(name).ok())
    };
    let filled = |text: &str| filled(text, &variable);
    let text = |key: &str| filled(entry[key].as_str().unwrap_or_default());
    let texts = |key: &str| -> Result<BTreeMap<String, String>, String> {
        entry[key].as_object().into_iter().flatten()
            .map(|(key, value)| Ok((key.clone(), filled(&value.as_str().map_or_else(|| value.to_string(), str::to_owned))?))).collect()
    };
    let way = match entry["type"].as_str() {
        None | Some("stdio") if entry["command"].is_string() => Way::Program {
            command: text("command")?,
            args: entry["args"].as_array().into_iter().flatten().filter_map(Value::as_str).map(filled).collect::<Result<_, _>>()?,
            env: texts("env")?,
        },
        None | Some("http" | "streamable-http" | "streamableHttp") if entry["url"].is_string() => Way::Address { url: text("url")?, headers: texts("headers")? },
        Some("sse") => return Err("OX does not speak the transport sse, which MCP has given up".into()),
        None | Some("stdio" | "http" | "streamable-http" | "streamableHttp") => return Err("it has neither a command nor a url".into()),
        Some(kind) => return Err(format!("OX does not know the type {kind}")),
    };
    let limit = entry["timeout"].as_u64().filter(|limit| *limit > 0).map_or(ONE_CALL, Duration::from_millis);
    let id = format!("{:x}", Sha256::digest(format!("{name} {entry}")));
    let place = format!("{:x}", Sha256::digest(format!("{id} {way:?} {:?}", environment::said())));
    let folder = entry["cwd"].is_string().then(|| text("cwd")).transpose()?.map(PathBuf::from);
    Ok(Server { name: name.to_owned(), way, folder, limit, id, place, path, variables })
}

fn filled(text: &str, variable: &dyn Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut missing = None;
    let pattern = regex::Regex::new(r"\$\{(\w+)(?::-([^}]*))?\}").map_err(|error| error.to_string())?;
    let filled = pattern.replace_all(text, |found: &regex::Captures<'_>| {
        variable(&found[1]).or_else(|| found.get(2).map(|other| other.as_str().to_owned())).unwrap_or_else(|| {
            missing.get_or_insert_with(|| found[1].to_owned());
            String::new()
        })
    }).into_owned();
    missing.map_or(Ok(filled), |name| Err(format!("the variable {name} is not set")))
}

pub(crate) fn filled_here(text: &str) -> Result<String, String> {
    filled(text, &|name| {
        let own = if name == "PATH" { crate::host::search_path::current() } else { environment::current().and_then(|variables| variables.get(name).cloned()) };
        own.or_else(|| std::env::var(name).ok())
    })
}

fn record() -> Option<PathBuf> {
    crate::models::display_path().ok().map(|settings| settings.with_file_name("mcp-tools.json"))
}

fn known() -> BTreeMap<String, Known> {
    record().and_then(|path| fs::read(path).ok()).and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or_default()
}

fn known_of(server: &Server, known: &mut BTreeMap<String, Known>) -> Option<Known> {
    known.remove(&server.name).filter(|known| known.id == server.id)
}

fn remember(server: &Server, now: impl FnOnce(Known) -> Known) {
    static WRITING: Mutex<()> = Mutex::new(());
    let _writing = held(&WRITING);
    let mut all = known();
    let before = known_of(server, &mut all).unwrap_or_default();
    let now = Known { id: server.id.clone(), ..now(before.clone()) };
    if now == before {
        return;
    }
    all.insert(server.name.clone(), now);
    if let Some(path) = record() {
        let _ = crate::atomic_file::replace(&path, |file| file.write_all(&serde_json::to_vec(&all)?));
    }
}

fn sign_ins() -> PathBuf {
    ox_auth::auth_path().map(|path| path.with_file_name("mcp.json")).unwrap_or_default()
}

fn not_started(server: &Server, failure: &Failure, limit: Duration) -> String {
    match failure {
        Failure::SignIn => format!("needs a sign-in. The person runs: ox mcp login {}", server.name),
        Failure::Stopped => "was not started: you stopped it".into(),
        Failure::TimedOut(words) => format!("did not start within {} s{words}", limit.as_secs()),
        Failure::Said(why) | Failure::Lost(why) => format!("did not start: {why}"),
    }
}

fn has_folder(command: &str) -> bool {
    Path::new(command).components().count() > 1
}

pub(crate) fn find(command: &str, folder: &Path, path: &OsStr) -> Option<PathBuf> {
    let mut endings = vec![String::new()];
    if cfg!(windows) {
        if Path::new(command).extension().is_none() {
            endings.clear();
        }
        let more = std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into());
        endings.extend(more.split(';').map(str::to_owned));
    }
    let folders = if has_folder(command) { vec![folder.to_owned()] } else { std::env::split_paths(path).collect() };
    folders.iter().flat_map(|folder| endings.iter().map(move |ending| folder.join(format!("{command}{ending}")))).find(|file| file.is_file())
}

fn search_path(server: &Server, folder: &Path) -> Option<String> {
    let Way::Program { command, env, .. } = &server.way else { return None };
    let own = std::env::var_os("PATH").map(|path| path.to_string_lossy().into_owned());
    let worked = known_of(server, &mut known()).and_then(|known| known.path);
    let order = if IN_TERMINAL.load(Ordering::SeqCst) { [own.clone(), worked, None] } else { [worked, server.path.clone(), own.clone()] };
    let found = order.into_iter().flatten().find(|path| find(command, folder, path.as_ref()).is_some());
    env.get("PATH").cloned().or(found).or(own)
}

pub(crate) fn program(command: &str, args: &[String], env: &BTreeMap<String, String>, folder: &Path, path: &str, variables: Option<&Variables>) -> Result<Command, String> {
    let found = find(command, folder, path.as_ref()).ok_or_else(|| match has_folder(command) {
        true => format!("{command} was not found"),
        false => format!("{command} was not found in {path}"),
    })?;
    let mut program = Command::new(found);
    tools::set_environment(&mut program, variables);
    program.args(args).env("PATH", path).envs(env).current_dir(folder);
    Ok(program)
}

fn start(server: &Server, folder: &Path, limit: Duration, stop: Option<&AtomicBool>) -> Result<Connection, Failure> {
    let caller = Caller { version: env!("CARGO_PKG_VERSION"), limit, stop };
    let folder = server.folder.as_deref().unwrap_or(folder);
    let path = search_path(server, folder);
    let opened = match &server.way {
        Way::Program { command, args, env } => program(command, args, env, folder, path.as_deref().unwrap_or_default(), server.variables.as_deref())
            .map_err(Failure::Lost).and_then(|program| Connection::program(program, caller)),
        Way::Address { url, headers } => Connection::address(&server.name, url, headers, &sign_ins(), caller),
    };
    let listed = opened.and_then(|connection| list(server, &connection, caller).map(|()| connection));
    listed.inspect(|_| remember(server, |now| Known { path, ..now })).inspect_err(|failure| {
        if !matches!(failure, Failure::Stopped) {
            remember(server, |before| Known { trouble: Some(not_started(server, failure, limit)), ..before });
        }
    })
}

fn list(server: &Server, connection: &Connection, caller: Caller<'_>) -> Result<(), Failure> {
    let tools = connection.tools(caller)?;
    remember(server, |before| Known { tools, about: connection.about(), trouble: None, ..before });
    Ok(())
}

fn read(server: &Server, folder: &Path, limit: Duration, stop: Option<&AtomicBool>) -> Result<(), Failure> {
    let connection = reach(server, folder, limit, stop)?;
    if known_of(server, &mut known()).is_some_and(|known| known.trouble.is_none()) {
        return Ok(());
    }
    list(server, &connection, Caller { version: env!("CARGO_PKG_VERSION"), limit, stop })
}

static SLOTS: Mutex<BTreeMap<String, Arc<Slot>>> = Mutex::new(BTreeMap::new());

fn slots() -> MutexGuard<'static, BTreeMap<String, Arc<Slot>>> {
    held(&SLOTS)
}

pub(crate) fn in_use() -> bool {
    SLOTS.try_lock().map_or(true, |slots| slots.values().any(|slot| {
        slot.open.try_lock().map_or(true, |open| open.as_ref().is_some_and(|connection| connection.alive()))
    }))
}

fn reach(server: &Server, folder: &Path, limit: Duration, stop: Option<&AtomicBool>) -> Result<Arc<Connection>, Failure> {
    let key = match server.way {
        Way::Program { .. } => format!("{} {}", server.place, folder.display()),
        Way::Address { .. } => server.place.clone(),
    };
    let slot = slots().entry(key.clone()).or_insert_with(|| {
        let slot = Arc::new(Slot { open: Mutex::new(None), used: Mutex::new(Instant::now()) });
        end_when_idle(key, slot.clone());
        slot
    }).clone();
    loop {
        let open = match slot.open.try_lock() {
            Ok(open) => Some(open),
            Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        if let Some(mut open) = open {
            *held(&slot.used) = Instant::now();
            if let Some(connection) = open.as_ref().filter(|connection| connection.alive()) {
                return Ok(connection.clone());
            }
            let connection = Arc::new(start(server, folder, limit, stop)?);
            *open = Some(connection.clone());
            return Ok(connection);
        }
        if stop.is_some_and(|stop| stop.load(Ordering::SeqCst)) {
            return Err(Failure::Stopped);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn end_when_idle(key: String, slot: Arc<Slot>) {
    let _ = thread::Builder::new().name("ox-mcp-idle".into()).spawn(move || loop {
        thread::sleep(Duration::from_secs(60));
        let mut slots = slots();
        let Ok(mut open) = slot.open.try_lock() else { continue };
        let busy = Arc::strong_count(&slot) > 2 || open.as_ref().is_some_and(|connection| Arc::strong_count(connection) > 1);
        if !busy && held(&slot.used).elapsed() > IDLE {
            if let Some(connection) = open.take() {
                connection.end();
            }
            slots.remove(&key);
            return;
        }
    });
}

pub(crate) fn end_all() {
    let open: Vec<_> = slots().values().filter_map(|slot| slot.open.try_lock().ok()?.take()).collect();
    ox_mcp::end_all(&open, Duration::from_secs(2));
}

fn warm(server: &Server, folder: &Path) {
    let (server, folder) = (server.clone(), folder.to_owned());
    let _ = thread::Builder::new().name("ox-mcp-start".into()).spawn(move || read(&server, &folder, FIRST_START, None));
}

fn learn(server: &Server) {
    let server = server.clone();
    let _ = thread::Builder::new().name("ox-mcp-learn".into()).spawn(move || {
        let home = std::env::home_dir().unwrap_or_default();
        if let Ok(connection) = start(&server, &home, FIRST_START, None) {
            connection.end();
        }
    });
}

fn names(tools: &[Tool]) -> String {
    tools.iter().map(|tool| tool.name.as_str()).collect::<Vec<_>>().join(", ")
}

pub(crate) fn lines(offered: &[String]) -> Option<String> {
    static ASKED: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());
    let servers = if offered.iter().any(|name| name == CALL) { wanted() } else { Vec::new() };
    if servers.is_empty() {
        return None;
    }
    let mut all = known();
    let mut lines = format!("MCP servers. {LOOK} shows what a tool does and takes, {CALL} runs it.");
    for (name, server) in &servers {
        let server = match server {
            Ok(server) => server,
            Err(why) => {
                lines.push_str(&format!("\n- {name}: not used: {why}"));
                continue;
            }
        };
        let known = known_of(server, &mut all);
        if known.as_ref().is_none_or(|known| known.trouble.is_some()) {
            let mut asked = held(&ASKED);
            if asked.get(&server.id).is_none_or(|at| at.elapsed() > AGAIN) {
                asked.insert(server.id.clone(), Instant::now());
                learn(server);
            }
        }
        let line = match known {
            None => format!("its tools are not known yet, {LOOK} reads them"),
            Some(Known { tools, trouble: None, .. }) => names(&tools),
            Some(Known { tools, trouble: Some(trouble), .. }) => {
                let trouble = trouble.lines().next().unwrap_or_default();
                if tools.is_empty() { trouble.into() } else { format!("{trouble}. Its tools before that: {}", names(&tools)) }
            }
        };
        lines.push_str(&format!("\n- {name}: {line}"));
    }
    Some(lines)
}
