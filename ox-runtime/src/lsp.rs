mod connection;
mod listing;

pub(crate) use listing::{command, control};

use crate::{hooks::{self, Said}, host::{environment, limits::{self, Sandbox}, search_path}, mcp, tools::{self, ToolStatus}};
use connection::{Connection, Problem};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant},
};

const START: Duration = Duration::from_secs(120);
const SHORT: Duration = Duration::from_millis(500);
const LAST: Duration = Duration::from_secs(5);
const IDLE: Duration = Duration::from_secs(10 * 60);
const AGAIN: Duration = Duration::from_secs(5 * 60);
const SHOWN: usize = 10;

struct Known {
    name: &'static str,
    args: &'static [&'static str],
    languages: &'static [(&'static str, &'static str)],
    marks: &'static [&'static str],
}

const KNOWN: [Known; 4] = [
    Known { name: "rust-analyzer", args: &[], languages: &[(".rs", "rust")], marks: &["Cargo.lock", "Cargo.toml", "rust-project.json"] },
    Known {
        name: "typescript-language-server",
        args: &["--stdio"],
        languages: &[
            (".ts", "typescript"), (".tsx", "typescriptreact"), (".mts", "typescript"), (".cts", "typescript"),
            (".js", "javascript"), (".jsx", "javascriptreact"), (".mjs", "javascript"), (".cjs", "javascript"),
        ],
        marks: &["package-lock.json", "bun.lock", "bun.lockb", "pnpm-lock.yaml", "yarn.lock", "tsconfig.json", "jsconfig.json", "package.json"],
    },
    Known { name: "gopls", args: &[], languages: &[(".go", "go")], marks: &["go.work", "go.mod"] },
    Known {
        name: "pyright-langserver",
        args: &["--stdio"],
        languages: &[(".py", "python"), (".pyi", "python")],
        marks: &["pyrightconfig.json", "pyproject.toml", "setup.py", "requirements.txt"],
    },
];

#[derive(Clone)]
struct Server {
    name: String,
    id: String,
    command: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    languages: BTreeMap<String, String>,
    marks: &'static [&'static str],
    folder: Option<PathBuf>,
    options: Value,
    settings: Value,
    limit: Duration,
}

enum Slot {
    Open { connection: Arc<Connection>, used: Instant },
    Failed { why: String, at: Instant },
}

#[derive(Default)]
struct Watched {
    files: BTreeMap<PathBuf, Seen>,
    named: BTreeSet<String>,
}

struct Seen {
    server: String,
    connection: Arc<Connection>,
    told: Vec<String>,
    fresh: bool,
}

static RUNNING: Mutex<BTreeMap<String, Slot>> = Mutex::new(BTreeMap::new());
static WATCHED: Mutex<BTreeMap<String, Watched>> = Mutex::new(BTreeMap::new());

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn settings() -> Result<Value, String> {
    let mut settings = hooks::settings()?;
    let path = crate::system_prompt::agent_dir().join("language-servers.json");
    let Some(text) = ox_resources::read(&path)? else { return Ok(settings) };
    let older: Value = serde_json::from_str(&text).map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
    let mut servers = settings["lspServers"].as_object().cloned().unwrap_or_default();
    for entry in older["servers"].as_array().into_iter().flatten() {
        let Some(name) = entry["id"].as_str() else { continue };
        let languages: Map<String, Value> = entry["extensions"].as_array().into_iter().flatten().filter_map(Value::as_str)
            .map(|ending| (ending.to_owned(), entry["languageId"].clone())).collect();
        servers.entry(name).or_insert_with(|| json!({
            "command": entry["program"], "args": entry["args"], "env": entry["environment"], "extensionToLanguage": languages}));
    }
    settings["lspServers"] = servers.into();
    Ok(settings)
}

fn entries(settings: &Value) -> Vec<(String, Result<Server, String>)> {
    settings["lspServers"].as_object().into_iter().flatten().map(|(name, entry)| (name.clone(), server(name, entry))).collect()
}

fn server(name: &str, entry: &Value) -> Result<Server, String> {
    if entry["disabled"] == true || entry["enabled"] == false {
        return Err("it is switched off".into());
    }
    let command = entry["command"].as_str().map(mcp::filled_here).transpose()?;
    let program = command.as_deref().and_then(|command| Path::new(command).file_stem()?.to_str());
    let known = KNOWN.iter().find(|known| known.name == name).or_else(|| KNOWN.iter().find(|known| Some(known.name) == program));
    let args = match entry["args"].as_array() {
        Some(args) => args.iter().filter_map(Value::as_str).map(mcp::filled_here).collect::<Result<_, _>>()?,
        None => known.into_iter().flat_map(|known| known.args).map(|arg| (*arg).to_owned()).collect(),
    };
    let env = entry["env"].as_object().into_iter().flatten()
        .map(|(key, value)| Ok((key.clone(), mcp::filled_here(&value.as_str().map_or_else(|| value.to_string(), str::to_owned))?)))
        .collect::<Result<_, String>>()?;
    let mut languages: BTreeMap<String, String> = entry["extensionToLanguage"].as_object().into_iter().flatten()
        .filter_map(|(ending, language)| Some((format!(".{}", ending.trim_start_matches('.').to_lowercase()), language.as_str()?.to_owned()))).collect();
    if languages.is_empty() {
        languages = known.into_iter().flat_map(|known| known.languages).map(|(ending, language)| ((*ending).to_owned(), (*language).to_owned())).collect();
    }
    if languages.is_empty() {
        return Err("extensionToLanguage does not say which files it is for".into());
    }
    let command = command.or_else(|| known.map(|known| known.name.to_owned())).ok_or("it has no command")?;
    Ok(Server {
        name: name.to_owned(),
        id: format!("{:x}", Sha256::digest(format!("{name} {entry} {:?}", environment::said()))),
        command,
        args,
        env,
        languages,
        marks: known.map_or(&[], |known| known.marks),
        folder: entry["workspaceFolder"].as_str().map(mcp::filled_here).transpose()?.map(PathBuf::from),
        options: entry["initializationOptions"].clone(),
        settings: entry["settings"].clone(),
        limit: entry["startupTimeout"].as_u64().filter(|limit| *limit > 0).map_or(START, Duration::from_millis),
    })
}

fn ending(path: &Path) -> String {
    format!(".{}", path.extension().unwrap_or_default().to_string_lossy().to_lowercase())
}

impl Server {
    fn root(&self, file: &Path, cwd: &Path) -> PathBuf {
        if let Some(folder) = &self.folder {
            return cwd.join(folder);
        }
        let above = |mark: &str| file.ancestors().skip(1).find(|folder| folder.join(mark).exists()).map(Path::to_owned);
        self.marks.iter().find_map(|mark| above(mark)).or_else(|| above(".git"))
            .unwrap_or_else(|| if file.starts_with(cwd) { cwd.to_owned() } else { file.parent().unwrap_or(cwd).to_owned() })
    }

    fn start(&self, root: &Path) -> Result<Arc<Connection>, String> {
        let own = std::env::var_os("PATH").map(|path| path.to_string_lossy().into_owned());
        let has = |path: &String| mcp::find(&self.command, root, path.as_ref()).is_some();
        let found = self.env.get("PATH").cloned().or_else(|| [search_path::current(), own.clone()].into_iter().flatten().find(has));
        let path = found.or(own).unwrap_or_default();
        let program = mcp::program(&self.command, &self.args, &self.env, root, &path, environment::current().as_deref())?;
        Connection::start(program, root.to_owned(), &self.options, self.settings.clone(), self.limit).map_err(|error| error.to_string())
    }

    fn key(&self, root: &Path) -> String {
        format!("{} {}", self.id, root.display())
    }
}

fn reach(server: &Server, root: &Path) -> Result<Arc<Connection>, String> {
    let key = server.key(root);
    let mut running = held(&RUNNING);
    match running.get_mut(&key) {
        Some(Slot::Open { connection, used }) => match connection.ready() {
            Ok(_) => {
                *used = Instant::now();
                return Ok(connection.clone());
            }
            Err(why) => {
                running.insert(key, Slot::Failed { why: why.clone(), at: Instant::now() });
                return Err(why);
            }
        },
        Some(Slot::Failed { why, at }) if at.elapsed() < AGAIN => return Err(why.clone()),
        _ => {}
    }
    match server.start(root) {
        Ok(connection) => {
            running.insert(key.clone(), Slot::Open { connection: connection.clone(), used: Instant::now() });
            let _ = thread::Builder::new().name("ox-lsp-idle".into()).spawn(move || end_when_idle(&key));
            Ok(connection)
        }
        Err(why) => {
            running.insert(key, Slot::Failed { why: why.clone(), at: Instant::now() });
            Err(why)
        }
    }
}

fn end_when_idle(key: &str) {
    loop {
        thread::sleep(Duration::from_secs(60));
        let mut running = held(&RUNNING);
        match running.get(key) {
            Some(Slot::Open { used, .. }) if used.elapsed() <= IDLE => continue,
            Some(Slot::Open { .. }) => {}
            _ => return,
        }
        let ended = running.remove(key);
        drop(running);
        if let Some(Slot::Open { connection, .. }) = ended {
            forget(&connection);
            connection.end();
        }
        return;
    }
}

fn forget(connection: &Arc<Connection>) {
    let mut watched = held(&WATCHED);
    for conversation in watched.values_mut() {
        conversation.files.retain(|_, seen| !Arc::ptr_eq(&seen.connection, connection));
    }
    watched.retain(|_, conversation| !conversation.files.is_empty() || !conversation.named.is_empty());
}

pub(crate) fn end_all() {
    let running = std::mem::take(&mut *held(&RUNNING));
    thread::scope(|scope| {
        for slot in running.values() {
            if let Slot::Open { connection, .. } = slot {
                scope.spawn(|| connection.end());
            }
        }
    });
}

fn conversation() -> String {
    tools::session_env().unwrap_or_default().session_id
}

pub(crate) fn after_tool(name: &str, arguments: Option<&str>, status: ToolStatus) -> Vec<Said> {
    let conversation = conversation();
    let edited = matches!(name, "edit" | "write") && status == ToolStatus::Succeeded;
    let path = arguments.filter(|_| edited).and_then(|arguments| serde_json::from_str::<Value>(arguments).ok())
        .and_then(|arguments| tools::resolve_path(arguments["path"].as_str()?).ok()).and_then(|path| ox_native::canonicalize(path).ok());
    let mut said: Vec<Said> = path.and_then(|path| check(&conversation, &path)).into_iter().collect();
    said.extend(news(&conversation, false));
    said
}

fn check(conversation: &str, path: &Path) -> Option<Said> {
    let limits = limits::current();
    if limits.bare() || limits.sandbox != Sandbox::Off {
        return None;
    }
    let ending = ending(path);
    let server = entries(&settings().ok()?).into_iter().filter_map(|(_, server)| server.ok()).find(|server| server.languages.contains_key(&ending))?;
    let cwd = crate::execution_context::current_dir().and_then(ox_native::canonicalize).ok()?;
    match reach(&server, &server.root(path, &cwd)) {
        Ok(connection) => {
            connection.open(path, &server.languages[&ending]);
            {
                let mut watched = held(&WATCHED);
                let files = &mut watched.entry(conversation.to_owned()).or_default().files;
                let told = files.remove(path).map(|seen| seen.told).unwrap_or_default();
                files.insert(path.to_owned(), Seen { server: server.name, connection: connection.clone(), told, fresh: true });
            }
            connection.answered(path, SHORT, crate::abort_requested);
            None
        }
        Err(why) => {
            let first = held(&WATCHED).entry(conversation.to_owned()).or_default().named.insert(server.name.clone());
            first.then(|| Said::of_server(&server.name, &format!("not running, so edits are not checked: {why}")))
        }
    }
}

fn news(conversation: &str, only_new: bool) -> Vec<Said> {
    let mut watched = held(&WATCHED);
    let Some(watched) = watched.get_mut(conversation) else { return Vec::new() };
    let cwd = crate::execution_context::current_dir().and_then(ox_native::canonicalize).unwrap_or_default();
    let mut said = Vec::new();
    for (path, seen) in &mut watched.files {
        seen.connection.look();
        let Some(problems) = seen.connection.problems(path) else { continue };
        let mut gone = seen.told.clone();
        let new: Vec<&Problem> = problems.iter().filter(|problem| match gone.iter().position(|told| *told == problem.what) {
            Some(at) => {
                gone.remove(at);
                false
            }
            None => true,
        }).collect();
        if new.is_empty() && (only_new || gone.is_empty()) {
            continue;
        }
        let name = path.strip_prefix(&cwd).unwrap_or(path).display();
        let text = match (new.len(), problems.len() - new.len()) {
            (0, 0) => format!("{name} has no errors any more"),
            (0, left) => format!("{name}: errors still there: {left}"),
            (count, 0) => format!("{name} has {count} {}{}", errors(count), rows(&new)),
            (count, left) => format!("{name} has {count} new {}, and {left} from before{}", errors(count), rows(&new)),
        };
        said.push(Said::of_server(&seen.server, &text));
        seen.told = problems.into_iter().map(|problem| problem.what).collect();
    }
    said
}

fn errors(count: usize) -> &'static str {
    if count == 1 { "error" } else { "errors" }
}

fn rows(problems: &[&Problem]) -> String {
    let mut rows: String = problems.iter().take(SHOWN).map(|problem| format!("\n  {}:{} {}", problem.line, problem.column, problem.what)).collect();
    if problems.len() > SHOWN {
        rows.push_str(&format!("\n  and {} more", problems.len() - SHOWN));
    }
    rows
}

pub(crate) fn before_end() -> Vec<Said> {
    let conversation = conversation();
    let fresh: Vec<Arc<Connection>> = held(&WATCHED).get_mut(&conversation).into_iter().flat_map(|watched| watched.files.values_mut())
        .filter_map(|seen| std::mem::take(&mut seen.fresh).then(|| seen.connection.clone())).collect();
    if fresh.is_empty() {
        return Vec::new();
    }
    fresh.iter().for_each(|connection| connection.look());
    let until = Instant::now() + LAST;
    while fresh.iter().any(|connection| connection.busy()) && Instant::now() < until && !crate::abort_requested() {
        thread::sleep(Duration::from_millis(20));
    }
    news(&conversation, true)
}
