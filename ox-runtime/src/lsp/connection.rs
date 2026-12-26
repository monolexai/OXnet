use ox_native::Job;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{mpsc, Arc, Condvar, Mutex, MutexGuard},
    thread,
    time::{Duration, Instant, SystemTime},
};
use url::Url;

const STARTED: i64 = 1;
const ENDED: i64 = 2;
const SILENT: Duration = Duration::from_millis(1500);
const PAUSE: Duration = Duration::from_millis(300);
const KEPT: usize = 4 * 1024;

#[derive(Clone, PartialEq)]
pub(super) struct Problem {
    pub line: u64,
    pub column: u64,
    pub what: String,
}

struct Document {
    path: PathBuf,
    language: String,
    version: i64,
    written: Option<SystemTime>,
    answered: bool,
}

struct State {
    documents: BTreeMap<PathBuf, Document>,
    problems: BTreeMap<PathBuf, Vec<Problem>>,
    working: BTreeSet<String>,
    active: Instant,
    ready: bool,
    lost: Option<String>,
    said: Vec<u8>,
}

pub(super) struct Connection {
    root: PathBuf,
    settings: Value,
    state: Mutex<State>,
    moved: Condvar,
    outgoing: mpsc::Sender<Value>,
    program: Mutex<Child>,
    job: Job,
    began: Instant,
    limit: Duration,
}

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn address(path: &Path) -> String {
    Url::from_file_path(path).map(String::from).unwrap_or_default()
}

fn file(address: &Value) -> Option<PathBuf> {
    Url::parse(address.as_str()?).ok()?.to_file_path().ok().map(|path| same(&path))
}

fn same(path: &Path) -> PathBuf {
    if cfg!(windows) { PathBuf::from(path.to_string_lossy().to_lowercase()) } else { path.to_owned() }
}

fn message(input: &mut impl BufRead) -> io::Result<Value> {
    let mut length = 0;
    loop {
        let mut line = String::new();
        if input.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        match line.trim() {
            "" if length > 0 => break,
            line => {
                if let Some((_, value)) = line.split_once(':').filter(|(name, _)| name.eq_ignore_ascii_case("content-length")) {
                    length = value.trim().parse().map_err(io::Error::other)?;
                }
            }
        }
    }
    let mut body = vec![0; length];
    input.read_exact(&mut body)?;
    serde_json::from_slice(&body).map_err(io::Error::other)
}

fn send(mut output: ChildStdin, messages: mpsc::Receiver<Value>) {
    for message in messages {
        let body = message.to_string();
        if write!(output, "Content-Length: {}\r\n\r\n{body}", body.len()).and_then(|()| output.flush()).is_err() {
            return;
        }
    }
}

fn problems(found: &Value) -> Vec<Problem> {
    let errors = found.as_array().into_iter().flatten().filter(|one| one["severity"].as_u64().unwrap_or(1) == 1);
    let mut problems: Vec<Problem> = errors.map(|one| {
        let words: String = one["message"].as_str().unwrap_or_default().split_whitespace().collect::<Vec<_>>().join(" ").chars().take(300).collect();
        let code = one["code"].as_str().map(str::to_owned).or_else(|| one["code"].as_i64().map(|code| code.to_string()));
        let at = &one["range"]["start"];
        Problem {
            line: at["line"].as_u64().unwrap_or_default() + 1,
            column: at["character"].as_u64().unwrap_or_default() + 1,
            what: code.map_or(words.clone(), |code| format!("{words} ({code})")),
        }
    }).collect();
    problems.sort_by_key(|problem| (problem.line, problem.column));
    problems.dedup();
    problems
}

impl Connection {
    pub(super) fn start(mut command: Command, root: PathBuf, options: &Value, settings: Value, limit: Duration) -> io::Result<Arc<Self>> {
        command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        Job::prepare(&mut command);
        let mut program = command.spawn()?;
        let (input, output, errors) = (program.stdin.take(), program.stdout.take(), program.stderr.take());
        let job = Job::adopt(&program).inspect_err(|_| {
            let _ = program.kill();
            let _ = program.wait();
        })?;
        let (outgoing, messages) = mpsc::channel();
        let name = root.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default();
        let _ = outgoing.send(json!({"jsonrpc": "2.0", "id": STARTED, "method": "initialize", "params": {
            "processId": std::process::id(),
            "clientInfo": {"name": "OX", "version": env!("CARGO_PKG_VERSION")},
            "rootUri": address(&root),
            "rootPath": root.display().to_string(),
            "workspaceFolders": [{"uri": address(&root), "name": name}],
            "initializationOptions": options,
            "capabilities": {
                "textDocument": {"synchronization": {"didSave": true}, "publishDiagnostics": {"versionSupport": true}},
                "workspace": {"configuration": true, "workspaceFolders": true, "didChangeConfiguration": {}},
                "window": {"workDoneProgress": true},
            },
        }}));
        let connection = Arc::new(Self {
            root,
            settings,
            state: Mutex::new(State {
                documents: BTreeMap::new(),
                problems: BTreeMap::new(),
                working: BTreeSet::new(),
                active: Instant::now(),
                ready: false,
                lost: None,
                said: Vec::new(),
            }),
            moved: Condvar::new(),
            outgoing,
            program: Mutex::new(program),
            job,
            began: Instant::now(),
            limit,
        });
        let (Some(input), Some(output), Some(mut errors)) = (input, output, errors) else { return Err(io::ErrorKind::BrokenPipe.into()) };
        thread::Builder::new().name("ox-lsp-input".into()).spawn(move || send(input, messages))?;
        let listening = connection.clone();
        thread::Builder::new().name("ox-lsp-errors".into()).spawn(move || {
            let mut bytes = [0u8; 1024];
            while let Ok(count @ 1..) = errors.read(&mut bytes) {
                let mut state = held(&listening.state);
                state.said.extend_from_slice(&bytes[..count]);
                let over = state.said.len().saturating_sub(KEPT);
                state.said.drain(..over);
            }
        })?;
        let listening = connection.clone();
        thread::Builder::new().name("ox-lsp".into()).spawn(move || listening.listen(output))?;
        Ok(connection)
    }

    fn listen(&self, output: ChildStdout) {
        let mut output = BufReader::new(output);
        let why = loop {
            match message(&mut output) {
                Ok(message) => self.heard(&message),
                Err(error) => break error,
            }
        };
        thread::sleep(Duration::from_millis(50));
        let mut state = held(&self.state);
        let said = String::from_utf8_lossy(&state.said).lines().map(str::trim).filter(|line| !line.is_empty()).last().map(str::to_owned);
        let why = said.unwrap_or_else(|| if why.kind() == io::ErrorKind::UnexpectedEof { "it ended without a word".into() } else { why.to_string() });
        state.lost.get_or_insert(why);
        drop(state);
        self.moved.notify_all();
    }

    fn tell(&self, method: &str, params: Value) {
        let _ = self.outgoing.send(json!({"jsonrpc": "2.0", "method": method, "params": params}));
    }

    fn heard(&self, message: &Value) {
        let params = &message["params"];
        match message["method"].as_str() {
            Some("textDocument/publishDiagnostics") => self.found(params),
            Some("$/progress") => {
                let token = params["token"].to_string();
                let mut state = held(&self.state);
                state.active = Instant::now();
                if params["value"]["kind"] == "begin" {
                    state.working.insert(token);
                } else if params["value"]["kind"] == "end" {
                    state.working.remove(&token);
                }
            }
            Some(method) if !message["id"].is_null() => {
                let result = match method {
                    "workspace/configuration" => params["items"].as_array().into_iter().flatten().map(|item| self.setting(item["section"].as_str())).collect(),
                    "workspace/workspaceFolders" => json!([{"uri": address(&self.root), "name": ""}]),
                    "workspace/applyEdit" => json!({"applied": false}),
                    _ => Value::Null,
                };
                let _ = self.outgoing.send(json!({"jsonrpc": "2.0", "id": message["id"], "result": result}));
            }
            Some(_) => {}
            None if message["id"] == STARTED => self.opened(message),
            None => {}
        }
        self.moved.notify_all();
    }

    fn setting(&self, section: Option<&str>) -> Value {
        section.into_iter().flat_map(|section| section.split('.')).fold(&self.settings, |settings, name| &settings[name]).clone()
    }

    fn opened(&self, answer: &Value) {
        if let Some(why) = answer["error"]["message"].as_str() {
            held(&self.state).lost.get_or_insert(why.to_owned());
            return self.end();
        }
        self.tell("initialized", json!({}));
        if !self.settings.is_null() {
            self.tell("workspace/didChangeConfiguration", json!({"settings": self.settings}));
        }
        held(&self.state).ready = true;
        self.look();
    }

    fn found(&self, params: &Value) {
        let Some(path) = file(&params["uri"]) else { return };
        let mut state = held(&self.state);
        if let Some(document) = state.documents.get_mut(&path) {
            if params["version"].as_i64().is_some_and(|version| version < document.version) {
                return;
            }
            document.answered = true;
        }
        state.problems.insert(path, problems(&params["diagnostics"]));
    }

    pub(super) fn open(&self, path: &Path, language: &str) {
        held(&self.state).documents.entry(same(path)).or_insert_with(|| Document {
            path: path.to_owned(),
            language: language.to_owned(),
            version: 0,
            written: None,
            answered: false,
        });
        self.look();
    }

    pub(super) fn look(&self) {
        let state = &mut *held(&self.state);
        if !state.ready || state.lost.is_some() {
            return;
        }
        for document in state.documents.values_mut() {
            let Ok(written) = fs::metadata(&document.path).and_then(|file| file.modified()) else { continue };
            if document.written == Some(written) {
                continue;
            }
            let Ok(text) = fs::read_to_string(&document.path) else { continue };
            document.written = Some(written);
            document.version += 1;
            document.answered = false;
            state.active = Instant::now();
            let uri = address(&document.path);
            if document.version == 1 {
                self.tell("textDocument/didOpen", json!({"textDocument": {"uri": uri, "languageId": document.language, "version": 1, "text": text}}));
            } else {
                self.tell("textDocument/didChange", json!({"textDocument": {"uri": uri, "version": document.version}, "contentChanges": [{"text": text}]}));
            }
            self.tell("textDocument/didSave", json!({"textDocument": {"uri": uri}, "text": text}));
        }
    }

    pub(super) fn answered(&self, path: &Path, limit: Duration, stop: impl Fn() -> bool) {
        let until = Instant::now() + limit;
        let mut state = held(&self.state);
        while state.lost.is_none() && !state.documents.get(&same(path)).is_none_or(|document| document.answered) && !stop() {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            state = self.moved.wait_timeout(state, left.min(Duration::from_millis(50))).unwrap_or_else(|error| error.into_inner()).0;
        }
    }

    pub(super) fn busy(&self) -> bool {
        let state = held(&self.state);
        let pause = if state.documents.values().all(|document| document.answered) { PAUSE } else { SILENT };
        state.lost.is_none() && (!state.ready || !state.working.is_empty() || state.active.elapsed() < pause)
    }

    pub(super) fn problems(&self, path: &Path) -> Option<Vec<Problem>> {
        held(&self.state).problems.get(&same(path)).cloned()
    }

    pub(super) fn ready(&self) -> Result<bool, String> {
        let mut state = held(&self.state);
        if !state.ready && state.lost.is_none() && self.began.elapsed() > self.limit {
            state.lost = Some(format!("it was not ready within {} s", self.limit.as_secs()));
            drop(state);
            self.end();
            return self.ready();
        }
        match &state.lost {
            Some(why) => Err(why.clone()),
            None => Ok(state.ready),
        }
    }

    pub(super) fn end(&self) {
        held(&self.state).lost.get_or_insert_with(|| "it was ended".into());
        let _ = self.outgoing.send(json!({"jsonrpc": "2.0", "id": ENDED, "method": "shutdown"}));
        let _ = self.outgoing.send(json!({"jsonrpc": "2.0", "method": "exit"}));
        let until = Instant::now() + Duration::from_secs(1);
        while matches!(held(&self.program).try_wait(), Ok(None)) && Instant::now() < until {
            thread::sleep(Duration::from_millis(10));
        }
        let _ = self.job.end();
        let _ = held(&self.program).wait();
    }
}
