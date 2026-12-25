mod intent;
mod roles;
mod fresh;
#[path="../../native-process-identity.rs"]
mod process_identity;
#[path="../../native-endpoint-probe.rs"]
mod endpoint_probe;
mod host_process;
mod auth;
mod local;
mod graph_view;
mod management;
mod remote;
mod resident_service;
mod command_center;
mod prompt_io;
mod root;
mod root_paths;
mod rpc_startup;
mod stream;
mod limits;
mod live;
mod once;
mod wire;
mod ui_agents;
mod ui_history;
mod ui_settings;
mod ui_defaults;
mod ui_sessions;
mod ui_input;
mod ui_queue;
mod ui_resources;
mod ui_admission;
mod ui_auth_policy;
mod ui_bash;
#[path = "../../native-output-presentation.rs"]
mod ui_output;
#[path = "../../native-session-html.rs"]
mod session_html;
mod ui_compaction;
mod ui_side;
mod ui_questions;
mod ui_stats;
mod ui_prediction;
mod ui_plan;
mod ui_loop;
use ox_native::RootStream;
use ox_wire::ui::{Capability, History, HostCommand, HostIdentity, HostProfile, OutboundSignal, SessionInfo, SignalField, UI_PROTOCOL};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
fn err(s: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    std::io::Error::other(s.into()).into()
}
enum Peer {
    Stdout,
    Occupant(RootStream),
    Answer(once::Answer),
}
struct Sink {
    peer: Option<Peer>,
    observers: Vec<(u64, mpsc::SyncSender<Vec<u8>>)>,
    turn: Option<(String, Instant)>,
}
impl Sink {
    fn stdio() -> Self {
        Self {
            peer: Some(Peer::Stdout),
            observers: Vec::new(),
            turn: None,
        }
    }
    fn detached() -> Self {
        Self {
            peer: None,
            observers: Vec::new(),
            turn: None,
        }
    }
    fn begin_turn(&mut self) -> Result<()> {
        if self.turn.is_some() { return Ok(()); }
        let turn = uuid::Uuid::new_v4().to_string();
        self.emit(&json!({"type":"output_turn_started","schema":"ox.output_turn.v1","source":"live","turn_id":turn}))?;
        self.turn = Some((turn, Instant::now()));
        Ok(())
    }
    fn end_turn(&mut self, completed: bool) -> Result<()> {
        let Some((turn, begun)) = self.turn.take() else { return Ok(()) };
        self.emit(&json!({"type":"output_turn_completed","schema":"ox.output_turn.v1","source":"live","turn_id":turn,
            "duration_ms":begun.elapsed().as_millis() as u64,"status":if completed {"completed"} else {"failed"}}))
    }
    fn emit(&mut self, v: &Value) -> Result<()> {
        let painted=ui_output::event(v);
        self.send_line(serde_json::to_vec(painted.as_ref())?)
    }
    fn send_line(&mut self, mut line: Vec<u8>) -> Result<()> {
        line.push(b'\n');
        self.observers
            .retain(|(_, observer)| observer.try_send(line.clone()).is_ok());
        match self.peer.as_mut() {
            Some(Peer::Stdout) => {
                let mut out = std::io::stdout().lock();
                out.write_all(&line)?;
                out.flush()?;
            }
            Some(Peer::Occupant(stream)) => {
                if stream.write_all(&line).and_then(|()| stream.flush()).is_err() {
                    self.peer = None;
                }
            }
            Some(Peer::Answer(answer)) => answer.hear(&line),
            None => {}
        }
        Ok(())
    }
    fn signal(&mut self, signal: &OutboundSignal) -> Result<()> {
        self.emit(&signal.to_value())?;
        if matches!(signal, OutboundSignal::AgentStart) { self.begin_turn()?; }
        Ok(())
    }
    fn response(&mut self, q: &Value, result: Result<Value>) -> Result<()> {
        let id = SignalField::Present(q["id"].clone());
        let command = SignalField::Present(q["type"].clone());
        let data = match result {
            Ok(data) => data,
            Err(e) => return self.signal(&OutboundSignal::ResponseRefusal { id, command, error: e.to_string() }),
        };
        let mut response = OutboundSignal::ResponseSuccess {
            id, command, data: SignalField::Null,
        }.to_value();
        response["data"] = data;
        self.send_line(serde_json::to_vec(&response)?)
    }
    fn note(&mut self, text: impl Into<String>) -> Result<()> {
        self.signal(&OutboundSignal::Info { message: text.into() })
    }
}
fn hello(session: &str, cwd: &Path, attached: bool) -> Result<Value> {
    hello_with_auth(session, cwd, attached, false)
}
fn hello_with_auth(session: &str, cwd: &Path, attached: bool, auth_available: bool) -> Result<Value> {
    let profile: Value = serde_json::from_str(include_str!("../ui-profile.json"))?;
    let mut header = vec![profile["title"].as_str().ok_or_else(|| err("invalid UI title"))?.to_owned()];
    for line in profile["help"]
        .as_array()
        .ok_or_else(|| err("invalid UI help"))?
    {
        header.push(line.as_str().ok_or_else(|| err("invalid UI help line"))?.to_owned());
    }
    let commands: Vec<HostCommand> = serde_json::from_value(Value::Array(
        profile["commands"].as_array().ok_or_else(|| err("invalid UI commands"))?.clone(),
    ))?;
    let mut capabilities = [Capability::Prompt, Capability::Steer, Capability::FollowUp,
        Capability::Abort, Capability::Model, Capability::Thinking, Capability::Compact,
        Capability::Tree, Capability::Fork, Capability::CompactFirstModelV1,
        Capability::CombinedModelThinkingV1, Capability::ManualRetryV1,
        Capability::PlanReviewV1, Capability::LoopControlV1].into_iter().collect::<std::collections::BTreeSet<_>>();
    if auth_available { capabilities.insert(Capability::Auth); }
    HostProfile {
        protocol: UI_PROTOCOL,
        host: HostIdentity { name: "oxv1-client".to_owned(), generation: "v1".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned() },
        session: SessionInfo { id: session.to_owned(), cwd: cwd.to_string_lossy().into_owned(), attached },
        history: History::Paged,
        stream: true,
        capabilities,
        agent_operations: None,
        commands,
        header,
    }.to_hello().map_err(err)
}
fn hello_with_features(session: &str, cwd: &Path, attached: bool, auth_available: bool, info: &Value) -> Result<Value> {
    let mut value = hello_with_auth(session, cwd, attached, auth_available)?;
    let mut profile = HostProfile::parse(&value).map_err(err)?;
    let features = &info["common_ui"];
    for (field, capability) in [
        ("approval", Capability::Approval),
        ("history", Capability::Export),
        ("sessions", Capability::Sessions),
        ("sessions", Capability::SessionPickerV1),
        ("session_manage", Capability::SessionManageV1),
        ("archive", Capability::SessionArchiveV1),
        ("admissions", Capability::DurableAdmissionV1),
        ("queue", Capability::Queue),
        ("resources", Capability::Resources),
        ("resources", Capability::Trust),
        ("auth_policy", Capability::AuthDispatchPolicyV1),
        ("bash", Capability::Bash),
        ("btw", Capability::SideQuestionV1),
        ("btw", Capability::PredictionV1),
        ("rewind", Capability::TurnRewindV1),
        ("model_defaults", Capability::ModelTaskMentionV1),
        ("cache_warming", Capability::CacheWarming),
        ("language_servers", Capability::LanguageServerControlV1),
        ("children", Capability::RoleChildSpawnV1),
        ("children", Capability::RoleChildNativeEvidenceV1),
    ] {
        if features[field] == true { profile.capabilities.insert(capability); }
    }
    if ui_agents::approval_available(info) {
        profile.agent_operations=Some(serde_json::from_value(json!(ui_agents::operations_for(info)))?);
    }
    value = profile.to_hello().map_err(err)?;
    if let Some(capabilities)=value["capabilities"].as_array_mut(){capabilities.push(json!("host_session_reopen_v1"));}
    Ok(value)
}
fn identity(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}
fn counted(mut page: Value) -> Value {
    let mut data = json!({"revision":page["revision"]});
    data["entries"] = if page["entries"].is_array() { page["entries"].take() } else { json!([]) };
    for field in ["entryPart", "entryPartLz4"] {
        if page[field].is_string() {
            data[field] = page[field].take();
            data["moreParts"] = page["moreParts"].take();
            break;
        }
    }
    match page["nextAfter"].as_i64() {
        Some(next) => data["nextAfter"] = json!(next),
        None => {
            if let Some(leaf) = page["leafId"].as_str() {
                data["leafId"] = json!(leaf);
            }
        }
    }
    data
}
fn ended(receipt: &Value) -> String {
    if receipt["rejectionReason"] == "host_stopped_before_start" {
        return "The host stopped before this turn started. It was not run; send it again if you still want it.".into();
    }
    match receipt["executionOutcome"]["kind"].as_str() {
        Some("interrupted") => return "The host stopped during this turn. It was not run again; send it again if you still want it.".into(),
        Some("uncertain") if receipt["executionOutcome"]["error"].as_str().is_none_or(str::is_empty) =>
            return "This turn ended with a tool whose outcome is not known. It was not run again.".into(),
        _ => {}
    }
    let error = receipt["executionOutcome"]["error"].as_str().filter(|error| !error.is_empty());
    match (error, receipt["executionOutcome"]["kind"].as_str()) {
        (Some(error), _) => error.to_owned(),
        (None, Some("cancelled")) => "This turn was stopped before it ended. Send it again if you still want it.".into(),
        (None, Some("limited")) => "This turn reached its limit before it ended.".into(),
        (None, kind) => format!("This turn ended without an answer ({}).", kind.or(receipt["state"].as_str()).unwrap_or("no reason was kept")),
    }
}
fn entry_text(entry: &Value) -> String {
    let content = &entry["message"]["content"];
    if let Some(text) = content.as_str() {
        return text.to_owned();
    }
    content
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|block| block["text"].as_str())
                .collect::<String>()
        })
        .unwrap_or_default()
}
fn tree(entries: &[Value], leaf: Option<&str>) -> Result<Value> {
    let mut at = std::collections::HashMap::with_capacity(entries.len());
    let mut labels=std::collections::HashMap::new();
    for (n, entry) in entries.iter().enumerate() {
        if let Some(id) = entry["id"].as_str() {
            at.insert(id, n);
        }
        if entry["type"]=="label" {
            if let Some(target)=entry["targetId"].as_str() {
                labels.insert(target,(entry["label"].clone(),entry["timestamp"].clone()));
            }
        }
    }
    let mut parents = Vec::with_capacity(entries.len());
    for (n, entry) in entries.iter().enumerate() {
        parents.push(match entry["parentId"].as_str().map(|id| at.get(id).copied()) {
            None | Some(None) => None,
            Some(Some(parent)) if parent < n => Some(parent),
            Some(Some(_)) => None,
        });
    }
    let mut children: Vec<Vec<Value>> = vec![Vec::new(); entries.len()];
    let mut roots: Vec<Value> = Vec::new();
    for n in (0..entries.len()).rev() {
        let mut below = std::mem::take(&mut children[n]);
        below.reverse();
        let mut node = json!({"entry":entries[n],"children":below});
        if let Some((label,timestamp))=entries[n]["id"].as_str().and_then(|id|labels.get(id)) {
            node["label"]=label.clone();node["labelTimestamp"]=timestamp.clone();
        }
        match parents[n] {
            Some(parent) => children[parent].push(node),
            None => roots.push(node),
        }
    }
    roots.reverse();
    Ok(json!({"tree":roots,"leafId":leaf}))
}
fn fork_candidates(entries: &[Value]) -> Value {
    let messages: Vec<Value> = entries
        .iter()
        .filter(|entry| entry["type"] == "message" && entry["message"]["role"] == "user")
        .filter_map(|entry| {
            let id=entry["id"].as_str()?;
            let message=&entry["message"];
            let mut choice=json!({"entryId":id,"text":entry_text(entry)});
            if message["steer"]!=true {
                if let Some(selection)=message.get("modelSelection") {
                    choice["modelSelection"]=json!({"provider":selection["provider"],"model":selection["model"],"thinking":selection["thinking"]});
                } else if let Some(selection)=message.get("codexSelection") {
                    choice["modelSelection"]=json!({"provider":"openai-codex","model":selection["model"],"thinking":selection["thinking"]});
                }
            }
            Some(choice)
        })
        .collect();
    json!({ "messages": messages })
}
struct Client {
    own_host: bool,
    limits: Option<String>,
    selection_profile: Option<PathBuf>,
    wire: wire::Wire,
    stream: stream::Stream,
    stream_wake: stream::Wake,
    session: String,
    writer: Option<Value>,
    profile: PathBuf,
    pending: Option<String>,
    pending_bash: Option<ui_bash::Pending>,
    pending_compaction: Option<ui_compaction::Pending>,
    side_questions: std::collections::BTreeMap<String,Vec<Value>>,
    held: std::collections::VecDeque<Value>,
    cursor: u64,
    renew: Instant,
    info: Value,
    cwd: PathBuf,
    unconfirmed: bool,
    unsaved_restore: Option<(Option<String>, Option<String>)>,
    pending_saved_at: Option<std::time::Instant>,
    aborting: Option<String>,
    approvals: std::collections::BTreeMap<String, (String, String)>,
    ui_agents: ui_agents::State,
    steering: Vec<(String, String)>,
    typed: std::collections::HashSet<String>,
    follow_ups: std::collections::VecDeque<(String, String)>,
    admitted: std::collections::VecDeque<String>,
    queue_revision: u64,
    switched_away: bool,
    setting_waits: bool,
    terminal: Terminal,
    released_from: Option<Released>,
    idle: Idle,
    prediction: ui_prediction::PredictionState,
    plan: ui_plan::PlanState,
    looping: ui_loop::LoopState,
    last_prompt: Option<(String, Vec<ox_host_wire::host::PromptImage>)>,
    last_turn_failed: bool,
}
struct Released {
    host: PathBuf,
    socket: Option<(u64, u64, i64, i64)>,
}
struct Terminal {
    search_path: Option<String>,
    environment: Option<std::collections::BTreeMap<String, String>>,
}
impl Terminal {
    fn own() -> Self {
        Self {
            search_path: std::env::var_os("PATH").map(|path| path.to_string_lossy().into_owned()),
            environment: Some(std::env::vars_os()
                .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?))).collect()),
        }
    }
    fn said(attach: &Value) -> Self {
        Self {
            search_path: attach["searchPath"].as_str().map(str::to_owned),
            environment: serde_json::from_value(attach["environment"].clone()).unwrap_or_default(),
        }
    }
    fn attach(&self, wire: &mut wire::Wire, session: &str) -> Result<Value> {
        wire.call(json!({"type":"attach","session":session,"search_path":self.search_path,"environment":self.environment}))
    }
}
struct Idle {
    release_after: Duration,
    settings: Option<PathBuf>,
    minute: Duration,
}
impl Client {
    fn open(args: &[String]) -> Result<Self> {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            match Self::open_once(args) {
                Err(error) if Instant::now() < until && (wire::lost(error.as_ref()) || wire::refusal(error.as_ref()) == Some("busy")) => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                opened => return opened,
            }
        }
    }
    fn open_once(args: &[String]) -> Result<Self> {
        limits::check()?;
        let fresh=fresh::descriptor(args)?;
        let own_host=fresh.as_ref().is_some_and(fresh::own_host);
        let selection = rpc_startup::selection(
            args,
            fresh.is_some(),
            ox_native::setting("NEW_SESSION").as_ref().and_then(|value| value.to_str()),
            root::requested(std::env::var_os("OX_ROOT_DETACH").as_deref())
                || ox_native::setting("HOST_SOCKET").is_none_or(|value| value.is_empty()),
        )?;
        let root = fresh::root(fresh.as_ref())?;
        if detached_rpc(own_host,std::env::var_os("OX_ROOT_DETACH").as_deref()) {
            root_paths::Locations::configured(&root)?;
        }
        local::private_dir(&root)?;
        local::private_dir(&root.join("clients"))?;
        let cwd = ox_native::canonicalize(std::env::current_dir()?)?;
        let profile = match &fresh {
            Some(descriptor)=>fresh::profile(&root,descriptor)?,
            None=>ui_sessions::selection_profile(&root,&cwd)?,
        };
        let _guard = match local::Lock::acquire(&profile.with_extension("lock")) {
            Ok(guard) => Some(guard),
            Err(error) if fresh.is_none() => {eprintln!("ox: selector lock unavailable ({error}); reading on");None},
            Err(error) => return Err(error),
        };
        let socket = rpc_startup::socket(&root, own_host)?;
        let mut wire = wire::Wire::connect(&socket)?;
        let info = wire.call(json!({"type":"get_host_info"}))?;
        let prior = if fresh.is_none() {
            ui_sessions::initial_selector(&root,&cwd)?
        } else if profile.exists() {
            local::read(&profile)?
        } else {
            Value::Null
        };
        let invalid = |prior: &Value| !prior.is_null()
            && !prior["session"].as_str().is_some_and(identity);
        let prior = if !invalid(&prior) {
            prior
        } else if fresh.is_none() {
            ui_sessions::set_aside(&local::profile(&root,&cwd));
            Value::Null
        } else {
            Value::Null
        };
        let mut created_cwd = None;
        let session = if let Some(descriptor)=&fresh {
            fresh::create(&mut wire,descriptor)?["session"].as_str().ok_or_else(||err("keyed session missing"))?.to_owned()
        } else if let Some(named) = selection.session {
            rpc_startup::conversation(&mut wire, named)?
        } else if !selection.new_session
            && prior["session"].as_str().is_some()
        {
            prior["session"].as_str().unwrap().into()
        } else {
            let created = wire.call(json!({"type":"session_create","cwd":cwd}))?;
            created_cwd = created["cwd"].as_str().map(PathBuf::from);
            created["session"]
                .as_str()
                .ok_or_else(|| err("session missing"))?
                .into()
        };
        if !identity(&session) {
            return Err(err("invalid host session identity"));
        }
        let profile=if fresh.is_some() {profile} else {ui_sessions::session_profile(&root,&session)?};
        let _pending_guard=if fresh.is_none() {local::Lock::acquire(&profile.with_extension("lock"))
            .map_err(|error|eprintln!("ox: pending selector lock unavailable ({error}); reading on")).ok()} else {None};
        let (prior, seed)=if fresh.is_none() {ui_sessions::pending_selector(&profile,&session,prior)} else {(prior,false)};
        let terminal=Terminal::own();
        let attachment=terminal.attach(&mut wire,&session).map_err(|error|rpc_startup::unknown(&session,error))?;
        limits::kept(&attachment, terminal.environment.as_ref())?;
        let pending = if prior["session"] == session {
            prior["pending"].as_str().map(str::to_owned)
        } else {
            None
        };
        let cwd = if let Some(cwd) = created_cwd {
            cwd
        } else {
            let snap = wire.call(json!({"type":"get_snapshot","session":session}))?;
            if let Some(unreadable) = snap["unreadable"].as_array() {
                eprintln!("ox: this session's snapshot could not read everything: {}", serde_json::Value::Array(unreadable.clone()));
            }
            snap["history_head"]["header"]["cwd"].as_str().map_or(cwd, |recorded| ox_native::present(recorded.into()))
        };
        let cursor = 0;
        let stream_wake = stream::Wake::default();
        let stream = stream::Stream::subscribe(Path::new(&socket), &session, cursor, &stream_wake)?;
        let writer =
            match wire.call(json!({"type":"acquire_writer","session":session,"ttl_ms":120000})) {
                Ok(v) => Some(v["writer"].clone()),
                Err(e) if wire::refusal(e.as_ref()) == Some("busy") => None,
                Err(e) => return Err(e),
            };
        if let Some(descriptor)=&fresh {
            if writer.is_none(){return Err(err("fresh session writer unavailable; native receipt retained"));}
            fresh::publish(&mut wire,descriptor,&socket,&session,attachment["generation"].as_u64().ok_or_else(||err("attachment generation missing"))?)?;
        }
        if let Some(descriptor)=&fresh {
            local::write(&profile,&json!({"version":1,"session":session,"pending":pending,
                "freshOperation":descriptor.operation_id,"freshDigest":descriptor.request_digest}))?;
        } else if seed && _pending_guard.is_some() {
            if let Err(error) = local::write(&profile,&json!({"version":1,"session":session,"pending":pending})) {
                eprintln!("ox: session selector not saved ({error}); the session stays open");
            }
        }
        let selection_profile=if fresh.is_some() {None} else {ui_sessions::selection_profile(&root,&cwd).ok()};
        let idle = Idle {
            release_after: Duration::from_secs(5),
            settings: ox_resources::Config::from_env(&cwd).ok().map(|config| config.display_settings_path()),
            minute: Duration::from_secs(60),
        };
        Ok(Self {
            own_host,
            limits: limits::note(&attachment, terminal.environment.as_ref()),
            selection_profile,
            wire,
            stream,
            stream_wake,
            session,
            writer,
            profile,
            pending,
            pending_bash: None,
            pending_compaction: None,
            side_questions: Default::default(),
            held: Default::default(),
            cursor,
            renew: Instant::now(),
            info,
            cwd,
            unconfirmed: false,
            unsaved_restore: None,
            pending_saved_at: None,
            aborting: None,
            approvals: Default::default(),
            ui_agents: Default::default(),
            steering: Vec::new(),
            typed: Default::default(),
            follow_ups: Default::default(),
            admitted: Default::default(),
            queue_revision: 0,
            switched_away: false,
            setting_waits: false,
            terminal,
            released_from: None,
            idle,
            prediction: Default::default(),
            plan: Default::default(),
            looping: Default::default(),
            last_prompt: None,
            last_turn_failed: false,
        })
    }
    fn input(q: &Value) -> Result<String> {
        let images=ui_input::images(q)?;
        let text = q["message"]
            .as_str()
            .filter(|s| !s.trim().is_empty() || !images.is_empty())
            .ok_or_else(|| err("empty prompt"))?;
        Ok(text.to_owned())
    }
    fn start(&mut self, text: &str, mode: &str) -> Result<Value> {
        self.start_with_images(text, mode, &[])
    }
    fn start_with_images(&mut self, text: &str, mode: &str, images: &[ox_host_wire::host::PromptImage]) -> Result<Value> {
        self.live_writer()?;
        let op = uuid::Uuid::new_v4().to_string();
        self.save_pending(Some(op.clone()))?;
        let request=ui_input::attach(self.human_prompt(&op,text,mode),images);
        let result = self.deliver(request);
        if let Err(e) = result {
            if matches!(
                wire::refusal(e.as_ref()),
                Some("invalid" | "busy" | "unauthorized")
            ) {
                self.restore_refused(None);
                return Err(e);
            }
            return Err(err(format!(
                "submit not confirmed; retained operation {op}; use /client status before retrying"
            )));
        }
        result
    }

    fn live_writer(&mut self) -> Result<Value> {
        match self.writer() {
            Err(error) if wire::lost(error.as_ref()) => {
                self.release_host();
                self.reach_host(true)?;
                self.writer()
            }
            writer => writer,
        }
    }
    pub(crate) fn deliver(&mut self, mut request: Value) -> Result<Value> {
        request["writer"] = self.live_writer()?;
        match self.wire.call(request.clone()) {
            Err(error) if wire::lost(error.as_ref()) => {
                self.release_host();
                self.reach_host(true)?;
                request["writer"] = self.writer()?;
                self.wire.call(request)
            }
            sent => sent,
        }
    }
    fn human_prompt(&self,operation:&str,text:&str,mode:&str)->Value {
        json!({"type":"submit_prompt","mode":mode,"prompt":{
            "origin":{"message_id":operation,"sender_kind":"human","sender_id":"human:local","session_id":self.session},"text":text}})
    }
    fn queue(&self) -> Value {
        json!({"queueRevision":self.queue_revision,
            "steering":self.steering.iter().map(|(_, text)| text.clone()).collect::<Vec<_>>(),
            "followUp":self.follow_ups.iter().map(|(_, text)| text.clone()).collect::<Vec<_>>()})
    }
    fn queue_moved(&mut self) -> Value {
        self.queue_revision = self.queue_revision.saturating_add(1);
        self.queue()
    }
    fn never_admitted(&mut self, op: &str) -> bool {
        const ADMISSION_SETTLES: std::time::Duration = std::time::Duration::from_secs(30);
        if self.pending_saved_at.is_some_and(|saved| saved.elapsed() < ADMISSION_SETTLES) { return false; }
        let mut after: Option<String> = None;
        loop {
            let Ok(page) = self.wire.call(json!({"type":"list_operations","session":self.session,"after":after,"limit":128})) else { return false };
            let Some(rows) = page["operations"].as_array() else { return false };
            if rows.iter().any(|row| row["operationId"] == op) { return false; }
            match page.get("next").and_then(Value::as_str) {
                Some(next) => after = Some(next.to_owned()),
                None => return true,
            }
        }
    }
    pub(crate) fn restore_refused(&mut self, replacement: Option<String>) {
        let selector = self.pending.clone();
        if let Err(error) = self.save_pending(replacement.clone()) {
            eprintln!("operation {} refused; local pending selector not restored ({error}); retrying", selector.as_deref().unwrap_or("-"));
            self.unsaved_restore = Some((selector, replacement));
        }
    }
    fn save_pending(&mut self, pending: Option<String>) -> Result<()> {
        local::update_pending(&self.profile, &self.session, pending.as_deref())?;
        self.pending_saved_at = pending.is_some().then(std::time::Instant::now);
        self.pending = pending;
        Ok(())
    }
    fn writer(&mut self) -> Result<Value> {
        if self.writer.is_none() {
            self.writer = Some(
                self.wire.call(
                    json!({"type":"acquire_writer","session":self.session,"ttl_ms":120000}),
                )?["writer"]
                    .clone(),
            );
        }
        Ok(self.writer.clone().unwrap())
    }
    fn snapshot(&mut self) -> Result<Value> {
        self.wire
            .call(json!({"type":"get_snapshot","session":self.session}))
    }
    fn history(&mut self) -> Result<(Vec<Value>, Option<String>)> {
        self.history_entries(false)
    }
    fn pair(&mut self) -> Result<(String, String, String)> {
        let metadata = self.snapshot()?["metadata"].clone();
        let read = |header: &Value, boot: &Value| -> Option<String> {
            header
                .as_str()
                .filter(|value| !value.is_empty())
                .or_else(|| boot.as_str().filter(|value| !value.is_empty()))
                .map(str::to_owned)
        };
        let provider = read(&metadata["provider"], &self.info["provider"]).unwrap_or_default();
        let model = read(&metadata["model"], &self.info["model"]).unwrap_or_default();
        let thinking = read(&metadata["thinking"], &self.info["thinking"]).unwrap_or_default();
        Ok((provider, model, thinking))
    }
    fn set_session_model(&mut self, provider: &str, model: &str, thinking: &str) -> Result<Value> {
        let writer = self.writer()?;
        let answered = self.wire.call(
            json!({"type":"set_session_model","writer":writer,"session":self.session,
                "provider":provider,"model":model,"thinking":thinking}),
        )?;
        if let Some(refusal) = answered["refusal"].as_str() {
            return Err(err(refusal.to_owned()));
        }
        self.setting_waits |= answered["pending"] == true;
        Ok(answered)
    }
    fn tell_state(&mut self, sink: &mut Sink) {
        if let Ok(mut state) = self.command(&json!({"type":"get_state"}), sink) {
            if let Ok(levels) = self.levels() { state["thinkingLevels"] = json!(levels); }
            let _ = sink.response(&json!({"type":"get_state"}), Ok(state));
        }
    }
    fn catalog(&self) -> Vec<Value> {
        match self.info["models"].as_array() {
            Some(models) if !models.is_empty() => models
                .iter()
                .filter(|model| model["signedIn"] != false)
                .map(|model| {
                    let mut row = json!({"id":model["id"],"provider":model["provider"],"name":model["name"],
                        "company":model["company"],
                        "thinkingLevels":model["thinking"],"defaultThinking":model["defaultThinking"]});
                    if let Some(window) = model["contextWindow"].as_u64().filter(|window| *window > 0) {
                        row["contextWindow"] = json!(window);
                    }
                    for fact in ["price", "input", "tools", "windowSource", "catalogUnverified", "publicCatalog"] {
                        if !model[fact].is_null() { row[fact] = model[fact].clone(); }
                    }
                    row
                })
                .collect(),
            _ => vec![json!({"id":self.info["model"],"provider":self.info["provider"]})],
        }
    }
    fn context_window(&self, provider: &str, model: &str) -> Option<u64> {
        self.catalog().into_iter()
            .find(|row| row["provider"] == provider && row["id"] == model)
            .and_then(|row| row["contextWindow"].as_u64())
    }
    fn refresh_host_info(&mut self, refresh_models: bool) -> Result<Option<Value>> {
        let refreshed = if refresh_models {
            self.wire.call(json!({"type":"get_host_info","refresh_models":true}))?
        } else {
            self.wire.call(json!({"type":"get_host_info"}))?
        };
        let mut fields = refreshed.as_object().cloned().ok_or_else(|| err("host info refresh is not an object"))?;
        let report = fields.remove("catalogRefresh");
        let mut next = self.info.as_object().cloned().unwrap_or_default();
        next.remove("auth_context");
        next.extend(fields);
        self.info = Value::Object(next);
        Ok(report)
    }
    fn auth_available(&self) -> bool {
        auth::store_directory(&self.info["auth_context"]).is_some()
    }
    fn auth_context(&mut self) -> Result<Value> {
        let current = self.wire.call(json!({"type":"get_host_info"}))?;
        Ok(current["auth_context"].clone())
    }
    fn model_entry(&self, provider: &str, model: &str) -> Option<&Value> {
        self.info["models"].as_array()?.iter()
            .find(|entry| entry["provider"] == provider && entry["id"] == model)
    }
    fn model_levels(&self, provider: &str, model: &str) -> Vec<Value> {
        if let Some(entry) = self.model_entry(provider, model) {
            return entry["thinking"].as_array().cloned().unwrap_or_default();
        }
        if self.info["models"].as_array().is_none_or(|models| models.is_empty())
            && self.info["provider"] == provider && self.info["model"] == model
            && self.info["thinking"].as_str().is_some_and(|level| !level.is_empty())
        {
            return vec![self.info["thinking"].clone()];
        }
        Vec::new()
    }
    fn selected_thinking(&self, provider: &str, model: &str, retained: Option<&str>) -> String {
        let levels = self.model_levels(provider, model);
        if let Some(level) = retained.filter(|level| levels.iter().any(|value| value.as_str() == Some(*level))) {
            return level.to_owned();
        }
        let default = self.model_entry(provider, model).and_then(|entry| entry["defaultThinking"].as_str())
            .or_else(|| (self.info["provider"] == provider && self.info["model"] == model)
                .then(|| self.info["thinking"].as_str()).flatten())
            .filter(|level| levels.iter().any(|value| value.as_str() == Some(*level)))
            .or(retained).unwrap_or_default();
        default.to_owned()
    }
    fn levels(&mut self) -> Result<Vec<Value>> {
        let (provider, model, _) = self.pair()?;
        let mut levels = self.model_levels(&provider, &model);
        let judged = levels.iter().any(|level| level != "off" && level != "minimal")
            && self.wire.call(json!({"type":"get_host_info","auto_thinking":true})).is_ok_and(|info| info["autoThinking"] == true);
        if judged {
            levels.push(json!("auto"));
        }
        Ok(levels)
    }
    fn detach(&mut self) -> Result<Value> {
        self.writer = None;
        self.wire
            .call(json!({"type":"detach","session":self.session}))
    }
    fn release(&mut self) {
        if let Some(writer) = self.writer.clone() {
            if self
                .wire
                .call(json!({"type":"release_writer","writer":writer}))
                .is_ok()
            {
                self.writer = None;
            }
        }
    }
    fn owes_nothing(&self) -> bool {
        self.pending.is_none() && self.pending_bash.is_none() && self.pending_compaction.is_none() && self.side_questions.is_empty()
            && self.follow_ups.is_empty() && self.admitted.is_empty()
            && self.aborting.is_none() && !self.unconfirmed
    }
    fn unwritten(&mut self) -> bool {
        self.ensure_host().and_then(|()| self.snapshot()).is_ok_and(|now| {
            now.get("unreadable").is_none() && now["history_head"]["count"] == 0
                && now["metadata"]["title"].as_str().is_none_or(str::is_empty)
        })
    }
    fn rests(&self) -> bool {
        self.owes_nothing() && self.held.is_empty() && self.ui_agents.helpers.is_empty()
            && self.prediction.pending.is_none() && !self.looping.active()
    }
    fn release_host(&mut self) {
        if self.released_from.is_some() {
            return;
        }
        let Ok(host) = self.wire.endpoint() else { return };
        self.writer = None;
        self.stream = stream::Stream::over(mpsc::sync_channel(1).1);
        self.wire = wire::Wire::released();
        self.released_from = Some(Released { socket: socket_identity(&host), host });
    }
    fn host_went_away(&self) -> bool {
        self.released_from.as_ref().is_some_and(|released| {
            released.socket.is_none() || socket_identity(&released.host) != released.socket
        })
    }
    fn unattended(&self) -> Option<Instant> {
        const DEFAULT_UNATTACHED_TIMEOUT_MINUTES: u64 = 30;
        let minutes = self.idle.settings.as_ref()
            .and_then(|settings| std::fs::read_to_string(settings).ok())
            .and_then(|body| serde_json::from_str::<Value>(&body).ok())
            .and_then(|value| value["unattachedTimeoutMinutes"].as_u64())
            .unwrap_or(DEFAULT_UNATTACHED_TIMEOUT_MINUTES);
        if minutes == 0 {
            return None;
        }
        Some(Instant::now() + self.idle.minute.checked_mul(u32::try_from(minutes).ok()?)?)
    }
    fn ensure_host(&mut self) -> Result<()> {
        let Some(host) = self.released_from.as_ref().map(|released| released.host.clone()) else { return Ok(()) };
        let mut wire = wire::Wire::connect(&host)?;
        wire.call(json!({"type":"hello"}))?;
        self.terminal.attach(&mut wire, &self.session)?;
        let stream = stream::Stream::subscribe(&host, &self.session, self.cursor, &self.stream_wake)?;
        self.wire = wire;
        self.stream = stream;
        self.released_from = None;
        self.refresh_host_info(false)?;
        Ok(())
    }
    fn reach_host(&mut self, start: bool) -> Result<()> {
        if self.stream.closed() {
            self.release_host();
        }
        let root = local::root()?;
        if self.ensure_host().is_ok() || !start || self.own_host
            || self.released_from.as_ref().is_some_and(|released| rpc_startup::elsewhere(&root, &released.host)) {
            return Ok(());
        }
        self.released_from = Some(Released { host: rpc_startup::host(&root)?, socket: None });
        self.ensure_host()
    }
    fn retry_turn(&mut self, sink: &mut Sink) -> Result<Value> {
        if self.pending.is_some() {
            return Err(err("wait for the active turn before retrying"));
        }
        let (text, images) = match self.last_prompt.clone() {
            Some(pair) => pair,
            None => {
                let (entries, _) = self.history()?;
                let last_user = entries
                    .iter()
                    .rev()
                    .find(|e| e["type"] == "message" && e["message"]["role"] == "user")
                    .map(entry_text)
                    .filter(|t| !t.trim().is_empty())
                    .ok_or_else(|| err("No previous turn to retry"))?;
                (last_user, Vec::new())
            }
        };
        self.last_turn_failed = false;
        let started = self.start_with_images(&text, "prompt", &images)?;
        sink.signal(&OutboundSignal::AgentStart)?;
        Ok(started)
    }

    fn tick(&mut self, sink: &mut Sink) -> Result<()> {
        if self.setting_waits && self.owes_nothing() {
            self.setting_waits = false;
            self.tell_state(sink);
        }
        if let Err(error) = self.poll_side_questions(sink) {
            if wire::lost(error.as_ref()) { return Err(error); }
            self.note_once(sink,format!("Side question observation unavailable: {error}"))?;
        }
        let _ = self.poll_prediction(sink);
        if let Err(e) = self.poll_compaction(sink) {
            if wire::lost(e.as_ref()) { return Err(e); }
            self.note_once(sink, format!("Session maintenance observation unavailable: {e}; retrying"))?;
        }
        if sink.peer.is_some() { self.ui_helper_answers(sink)?; }
        if self.renew.elapsed() > Duration::from_secs(30) {
            if let Some(writer) = self.writer.clone() {
                if let Err(error) = self
                    .wire
                    .call(json!({"type":"renew_writer","writer":writer,"ttl_ms":120000}))
                {
                    if wire::refusal(error.as_ref()).is_none() {
                        return Err(error);
                    }
                    self.writer = None;
                    sink.note("Writer lease lost; read-only until the next explicit input")?;
                }
            }
            self.renew = Instant::now();
        }
        let page = match self.stream.page_after(self.cursor) {
            Some(page)=>page,
            None=>self.wire.call(json!({"type":"get_events","session":self.session,"after":self.cursor}))?,
        };
        let mut queue_moved = false;
        if let Some(events) = page["events"].as_array() {
            for event in events {
                if event["reference"].is_null() {
                    if let Some(why) = event["unavailable"].as_str() {
                        self.note_once(sink, format!("Event {} ({}) is unreadable ({why}); the queue and approvals shown may be partial", event["event_seq"], event["kind"].as_str().unwrap_or("?")))?;
                    }
                    continue;
                }
                if event["kind"] == "steer" && matches!(event["reference"]["kind"].as_str(), Some("delivered" | "cancelled")) {
                    if let Some(id) = event["reference"]["steer"].as_str() {
                        let before = self.steering.len();
                        self.steering.retain(|(steer, _)| steer != id);
                        queue_moved |= self.steering.len() != before;
                    }
                }
                if event["kind"] == "admission" && event["reference"]["kind"] == "admitted" {
                    if let Some(op) = event["reference"]["operation"].as_str() {
                        if self.follow_ups.iter().any(|(queued, _)| queued == op) {
                            self.follow_ups.retain(|(queued, _)| queued != op);
                            if event["reference"]["batchLeader"].as_str().is_none_or(|leader|leader==op) {
                                self.admitted.push_back(op.to_owned());
                            }
                            queue_moved = true;
                        }
                    }
                }
                if ui_agents::approval_available(&self.info) {
                    self.ui_approval_event(event,sink)?;
                } else if event["kind"] == "approval" && event["reference"]["kind"] == "requested" {
                    let r = &event["reference"];
                    let (Some(id), Some(ex), Some(call)) = (
                        r["approval"].as_str(),
                        r["execution"].as_str(),
                        r["call"].as_str(),
                    ) else {
                        continue;
                    };
                    let review=match self.wire.call(json!({"type":"get_approval","session":self.session,"execution":ex,"call":call})) {
                        Ok(review)=>review,
                        Err(e) if wire::lost(e.as_ref())=>return Err(e),
                        Err(e)=>{self.note_once(sink,format!("Approval {id} review unavailable: {e}; it is not offered here"))?;continue;}
                    };
                    if review["approval"]["recorded_decision"] == "pending"
                        && !review["approval"]["intent"].is_null()
                        && !self.approvals.contains_key(id)
                    {
                        self.approvals.insert(id.into(), (ex.into(), call.into()));
                        sink.note(format!(
                            "Approval {id}: {}\n/client approve {id} yes   (or no)",
                            review["approval"]["intent"]
                        ))?;
                    }
                }
            }
        }
        self.cursor = page["next_cursor"].as_u64().unwrap_or(self.cursor);
        if ui_agents::approval_available(&self.info) { self.ui_approval_sync(sink)?; }
        if self.stream.asks() && std::env::var_os("OX_ONCE").is_some() { self.refuse_questions(sink)?; }
        if queue_moved {
            self.queue_moved();
            sink.signal(&OutboundSignal::QueueUpdate {
                revision: SignalField::Present(self.queue_revision),
                steering: self.steering.iter().map(|(_, text)| text.clone()).collect(),
                follow_up: self.follow_ups.iter().map(|(_, text)| text.clone()).collect(),
            })?;
        }
        if let Some((selector, replacement)) = self.unsaved_restore.clone() {
            if self.pending == selector {
                if let Err(e) = self.save_pending(replacement) {
                    return self.note_once(sink, format!("A refused or settled operation's local pending selector is not written back yet ({e}); retrying"));
                }
            }
            self.unsaved_restore = None;
        }
        if let Some(op) = self.pending.clone() {
            let receipt = match self.stream.completion_receipt(&op).map(Ok).unwrap_or_else(||
                self.wire.call(json!({"type":"get_operation","session":self.session,"operation":op,
                    "include_completion_message":!self.stream.has_assistant_entry(&op)})))
            {
                Ok(value) => value,
                Err(e) if wire::refusal(e.as_ref()).is_some() => {
                    if self.never_admitted(&op) {
                        if self.save_pending(None).is_err() {
                            self.unsaved_restore = Some((Some(op.clone()), None));
                        }
                        self.refuse_bash(format!("Operation {op} never reached the host; the command was not run"), sink)?;
                        self.unconfirmed = false;
                        sink.note(format!("Operation {op} never reached the host. Its input was not sent; send it again if you still want it."))?;
                        return Ok(());
                    }
                    if !self.unconfirmed {
                        sink.note(format!("Operation {op} observation unavailable: {e}. Selector retained; no input retry."))?;
                        self.unconfirmed = true;
                    }
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
            self.observe_bash(&op,&receipt);
            if matches!(
                receipt["state"].as_str(),
                Some("completed" | "stopped" | "cancelled")
            ) {
                self.stream.drain(sink)?;
                let entry = &receipt["completionEntry"];
                if let Some(id) = entry["id"].as_str().filter(|id| !self.stream.delivered_entry(&op, id)) {
                    if entry["message"]["role"]=="assistant" {
                        self.stream.complete_message(&op,&receipt,&entry["message"],sink)?;
                    } else {
                        let page = match self.wire.call(json!({"type":"get_history","session":self.session,
                            "revision":entry["revision"],"after":entry["after"],"limit":1})) {
                            Ok(page) => page,
                            Err(error) if wire::refusal(error.as_ref()) == Some("stale") => return Ok(()),
                            Err(error) => return Err(error),
                        };
                        let node = &page["entries"][0];
                        if node["id"] == id && node["message"]["role"] == "assistant" {
                            self.stream.complete_message(&op, &receipt, &node["message"], sink)?;
                        }
                    }
                }
                let bash=self.settle_bash(&op,&receipt,sink)?;
                let user_abort = self.aborting.as_deref() == Some(op.as_str());
                if user_abort {
                    self.aborting = None;
                }
                if !bash && receipt["state"] != "completed" && !user_abort {
                    self.last_turn_failed = true;
                    self.looping.stop("turn did not complete successfully", true);
                    sink.signal(&OutboundSignal::ResponseRefusal {
                        id: SignalField::Absent,
                        command: SignalField::Present(json!("prompt")),
                        error: ended(&receipt),
                    })?;
                } else if receipt["state"] == "completed" {
                    self.last_turn_failed = false;
                    if self.plan.enabled {
                        let assistant_text = entry_text(entry);
                        if !assistant_text.trim().is_empty() {
                            self.capture_plan_from_assistant(&assistant_text, sink);
                        }
                    }
                }
                let completed = receipt["state"] == "completed";
                if let Err(e) = self.save_pending(None) {
                    self.unsaved_restore = Some((Some(op.clone()), None));
                    sink.note(format!("Operation {op} settled; its local pending selector was not cleared ({e}). Retrying the clear only."))?;
                }
                let reason = if user_abort { "Cancelled".to_owned() } else { ended(&receipt) };
                self.stream.settled(&op, &receipt, &reason, sink)?;
                sink.end_turn(completed)?;
                sink.signal(&OutboundSignal::AgentSettled)?;
                if let Some(update)=self.settled_queue() {sink.signal(&update)?;}
                if completed {
                    self.send_left(sink)?;
                    self.maybe_start_prediction();
                }
                self.typed.clear();
            }
        }
        if self.pending.is_none() {
            if let Some(op) = self.admitted.pop_front() {
                if let Err(e) = self.save_pending(Some(op.clone())) {
                    self.admitted.push_front(op.clone());
                    return self.note_once(sink, format!("Operation {op} admitted; its local pending selector could not be saved ({e}). Retrying."));
                }
                sink.signal(&OutboundSignal::AgentStart)?;
            }
        }
        self.tick_loop(sink)?;
        Ok(())
    }
    fn command_holding(&mut self, q: &Value, sink: &mut Sink) -> Result<Value> {
        let result = self.command(q, sink);
        if self.writer.is_some() && result.as_ref().err().is_some_and(|error| wire::refusal(error.as_ref()) == Some("unauthorized")) {
            self.writer = None;
            if self.writer().is_ok() { return self.command(q, sink); }
        }
        result
    }
    fn command(&mut self, q: &Value, sink: &mut Sink) -> Result<Value> {
        let kind = intent::dispatch_kind(q);
        if matches!(
            kind,
            "prompt" | "steer" | "follow_up" | "submit_queued" | "abort" | "abort_retry" | "bash"
                | "new_session" | "switch_session" | "fork" | "navigate_tree"
                | "clone" | "rewind" | "rewind_exact" | "clear_queue"
        ) || (kind == "plan" && q["action"].as_str() != Some("status"))
        {
            self.looping.stop("operator input changed the continuation", false);
        }
        match kind {
            "agent" => match q["request"]["op"].as_str() {
                Some("management_observe")=>self.management_observe(&q["request"],true),
                Some("management_action")=>self.management_action(&q["request"]),
                _=>self.ui_agent_command(&q["request"],sink),
            },
            "get_admission" | "list_admissions" | "resume_admission" | "cancel_admission" => self.admission_command(q,sink),
            "execution_decision" => self.ui_execution_decision(q,sink),
            "bash" | "abort_bash" => self.bash_command(q,sink),
            "set_auto_retry" | "set_auto_compaction" | "set_transport" | "set_http_idle_timeout" => self.set_ui_setting(q),
            "set_account_policy" | "set_auth_dispatch_policy" => self.set_ui_auth_policy(q),
            "clear_queue" | "set_steering_mode" | "set_follow_up_mode" => self.ui_queue_command(q),
            "export_html" => self.export_history(q),
            "get_last_assistant_text" => self.last_committed_assistant_text(),
            "export_jsonl" => self.export_archive(q),
            "import_jsonl" => self.import_archive(q),
            "set_entry_label" => self.label_history(q),
            "set_session_name" => {
                if let Some(target)=q["sessionPath"].as_str().filter(|target|!target.is_empty() && *target!=self.session) {
                    self.ui_manage_session(target,Some(q["name"].as_str().ok_or_else(||err("session name required"))?))
                } else { self.name_history(q) }
            },
            "delete_session" => self.ui_manage_session(q["sessionPath"].as_str().ok_or_else(||err("session identity required"))?,None),
            "clone" => { let target=self.clone_history()?; self.ui_switch_session(&target) },
            "rewind" => self.rewind_history(q),
            "rewind_exact" => self.rewind_exact_history(q),
            "retry" => self.retry_turn(sink),
            "set_prediction" => self.set_prediction_command(q),
            "plan" => self.plan_command(q, sink),
            "loop" => self.loop_command(q, sink),
            "get_sessions" => self.ui_sessions(q),
            "confirm_session_selection" => self.ui_confirm_selection(q["sessionId"].as_str()
                .ok_or_else(||err("selection confirmation requires exact session ID"))?),
            "new_session" => self.ui_new_session(),
            "switch_session" => {
                if !q["cwdOverride"].is_null() { return Err(err("session switch preserves the native session working directory")); }
                self.ui_switch_session(q["sessionPath"].as_str().ok_or_else(||err("session identity required"))?)
            },
            "set_project_trust" => self.set_project_trust(q),
            "get_state" => {
                let (provider, model, thinking) = self.pair()?;
                let model = Some(model).filter(|model| self.model_entry(&provider, model).is_none_or(|entry| entry["signedIn"] != false));
                let settings=if self.info["common_ui"]["settings"]==true {self.ui_settings_state()?}else{self.info.clone()};
                let session_name=if self.info["common_ui"]["sessions"]==true {self.ui_session_name()?}else{None};
                let mut state=json!({"sessionId":self.session,"sessionName":session_name,"sessionFile":null,"model":model,"provider":model.as_ref().map(|_|provider),"thinkingLevel":thinking,"cwd":self.cwd,"isStreaming":self.pending.is_some(),"autoRetryEnabled":settings["autoRetryEnabled"],"autoCompactionEnabled":settings["autoCompactionEnabled"]});
                state["configuredThinking"]=json!(if settings["autoThinking"]==true {"auto"} else {thinking.as_str()});
                if let Some(warming)=settings.get("cacheWarming"){state["cacheWarming"]=warming.clone();}
                if let Some(writer)=&self.writer {state["sessionGeneration"]=writer["generation"].clone();}
                state["runtimeIdentity"]=json!({"instanceId":self.info["boot"]});
                state["predictionEnabled"]=json!(self.prediction_enabled());
                state["planMode"]=json!(self.plan.enabled);
                state["planDocument"]=json!(self.plan.document);
                state["loop"]=self.looping.snapshot(self.session_generation());
                state["isBashRunning"]=json!(self.pending_bash.is_some());
                state["isCompacting"]=json!(self.pending_compaction.is_some());
                state["live"]=json!(self.stream.live());
                if self.info["common_ui"]["queue"]==true {
                    self.read_queue();
                    state["queue"]=self.queue();
                }
                if self.info["common_ui"]["model_defaults"]==true {
                    state["savedDefaults"]=self.ui_defaults_state()?["savedDefaults"].clone();
                }
                for field in ["transport","httpIdleTimeoutMs","supportedTransports","appliesTo","settingsPersistence","steeringMode","followUpMode"] {
                    if let Some(value)=settings.get(field) {state[field]=value.clone();}
                }
                if self.info["common_ui"]["auth_policy"]==true {
                    let policy=self.ui_auth_policy_state()?;
                    for field in ["accountPolicy","authDispatchPolicy"] {state[field]=policy[field].clone();}
                }
                Ok(state)
            }
            "get_snapshot" => {
                let snapshot = self.snapshot()?;
                Ok(json!({"historyRevision":snapshot["history_revision"]}))
            }
            "get_history" => {
                let revision = q["revision"]
                    .as_i64()
                    .ok_or_else(|| err("history page request named no revision"))?;
                let after = q["after"].as_i64().unwrap_or(0);
                let limit = q["limit"].as_u64().unwrap_or(32);
                let mut request = json!({"type":"get_history","session":self.session,
                    "revision":revision,"after":after,"limit":limit});
                if let Some(offset) = q["offset"].as_u64() { request["offset"] = json!(offset); }
                if q["lz4"] == true { request["lz4"] = json!(true); }
                let page = self.wire.call(request)
                    .map_err(|e| match wire::refusal(e.as_ref()) {
                        Some("stale") => err("history revision mismatch"),
                        _ => e,
                    })?;
                let mut data = counted(page);
                if let Some(entries)=data["entries"].as_array_mut() {ui_output::entries(entries);}
                Ok(data)
            }
            "get_tree" => {
                let (mut entries, leaf) = self.history_entries(true)?;
                ui_output::entries(&mut entries);
                tree(&entries, leaf.as_deref())
            }
            "get_fork_messages" => {
                let (entries, _) = self.history()?;
                Ok(fork_candidates(&entries))
            }
            "fork" | "navigate_tree" => {
                let navigate = q["type"] == "navigate_tree";
                if navigate && q["summarize"] == true {
                    return self.compaction_command(q,sink);
                }
                let at = q["entryId"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| err("no entry was named to stand at"))?
                    .to_owned();
                let (entries, _) = self.history()?;
                let entry = entries.iter().find(|entry| entry["id"].as_str() == Some(at.as_str()));
                let custom = entry.is_some_and(|entry| entry["type"] == "custom_message");
                let user = entry.is_some_and(|entry|
                    entry["type"] == "message" && entry["message"]["role"] == "user");
                let taken_back = custom || user;
                let text = match entry {
                    Some(entry) if custom => entry_text(&json!({"message":{"content":entry["content"]}})),
                    Some(entry) => entry_text(entry),
                    None => String::new(),
                };
                if !navigate && !user {
                    return Err(err("a fork starts from a user message"));
                }
                let writer = self.writer()?;
                let refused = |answered: &Value| err(match answered["refusal"].as_str() {
                    Some("busy") => "an answer is being written. Press Escape to stop it, then choose again".to_owned(),
                    refusal => refusal.unwrap_or("fork_refused").to_owned(),
                });
                if !navigate {
                    let target = uuid::Uuid::new_v4().to_string();
                    let share_cache = q.get("shareCache").is_none_or(|v| v == true);
                    let clone = json!({"type":"clone_session","writer":writer,
                        "session":self.session,"target":target,"at":at,"before":true,"shareCache":share_cache});
                    let answered = self.wire.call(clone)
                        .map_err(|error| err(format!("fork {target}: {error}; inspect this ID before retrying")))?;
                    if answered["accepted"] == false {
                        return Err(refused(&answered));
                    }
                    let mut opened = self.ui_switch_session(&target)?;
                    opened["text"] = json!(text);
                    if let Some(shared) = answered.get("cacheShared") {
                        opened["cacheShared"] = shared.clone();
                    }
                    return Ok(opened);
                }
                let answered = self.wire.call(
                    json!({"type":"fork","writer":writer,"session":self.session,"at":at,"before":taken_back}),
                )?;
                if answered["accepted"] == false {
                    return Err(refused(&answered));
                }
                Ok(if taken_back {
                    json!({"editorText":text,"cancelled":false})
                } else {
                    json!({"cancelled":false})
                })
            }
            "get_available_models" => {
                let refresh = match q.get("refresh") {
                    None => false,
                    Some(Value::Bool(refresh)) => *refresh,
                    Some(_) => return Err(err("refresh must be a boolean")),
                };
                let report = self.refresh_host_info(refresh && self.info["model_refresh_v1"] == true)?;
                let mut answer = json!({ "models": self.catalog() });
                if self.info["common_ui"]["model_defaults"] == true {
                    let (roles, facts) = self.model_role_facts();
                    answer["modelRoles"] = roles;
                    answer["modelRoleFacts"] = facts;
                }
                if let Some(recent) = self.info.get("recentModels") { answer["recentModels"] = recent.clone(); }
                if let Some(report) = report { answer["catalogRefresh"] = report; }
                if let Some(error) = self.info.get("catalogError").filter(|error| !error.is_null()) {
                    answer["catalogError"] = error.clone();
                }
                if let Some(warnings) = self.info.get("catalogWarnings") { answer["catalogWarnings"] = warnings.clone(); }
                Ok(answer)
            }
            "get_available_thinking_levels" => Ok(json!({ "levels": self.levels()? })),
            "set_model" if q["mode"] == "compact_first" => self.compaction_command(q, sink),
            "set_model" | "set_thinking_level" | "cycle_thinking_level" | "set_model_thinking_level" | "set_model_role" => self.ui_model_command(q),
            "get_session_stats" => self.ui_session_stats(),
            "get_skills" | "get_templates" | "get_commands" => self.resource_catalog(),
            "prompt" => {
                let text = Self::input(q)?;
                if self.pending.is_some() {
                    let mut queued = q.clone();
                    queued["type"] = json!("follow_up");
                    return self.command(&queued, sink);
                }
                self.apply_role_mention(&text);
                let images = ui_input::images(q)?;
                self.last_prompt = Some((text.clone(), images.clone()));
                self.last_turn_failed = false;
                let started = self.start_with_images(&text, "prompt", &images)?;
                sink.signal(&OutboundSignal::AgentStart)?;
                Ok(started)
            }
            "steer" | "submit_queued" if self.pending.is_none() => {
                let mut prompt = q.clone();
                prompt["type"] = json!("prompt");
                self.command(&prompt, sink)?;
                Ok(self.queue())
            }
            "steer" | "submit_queued" if self.aborting.is_some() || q["followUp"] == true => {
                let mut queued = q.clone();
                queued["type"] = json!("follow_up");
                self.command(&queued, sink)
            }
            "steer" | "submit_queued" => {
                let text = Self::input(q)?;
                let steer = uuid::Uuid::new_v4().to_string();
                let request=ui_input::attach(self.human_prompt(&steer,&text,"steer"),&ui_input::images(q)?);
                let answer = self.deliver(request)?;
                if answer["accepted"] == false {
                    return Err(err(answer["refusal"]
                        .as_str()
                        .unwrap_or("steer_refused")
                        .to_owned()));
                }
                self.typed.insert(steer.clone());
                self.steering.push((steer, text));
                Ok(self.queue_moved())
            }
            "follow_up" => {
                let text = Self::input(q)?;
                if self.pending.is_none() {
                    self.start_with_images(&text, "follow_up", &ui_input::images(q)?)?;
                    sink.signal(&OutboundSignal::AgentStart)?;
                    return Ok(self.queue());
                }
                let op = uuid::Uuid::new_v4().to_string();
                let request=ui_input::attach(self.human_prompt(&op,&text,"follow_up"),&ui_input::images(q)?);
                let result = self.deliver(request);
                if let Err(e) = result {
                    if matches!(
                        wire::refusal(e.as_ref()),
                        Some("invalid" | "busy" | "unauthorized")
                    ) {
                        return Err(e);
                    }
                    return Err(err(format!(
                        "follow-up not confirmed; operation {op} may be queued; use /client status before retrying"
                    )));
                }
                self.follow_ups.push_back((op, text));
                Ok(self.queue_moved())
            }
            "btw" => self.start_side_question(q),
            "set_cache_warming" => {
                let writer=self.writer()?;
                self.wire.call(json!({"type":"set_cache_warming","writer":writer,"mode":q["mode"],"untilMs":q["untilMs"]}))
            }
            "language_server" => {
                let writer=self.writer()?;
                let answer=self.wire.call(json!({"type":"language_servers","writer":writer,"action":q["action"]["kind"],"server":q["action"]["serverId"]}))?;
                match answer["error"].as_str() {
                    Some(why)=>Err(err(why.to_owned())),
                    None=>Ok(answer),
                }
            }
            "compact" | "abort_compaction" => self.compaction_command(q,sink),
            "abort" | "abort_retry" => {
                let Some(op) = self.pending.clone() else {
                    return Ok(json!({}));
                };
                let writer = self.writer()?;
                let cancelled = self
                    .wire
                    .call(json!({"type":"cancel","writer":writer,"operation":op.clone()}))?;
                self.aborting = Some(op);
                Ok(cancelled)
            }
            "client_command" => self.control(q["command"].as_str().unwrap_or("")),
            _ => Err(err(format!(
                "OX has no {} command",
                q["type"]
            ))),
        }
    }
    fn resident_projection(&mut self, required: bool) -> Result<Option<String>> {
        let hello = self.wire.call(json!({"type":"hello"}))?;
        if !required && !hello["capabilities"].as_array().is_some_and(|names|names.iter().any(|name|name=="resident_lifecycle_v1")) {
            return Ok(None);
        }
        let boot=hello["boot"].as_str().ok_or_else(||err("resident host boot proof missing"))?;
        let observation=self.wire.call(json!({"type":"get_resident"}))?;
        Ok(Some(resident_projection_text(&observation,boot)?))
    }
    fn control(&mut self, text: &str) -> Result<Value> {
        let args: Vec<_> = text.split_whitespace().collect();
        match args.as_slice() {
            ["graph", operation] | ["graph", operation, _] => {
                if !identity(operation) {return Err(err("invalid graph operation"));}
                let after=args.get(2).map_or(Ok(0),|v|v.parse::<i64>())?;
                if after<0 {return Err(err("graph cursor must be nonnegative"));}
                let page=self.wire.call(json!({"type":"get_graph","session":self.session,"operation":operation,"after":after,"limit":32}))?;
                Ok(json!({"text":graph_view::render(&page)}))
            }
            ["resident"] => {
                let text = self.resident_projection(true)?.unwrap_or_default();
                Ok(json!({"text":text}))
            }
            ["status"] => {
                let resident = self.resident_projection(false)?;
                let operation = match self.pending.clone() {
                    Some(op) => self.wire.call(
                        json!({"type":"get_operation","session":self.session,"operation":op}),
                    )?,
                    None => Value::Null,
                };
                Ok(
                    json!({"text":format!("V1 session={} writer={} operation={operation}{}",self.session,self.writer.is_some(),resident.map(|text|format!("\n{text}")).unwrap_or_default())}),
                )
            }
            ["approve", id, decision] if matches!(*decision, "yes" | "no") => {
                self.ui_legacy_approval(id,*decision=="yes")
            }
            ["help"] => {
                let profile: Value = serde_json::from_str(include_str!("../ui-profile.json"))?;
                let help = profile["help"]
                    .as_array()
                    .ok_or_else(|| err("invalid UI help"))?
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(
                    json!({"text":format!("{}\n{help}",profile["title"].as_str().unwrap_or("OX"))}),
                )
            }
            _ => Err(err("Use /client help")),
        }
    }
}
fn resident_projection_text(value: &Value, boot: &str) -> Result<String> {
    if value["boot"]!=boot {
        return Err(err("invalid native resident observation"));
    }
    let identity=if value["resident"].is_null() {"unenrolled".to_owned()} else {
        let resident=&value["resident"];
        format!("{} revision={} desired_mode={}",resident["agent_id"].as_str().unwrap_or("unknown"),
            resident["revision"],resident["desired_mode"].as_str().unwrap_or("unknown"))
    };
    let field=|name:&str|value.get(name).map(Value::to_string).unwrap_or_else(||"not_reported".into());
    Ok(format!("OX resident={identity} host_boot={boot}\nActivity: {}\nReadiness: {}\nDurable work: {}\nRecovery: {}\nOutcome: {}",value.get("activity").or_else(||value.get("durable_work")).map(Value::to_string).unwrap_or_else(||"not_reported".into()),value.get("model_readiness").or_else(||value.get("readiness")).map(Value::to_string).unwrap_or_else(||"not_reported".into()),field("durable_work"),field("recovery"),value.get("work_outcomes").or_else(||value.get("last_outcome")).or_else(||value.get("outcome")).or_else(||value.get("quiesce").filter(|value|!value.is_null())).map(Value::to_string).unwrap_or_else(||"not_reported".into())))
}

pub(crate) const ACTIVITY_IDLE: u8 = 0;
pub(crate) const ACTIVITY_WORKING: u8 = 1;
pub(crate) const ACTIVITY_BLOCKED: u8 = 2;
pub(crate) const ACTIVITY_ENDED: u8 = 3;
pub(crate) const ACTIVITY_INTERRUPTED: u8 = 4;

pub(crate) fn activity_word(code: u8) -> &'static str {
    match code {
        ACTIVITY_WORKING => "working",
        ACTIVITY_BLOCKED => "blocked",
        ACTIVITY_ENDED => "ended",
        ACTIVITY_INTERRUPTED => "interrupted",
        _ => "idle",
    }
}

enum Event {
    StreamReady,
    AuthContext(Value,mpsc::SyncSender<Result<Value>>),
    Management(Value,mpsc::SyncSender<Result<Value>>),
    Admission(Value,mpsc::SyncSender<Result<Value>>),
    DirectCommand(Value,mpsc::SyncSender<Result<Value>>),
    Prompt(ox_wire::prompt::PromptSubmission,ox_wire::prompt::PromptMode,mpsc::SyncSender<ox_wire::prompt::PromptReceipt>),
    Line(u64, std::result::Result<Value, String>),
    Gone(u64),
    Occupant(u64, RootStream, Terminal),
    Observer(u64, mpsc::SyncSender<Vec<u8>>),
    Unobserved(u64),
    Stop,
}
fn lines(input: Box<dyn Read + Send>, generation: u64, tx: mpsc::SyncSender<Event>) {
    let mut input = std::io::BufReader::new(input);
    let mut byte = [0];
    let mut raw = Vec::new();
    loop {
        match input.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => {
                if byte[0] == b'\n' {
                    let result = serde_json::from_slice::<Value>(&raw).map(ui_input::fit).map_err(|e| e.to_string());
                    raw.clear();
                    if tx.send(Event::Line(generation, result)).is_err() {
                        return;
                    }
                } else {
                    raw.push(byte[0]);
                }
            }
            Err(e) => {
                let _ = tx.send(Event::Line(generation, Err(e.to_string())));
                break;
            }
        }
    }
    let _ = tx.send(Event::Gone(generation));
}
fn sets_model(request: &Value) -> bool {
    matches!(request["type"].as_str(), Some("set_model" | "set_thinking_level" | "cycle_thinking_level"))
}
fn pump(
    client: &mut Client,
    sink: &mut Sink,
    events: &mpsc::Receiver<Event>,
    occupancy: Option<&AtomicBool>,
    activity: Option<&std::sync::atomic::AtomicU8>,
    shown: Option<(&std::sync::atomic::AtomicU8, &std::fs::File)>,
) -> Result<()> {
    let shows = |view: u8| if let Some((flag, lock)) = shown {
        flag.store(view, Ordering::Release);
        let _ = lock.set_modified(std::time::SystemTime::now());
    };
    let mut generation = 0;
    let mut poll = Instant::now();
    let mut unattended = occupancy.and_then(|_| client.unattended());
    let mut idle_since: Option<Instant> = None;
    let mut away: Option<(Instant, bool)> = None;
    let mut was_busy = false;
    let mut was_cancelled = false;
    let mut stirred = Instant::now();
    loop {
        if matches!(&sink.peer, Some(Peer::Answer(answer)) if answer.ended()) { return Ok(()); }
        let mut stop = false;
        let rests = stirred.elapsed() > Duration::from_secs(5) && client.rests();
        let received = events.recv_timeout(Duration::from_millis(if rests { 1000 } else { 30 }));
        if received.is_ok() { stirred = Instant::now(); }
        if matches!(&received, Ok(event) if !matches!(event, Event::StreamReady)) {
            idle_since = None;
        }
        match received {
            Ok(Event::StreamReady) => {}
            Ok(Event::AuthContext(_,reply))=>{
                let result=client.ensure_host().and_then(|()| client.auth_context());
                let _=reply.try_send(result);
            },
            Ok(Event::Management(request,reply))=>{
                let result=client.ensure_host().and_then(|()| client.management_observe(&request["request"],false));
                let _=reply.try_send(result);
            },
            Ok(Event::Admission(request,reply))=>{
                let result=client.ensure_host().and_then(|()| client.admission_command(&request, sink));
                let _=reply.try_send(result);
            },
            Ok(Event::DirectCommand(request,reply))=>{
                let result=client.ensure_host().and_then(|()| client.command_holding(&request, sink));
                let changed=result.is_ok() && sets_model(&request);
                let _=reply.try_send(result);
                if changed {client.tell_state(sink);}
            },
            Ok(Event::Prompt(prompt,mode,reply))=>{
                use ox_wire::prompt::{PromptReceipt,PromptStatus,PromptMode};
                if client.reach_host(true).is_err() {
                    let _=reply.try_send(PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("host_unavailable")));
                    continue;
                }
                let queued=client.pending.is_some();
                let mut attempted=false;
                let mut refused=false;
                let result=(|| -> Result<Value> {
                    prompt.validate(&client.session).map_err(|e|err(format!("invalid prompt: {e:?}")))?;
                    let steer=mode==PromptMode::Steer;
                    client.live_writer()?;
                    let op=prompt.origin.message_id.clone();
                    if !queued && !steer {client.save_pending(Some(op.clone()))?;}
                    attempted=true;
                    let submit_mode=if steer {"steer"}else if queued {"follow_up"}else{"prompt"};
                    let request=json!({"type":"submit_prompt","prompt":prompt,"mode":submit_mode});
                    let mut result=client.deliver(request.clone());
                    if result.as_ref().err().is_some_and(|e|wire::refusal(e.as_ref())==Some("unauthorized")) {
                        client.writer=None;
                        result=client.deliver(request);
                    }
                    match result {
                        Ok(value)=>{
                            if value["accepted"]==false {refused=true;return Err(err("prompt refused by host"));}
                            if steer {client.steering.push((op,prompt.text.clone()));client.queue_moved();}
                            else if queued {client.follow_ups.push_back((op,prompt.text.clone()));client.queue_moved();}
                            else {let _=sink.signal(&OutboundSignal::AgentStart);}
                            let _=sink.note(format!("Prompt {} from {} accepted",prompt.origin.message_id,prompt.origin.sender_id));
                            Ok(value)
                        }
                        Err(e)=>{
                            if !queued && !steer && wire::refusal(e.as_ref()).is_some() {client.restore_refused(None);}
                            Err(e)
                        }
                    }
                })();
                let receipt=match result {
                    Ok(value)=>PromptReceipt {operation_id:if mode==PromptMode::Steer {
                        value["operation"].as_str().map(str::to_owned)
                    }else{Some(prompt.origin.message_id.clone())},..PromptReceipt::for_prompt(&prompt,if queued {PromptStatus::Queued}else{PromptStatus::Accepted},None)},
                    Err(e)=>PromptReceipt::for_prompt(&prompt,if !attempted || refused || wire::refusal(e.as_ref()).is_some() {PromptStatus::Rejected}else{PromptStatus::Unknown},Some("submission_not_confirmed")),
                };
                let _=reply.try_send(receipt);
            }
            Ok(Event::Line(from, line)) if from == generation => match line {
                Ok(q) => match intent::dispatch_kind(&q).to_owned().as_str() {
                    "attach" | "probe" => {}
                    "controller_view" => shows(match q["shown"].as_bool() { Some(true) => 1, Some(false) => 2, None => 0 }),
                    "shutdown" => stop = true,
                    kind => {
                        client.switched_away = false;
                        if matches!(q["type"].as_str(), Some("abort" | "abort_compaction")) {
                            was_cancelled = true;
                        }
                        let result = client.reach_host(intent::asks_for_a_host(kind)).and_then(|()| client.command_holding(&q, sink));
                        if result.as_ref().err().is_some_and(|error| wire::refusal(error.as_ref()) == Some("busy")) && !client.held.contains(&q) {
                            client.held.push_back(q.clone());
                        }
                        let compact_first = q["type"] == "set_model" && q["mode"] == "compact_first";
                        let deferred=client.held.contains(&q) || (result.is_ok() && ((q["type"]=="btw" && result.as_ref().is_ok_and(|v|v["pending"]==true)) || (q["type"]=="bash" && client.pending_bash.is_some())
                            || ((matches!(q["type"].as_str(),Some("compact"|"navigate_tree")) || compact_first) && client.pending_compaction.is_some())));
                        let changed = result.is_ok() && sets_model(&q);
                        if !deferred {
                            sink.response(&q, result)?;
                        }
                        if changed { client.tell_state(sink); }
                    }
                },
                Err(e) => sink.note(format!("frontend input refused: {e}"))?,
            },
            Ok(Event::Line(..)) => {}
            Ok(Event::Gone(from)) => match occupancy {
                None => stop = true,
                Some(flag) if from == generation => {
                    sink.peer = None;
                    client.ui_agents.renew();
                    client.approvals.clear();
                    client.detach_bash_response();
                    client.detach_compaction_response();
                    client.held.clear();
                    generation = 0;
                    flag.store(false, Ordering::SeqCst);
                    shows(0);
                    client.release();
                    if client.owes_nothing() && sink.observers.is_empty() && (client.switched_away || client.unwritten()) {
                        stop = true;
                    }
                    unattended = client.unattended();
                }
                Some(_) => {}
            },
            Ok(Event::Occupant(from, stream, said)) => {
                client.switched_away = false;
                unattended = None;
                generation = from;
                shows(0);
                client.ui_agents.renew();
                client.approvals.clear();
                client.detach_bash_response();
                client.detach_compaction_response();
                client.held.clear();
                sink.peer = Some(Peer::Occupant(stream));
                let new = said.search_path.is_some() || said.environment.is_some();
                client.terminal.search_path = said.search_path.or(client.terminal.search_path.take());
                client.terminal.environment = said.environment.or(client.terminal.environment.take());
                if let Err(error) = client.reach_host(true).and_then(|()| client.ensure_host()) {
                    let _ = sink.note(format!("Host connection failed: {error}"));
                    return Err(error);
                }
                if new {
                    let attached = client.terminal.attach(&mut client.wire, &client.session).unwrap_or_default();
                    let said = client.terminal.environment.as_ref();
                    if let Err(error) = limits::kept(&attached, said) {
                        let _ = sink.note(error.to_string());
                        return Err(error);
                    }
                    if let Some(note) = limits::note(&attached, said) {
                        sink.note(note)?;
                    }
                }
                if let Err(error) = client.live_writer() {
                    if wire::refusal(error.as_ref()).is_some() {
                        sink.note(format!("Controller writer unavailable: {error}; this view is read-only"))?;
                    } else {
                        return Err(error);
                    }
                }
                if ui_agents::approval_available(&client.info) {
                    match client.ui_approval_sync(sink) {
                        Err(error) if wire::lost(error.as_ref()) => {}
                        synced => synced?,
                    }
                }
            }
            Ok(Event::Observer(id, queue)) => {
                if client.ensure_host().is_ok() {
                    sink.observers.push((id, queue));
                }
            }
            Ok(Event::Unobserved(id)) => sink.observers.retain(|(observer, _)| *observer != id),
            Ok(Event::Stop) => stop = true,
            Err(mpsc::RecvTimeoutError::Disconnected) => stop = true,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        if stop {
            return Ok(());
        }
        if sink.peer.is_none() && unattended.is_some_and(|at| Instant::now() >= at) {
            if client.owes_nothing() && !client.looping.active() {
                return Ok(());
            }
            unattended = client.unattended();
        }
        if occupancy.is_some() && sink.peer.is_none() && sink.observers.is_empty() && client.owes_nothing() {
            if idle_since.get_or_insert_with(Instant::now).elapsed() >= client.idle.release_after {
                client.release_host();
            }
        } else {
            idle_since = None;
        }
        let completion = client.stream.drain_pending(sink, client.pending.as_deref())?;
        if completion || poll.elapsed() > Duration::from_millis(250) {
            if client.released_from.is_none() {
                if let Err(error) = client.tick(sink) {
                    if !wire::lost(error.as_ref()) {
                        client.note_once(sink, format!("Host read failed ({error}); reconnecting to the same host"))?;
                    }
                    client.release_host();
                    let _ = client.ensure_host();
                }
            } else if sink.peer.is_some() || client.host_went_away() || !client.owes_nothing() {
                let _ = client.ensure_host();
            }
            if sink.peer.is_some() && client.released_from.is_some() {
                let (since, told) = away.get_or_insert((Instant::now(), false));
                if !*told && since.elapsed() > Duration::from_secs(3) {
                    *told = true;
                    let service = local::root().and_then(|root| resident_service::owns(&root)).unwrap_or(false);
                    sink.note(if service { "OX's service is not running. The command ox resident service start starts it." }
                        else { "OX's service is not running. It starts again with your next message." })?;
                }
            } else if away.take().is_some_and(|(_, told)| told) && sink.peer.is_some() {
                sink.note("OX's service is running again.")?;
            }
            if client.released_from.is_none() && client.pending.is_none() && client.pending_compaction.is_none() {
                if let Some(q) = client.held.pop_front() {
                    let result = client.command_holding(&q, sink);
                    if result.as_ref().err().is_some_and(|error| wire::refusal(error.as_ref()) == Some("busy")) && !client.held.contains(&q) {
                        client.held.push_front(q.clone());
                    }
                    let compact_first = q["type"] == "set_model" && q["mode"] == "compact_first";
                    let deferred=client.held.contains(&q) || (result.is_ok() && ((q["type"]=="btw" && result.as_ref().is_ok_and(|v|v["pending"]==true)) || (q["type"]=="bash" && client.pending_bash.is_some())
                        || ((matches!(q["type"].as_str(),Some("compact"|"navigate_tree")) || compact_first) && client.pending_compaction.is_some())));
                    if !deferred { sink.response(&q, result)?; }
                }
            }
            poll = Instant::now();
        }
        if let Some(slot) = activity {
            if !client.approvals.is_empty() || client.stream.asks() {
                was_busy = true;
                slot.store(ACTIVITY_BLOCKED, Ordering::Release);
            } else if client.pending.is_some() || client.pending_compaction.is_some() {
                was_busy = true;
                slot.store(ACTIVITY_WORKING, Ordering::Release);
            } else if was_busy {
                was_busy = false;
                let next = if std::mem::take(&mut was_cancelled) {
                    ACTIVITY_INTERRUPTED
                } else {
                    ACTIVITY_ENDED
                };
                slot.store(next, Ordering::Release);
            }
        }
    }
}
fn socket_identity(path: &Path) -> Option<(u64, u64, i64, i64)> {
    use ox_native::MetadataExt;
    let meta = ox_native::symlink_metadata(path).ok()?;
    Some((meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()))
}
fn detached_rpc(own_host:bool,requested:Option<&std::ffi::OsStr>)->bool {
    !own_host && root::requested(requested)
}
fn serve(args: &[String]) -> Result<()> {
    let mut client = Client::open(args)?;
    if detached_rpc(client.own_host,std::env::var_os("OX_ROOT_DETACH").as_deref()) {
        return root::adopt_or_serve(client);
    }
    let (tx, rx) = mpsc::sync_channel(32);
    let tx = std::sync::Arc::new(tx);
    let _ = client.stream_wake.set(std::sync::Arc::downgrade(&tx));
    let input: Box<dyn Read + Send> = Box::new(std::io::stdin());
    std::thread::spawn(move || lines(input, 0, (*tx).clone()));
    let mut sink = Sink::stdio();
    sink.emit(&hello_with_features(&client.session, &client.cwd, false, client.auth_available(), &client.info)?)?;
    if let Some(note) = client.limits.take() {
        sink.note(note)?;
    }
    pump(&mut client, &mut sink, &rx, None, None, None)
}
fn adopt(args: &[String]) -> Result<()> {
    let [session] = args else {
        return Err(err("client accepts root <session-UUID> only"));
    };
    root_paths::Locations::configured(&local::root()?)?;
    let client = Client::open(&["--session".to_owned(), session.clone()])?;
    root::serve(client)
}
mod prompt_client;
fn reads_the_host_folder(verb: &str) -> bool {
    matches!(verb, "settings" | "drafts" | "hooks" | "mcp" | "lsp" | "models" | "service" | "take-over")
}
fn reads_a_conversation(verb: &str) -> bool {
    matches!(verb, "export-markdown" | "read-conversation")
}
pub fn answers(word: Option<&str>) -> bool {
    word.is_none_or(|word| (word.starts_with('-') && !matches!(word, "--version" | "-V"))
        || matches!(word, "rpc" | "root" | "send" | "role" | "remote" | "resident" | "launch" | "follow"
            | "graph" | "stop-agent" | "open-agent" | "close-agent" | "status" | "start" | "stop" | "restart" | "logs"))
}
pub fn surroundings() -> std::result::Result<(), String> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let Some(verb) = args.first() else { return Ok(()) };
    if auth::is_command(verb) {
        for (name, value) in auth::surroundings(&args).map_err(|error| error.to_string())? { std::env::set_var(name, value); }
    } else if (reads_the_host_folder(verb) || reads_a_conversation(verb)) && ox_native::setting("RUNTIME_ROOT").is_none() {
        std::env::set_var("OXV1_RUNTIME_ROOT", local::root().map_err(|error| error.to_string())?);
    } else if verb == "rpc" {
        fresh::take_folders(&args[1..]).map_err(|error| error.to_string())?;
    }
    Ok(())
}
pub fn main() {
    #[cfg(windows)]
    ox_native::keep_handles();
    let mut forwarded = std::env::args_os().skip(1).peekable();
    let launched = forwarded.next_if(|arg| arg == "launch").is_some();
    if forwarded.peek().and_then(|verb| verb.to_str()).is_some_and(|verb| reads_the_host_folder(verb) || (!launched && reads_a_conversation(verb))) {
        let result = (|| -> Result<()> {
            let executable = std::env::current_exe()?;
            let mut command = auth::command(&executable, forwarded)?;
            if ox_native::setting("RUNTIME_ROOT").is_none() {
                command.env("OXV1_RUNTIME_ROOT", local::root()?);
            }
            Err(ox_native::become_program(&mut command).into())
        })();
        if let Err(error) = result {
            eprintln!("ox: {error}");
            std::process::exit(1);
        }
        return;
    }
    let mut args: Vec<_> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some(verb) if auth::is_command(verb) => auth::forward(&args),
        Some("send")=>prompt_client::run(&args[1..]),
        Some("role")=>roles::run(&args[1..]),
        Some("remote")=>remote::run(&args[1..]),
        Some("graph"|"stop-agent"|"open-agent"|"close-agent") => management::agent(&args),
        Some("resident") => local::launch(args),
        Some("rpc") => serve(&args[1..]),
        Some("root") => adopt(&args[1..]),
        Some("follow") => local::launch(args),
        Some("--version") => local::launch(args),
        Some("launch") => {
            args.remove(0);
            local::launch(args)
        }
        _ if cfg!(feature = "whole") => local::launch(args),
        None => {
            println!("{}", include_str!("initiate/initiate.md"));
            Ok(())
        }
        Some(other) => Err(err(format!(
            "{other} is not implemented by the IPC client; no auth/runtime fallback was run"
        ))),
    };
    if let Err(e) = result {
        eprintln!("ox: {e}");
        std::process::exit(1);
    }
}
