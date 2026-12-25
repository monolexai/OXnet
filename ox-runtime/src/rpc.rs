use serde_json::{json, Value};
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Clone)]
pub struct Emit(Arc<dyn for<'a> Fn(crate::event_view::EventView<'a>) + Send + Sync>);
impl Emit {
    pub(crate) fn new(f:impl for<'a> Fn(crate::event_view::EventView<'a>)+Send+Sync+'static)->Self {Self(Arc::new(f))}
    pub(crate) fn send(&self,value:Value) {self.send_view(crate::event_view::EventView::Legacy(&value));}
    pub(crate) fn send_view(&self,value:crate::event_view::EventView<'_>) {(self.0)(value);}
}

#[derive(Debug)]
struct EncodedEvent {
    frame:ox_host_wire::budget::Frame,
    painted:bool,
}
impl EncodedEvent {
    fn encode(value:Value,budget:&ox_host_wire::budget::ByteBudget)->Result<Self,ox_host_wire::budget::BudgetError> {
        Self::encode_view(crate::event_view::EventView::Legacy(&value),budget)
    }
    fn encode_view(value:crate::event_view::EventView<'_>,budget:&ox_host_wire::budget::ByteBudget)->Result<Self,ox_host_wire::budget::BudgetError> {
        let painted=value.painted();
        Ok(Self{frame:budget.encode(&value)?,painted})
    }
}

fn write_event<W:Write>(out:&Mutex<W>,event:&EncodedEvent)->io::Result<()> {
    let mut writer=out.lock().expect("rpc stdout");
    writer.write_all(event.frame.as_bytes())?;writer.flush()
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptImage {
    pub data: String,
    pub mime_type: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptInput {
    pub event_buffer_bytes:Option<usize>,
    pub text: String,
    pub images: Vec<PromptImage>,
    pub admissions: Vec<crate::journal::AdmissionRef>,
}

impl PromptInput {
    fn new(text: impl Into<String>, images: Vec<PromptImage>) -> Self {
        Self {
            event_buffer_bytes:None,
            text: text.into(),
            images,
            admissions: Vec::new(),
        }
    }
}

fn parse_images(v: &Value) -> Vec<PromptImage> {
    let Some(arr) = v.get("images").and_then(|x| x.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if let Some(typ) = item.get("type").and_then(|x| x.as_str()) {
            if typ != "image" {
                continue;
            }
        }
        let Some(data) = item.get("data").and_then(|x| x.as_str()) else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        let mime = item
            .get("mimeType")
            .or_else(|| item.get("mime_type"))
            .and_then(|x| x.as_str())
            .unwrap_or("");
        if mime.is_empty() {
            continue;
        }
        out.push(PromptImage {
            data: data.to_string(),
            mime_type: mime.to_string(),
        });
    }
    out
}

fn parse_prompt(v: &Value) -> Option<PromptInput> {
    let text = v.get("message").and_then(|x| x.as_str())?;
    Some(PromptInput::new(text, parse_images(v)))
}

pub fn admit_to_journal(root: &std::path::Path, session: &str, prompt: &mut PromptInput, request: &Value) -> Result<(Value, bool), String> {
    admit_to_journal_bounded(root,session,prompt,request)
}

pub fn admit_to_journal_bounded(root:&std::path::Path,session:&str,prompt:&mut PromptInput,request:&Value)->Result<(Value,bool),String> {
    if prompt.text.trim().is_empty() {
        return Err("empty prompt".into());
    }
    let id = match request.get("operationId") {
        Some(Value::String(id)) if !id.is_empty() && id.len() <= 128 => id.clone(),
        Some(_) => return Err("operationId must be a nonempty string of at most 128 bytes".into()),
        None => uuid::Uuid::new_v4().to_string(),
    };
    if let Some(requested) = request.get("sessionId") {
        if requested.as_str() != Some(session) {
            return Err("sessionId does not match the active session".into());
        }
    }
    let input = crate::journal::AdmissionRef {session_id:session.into(), id};
    let payload = json!({"text":prompt.text,"images":prompt.images.iter()
        .map(|i| json!({"data":i.data,"mimeType":i.mime_type})).collect::<Vec<_>>()});
    let mode = request.get("type").and_then(Value::as_str).unwrap_or("prompt");
    let result = crate::journal::Journal::open(root)
        .and_then(|mut j| j.enqueue_bounded(&input, mode, &payload)).map_err(|e| e.to_string())?;
    prompt.admissions = vec![input];
    Ok(result)
}

fn join_prompts(items: impl IntoIterator<Item = PromptInput>) -> PromptInput {
    let mut text = String::new();
    let mut images = Vec::new();
    let mut admissions = Vec::new();
    for (i, p) in items.into_iter().enumerate() {
        if i > 0 {
            text.push('\n');
        }
        text.push_str(&p.text);
        images.extend(p.images);
        admissions.extend(p.admissions);
    }
    PromptInput { text, images, admissions, event_buffer_bytes:None }
}

fn user_content_json(prompt: &PromptInput) -> Value {
    let mut content = vec![json!({"type": "text", "text": prompt.text})];
    for img in &prompt.images {
        content.push(json!({
            "type": "image",
            "data": img.data,
            "mimeType": img.mime_type,
        }));
    }
    json!({"role": "user", "content": content})
}

fn fixture_reply(message: &str, images: &[PromptImage]) -> String {
    if images.is_empty() {
        format!("FIXTURE:{message}")
    } else {
        let mimes: Vec<&str> = images.iter().map(|i| i.mime_type.as_str()).collect();
        format!("FIXTURE:{message}#{}", mimes.join(","))
    }
}

#[derive(Clone)]
struct FixtureBash {
    command: String,
    output: String,
    exclude: bool,
}

fn fixture_message_with_bash(log: &[FixtureBash], message: &str) -> String {
    let extra: Vec<String> = log
        .iter()
        .filter(|b| !b.exclude)
        .map(|b| {
            crate::session::bash_execution_to_text(&b.command, &b.output, Some(0), false, false, None)
        })
        .collect();
    if extra.is_empty() {
        message.to_string()
    } else {
        format!("{}\n{message}", extra.join("\n"))
    }
}

pub struct CompactionTask {
    thread: Option<JoinHandle<Result<Value, String>>>,
    cancel: Arc<AtomicBool>,
}
impl CompactionTask {
    pub fn new(thread: JoinHandle<Result<Value, String>>, cancel: Arc<AtomicBool>) -> Self {
        Self { thread: Some(thread), cancel }
    }
    fn is_finished(&self) -> bool { self.thread.as_ref().is_none_or(JoinHandle::is_finished) }
    fn cancel(&self) { self.cancel.store(true, Ordering::SeqCst); }
    fn finish(mut self) -> Result<Value, String> {
        self.thread.take().expect("owned compaction thread").join()
            .unwrap_or_else(|_| Err("compaction worker panicked".into()))
    }
}
impl Drop for CompactionTask {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.cancel();
            let _ = thread.join();
        }
    }
}

pub trait Loop: Send {
    fn event_buffer_bytes(&self)->Result<usize,String> {Ok(16*1024*1024)}
    fn admit_prompt_bounded(&self,prompt:&mut PromptInput,request:&Value)->Result<(Value,bool),String> {
        self.admit_prompt(prompt,request)
    }
    fn admit_prompt(&self, _prompt: &mut PromptInput, _request: &Value) -> Result<(Value, bool), String> {
        Ok((json!({}), true))
    }
    fn cancel_prompts(&self, _prompts: &[&PromptInput]) -> Result<(), String> { Ok(()) }
    fn get_operation(&self, _session: &str, _id: &str) -> Result<Value, String> {
        Err("operation lookup unavailable".into())
    }
    fn spawn_prompt(&self, prompt: PromptInput, emit: Emit) -> JoinHandle<Result<String, String>>;
    fn abort(&self);
    fn session_id(&self) -> String;
    fn session_revision(&self) -> Result<Option<i64>, String> { Ok(None) }
    fn history_revision(&self) -> Result<Option<i64>, String> { Ok(None) }
    fn last_assistant(&self) -> Option<String>;
    fn last_assistant_checked(&self) -> Result<Option<String>,String> {Ok(self.last_assistant())}
    fn is_streaming(&self) -> bool;
    fn new_session(&self) -> Result<Value, String>;
    fn set_model(&self, provider: &str, model_id: &str) -> Result<Value, String>;
    fn compact(&self, custom: Option<&str>) -> Result<Value, String>;
    fn spawn_compact(&self, _custom: Option<String>) -> Result<Option<CompactionTask>, String> { Ok(None) }
    fn thinking_level(&self) -> String;
    fn set_thinking_level(&self, level: &str) -> Result<Value, String>;
    fn available_thinking_levels(&self) -> Result<Vec<String>, String> {
        Ok(THINKING_LEVELS.iter().map(|level| (*level).to_owned()).collect())
    }
    fn available_models(&self) -> Value;
    fn cycle_model(&self) -> Result<Value, String>;
    fn cycle_thinking_level(&self) -> Result<Value, String>;
    fn steering_mode(&self) -> String;
    fn follow_up_mode(&self) -> String;
    fn set_steering_mode(&self, mode: &str) -> Result<Value, String>;
    fn set_follow_up_mode(&self, mode: &str) -> Result<Value, String>;
    fn bash(
        &self,
        command: &str,
        exclude_from_context: bool,
        emit: &(dyn Fn(Value) + Send + Sync),
    ) -> Result<Value, String>;

    fn set_auto_compaction(&self, _enabled: bool) -> Result<Value, String> {
        Ok(json!({}))
    }
    fn set_auto_retry(&self, _enabled: bool) -> Result<Value, String> {
        Ok(json!({}))
    }
    fn abort_retry(&self) -> Result<Value, String> {
        Ok(json!({}))
    }
    fn abort_bash(&self) {}
    fn abort_compaction(&self) {}
    fn is_compacting(&self) -> bool {
        false
    }
    fn session_name(&self) -> Option<String> {
        None
    }
    fn auto_compaction_enabled(&self) -> bool {
        true
    }
    fn message_count(&self) -> usize {
        0
    }
    fn session_file(&self) -> Option<String> {
        None
    }
    fn auto_retry_enabled(&self) -> bool {
        true
    }
    fn retry_attempt(&self) -> u32 {
        0
    }
    fn session_stats(&self) -> Value {
        json!({
            "sessionFile": Value::Null,
            "sessionId": self.session_id(),
            "userMessages": 0,
            "assistantMessages": 0,
            "toolCalls": 0,
            "toolResults": 0,
            "totalMessages": self.message_count(),
            "tokens": {"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0},
            "cost": 0
        })
    }
    fn export_html(&self, output_path: Option<&str>) -> Result<Value, String> {
        let path = output_path.unwrap_or("session.html");
        Ok(json!({"path": path}))
    }
    fn switch_session(&self, _path: &str, _cwd_override: Option<&str>) -> Result<Value, String> {
        Ok(json!({"cancelled": false}))
    }
    fn fork(&self, _entry_id: &str) -> Result<Value, String> {
        Ok(json!({"text": "", "cancelled": false}))
    }
    fn clone_session(&self) -> Result<Value, String> {
        Ok(json!({"cancelled": false}))
    }
    fn fork_messages(&self) -> Value {
        json!({"messages": []})
    }
    fn entries(&self, _since: Option<&str>) -> Result<Value, String> {
        Ok(json!({"entries": [], "leafId": Value::Null}))
    }
    fn history_page(&self, _after: i64, _limit: usize, _bytes: usize) -> Result<Value, String> {
        Err("history paging is not supported by this host".into())
    }
    fn tree(&self) -> Value {
        json!({"tree": [], "leafId": Value::Null})
    }
    fn set_session_name(&self, name: &str) -> Result<Value, String> {
        if name.trim().is_empty() {
            return Err("Session name cannot be empty".into());
        }
        Ok(json!({}))
    }
    fn messages(&self) -> Value {
        json!({"messages": []})
    }
    fn commands(&self) -> Value {
        json!({"commands": []})
    }
    fn reload(&self) -> Result<Value, String> {
        Ok(json!({"tools": []}))
    }
}

pub const THINKING_LEVELS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

pub fn parse_thinking_level(level: &str) -> Result<String, String> {
    let level = level.trim().to_ascii_lowercase();
    if THINKING_LEVELS.contains(&level.as_str()) || matches!(level.as_str(), "ultra" | "default") {
        Ok(level)
    } else {
        Err(format!("thinking level: {}|ultra", THINKING_LEVELS.join("|")))
    }
}

#[derive(Clone)]
pub struct FixtureLoop {
    abort: Arc<AtomicBool>,
    last: Arc<Mutex<String>>,
    session: Arc<Mutex<String>>,
    model: Arc<Mutex<String>>,
    thinking: Arc<Mutex<String>>,
    steering: Arc<Mutex<String>>,
    follow_up: Arc<Mutex<String>>,
    streaming: Arc<AtomicBool>,
    auto_retry: Arc<AtomicBool>,
    retry_abort: Arc<AtomicBool>,
    bash_log: Arc<Mutex<Vec<FixtureBash>>>,
}

impl FixtureLoop {
    pub fn new() -> Self {
        Self {
            abort: Arc::new(AtomicBool::new(false)),
            last: Arc::new(Mutex::new(String::new())),
            session: Arc::new(Mutex::new("fixture-session".into())),
            model: Arc::new(Mutex::new("grok-4.6".into())),
            thinking: Arc::new(Mutex::new("off".into())),
            steering: Arc::new(Mutex::new("all".into())),
            follow_up: Arc::new(Mutex::new("one-at-a-time".into())),
            streaming: Arc::new(AtomicBool::new(false)),
            auto_retry: Arc::new(AtomicBool::new(true)),
            retry_abort: Arc::new(AtomicBool::new(false)),
            bash_log: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl Loop for FixtureLoop {
    fn spawn_prompt(&self, prompt: PromptInput, emit: Emit) -> JoinHandle<Result<String, String>> {
        let user_message = user_content_json(&prompt);
        let abort = self.abort.clone();
        let last = self.last.clone();
        let streaming = self.streaming.clone();
        let auto_retry = self.auto_retry.clone();
        let retry_abort = self.retry_abort.clone();
        let message = prompt.text;
        let images = prompt.images;
        let bash_log = self.bash_log.lock().expect("fixture bash").clone();
        self.abort.store(false, Ordering::SeqCst);
        self.retry_abort.store(false, Ordering::SeqCst);
        thread::spawn(move || {
            emit.send(json!({"type":"message_start","message":user_message}));
            emit.send(json!({"type":"message_end","message":user_message}));
            streaming.store(true, Ordering::SeqCst);
            crate::bind_tool_emit(Some(emit.clone()));
            crate::bind_auto_retry(auto_retry.load(Ordering::SeqCst));
            crate::bind_retry_abort(Some(retry_abort));
            if message == "RETRYWAIT" {
                crate::set_retry_base_ms(200);
            } else {
                crate::set_retry_base_ms(10);
            }
            if message == "COMPACTONCE" {
                crate::emit_compaction_start("threshold");
                crate::emit_compaction_end_ok("threshold", false, "kept last turns", "0", 0);
            }
            if message == "PANICCOMPACT" {
                crate::emit_compaction_start("threshold");
                panic!("utf8 compact");
            }
            if message == "OVERFLOWONCE" {
                crate::emit_compaction_start("overflow");
                crate::emit_compaction_end_ok("overflow", true, "kept last turns", "0", 0);
            }
            if message == "RETRYONCE" || message == "RETRYFAIL" || message == "RETRYWAIT" {
                let err = "429 too many requests";
                let mut retry = crate::loop_policy::RetryState::default();
                loop {
                    match crate::prepare_outer_retry(&mut retry, err) {
                        crate::OuterRetry::Go => {
                            if message == "RETRYFAIL" {
                                continue;
                            }
                            crate::emit_retry_success(retry.reset());
                            break;
                        }
                        crate::OuterRetry::Cancelled => {
                            crate::bind_tool_emit(None);
                            crate::bind_retry_abort(None);
                            streaming.store(false, Ordering::SeqCst);
                            return Err("Retry cancelled".into());
                        }
                        crate::OuterRetry::Stop => {
                            crate::bind_tool_emit(None);
                            crate::bind_retry_abort(None);
                            streaming.store(false, Ordering::SeqCst);
                            return Err(err.into());
                        }
                    }
                }
            }
            if message == "WAIT" || message == "WAITSHORT" {
                let n = if message == "WAITSHORT" { 8 } else { 400 };
                for _ in 0..n {
                    if abort.load(Ordering::SeqCst) {
                        streaming.store(false, Ordering::SeqCst);
                        return Err("aborted".into());
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
            if message.starts_with("STREAM:") {
                let body = message.trim_start_matches("STREAM:");
                emit.send(json!({
                    "type":"message_start",
                    "message":{"role":"assistant","content":[{"type":"text","text":""}]}
                }));
                let mut acc = String::new();
                for ch in body.chars() {
                    acc.push(ch);
                    emit.send(json!({
                        "type":"message_update",
                        "message":{"role":"assistant","content":[{"type":"text","text":acc}]},
                        "assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":ch.to_string()}
                    }));
                }
                let text = fixture_reply(&fixture_message_with_bash(&bash_log, &message), &images);
                *last.lock().expect("fixture last") = text.clone();
                streaming.store(false, Ordering::SeqCst);
                emit.send(json!({
                    "type":"message_end",
                    "message":{"role":"assistant","content":[{"type":"text","text":text}]}
                }));
                return Ok(text);
            }
            if message == "STREAMWAIT" {
                emit.send(json!({
                    "type":"message_start",
                    "message":{"role":"assistant","content":[{"type":"text","text":""}]}
                }));
                emit.send(json!({
                    "type":"message_update",
                    "message":{"role":"assistant","content":[{"type":"text","text":"x"}]},
                    "assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"x"}
                }));
                for _ in 0..400 {
                    if abort.load(Ordering::SeqCst) {
                        streaming.store(false, Ordering::SeqCst);
                        return Err("aborted".into());
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
            if message.starts_with("STREAMTOOL:") {
                let name = message.trim_start_matches("STREAMTOOL:");
                emit.send(json!({
                    "type":"message_start",
                    "message":{"role":"assistant","content":[{"type":"text","text":""}]}
                }));
                emit.send(json!({
                    "type":"message_update",
                    "message":{"role":"assistant","content":[
                        {"type":"text","text":""},
                        {"type":"toolCall","id":"call_1","name":name,"arguments":{}}
                    ]},
                    "assistantMessageEvent":{"type":"toolcall_start","contentIndex":1,"id":"call_1","toolName":name}
                }));
                emit.send(json!({
                    "type":"message_update",
                    "message":{"role":"assistant","content":[
                        {"type":"text","text":""},
                        {"type":"toolCall","id":"call_1","name":name,"arguments":{"command":"true"}}
                    ]},
                    "assistantMessageEvent":{"type":"toolcall_delta","contentIndex":1,"delta":"{\"command\":\"true\"}"}
                }));
                emit.send(json!({
                    "type":"message_update",
                    "message":{"role":"assistant","content":[
                        {"type":"text","text":""},
                        {"type":"toolCall","id":"call_1","name":name,"arguments":{"command":"true"}}
                    ]},
                    "assistantMessageEvent":{
                        "type":"toolcall_end",
                        "contentIndex":1,
                        "toolCall":{"type":"toolCall","id":"call_1","name":name,"arguments":{"command":"true"}}
                    }
                }));
                emit.send(json!({
                    "type":"message_end",
                    "message":{"role":"assistant","content":[
                        {"type":"text","text":""},
                        {"type":"toolCall","id":"call_1","name":name,"arguments":{"command":"true"}}
                    ]}
                }));
                let text = fixture_reply(&fixture_message_with_bash(&bash_log, &message), &images);
                *last.lock().expect("fixture last") = text.clone();
                streaming.store(false, Ordering::SeqCst);
                return Ok(text);
            }
            if message.starts_with("TOOL:") {
                let name = message.trim_start_matches("TOOL:");
                emit.send(json!({
                    "type":"tool_execution_start",
                    "toolCallId":"call_1",
                    "toolName":name,
                    "args":{"command":"true"}
                }));
                emit.send(json!({
                    "type":"tool_execution_end",
                    "toolCallId":"call_1",
                    "toolName":name,
                    "result":{"content":[{"type":"text","text":"ok"}]},
                    "isError":false
                }));
            }
            let text = fixture_reply(&fixture_message_with_bash(&bash_log, &message), &images);
            *last.lock().expect("fixture last") = text.clone();
            streaming.store(false, Ordering::SeqCst);
            Ok(text)
        })
    }

    fn abort(&self) {
        self.abort.store(true, Ordering::SeqCst);
    }

    fn session_id(&self) -> String {
        self.session.lock().expect("fixture session").clone()
    }

    fn new_session(&self) -> Result<Value, String> {
        let id = format!(
            "fixture-session-{}",
            self.session.lock().expect("fixture session").len()
        );
        *self.session.lock().expect("fixture session") = id;
        *self.last.lock().expect("fixture last") = String::new();
        Ok(json!({"cancelled": false}))
    }

    fn set_model(&self, provider: &str, model_id: &str) -> Result<Value, String> {
        *self.model.lock().expect("fixture model") = model_id.to_string();
        Ok(json!({"provider": provider, "id": model_id}))
    }

    fn compact(&self, _custom: Option<&str>) -> Result<Value, String> {
        Ok(json!({
            "summary": "kept last turns",
            "firstKeptEntryId": "0",
            "tokensBefore": 0
        }))
    }

    fn last_assistant(&self) -> Option<String> {
        let g = self.last.lock().expect("fixture last");
        if g.is_empty() {
            None
        } else {
            Some(g.clone())
        }
    }

    fn is_streaming(&self) -> bool {
        self.streaming.load(Ordering::SeqCst)
    }

    fn thinking_level(&self) -> String {
        self.thinking.lock().expect("fixture thinking").clone()
    }

    fn set_thinking_level(&self, level: &str) -> Result<Value, String> {
        let level = parse_thinking_level(level)?;
        *self.thinking.lock().expect("fixture thinking") = level;
        Ok(json!({}))
    }

    fn available_models(&self) -> Value {
        json!({"models":[{"provider":"xai","id":"grok-4.6"}]})
    }

    fn cycle_model(&self) -> Result<Value, String> {
        let id = self.model.lock().expect("fixture model").clone();
        Ok(json!({
            "model":{"provider":"xai","id": id},
            "thinkingLevel": self.thinking_level(),
            "isScoped": false
        }))
    }

    fn cycle_thinking_level(&self) -> Result<Value, String> {
        let cur = self.thinking_level();
        let i = THINKING_LEVELS.iter().position(|l| *l == cur).unwrap_or(0);
        let next = THINKING_LEVELS[(i + 1) % THINKING_LEVELS.len()];
        self.set_thinking_level(next)?;
        Ok(json!({"level": next}))
    }

    fn steering_mode(&self) -> String {
        self.steering.lock().expect("fixture steering").clone()
    }

    fn follow_up_mode(&self) -> String {
        self.follow_up.lock().expect("fixture follow_up").clone()
    }

    fn set_steering_mode(&self, mode: &str) -> Result<Value, String> {
        let mode = queue_mode(mode)?;
        *self.steering.lock().expect("fixture steering") = mode;
        Ok(json!({}))
    }

    fn set_follow_up_mode(&self, mode: &str) -> Result<Value, String> {
        let mode = queue_mode(mode)?;
        *self.follow_up.lock().expect("fixture follow_up") = mode;
        Ok(json!({}))
    }

    fn bash(
        &self,
        command: &str,
        exclude_from_context: bool,
        emit: &(dyn Fn(Value) + Send + Sync),
    ) -> Result<Value, String> {
        let cmd = command.to_string();
        let out = crate::tools::exec_bash_chunked(
            &json!({"command": command}).to_string(),
            Some(&|delta: &str| {
                emit(json!({
                    "type": "bash_execution_update",
                    "delta": delta,
                }));
            }),
        );
        self.bash_log.lock().expect("fixture bash").push(FixtureBash {
            command: cmd,
            output: out.text.to_string(),
            exclude: exclude_from_context,
        });
        Ok(json!({
            "output": out.text,
            "exitCode": out.exit_code,
            "cancelled": out.status == crate::tools::ToolStatus::Cancelled,
            "truncated": out.text.contains("[truncated]"),
            "status":out.status,
            "isError":out.is_error()
        }))
    }

    fn reload(&self) -> Result<Value, String> {
        Ok(json!({"tools": crate::tools::catalog_value()}))
    }

    fn set_auto_retry(&self, enabled: bool) -> Result<Value, String> {
        self.auto_retry.store(enabled, Ordering::SeqCst);
        Ok(json!({}))
    }

    fn abort_retry(&self) -> Result<Value, String> {
        self.retry_abort.store(true, Ordering::SeqCst);
        Ok(json!({}))
    }

    fn session_file(&self) -> Option<String> {
        Some(format!(
            "{}.jsonl",
            self.session.lock().expect("fixture session")
        ))
    }

    fn auto_retry_enabled(&self) -> bool {
        self.auto_retry.load(Ordering::SeqCst)
    }

    fn retry_attempt(&self) -> u32 {
        crate::retry_attempt()
    }
}

fn queue_mode(mode: &str) -> Result<String, String> {
    match mode {
        "all" | "one-at-a-time" => Ok(mode.into()),
        _ => Err("mode: all|one-at-a-time".into()),
    }
}

fn write_line<W: Write>(out: &Mutex<W>, value: &Value) -> io::Result<()> {
    let line=ox_host_wire::serialize_json_line(value).map_err(io::Error::other)?;
    let mut g = out.lock().expect("rpc stdout");
    g.write_all(line.as_bytes())?;
    g.flush()
}

fn ok(id: Option<&str>, command: &str, data: Option<Value>) -> Value {
    let mut v = json!({"type":"response","command":command,"success":true});
    if let Some(id) = id {
        v["id"] = json!(id);
    }
    if let Some(data) = data {
        v["data"] = data;
    }
    v
}

fn err(id: Option<&str>, command: &str, message: &str) -> Value {
    let mut v = json!({"type":"response","command":command,"success":false,"error":message});
    if let Some(id) = id {
        v["id"] = json!(id);
    }
    v
}

fn observation_response(id:Option<&str>,command:&str,data:Value)->Value {
    match data.get("error") {
        Some(error)=>err(id,command,error.as_str().unwrap_or("observation failed")),
        None=>ok(id,command,Some(data)),
    }
}

fn cmd_id(v: &Value) -> Option<&str> {
    v.get("id").and_then(|x| x.as_str())
}

fn emit_turn<W: Write>(out: &Mutex<W>, text: &str) -> io::Result<()> {
    let message = json!({
        "role":"assistant",
        "content":[{"type":"text","text":text}]
    });
    write_line(out, &json!({"type":"message_start","message": message}))?;
    write_line(
        out,
        &json!({
            "type":"message_end",
            "message": message
        }),
    )?;
    write_line(
        out,
        &json!({"type":"agent_end","messages":[],"willRetry":false}),
    )?;
    write_line(out, &json!({"type":"agent_settled"}))
}

fn emit_aborted<W: Write>(out: &Mutex<W>) -> io::Result<()> {
    write_line(out, &ox_wire::aborted::message_end())?;
    write_line(
        out,
        &json!({"type":"agent_end","messages":[],"willRetry":false}),
    )?;
    write_line(out, &json!({"type":"agent_settled"}))
}

struct PromptQueues {
    steer: VecDeque<PromptInput>,
    follow_up: VecDeque<PromptInput>,
}

impl PromptQueues {
    fn new() -> Self {
        Self {
            steer: VecDeque::new(),
            follow_up: VecDeque::new(),
        }
    }

    fn pending(&self) -> usize {
        self.steer.len() + self.follow_up.len()
    }

    fn is_empty(&self) -> bool {
        self.steer.is_empty() && self.follow_up.is_empty()
    }

    fn push(&mut self, typ: &str, prompt: PromptInput) {
        if typ == "follow_up" {
            self.follow_up.push_back(prompt);
        } else {
            self.steer.push_back(prompt);
        }
    }

    fn clear(&mut self, host: &dyn Loop) -> Result<(Vec<String>, Vec<String>), String> {
        host.cancel_prompts(&self.steer.iter().chain(self.follow_up.iter()).collect::<Vec<_>>())?;
        Ok((
            self.steer.drain(..).map(|p| p.text).collect(),
            self.follow_up.drain(..).map(|p| p.text).collect(),
        ))
    }

    fn pop_next(&mut self, steer_mode: &str, follow_mode: &str) -> Option<PromptInput> {
        if !self.steer.is_empty() {
            if steer_mode == "all" {
                return Self::pop_group(&mut self.steer);
            }
            return self.steer.pop_front();
        }
        if !self.follow_up.is_empty() {
            if follow_mode == "all" {
                return Self::pop_group(&mut self.follow_up);
            }
            return self.follow_up.pop_front();
        }
        None
    }

    fn pop_group(queue: &mut VecDeque<PromptInput>) -> Option<PromptInput> {
        let session = queue.front()?.admissions.first().map(|a| a.session_id.clone());
        let count = queue.iter().take_while(|p| p.admissions.first().map(|a| &a.session_id) == session.as_ref()).count();
        Some(join_prompts(queue.drain(..count)))
    }

    fn snapshot(&self) -> (Vec<String>, Vec<String>) {
        (
            self.steer.iter().map(|p| p.text.clone()).collect(),
            self.follow_up.iter().map(|p| p.text.clone()).collect(),
        )
    }
}

fn settle_pending<W: Write>(
    pending: &mut Option<JoinHandle<Result<String, String>>>,
    out: &Mutex<W>,
    ev_rx: &mpsc::Receiver<EncodedEvent>,
    painted_turn: &mut bool,
) -> io::Result<()> {
    let Some(handle) = pending.take() else {
        return Ok(());
    };
    let drain = |painted: &mut bool| -> io::Result<()> {
        for _ in 0..64 {
            let Ok(value)=ev_rx.try_recv() else {break;};
            if value.painted {
                *painted = true;
            }
            write_event(out, &value)?;
        }
        Ok(())
    };
    drain(painted_turn)?;
    while !handle.is_finished() {
        drain(painted_turn)?;
        thread::sleep(Duration::from_millis(1));
    }
    match handle.join() {
        Ok(Ok(text)) => {
            drain(painted_turn)?;
            if *painted_turn {
                write_line(
                    out,
                    &json!({"type":"agent_end","messages":[],"willRetry":false}),
                )?;
                write_line(out, &json!({"type":"agent_settled"}))?;
            } else {
                emit_turn(out, &text)?;
            }
            *painted_turn = false;
        }
        Ok(Err(e)) if e == "aborted" => {
            drain(painted_turn)?;
            *painted_turn = false;
            emit_aborted(out)?;
        }
        Ok(Err(e)) => {
            drain(painted_turn)?;
            *painted_turn = false;
            write_line(
                out,
                &json!({"type":"agent_end","messages":[],"willRetry":false}),
            )?;
            write_line(out, &json!({"type":"agent_settled"}))?;
            write_line(out, &err(None, "prompt", &e))?;
        }
        Err(_) => {
            drain(painted_turn)?;
            *painted_turn = false;
            write_line(
                out,
                &json!({
                    "type":"compaction_end",
                    "reason":"threshold",
                    "aborted":false,
                    "willRetry":false,
                    "errorMessage":"prompt thread panicked"
                }),
            )?;
            write_line(
                out,
                &json!({"type":"agent_end","messages":[],"willRetry":false}),
            )?;
            write_line(out, &json!({"type":"agent_settled"}))?;
            write_line(out, &err(None, "prompt", "prompt thread panicked"))?;
        }
    }
    Ok(())
}

fn emit_queue_update<W: Write>(out: &Mutex<W>, queues: &PromptQueues) -> io::Result<()> {
    let (steering, follow_up) = queues.snapshot();
    write_line(
        out,
        &json!({"type":"queue_update","steering":steering,"followUp":follow_up}),
    )
}

fn accept_prompt<W: Write>(v: &Value, out: &Mutex<W>, host: &dyn Loop) -> io::Result<Option<PromptInput>> {
    accept_prompt_bounded(v,out,host)
}

fn accept_prompt_bounded<W:Write>(v:&Value,out:&Mutex<W>,host:&dyn Loop)->io::Result<Option<PromptInput>> {
    let typ = v.get("type").and_then(Value::as_str).unwrap_or("prompt");
    let Some(mut prompt) = parse_prompt(v) else {
        write_line(out, &err(cmd_id(v), typ, "message required"))?;
        return Ok(None);
    };
    match host.admit_prompt_bounded(&mut prompt, v) {
        Ok((receipt, enqueue)) => {
            write_line(out, &ok(cmd_id(v), typ, Some(receipt)))?;
            Ok(enqueue.then_some(prompt))
        }
        Err(e) => {
            write_line(out, &err(cmd_id(v), typ, &e))?;
            Ok(None)
        }
    }
}

fn clear_queue<W: Write>(v: &Value, out: &Mutex<W>, host: &dyn Loop, queues: &mut PromptQueues) -> io::Result<()> {
    match queues.clear(host) {
        Ok((steering, follow_up)) => {
            write_line(out, &ok(cmd_id(v), "clear_queue", Some(json!({"steering":steering,"followUp":follow_up}))))?;
            emit_queue_update(out, queues)
        }
        Err(e) => write_line(out, &err(cmd_id(v), "clear_queue", &e)),
    }
}

fn handle_idle<W: Write + Send>(
    v: &Value,
    out: &Mutex<W>,
    host: &dyn Loop,
    pending_count: usize,
) -> io::Result<Option<PromptInput>> {
    let typ = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
    let id = cmd_id(v);
    match typ {
        "prompt" | "steer" | "follow_up" => {
            accept_prompt(v, out, host)
        }
        "get_operation" => {
            let session = v.get("sessionId").and_then(Value::as_str).map(str::to_owned)
                .unwrap_or_else(|| host.session_id());
            let result = v.get("operationId").and_then(Value::as_str)
                .ok_or_else(|| "operationId required".to_string())
                .and_then(|op| host.get_operation(&session, op));
            match result {
                Ok(data) => write_line(out, &ok(id, typ, Some(data)))?,
                Err(e) => write_line(out, &err(id, typ, &e))?,
            }
            Ok(None)
        }
        "abort" => {
            host.abort();
            write_line(out, &ok(id, "abort", None))?;
            Ok(None)
        }
        "get_state" => {
            let history_revision = match host.history_revision() {
                Ok(revision) => revision,
                Err(e) => {
                    write_line(out, &err(id, typ, &e))?;
                    return Ok(None);
                }
            };
            let revision = match host.session_revision() {
                Ok(revision) => revision,
                Err(e) => {
                    write_line(out, &err(id, typ, &e))?;
                    return Ok(None);
                }
            };
            write_line(
                out,
                &ok(
                    id,
                    "get_state",
                    Some(json!({
                        "thinkingLevel": host.thinking_level(),
                        "isStreaming": host.is_streaming(),
                        "isCompacting": host.is_compacting(),
                        "steeringMode": host.steering_mode(),
                        "followUpMode": host.follow_up_mode(),
                        "sessionId": host.session_id(),
                        "sessionRevision": revision,
                        "historyRevision": history_revision,
                        "sessionName": host.session_name(),
                        "autoCompactionEnabled": host.auto_compaction_enabled(),
                        "autoRetryEnabled": host.auto_retry_enabled(),
                        "retryAttempt": host.retry_attempt(),
                        "sessionFile": host.session_file(),
                        "messageCount": host.message_count(),
                        "pendingMessageCount": pending_count
                    })),
                ),
            )?;
            Ok(None)
        }
        "get_last_assistant_text" => {
            match host.last_assistant_checked() {
                Ok(text)=>write_line(out,&ok(id,"get_last_assistant_text",Some(json!({"text":text}))))?,
                Err(error)=>write_line(out,&err(id,"get_last_assistant_text",&error))?,
            }
            Ok(None)
        }
        "new_session" => match host.new_session() {
            Ok(data) => {
                write_line(out, &ok(id, "new_session", Some(data)))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "new_session", &e))?;
                Ok(None)
            }
        },
        "set_model" => {
            let provider = v.get("provider").and_then(|x| x.as_str()).unwrap_or("xai");
            let Some(model_id) = v.get("modelId").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "set_model", "modelId required"))?;
                return Ok(None);
            };
            match host.set_model(provider, model_id) {
                Ok(data) => {
                    write_line(out, &ok(id, "set_model", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_model", &e))?;
                    Ok(None)
                }
            }
        }
        "compact" => {
            let custom = v.get("customInstructions").and_then(|x| x.as_str());
            match host.compact(custom) {
                Ok(data) => {
                    write_line(out, &ok(id, "compact", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "compact", &e))?;
                    Ok(None)
                }
            }
        }
        "set_thinking_level" => {
            let Some(level) = v.get("level").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "set_thinking_level", "level required"))?;
                return Ok(None);
            };
            match host.set_thinking_level(level) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_thinking_level", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_thinking_level", &e))?;
                    Ok(None)
                }
            }
        }
        "get_available_thinking_levels" => {
            let response = match host.available_thinking_levels() {
                Ok(levels) => ok(id, "get_available_thinking_levels", Some(json!({"levels": levels}))),
                Err(error) => err(id, "get_available_thinking_levels", &error),
            };
            write_line(out, &response)?;
            Ok(None)
        }
        "get_available_models" => {
            write_line(
                out,
                &ok(id, "get_available_models", Some(host.available_models())),
            )?;
            Ok(None)
        }
        "cycle_model" => match host.cycle_model() {
            Ok(data) => {
                write_line(out, &ok(id, "cycle_model", Some(data)))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "cycle_model", &e))?;
                Ok(None)
            }
        },
        "cycle_thinking_level" => match host.cycle_thinking_level() {
            Ok(data) => {
                write_line(out, &ok(id, "cycle_thinking_level", Some(data)))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "cycle_thinking_level", &e))?;
                Ok(None)
            }
        },
        "set_steering_mode" => {
            let Some(mode) = v.get("mode").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "set_steering_mode", "mode required"))?;
                return Ok(None);
            };
            match host.set_steering_mode(mode) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_steering_mode", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_steering_mode", &e))?;
                    Ok(None)
                }
            }
        }
        "set_follow_up_mode" => {
            let Some(mode) = v.get("mode").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "set_follow_up_mode", "mode required"))?;
                return Ok(None);
            };
            match host.set_follow_up_mode(mode) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_follow_up_mode", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_follow_up_mode", &e))?;
                    Ok(None)
                }
            }
        }
        "bash" => {
            let Some(command) = v.get("command").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "bash", "command required"))?;
                return Ok(None);
            };
            let exclude = v
                .get("excludeFromContext")
                .and_then(|x| x.as_bool())
                .unwrap_or(false);
            let emit = |value: Value| {
                let _ = write_line(out, &value);
            };
            match host.bash(command, exclude, &emit) {
                Ok(data) => {
                    write_line(out, &ok(id, "bash", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "bash", &e))?;
                    Ok(None)
                }
            }
        }
        "abort_bash" => {
            host.abort_bash();
            write_line(out, &ok(id, "abort_bash", None))?;
            Ok(None)
        }
        "abort_compaction" => {
            host.abort_compaction();
            write_line(out, &ok(id, "abort_compaction", None))?;
            Ok(None)
        }
        "set_auto_compaction" => {
            let Some(enabled) = v.get("enabled").and_then(|x| x.as_bool()) else {
                write_line(out, &err(id, "set_auto_compaction", "enabled required"))?;
                return Ok(None);
            };
            match host.set_auto_compaction(enabled) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_auto_compaction", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_auto_compaction", &e))?;
                    Ok(None)
                }
            }
        }
        "set_auto_retry" => {
            let Some(enabled) = v.get("enabled").and_then(|x| x.as_bool()) else {
                write_line(out, &err(id, "set_auto_retry", "enabled required"))?;
                return Ok(None);
            };
            match host.set_auto_retry(enabled) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_auto_retry", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_auto_retry", &e))?;
                    Ok(None)
                }
            }
        }
        "abort_retry" => match host.abort_retry() {
            Ok(_) => {
                write_line(out, &ok(id, "abort_retry", None))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "abort_retry", &e))?;
                Ok(None)
            }
        },
        "get_session_stats" => {
            write_line(
                out,
                &observation_response(id, "get_session_stats", host.session_stats()),
            )?;
            Ok(None)
        }
        "export_html" => {
            let path = v.get("outputPath").and_then(|x| x.as_str());
            match host.export_html(path) {
                Ok(data) => {
                    write_line(out, &ok(id, "export_html", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "export_html", &e))?;
                    Ok(None)
                }
            }
        }
        "switch_session" => {
            let Some(path) = v.get("sessionPath").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "switch_session", "sessionPath required"))?;
                return Ok(None);
            };
            if v.get("cwdOverride").is_some_and(|value|!value.is_string()) {
                write_line(out,&err(id,"switch_session","cwdOverride must be a directory string"))?;
                return Ok(None);
            }
            let cwd_override = v.get("cwdOverride").and_then(|x| x.as_str());
            match host.switch_session(path, cwd_override) {
                Ok(data) => {
                    write_line(out, &ok(id, "switch_session", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    if let Ok(data) = serde_json::from_str::<Value>(&e) {
                        if data.get("code").and_then(|x| x.as_str()) == Some("missing_session_cwd")
                        {
                            let message = data
                                .get("error")
                                .and_then(|x| x.as_str())
                                .unwrap_or("missing session cwd");
                            let mut v = err(id, "switch_session", message);
                            v["data"] = data;
                            write_line(out, &v)?;
                            return Ok(None);
                        }
                    }
                    write_line(out, &err(id, "switch_session", &e))?;
                    Ok(None)
                }
            }
        }
        "fork" => {
            let Some(entry_id) = v.get("entryId").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "fork", "entryId required"))?;
                return Ok(None);
            };
            match host.fork(entry_id) {
                Ok(data) => {
                    write_line(out, &ok(id, "fork", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "fork", &e))?;
                    Ok(None)
                }
            }
        }
        "clone" => match host.clone_session() {
            Ok(data) => {
                write_line(out, &ok(id, "clone", Some(data)))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "clone", &e))?;
                Ok(None)
            }
        },
        "get_fork_messages" => {
            write_line(
                out,
                &observation_response(id, "get_fork_messages", host.fork_messages()),
            )?;
            Ok(None)
        }
        "get_entries" => {
            let since = v.get("since").and_then(|x| x.as_str());
            match host.entries(since) {
                Ok(data) => {
                    write_line(out, &ok(id, "get_entries", Some(data)))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "get_entries", &e))?;
                    Ok(None)
                }
            }
        }
        "get_history_page" => {
            let parsed = (|| -> Result<_, String> {
                let integer = |key: &str, default: i64| -> Result<i64, String> {
                    match v.get(key) {
                        None => Ok(default),
                        Some(value) => value.as_i64().ok_or_else(|| format!("{key} must be an integer")),
                    }
                };
                let after = integer("after", 0)?;
                let limit = usize::try_from(integer("limit", 64)?).map_err(|_| "limit must be positive")?;
                let bytes = usize::try_from(integer("byteLimit", 1024*1024)?).map_err(|_| "byteLimit must be positive")?;
                host.history_page(after, limit, bytes)
            })();
            match parsed {
                Ok(data) => write_line(out, &ok(id, "get_history_page", Some(data)))?,
                Err(error) => write_line(out, &err(id, "get_history_page", &error))?,
            }
            Ok(None)
        }
        "get_tree" => {
            write_line(out, &observation_response(id, "get_tree", host.tree()))?;
            Ok(None)
        }
        "set_session_name" => {
            let Some(name) = v.get("name").and_then(|x| x.as_str()) else {
                write_line(out, &err(id, "set_session_name", "name required"))?;
                return Ok(None);
            };
            match host.set_session_name(name) {
                Ok(_) => {
                    write_line(out, &ok(id, "set_session_name", None))?;
                    Ok(None)
                }
                Err(e) => {
                    write_line(out, &err(id, "set_session_name", &e))?;
                    Ok(None)
                }
            }
        }
        "get_messages" => {
            write_line(out, &observation_response(id, "get_messages", host.messages()))?;
            Ok(None)
        }
        "get_commands" => {
            write_line(out, &ok(id, "get_commands", Some(host.commands())))?;
            Ok(None)
        }
        "reload" => match host.reload() {
            Ok(data) => {
                write_line(out, &ok(id, "reload", Some(data)))?;
                Ok(None)
            }
            Err(e) => {
                write_line(out, &err(id, "reload", &e))?;
                Ok(None)
            }
        },
        "" => {
            write_line(out, &err(id, "unknown", "missing type"))?;
            Ok(None)
        }
        other => {
            write_line(out, &err(id, other, "not implemented"))?;
            Ok(None)
        }
    }
}

fn begin_prompt<W: Write>(
    out: &Mutex<W>,
    host: &dyn Loop,
    mut prompt: PromptInput,
    ev_tx: mpsc::SyncSender<EncodedEvent>,
    budget:ox_host_wire::budget::ByteBudget,
) -> io::Result<JoinHandle<Result<String, String>>> {
    write_line(out, &json!({"type": "agent_start"}))?;
    write_line(out, &json!({"type": "turn_start"}))?;
    prompt.event_buffer_bytes=Some(budget.capacity());
    let emit = Emit::new(move |value| {
        let event=match EncodedEvent::encode_view(value,&budget) {
            Ok(event)=>event,
            Err(ox_host_wire::budget::BudgetError::Closed)=>return,
            Err(error)=>match EncodedEvent::encode(json!({"type":"transport_error","error":error.to_string(),"requiresResync":true}),&budget) {
                Ok(event)=>event,Err(_)=>return,
            },
        };
        let _ = ev_tx.send(event);
    });
    Ok(host.spawn_prompt(prompt, emit))
}

fn decode_line(line: &[u8]) -> Result<Value, String> {
    let line = if let Some(stripped) = line.strip_suffix(&[b'\r']) {
        stripped
    } else {
        line
    };
    if line.is_empty() {
        return Err("empty".into());
    }
    serde_json::from_slice(line).map_err(|e| e.to_string())
}

pub fn serve<R: Read + Send + 'static, W: Write + Send>(
    mut reader: R,
    writer: W,
    host: &dyn Loop,
) -> io::Result<()> {
    let capacity=host.event_buffer_bytes().map_err(io::Error::other)?;
    let event_budget=ox_host_wire::budget::ByteBudget::new(capacity);
    let out = Arc::new(Mutex::new(writer));
    let (tx, rx) = mpsc::sync_channel::<Result<Option<String>,String>>(4);
    thread::spawn(move || {
        let mut decoder = ox_host_wire::JsonlDecoder::default();
        let mut tmp = [0u8; 1024];
        loop {
            match reader.read(&mut tmp) {
                Ok(0) => {
                    if let Ok(lines)=decoder.finish() {
                        for line in lines {if tx.send(Ok(Some(line))).is_err(){return;}}
                    }
                    let _ = tx.send(Ok(None));
                    break;
                }
                Ok(n) => {
                    for part in tmp[..n].split_inclusive(|byte| *byte == b'\n') {
                        match decoder.push(part) {
                            Ok(lines)=>for line in lines {if tx.send(Ok(Some(line))).is_err(){return;}},
                            Err(_)=>decoder=ox_host_wire::JsonlDecoder::default(),
                        }
                    }
                }
                Err(_) => {
                    let _ = tx.send(Ok(None));
                    break;
                }
            }
        }
    });

    let mut pending: Option<JoinHandle<Result<String, String>>> = None;
    let mut pending_compact: Option<(Option<String>, CompactionTask)> = None;
    let mut queued: VecDeque<Value> = VecDeque::new();
    let mut queues = PromptQueues::new();
    let mut eof = false;
    let mut painted_turn = false;
    let (ev_tx, ev_rx) = mpsc::sync_channel::<EncodedEvent>(16);
    let _close_events=event_budget.close_guard();
    let drain_events =
        |out: &Mutex<W>, rx: &mpsc::Receiver<EncodedEvent>, painted: &mut bool| -> io::Result<()> {
            for _ in 0..64 {
                let Ok(value)=rx.try_recv() else {break;};
                if value.painted {
                    *painted = true;
                }
                write_event(out, &value)?;
            }
            Ok(())
        };
    loop {
        drain_events(&out, &ev_rx, &mut painted_turn)?;
        if pending.as_ref().is_some_and(|h| h.is_finished()) {
            settle_pending(&mut pending, &out, &ev_rx, &mut painted_turn)?;
        }
        if pending_compact.as_ref().is_some_and(|(_, task)| task.is_finished()) {
            let (id, task) = pending_compact.take().expect("finished compaction");
            let response = match task.finish() {
                Ok(data) => ok(id.as_deref(), "compact", Some(data)),
                Err(error) => err(id.as_deref(), "compact", &error),
            };
            write_line(&out, &response)?;
        }

        if pending.is_none() && pending_compact.is_none() {
            if let Some(message) = queues.pop_next(&host.steering_mode(), &host.follow_up_mode()) {
                emit_queue_update(&out, &queues)?;
                pending = Some(begin_prompt(&out, host, message, ev_tx.clone(),event_budget.clone())?);
                continue;
            }
            if let Some(v) = queued.pop_front() {
                if v.get("type").and_then(Value::as_str) == Some("compact") {
                    let custom = v.get("customInstructions").and_then(Value::as_str).map(str::to_owned);
                    match host.spawn_compact(custom) {
                        Ok(Some(task)) => pending_compact = Some((cmd_id(&v).map(str::to_owned), task)),
                        Ok(None) => { let _ = handle_idle(&v, &out, host, queues.pending())?; }
                        Err(error) => write_line(&out, &err(cmd_id(&v), "compact", &error))?,
                    }
                } else if let Some(message) = handle_idle(&v, &out, host, queues.pending())? {
                    pending = Some(begin_prompt(&out, host, message, ev_tx.clone(),event_budget.clone())?);
                }
                continue;
            }
            if eof {
                break;
            }
        }

        let wait = if pending.is_some() || pending_compact.is_some() {
            Duration::from_millis(15)
        } else {
            Duration::from_secs(3600)
        };
        match rx.recv_timeout(wait) {
            Ok(Err(error)) => {
                host.abort();
                return Err(io::Error::new(io::ErrorKind::InvalidData,error));
            }
            Ok(Ok(None)) => {
                eof = true;
                if let Some((_, task)) = &pending_compact { task.cancel(); }
                if pending.is_none() && pending_compact.is_none() && queued.is_empty() && queues.is_empty() {
                    break;
                }
            }
            Ok(Ok(Some(line))) => match decode_line(line.as_bytes()) {
                Ok(v) => {
                    if pending.is_some() || pending_compact.is_some() {
                        let typ = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
                        if typ == "abort" {
                            host.abort();
                            if let Some((_, task)) = &pending_compact { task.cancel(); }
                            settle_pending(&mut pending, &out, &ev_rx, &mut painted_turn)?;
                            write_line(&out, &ok(cmd_id(&v), "abort", None))?;
                        } else if typ == "abort_bash" {
                            host.abort_bash();
                            write_line(&out, &ok(cmd_id(&v), "abort_bash", None))?;
                        } else if typ == "abort_compaction" {
                            host.abort_compaction();
                            write_line(&out, &ok(cmd_id(&v), "abort_compaction", None))?;
                        } else if typ == "clear_queue" {
                            clear_queue(&v, &out, host, &mut queues)?;
                        } else if matches!(typ, "prompt" | "steer" | "follow_up") {
                            if let Some(prompt) = accept_prompt_bounded(&v, &out, host)? {
                                queues.push(typ, prompt);
                                emit_queue_update(&out, &queues)?;
                            }
                        } else if matches!(
                            typ,
                            "get_available_thinking_levels"
                                | "get_available_models"
                                | "get_state"
                                | "get_operation"
                                | "get_last_assistant_text"
                                | "set_steering_mode"
                                | "set_follow_up_mode"
                                | "set_auto_compaction"
                                | "set_auto_retry"
                                | "abort_retry"
                                | "get_session_stats"
                                | "export_html"
                                | "get_fork_messages"
                                | "get_entries"
                                | "get_history_page"
                                | "get_tree"
                                | "get_messages"
                                | "get_commands"
                                | "reload"
                        ) {
                            let _ = handle_idle(&v, &out, host, queues.pending())?;
                        } else {
                            queued.push_back(v);
                        }
                    } else if v.get("type").and_then(|x| x.as_str()) == Some("clear_queue") {
                        clear_queue(&v, &out, host, &mut queues)?;
                    } else if v.get("type").and_then(Value::as_str) == Some("compact") {
                        let custom = v.get("customInstructions").and_then(Value::as_str).map(str::to_owned);
                        match host.spawn_compact(custom) {
                            Ok(Some(task)) => pending_compact = Some((cmd_id(&v).map(str::to_owned), task)),
                            Ok(None) => { let _ = handle_idle(&v, &out, host, queues.pending())?; }
                            Err(error) => write_line(&out, &err(cmd_id(&v), "compact", &error))?,
                        }
                    } else if let Some(message) = handle_idle(&v, &out, host, queues.pending())? {
                        pending = Some(begin_prompt(&out, host, message, ev_tx.clone(),event_budget.clone())?);
                    }
                }
                Err(e) => write_line(&out, &err(None, "unknown", &e))?,
            },
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                eof = true;
                if let Some((_, task)) = &pending_compact { task.cancel(); }
                if pending.is_none() && pending_compact.is_none() && queues.is_empty() && queued.is_empty() {
                    break;
                }
                thread::sleep(Duration::from_millis(15));
            }
        }
    }
    Ok(())
}

