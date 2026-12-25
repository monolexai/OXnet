extern crate ox_auth as monolex_auth;

extern crate ox_ai as monolex_ai;

mod access;
mod assistant_publication;
mod auth_context;
mod auto_thinking;
mod atomic_file;
mod bounded_json;
mod durability;
mod compaction;
mod completion;
mod continuous_clock;
mod data_paths;
mod export_html;
mod export_markdown;
mod file_lock;
mod execution_lease;
mod execution_context;
mod hooks;
mod lsp;
mod mcp;
mod host;
mod journal;
mod interpreter;
mod judge_service;
mod loop_policy;
mod model_request;
mod model_runtime;
mod models;
mod managed_context;
mod history_range;
mod prompt_templates;
mod prompt_segment;
mod rpc;
#[path = "../../native-output-presentation.rs"]
mod ui_output;
#[path = "../../native-host-output.rs"]
mod host_output;
#[path = "../../native-session-html.rs"]
mod session_html;
#[path = "../../native-endpoint-probe.rs"]
mod endpoint_probe;
mod event_view;
mod session;
mod surface;
mod system_prompt;
mod stream_projection;
mod tape;
mod tools;
mod tool_batch;
mod tool_preview;
mod rewind;

use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{json,Value};
use std::cell::{Cell, RefCell};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

thread_local! {
    static TOOL_EMIT: RefCell<Option<rpc::Emit>> = RefCell::new(None);
    static RPC_PROVIDER: RefCell<String> = const { RefCell::new(String::new()) };
    static RPC_ABORT: RefCell<Option<Arc<AtomicBool>>> = RefCell::new(None);
    static AUTO_COMPACT: Cell<bool> = const { Cell::new(true) };
    static COMPACTING: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
    static COMPACT_ABORT: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
    static RPC_PROMPT_IMAGES: RefCell<Vec<EnvImage>> = const { RefCell::new(Vec::new()) };
    static AUTO_RETRY: Cell<bool> = const { Cell::new(true) };
    static RETRY_ABORT: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
    static RETRY_BASE_MS: Cell<u64> = const { Cell::new(RETRY_BASE_MS_DEFAULT) };
    static RETRY_ATTEMPT: Cell<u32> = const { Cell::new(0) };
    static STREAMED_PARTIAL: RefCell<(String, String)> = const { RefCell::new((String::new(), String::new())) };
}

fn auto_compact_on() -> bool {
    AUTO_COMPACT.with(|c| c.get())
}

struct CompactionActivity {
    flag:Option<Arc<AtomicBool>>, reason:Option<String>, finished:bool,
}

struct ManualCompactionScope {
    provider: String,
    abort: Option<Arc<AtomicBool>>,
}
impl ManualCompactionScope {
    fn enter(provider: String, abort: Arc<AtomicBool>) -> Self {
        Self {
            provider: RPC_PROVIDER.with(|slot| slot.replace(provider)),
            abort: COMPACT_ABORT.with(|slot| slot.replace(Some(abort))),
        }
    }
}
impl Drop for ManualCompactionScope {
    fn drop(&mut self) {
        RPC_PROVIDER.with(|slot| *slot.borrow_mut() = std::mem::take(&mut self.provider));
        COMPACT_ABORT.with(|slot| *slot.borrow_mut() = self.abort.take());
    }
}
impl CompactionActivity {
    fn enter(flag:Option<Arc<AtomicBool>>,reason:Option<&str>)->Self {
        if let Some(flag)=&flag {flag.store(true,Ordering::SeqCst);}
        Self {flag,reason:reason.map(str::to_owned),finished:false}
    }
    fn finish(&mut self) {
        self.finished=true;
        if let Some(flag)=&self.flag {flag.store(false,Ordering::SeqCst);}
    }
}
impl Drop for CompactionActivity {
    fn drop(&mut self) {
        if let Some(flag)=&self.flag {flag.store(false,Ordering::SeqCst);}
        if !self.finished {
            if let Some(reason)=&self.reason {
                let _=panic::catch_unwind(AssertUnwindSafe(|| {
                    emit_compaction_end_err(reason,false,false,Some("compaction interrupted before completion"));
                }));
            }
        }
    }
}

fn compact_abort_requested() -> bool {
    COMPACT_ABORT.with(|slot| {
        slot.borrow()
            .as_ref()
            .map(|flag| flag.load(Ordering::SeqCst))
            .unwrap_or(false)
    })
}

fn abort_requested() -> bool {
    RPC_ABORT.with(|slot| {
        slot.borrow()
            .as_ref()
            .map(|flag| flag.load(Ordering::SeqCst))
            .unwrap_or(false)
    })
}

fn emit_tool(value: serde_json::Value) {
    emit_tool_view(event_view::EventView::Legacy(&value));
}
fn emit_tool_view(value:event_view::EventView<'_>) {
    TOOL_EMIT.with(|slot| {
        if let Some(emit) = slot.borrow().as_ref() {
            emit.send_view(value);
        }
    });
}

fn exec_bash_tool_streaming(
    session_id: &str,
    model: &str,
    thinking: &str,
    tool_call_id: &str,
    tool_name: &str,
    args: &serde_json::Value,
    raw_args: &str,
) -> tools::ToolOutput {
    let emit = TOOL_EMIT.with(|slot| slot.borrow().clone());
    let Some(emit)=emit else {
        return tools::with_session_env(tool_session_env(session_id, model, thinking), || {
            tools::exec_bash_chunked(raw_args,None)
        });
    };
    let tool_call_id = tool_call_id.to_string();
    let tool_name = tool_name.to_string();
    let args = args.clone();
    {
        emit.send_view(event_view::EventView::ToolPreview {call:&tool_call_id,name:&tool_name,args:&args,text:None,stopped:None});
    }
    let acc = Mutex::new(tool_preview::Preview::new(host::worker::request_memory().map(|b|b.quota())));
    tools::with_session_env(tool_session_env(session_id, model, thinking), || {
        let output = tools::exec_bash_chunked(
            raw_args,
            Some(&|delta: &str| {
                let mut g = acc.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(update)=g.push(delta) {
                    let (text,stopped)=match update {
                        tool_preview::Update::Text(text)=>(text,false),
                        tool_preview::Update::Stopped=>(tool_preview::STOPPED,true),
                    };
                    emit.send_view(event_view::EventView::ToolPreview {
                        call:&tool_call_id,name:&tool_name,args:&args,text:Some(text),stopped:Some(stopped),
                    });
                }
            }),
        );
        output
    })
}

fn take_prompt_images() -> Vec<EnvImage> {
    RPC_PROMPT_IMAGES.with(|c| std::mem::take(&mut *c.borrow_mut()))
}

fn set_prompt_images(images: Vec<EnvImage>) {
    RPC_PROMPT_IMAGES.with(|c| *c.borrow_mut() = images);
}

const RETRY_MAX: u32 = 3;
const RETRY_BASE_MS_DEFAULT: u64 = 2000;

pub(crate) enum OuterRetry {
    Go,
    Stop,
    Cancelled,
}

fn auto_retry_on() -> bool {
    AUTO_RETRY.with(|c| c.get())
}

fn retry_abort_requested() -> bool {
    RETRY_ABORT.with(|slot| {
        slot.borrow()
            .as_ref()
            .map(|flag| flag.load(Ordering::SeqCst))
            .unwrap_or(false)
    })
}

pub(crate) fn set_retry_base_ms(ms: u64) {
    RETRY_BASE_MS.with(|c| c.set(ms));
}

pub(crate) fn bind_tool_emit(emit: Option<rpc::Emit>) {
    TOOL_EMIT.with(|cell| *cell.borrow_mut() = emit);
}

pub(crate) fn bind_auto_retry(on: bool) {
    AUTO_RETRY.with(|c| c.set(on));
}

pub(crate) fn bind_retry_abort(flag: Option<Arc<AtomicBool>>) {
    RETRY_ABORT.with(|cell| *cell.borrow_mut() = flag);
}

pub(crate) fn retry_attempt() -> u32 {
    RETRY_ATTEMPT.with(|c| c.get())
}

fn set_retry_attempt(n: u32) {
    RETRY_ATTEMPT.with(|c| c.set(n));
}

fn retry_base_ms() -> u64 {
    RETRY_BASE_MS.with(|c| c.get()).max(1)
}

fn retryable_error(e: &Error) -> bool {
    match e {
        Error::Dependency(model_runtime::Readiness::Waiting {
            reason: model_runtime::WaitReason::NetworkUnavailable, ..
        }) => true,
        Error::Model(m) => monolex_ai::is_retryable_assistant_error(m.as_str()),
        Error::Io(m) => monolex_ai::is_retryable_assistant_error(m),
        _ => false,
    }
}

fn sleep_retry(delay_ms: u64) -> bool {
    let mut left = delay_ms;
    while left > 0 {
        if retry_abort_requested() || abort_requested() {
            return false;
        }
        let step = 10u64.min(left);
        thread::sleep(Duration::from_millis(step));
        left -= step;
    }
    !retry_abort_requested() && !abort_requested()
}

fn strip_last_assistant(env: &mut Envelope) {
    if env.messages.last().is_some_and(|m| m.role == "assistant") {
        env.messages.pop();
    }
}

fn discard_failed_assistant(env: &mut Envelope) -> Result<(), Error> {
    if env.messages.last().is_some_and(|m| m.role == "assistant") {
        let mut history = execution_session(&env.id, &env.messages)?;
        if history.discard_last_assistant() { history.flush().map_err(Error::Custody)?; }
        strip_last_assistant(env);
    }
    Ok(())
}

pub(crate) fn emit_retry_success(attempt: u32) {
    if attempt == 0 {
        return;
    }
    emit_tool(json!({
        "type": "auto_retry_end",
        "success": true,
        "attempt": attempt
    }));
}

pub(crate) fn emit_compaction_start(reason: &str) {
    emit_tool(json!({"type": "compaction_start", "reason": reason}));
}

pub(crate) fn emit_compaction_end_ok(
    reason: &str,
    will_retry: bool,
    summary: &str,
    first_kept: &str,
    tokens_before: usize,
) {
    emit_tool(json!({
        "type": "compaction_end",
        "reason": reason,
        "aborted": false,
        "willRetry": will_retry,
        "result": {
            "summary": summary,
            "firstKeptEntryId": first_kept,
            "tokensBefore": tokens_before
        }
    }));
}

pub(crate) fn emit_compaction_end_err(
    reason: &str,
    aborted: bool,
    will_retry: bool,
    error_message: Option<&str>,
) {
    let mut v = json!({
        "type": "compaction_end",
        "reason": reason,
        "aborted": aborted,
        "willRetry": will_retry,
        "result": serde_json::Value::Null
    });
    if let Some(msg) = error_message {
        v["errorMessage"] = json!(msg);
    }
    emit_tool(v);
}

fn is_overflow_error(e: &Error) -> bool {
    let m = match e {
        Error::Model(s) => s.as_str(),
        Error::Io(s) | Error::Usage(s) => s.as_str(),
        _ => return false,
    };
    monolex_ai::overflow::is_context_error(m) || monolex_ai::overflow::raw_context_error(m)
}

fn recovery_result<T>(result: Result<T, Error>) -> Result<bool, Error> {
    match result {
        Ok(_) => Ok(true),
        Err(Error::Model(_) | Error::Usage(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn prepare_outer_retry(state: &mut loop_policy::RetryState, error_message: &str) -> OuterRetry {
    prepare_retry(state, error_message, None)
}

fn announce_retry(attempt: u32, max_attempts: u32, delay_ms: u64, error_message: &str) {
    set_retry_attempt(attempt);
    emit_tool(json!({
        "type": "auto_retry_start",
        "attempt": attempt,
        "maxAttempts": max_attempts,
        "delayMs": delay_ms,
        "errorMessage": error_message
    }));
}

fn end_cancelled_retry(state: &mut loop_policy::RetryState) {
    let attempt = state.reset();
    set_retry_attempt(0);
    if attempt > 0 {
        emit_tool(json!({
            "type": "auto_retry_end",
            "success": false,
            "attempt": attempt,
            "finalError": "Retry cancelled"
        }));
    }
}

fn defer_until_ready(journal: &mut journal::Journal, operation: &str, state: &mut loop_policy::RetryState,
    readiness: &model_runtime::Readiness) -> Result<bool, Error> {
    let (Some(reason), Some(delay), true) = (readiness.wait_reason(), readiness.retry_after_ms(), auto_retry_on()) else {
        return Ok(false);
    };
    journal.defer_dependency(operation, reason, Some(delay))?;
    if let loop_policy::Retry::Wait { attempt, delay_ms } = state.wait(delay) {
        announce_retry(attempt, 0, delay_ms, &readiness.said());
    }
    Ok(true)
}

fn prepare_retry(state: &mut loop_policy::RetryState, error_message: &str, reconnect_ms: Option<u64>) -> OuterRetry {
    if !auto_retry_on() {return OuterRetry::Stop;}
    let retry = match reconnect_ms {
        Some(delay) => state.wait(delay),
        None => state.next(auto_retry_on(), RETRY_MAX, retry_base_ms()),
    };
    let (attempt, delay_ms) = match retry {
        loop_policy::Retry::Disabled => return OuterRetry::Stop,
        loop_policy::Retry::Exhausted { attempt } => {
            set_retry_attempt(attempt);
            emit_tool(json!({
            "type": "auto_retry_end",
            "success": false,
            "attempt": attempt,
            "finalError": error_message
            }));
            return OuterRetry::Stop;
        }
        loop_policy::Retry::Wait { attempt, delay_ms } => (attempt, delay_ms),
    };
    announce_retry(attempt, if reconnect_ms.is_some() { 0 } else { RETRY_MAX }, delay_ms, error_message);
    if !sleep_retry(delay_ms) {
        end_cancelled_retry(state);
        return OuterRetry::Cancelled;
    }
    OuterRetry::Go
}

fn user_chat(text: String) -> ChatMsg {
    user_chat_with_images(text,take_prompt_images())
}
fn user_chat_with_images(text:String,images:Vec<EnvImage>)->ChatMsg {
    ChatMsg {
        provider_content:None,
        role: "user".into(),
        text: text.into(),
        ts: now_iso(),
        thinking: String::new(),
        tool_call_id: None,
        tool_calls: vec![],
        images,
    }
}

fn initial_payload(input:&ChatMsg, model:&str, provider:&str, system:&str, thinking:&str,
    event_bytes:Option<usize>, stamp:Option<&host::context::Stamp>,
    approval:Option<&host::approval_wait::Policy>, worker:Option<(&ox_host_wire::host::Work,bool)>)->Result<Value,Error> {
    let mut payload=json!({"message":input,"model":model,"provider":provider,"system_prompt":system,
        "thinking":thinking,"event_buffer_bytes":event_bytes,"host_context":stamp});
    if let Some(policy)=approval {payload["approval_policy"]=serde_json::to_value(policy)?;}
    if let Some((work,process))=worker {payload["worker_execution"]=json!({
        "executor":if process {"subprocess"} else {"in_process"},"pid":std::process::id(),"work":work});}
    Ok(payload)
}
fn assistant_chat(turn:&monolex_ai::AssistantTurn)->ChatMsg {
    ChatMsg {provider_content:turn.provider_content.clone(),role:"assistant".into(),text:turn.text.clone().into(),
        ts:now_iso(),thinking:turn.thinking.clone(),tool_call_id:None,
        tool_calls:turn.tool_calls.iter().map(|c|EnvToolCall {id:c.id.clone(),name:c.name.clone(),arguments:c.arguments.clone()}).collect(),images:vec![]}
}

const SCHEMA: &str = "monolex.loop.envelope.v0";
const PATCH_SCHEMA: &str = "monolex.loop.patches.v0";
const PATCH_CLASSES: &[&str] = &["morale", "qualification", "skill", "unit", "operation"];

#[derive(Parser)]
#[command(
    name = env!("CARGO_BIN_NAME"),
    version,
    about = "The engine of OX: agent runtime and host",
    after_help = "Sign in to Codex on this machine with ox-runtime login openai-codex-device.\nAfter browser approval, run ox-runtime logged-in.\nSetup guide: https://docs.monolex.ai/guides/ox"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    #[command(about = "Explicit offline portable identity transitions; no automatic takeover")]
    Placement {#[command(subcommand)] action:host::portable_cli::Action},
    #[command(about = "Prepare an archival snapshot under offline native custody; never stops a live Host")]
    SnapshotPrepare { #[arg(long)] root:PathBuf, #[arg(long)] output:PathBuf, #[arg(long)] request:PathBuf },
    #[command(about = "Validate and inspect a sealed archival snapshot without activating it")]
    SnapshotInspect { #[arg(long)] snapshot:PathBuf },
    #[command(about="Export a consistent host database with inline model requests by default")]
    ExportRequestStore {
        #[arg(long)] root: PathBuf,
        #[arg(long)] output: PathBuf,
        #[arg(long, help="Share repeated message and tool bytes within each session in the exported copy")]
        compact: bool,
    },
    #[command(about="Index existing execution-group policies by root session and admission")]
    IndexFamilyRoots { #[arg(long)] root:PathBuf },
    #[command(about = "Create a new paused identity in a new durable root from an archival snapshot")]
    ForkActivate { #[arg(long)] snapshot:PathBuf, #[arg(long)] target:PathBuf, #[arg(long)] request:PathBuf },
    #[command(about = "Read an exact retained fork activation receipt")]
    ForkQuery { #[arg(long)] root:PathBuf, #[arg(long)] operation:String },
    #[command(about = "Foreground persistent AI host for the existing supervisor (no installer)")]
    Host {
        #[arg(help = "Explicit private native helper launch contract; never inferred from presence")]
        #[arg(long)]
        remote_config: Option<PathBuf>,
        #[arg(help = "Immutable service template; each native launch mints a fresh startup intent")]
        #[arg(long,conflicts_with="remote_config")]
        remote_template: Option<PathBuf>,
        #[arg(long)]
        provider:Option<String>,
        #[arg(long)]
        thinking:Option<String>,
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(help = "Explicit verified local inference descriptor; no cloud credentials")]
        #[arg(long)]
        local_runtime: Option<PathBuf>,
        #[arg(help = "Preserve accepted work at safe frontiers on service shutdown signals")]
        #[arg(long)]
        preserve_on_signal: bool,
        #[arg(help = "Omitted: the saved default model, else the first available row")]
        #[arg(long)]
        model: Option<String>,
        #[arg(long, default_value_t = 2)]
        workers: usize,
        #[arg(help = "Physical agent-loop placement; both use the accepted tool authority")]
        #[arg(long="worker-executor",value_enum,default_value="in_process")]
        worker_executor: host::worker::Executor,
        #[arg(help = "JSON limits for explicit peer mail, frozen in each admitted operation")]
        #[arg(long)]
        peer_policy: Option<String>,
        #[arg(help = "Partial JSON graph limits, validated before boot and frozen per admission")]
        #[arg(long)]
        graph_policy: Option<String>,
        #[arg(help = "JSON delegated-tool ceiling, frozen into each newly admitted operation")]
        #[arg(long)]
        delegation_policy: Option<String>,
        #[arg(help = "Record that descendant containment was asked; the process-group backend does not enforce it")]
        #[arg(long)]
        require_descendant_containment: bool,
        #[arg(help = "Require explicit approval for each selected compiled tool (repeatable)")]
        #[arg(long = "approve-tool")]
        approve_tools: Vec<String>,
        #[arg(long)]
        approval_timeout_ms: Option<u64>,
        #[arg(long, default_value_t = 65536)]
        approval_max_args_bytes: usize,
    },
    #[command(about = "OAuth or API-key login. Credentials go to ox-auth's store, ~/.ox/auth/auth.json (OX_AUTH_DIR overrides the directory)")]
    Login {
        provider: Option<String>,
        #[arg(long = "api-key")]
        api_key: bool,
        #[arg(help = "Address of a model server: login server --address URL, or a server's id")]
        #[arg(long)]
        address: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        variable: Option<String>,
    },
    #[command(about = "Forget stored credentials in ~/.ox/auth/auth.json (OX_AUTH_DIR overrides)")]
    Logout {
        provider: Option<String>,
        #[arg(long, value_parser = ["oauth", "api_key"])]
        kind: Option<String>,
        #[arg(long = "org")]
        organization: Option<String>,
    },
    #[command(about = "File catalog of OAuth provider ids for the painter overlay. Not HTTP")]
    Providers {
        #[arg(help = "Companies of the public list of models.dev that OX does not carry")]
        #[arg(long)]
        more: bool,
    },
    #[command(about = "Ask one model for one short answer with a tool; prints one JSON line")]
    ModelsTry { provider: String, model: String },
    #[command(about = "Ask a provider for its models now and keep the list")]
    ModelsRefresh {
        #[arg(default_value = "openai-codex")]
        provider: String,
    },
    #[command(about = "Stored credential ids and names for the painter logout overlay. Not tokens")]
    LoggedIn,
    #[command(about = "Selected auth store configuration only; no credential access or login")]
    AuthContext,
    Prompt {
        text: Vec<String>,
        #[arg(long)]
        stdin: bool,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(help = "Omitted: the saved default model of the provider this loop runs")]
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        system: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: Option<String>,
    },
    #[command(about = "Run a prompt and print the last assistant text")]
    Print {
        text: Vec<String>,
        #[arg(long)]
        stdin: bool,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(help = "Omitted: the saved default model of the provider this loop runs")]
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        system: Option<String>,
    },
    #[command(visible_alias = "talk")]
    Continue {
        text: Vec<String>,
        #[arg(long)]
        stdin: bool,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: Option<String>,
        #[arg(help = "Omitted: the saved default model of the provider this loop runs")]
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        system: Option<String>,
    },
    #[command(visible_alias = "session")]
    Status {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "List thread_ID + callsign (envelope ids under the loop store)")]
    #[command(visible_alias = "threads")]
    Sessions {
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Print one envelope as Chat-shaped text (not a Chat adapter)")]
    Read {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long)]
        json: bool,
    },
    Allowlist {
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Markdown dump of one envelope (Chat-shaped, not a Chat adapter)")]
    Export {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Print the most recently updated thread ID")]
    Last,
    #[command(about = "Account-filtered provider/id names, or independent metadata as JSON")]
    Models {
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Start a new session")]
    New {
        text: Vec<String>,
        #[arg(long)]
        stdin: bool,
        #[arg(help = "Omitted: the saved default model of the provider this loop runs")]
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        system: Option<String>,
        #[arg(long = "as")]
        as_id: Option<String>,
    },
    #[command(about = "Set callsign (envelope title). Does not change thread_ID")]
    #[command(visible_alias = "callsign")]
    Name {
        title: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Copy a session to a new ID")]
    Clone {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Print the last assistant text and copy it when pbcopy is available")]
    Copy {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Import an envelope.json file into the runtime store")]
    Import {
        path: String,
    },
    #[command(about = "Print the terminal and CLI shortcuts")]
    Hotkeys,
    #[command(about = "Set the thinking level for a session")]
    Thinking {
        level: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Keep the most recent user turns in the active context")]
    Compact {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long, default_value_t = 4)]
        keep: usize,
    },
    #[command(about = "Set the model for a session")]
    Model {
        name: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Create a new session from the first N user turns")]
    Fork {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long, default_value_t = 1)]
        turn: usize,
    },
    #[command(about = "Show the session, its parent and its children")]
    Tree {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Read or update runtime settings")]
    Settings {
        key: Option<String>,
        value: Option<String>,
    },
    #[command(about = "Read saved provisional response text without resuming a session")]
    Drafts {
        #[arg(long, visible_alias = "thread")]
        session: String,
    },
    #[command(about = "Show the working directory and tool policy")]
    Trust,
    #[command(about = "Show the compiled tool catalog and current policy")]
    Reload,
    #[command(about = "Serve JSONL RPC over standard input and output")]
    Rpc {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(help = "Override the saved model; omitted resumes its saved value")]
        #[arg(long)]
        model: Option<String>,
    },
    #[command(about = "Report runtime storage, session counts and niia availability")]
    Doctor,
    #[command(about = "Patches a thread wears. IFF name is the callsign command, not this")]
    Patch {
        #[command(subcommand)]
        op: PatchCmd,
    },
    #[command(about = "Mouth slots (idt_). Not citizens")]
    Id {
        #[command(subcommand)]
        op: IdCmd,
    },
    #[command(about = "Knowledge handles (knw_). Publish here, not from session dump")]
    Knw {
        #[command(subcommand)]
        op: KnwCmd,
    },
    #[command(about = "Compose prefix for a thread (usage). Does not append the tape")]
    Load {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Callsign + patches + optional mouth (usage)")]
    Who {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Local wake queue. Not Exchange. Exclusive per mouth")]
    Bot {
        #[command(subcommand)]
        op: BotCmd,
    },
    #[command(about = "Threads + callsign + tape/patch/mouth counts (usage board)")]
    Board {
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Clock: enqueue due wakes. Local files, not OS cron")]
    Job {
        #[command(subcommand)]
        op: JobCmd,
    },
    #[command(about = "Shared tape (Grok group room). Not a shared book. Mouths --as on one thread_ID")]
    Room {
        #[command(subcommand)]
        op: RoomCmd,
    },
}

#[derive(Subcommand)]
enum JobCmd {
    Add {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: String,
        #[arg(long, default_value_t = 60)]
        every: u64,
        text: Vec<String>,
    },
    List {
        #[arg(long)]
        json: bool,
    },
    Run {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum RoomCmd {
    Create {
        name: String,
    },
    Add {
        idt: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    Say {
        #[arg(long = "as")]
        as_id: Option<String>,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        text: Vec<String>,
        #[arg(long, default_value_t = 1)]
        rounds: usize,
    },
    Log {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    Round {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long, default_value_t = 3)]
        cap: usize,
        text: Vec<String>,
    },
}

#[derive(Subcommand)]
enum BotCmd {
    Enqueue {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long = "as")]
        as_id: String,
        #[arg(long)]
        from: Option<String>,
        text: Vec<String>,
    },
    Status {
        #[arg(long)]
        json: bool,
    },
    Wake {
        #[arg(long)]
        json: bool,
    },
    Round {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long, default_value_t = 3)]
        cap: usize,
        text: Vec<String>,
    },
}

#[derive(Subcommand)]
enum IdCmd {
    Create {
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        json: bool,
    },
    List {
        #[arg(long)]
        json: bool,
    },
    Get {
        idt: String,
        #[arg(long)]
        json: bool,
    },
    Freeze {
        idt: String,
    },
    #[command(name = "shard-path")]
    ShardPath {
        idt: String,
    },
    Remember {
        idt: String,
        text: Vec<String>,
    },
    #[command(about = "Print this mouth's private home thread (Grok 1:1 tape)")]
    Home {
        idt: String,
    },
    #[command(about = "Bind a mouth to a thread (N:1 requires --as on talk)")]
    Bind {
        idt: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    Unbind {
        idt: String,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    Mouths {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum KnwCmd {
    Create {
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        file: Option<String>,
        #[arg(long)]
        steward: Option<String>,
        #[arg(long)]
        json: bool,
    },
    List {
        #[arg(long)]
        json: bool,
    },
    Get {
        knw: String,
        #[arg(long)]
        json: bool,
    },
    Slice {
        knw: String,
        #[arg(long, default_value_t = 4000)]
        budget: usize,
    },
    Seal {
        knw: String,
    },
    Write {
        knw: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        file: Option<String>,
        #[arg(long)]
        stdin: bool,
        #[arg(long = "as")]
        as_id: Option<String>,
    },
    Globalize {
        knw: String,
        #[arg(long)]
        off: bool,
    },
}

#[derive(Subcommand)]
enum PatchCmd {
    #[command(about = "List patches on a thread")]
    List {
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
        #[arg(long)]
        json: bool,
    },
    #[command(about = "Wear a patch. Classes: morale qualification skill unit operation")]
    Wear {
        class: String,
        name: String,
        #[arg(long)]
        knw: Option<String>,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Drop a patch by name (optional --class)")]
    Drop {
        name: String,
        #[arg(long)]
        class: Option<String>,
        #[arg(long, visible_alias = "thread")]
        session: Option<String>,
        #[arg(long)]
        last: bool,
    },
    #[command(about = "Print patch classes")]
    Classes {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Serialize, Deserialize, Clone)]
struct Envelope {
    #[serde(skip)]
    revision: std::cell::RefCell<Option<(String, i64)>>,
    schema: String,
    id: String,
    created_at: String,
    #[serde(default)]
    updated_at: String,
    model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    system_prompt: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    thinking: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    parent_id: String,
    #[serde(default)]
    room: bool,
    messages: Vec<ChatMsg>,
}

impl Envelope {
    fn metadata(&self)->EnvelopeMetadata<'_> {
        let Self {revision:_,schema,id,created_at,updated_at,model,provider,system_prompt,title,thinking,parent_id,room,messages:_}=self;
        EnvelopeMetadata {schema,id,created_at,updated_at,model,provider:provider.as_deref(),system_prompt,title,thinking,parent_id,room:*room,messages:&[]}
    }
    fn expected_revision(&self) -> Option<i64> {
        match self.revision.borrow().as_ref() {
            Some((id, revision)) if id == &self.id => Some(*revision),
            _ => None,
        }
    }

    fn committed(&self, revision: i64) {
        self.revision.replace(Some((self.id.clone(), revision)));
    }
}

#[derive(Serialize)]
struct EnvelopeMetadata<'a> {
    schema:&'a str,
    id:&'a str,
    created_at:&'a str,
    updated_at:&'a str,
    model:&'a str,
    #[serde(skip_serializing_if="Option::is_none")]
    provider:Option<&'a str>,
    #[serde(skip_serializing_if="str::is_empty")]
    system_prompt:&'a str,
    #[serde(skip_serializing_if="str::is_empty")]
    title:&'a str,
    #[serde(skip_serializing_if="str::is_empty")]
    thinking:&'a str,
    #[serde(skip_serializing_if="str::is_empty")]
    parent_id:&'a str,
    room:bool,
    messages:&'a [ChatMsg],
}

#[derive(Serialize, Deserialize, Clone, Default)]
struct EnvToolCall {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Serialize, Deserialize, Clone, Default)]
struct EnvImage {
    data: monolex_ai::SharedText,
    mime_type: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct ChatMsg {
    #[serde(default,skip_serializing_if="Option::is_none")]
    provider_content:Option<Arc<monolex_ai::ProviderContent>>,
    role: String,
    text: monolex_ai::InputText,
    ts: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    thinking: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tool_calls: Vec<EnvToolCall>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    images: Vec<EnvImage>,
}

fn parse_delegation_policy(raw:Option<&str>)->Result<ox_host_wire::delegation::Policy,Error> {
    let policy=raw.map_or_else(||Ok(ox_host_wire::delegation::Policy::interactive()),
        |raw|serde_json::from_str::<ox_host_wire::delegation::Policy>(raw)
            .map_err(|_|Error::Usage("invalid --delegation-policy JSON".into())))?;
    policy.validate().map_err(Error::Usage)?;
    Ok(policy)
}

fn read_transfer_request<T:serde::de::DeserializeOwned>(path:&std::path::Path)->Result<T,Error> {
    let bytes=std::fs::read(path)?;
    ox_host_wire::remote::decode_request(&bytes).map_err(|_|Error::Usage("invalid strict transfer request".into()))
}
fn take_over() -> Result<String, Error> {
    let root = runtime_root()?;
    fs::create_dir_all(&root)?;
    chmod(&root, 0o700)?;
    let (provider, model) = models::default_pair().unwrap_or_default();
    let thinking = models::default_thinking().ok().flatten();
    session::Session::take_over(&root, &json!({"provider": provider, "model": model, "thinking": thinking}))
}
fn main() {
    #[cfg(windows)]
    ox_native::keep_handles();
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    if env!("CARGO_BIN_NAME") == "ox-runtime" {
        if ox_client::answers(first.as_deref().and_then(std::ffi::OsStr::to_str)) {
            return ox_client::main();
        }
        if let Err(error) = ox_client::surroundings() {
            let _ = writeln!(io::stderr(), "{error}");
            std::process::exit(1);
        }
    }
    let answer = match first.as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("read-conversation") => Some(export_markdown::conversation(args)),
        Some("export-markdown") => Some(export_markdown::run(args)),
        Some("take-over") => Some(take_over().map_err(|error| error.to_string())),
        Some("hooks") => Some(hooks::listing()),
        Some("mcp") => Some(mcp::command(args)),
        Some("lsp") => Some(lsp::command(args)),
        Some(mcp::PROCESS_TOOLS) => Some(mcp::process_tools(args)),
        Some("service") => Some(judge_service::run(args).map_err(|error| error.to_string())),
        Some(host::environment::PRINT) => Some(Ok(host::environment::line())),
        Some(tools::sandbox::FILE_TOOL) => Some(tools::sandbox::serve()),
        #[cfg(windows)]
        Some(ox_native::READ_ON) => {
            if args.next().is_none() {
                ox_native::read_on_alone();
            } else {
                let _ = io::copy(&mut io::stdin().lock(), &mut io::sink());
            }
            Some(Ok(String::new()))
        }
        _ => None,
    };
    if let Some(answer) = answer {
        match answer {
            Ok(text) => {
                let _ = io::stdout().write_all(text.as_bytes());
            }
            Err(error) => {
                let _ = writeln!(io::stderr(), "{error}");
                std::process::exit(1);
            }
        }
        return;
    }
    #[cfg(unix)]
    if std::env::args().nth(1).as_deref()==Some("worker-segment") {
        let result=host::process_executor::serve();
        end_programs();
        std::process::exit(if result.is_ok(){0}else{70});
    }
    let cli = Cli::parse();
    let Some(cmd) = cli.cmd else {
        print!("{}", include_str!("initiate.md"));
        return;
    };
    let err = match cmd {
        Cmd::Placement{action}=>host::portable_cli::run(action),
        Cmd::SnapshotPrepare {root,output,request} => (|| {
            let request:ox_host_wire::remote_snapshot::Prepare=read_transfer_request(&request)?;
            let snapshot=host::remote_snapshot::prepare(&root,&output,&request)?;
            println!("{}",serde_json::to_string(&json!({"snapshot_id":snapshot.snapshot_id,"digest":snapshot.digest,"output":output,"activation":"none"}))?);Ok(())
        })(),
        Cmd::SnapshotInspect {snapshot} => (|| {
            let value=host::remote_snapshot::read(&snapshot)?;
            println!("{}",serde_json::to_string(&value)?);Ok(())
        })(),
        Cmd::ExportRequestStore {root,output,compact} => journal::request_store::export(&root,&output,compact),
        Cmd::IndexFamilyRoots {root} => journal::Journal::open(&root)
            .and_then(|journal| host::family::index_roots(journal.connection())),
        Cmd::ForkActivate {snapshot,target,request} => (|| {
            let request:ox_host_wire::remote_snapshot::ForkRequest=read_transfer_request(&request)?;
            println!("{}",serde_json::to_string(&host::remote_fork::activate(&snapshot,&target,&request)?)?);Ok(())
        })(),
        Cmd::ForkQuery {root,operation} => (|| {
            println!("{}",serde_json::to_string(&host::remote_fork::query(&root,&operation)?)?);Ok(())
        })(),
        Cmd::Host {root,socket,model,provider,thinking,workers,worker_executor,peer_policy,graph_policy,delegation_policy,require_descendant_containment,approve_tools,approval_timeout_ms,approval_max_args_bytes,local_runtime,preserve_on_signal,remote_config,remote_template} => {
            peer_policy.as_deref().map_or_else(||Ok(ox_host_wire::host::PeerPolicy::default()),
                |raw|serde_json::from_str::<ox_host_wire::host::PeerPolicy>(raw)
                    .map_err(|_|Error::Usage("invalid --peer-policy JSON".into())))
                .and_then(|peer| {
                    let graph=graph_policy.as_deref().map_or_else(||Ok(ox_host_wire::host::GraphPolicy::default()),
                        |raw|serde_json::from_str::<ox_host_wire::host::GraphPolicy>(raw)
                            .map_err(|_|Error::Usage("invalid --graph-policy JSON".into())))?;
                    graph.validate().map_err(|_|Error::Usage("invalid graph policy limits".into()))?;
                    let delegation=parse_delegation_policy(delegation_policy.as_deref())?;
                    host::approval_wait::Policy::selected(approve_tools,approval_timeout_ms,approval_max_args_bytes)
                        .and_then(|approval| {
                            let descriptor=local_runtime.as_deref().map(model_runtime::load_descriptor).transpose()?;
                            let remote=match (remote_config.as_deref(),remote_template.as_deref()) {
                                (Some(path),None)=>Some(host::remote_startup::RemoteStartupOptions::from_file(path)?),
                                (None,Some(path))=>Some(host::remote_startup::RemoteStartupOptions::from_template_file(path)?),
                                _=>None,
                            };
                            host::transport::run_configured_with_remote(root,socket,model,provider,thinking,workers,worker_executor,require_descendant_containment,approval,peer,graph,delegation,preserve_on_signal,descriptor,remote)
                        })
                })
        },
        Cmd::AuthContext => auth_context::write_to(std::io::stdout().lock()),
        Cmd::Login { provider: Some(id), api_key, address, name, variable } if address.is_some() || id == "server"
            || monolex_auth::local(&id).is_some() || monolex_auth::server(&id).is_some() => models::agent_dir().and_then(|agent_dir| {
            let asked = monolex_ai::model_store::server::SignIn { id: Some(&id), address: address.as_deref(), name: name.as_deref(),
                variable: variable.as_deref(), asks_key: api_key };
            monolex_ai::model_store::server::sign_in(asked, &agent_dir).map(|id| println!("{id}")).map_err(Error::from)
        }),
        Cmd::Login { provider, api_key, .. } => match (provider.as_deref(), api_key) {
            (Some(id), true) => monolex_auth::login_kind(id, true).map_err(Error::from),
            (Some(id), false) => monolex_auth::login(id).map_err(Error::from),
            (None, true) => Err(Error::Usage("login --api-key needs a provider".into())),
            (None, false) => monolex_auth::login_device().map_err(Error::from),
        },
        Cmd::Logout { provider, kind, organization } => match (provider.as_deref(), kind.as_deref()) {
            (Some(id), Some(kind)) => {
                let kind = if kind == "oauth" { monolex_auth::CredentialKind::OAuth }
                    else { monolex_auth::CredentialKind::ApiKey };
                monolex_auth::logout_provider_kind(id, kind, organization.as_deref()).map(drop).map_err(Error::from)
            }
            (Some(id), None) => monolex_auth::logout_provider(id).map_err(Error::from),
            (None, _) => monolex_auth::logout().map_err(Error::from),
        },
        Cmd::Providers { more: false } => {
            for mut row in monolex_ai::model_store::companies::login_rows() {
                if row.id == "typesafe" { row.name.push_str(" [Jev activity service]"); }
                println!("{}", row.line());
            }
            Ok(())
        }
        Cmd::Providers { more: true } => models::agent_dir()
            .and_then(|agent_dir| monolex_ai::model_store::companies::more_rows(&agent_dir).map_err(Error::from))
            .map(|rows| for row in rows { println!("{}", row.line()); }),
        Cmd::ModelsTry { provider, model } => {
            println!("{}", monolex_ai::model_store::trial::attempt(&provider, &model));
            Ok(())
        }
        Cmd::ModelsRefresh { provider } => models::agent_dir()
            .and_then(|agent_dir| monolex_ai::model_store::refresh::fetch(&provider, &agent_dir).map_err(Error::Custody))
            .map(|count| println!("Refreshed {count} {provider} models")),
        Cmd::LoggedIn => match monolex_auth::list_stored().map_err(Error::from) {
            Ok(rows) => {
                for row in rows {
                    println!("{}", row.line());
                }
                Ok(())
            }
            Err(error) => Err(error),
        },
        Cmd::Prompt {
            text,
            stdin,
            session,
            model,
            json,
            system,
            last,
            as_id,
        } => prompt_session(session, last).and_then(|sess| {
            run_prompt(
                text, stdin, sess, model_or_default(model)?, json, system, false, as_id,
            )
            .map(|_| ())
        }),
        Cmd::Print {
            text,
            stdin,
            session,
            last,
            model,
            system,
        } => model_or_default(model).and_then(|model| run_print(text, stdin, session, last, model, system)),
        Cmd::Continue {
            text,
            stdin,
            session,
            last,
            as_id,
            model,
            json,
            system,
        } => resolve_session(session, last).and_then(|id| {
            run_prompt(
                text,
                stdin,
                Some(id),
                model_or_default(model)?,
                json,
                system,
                false,
                as_id,
            )
            .map(|_| ())
        }),
        Cmd::Status { session, last } => {
            resolve_session(session, last).and_then(|id| run_status(&id))
        }
        Cmd::Sessions { json } => run_sessions(json),
        Cmd::Read {
            session,
            last,
            json,
        } => resolve_session(session, last).and_then(|id| run_read(&id, json)),
        Cmd::Allowlist { json } => {
            if json {
                tools::print_json();
            } else {
                tools::print_names();
            }
            Ok(())
        }
        Cmd::Export { session, last } => {
            resolve_session(session, last).and_then(|id| run_export(&id))
        }
        Cmd::Last => last_session().map(|id| println!("{id}")),
        Cmd::Models { json } => if json {
            models::passive_catalog().map(|catalog| println!("{catalog}"))
        } else {
            models::listed().map(|(rows, warnings)| {
                for warning in warnings {
                    eprintln!("{warning}");
                }
                for model in rows {
                    println!("{}/{}", model.provider, model.id);
                }
            })
        },
        Cmd::New {
            text,
            stdin,
            model,
            json,
            system,
            as_id,
        } => model_or_default(model).and_then(|model| run_prompt(
            text, stdin, None, model, json, system, false, as_id,
        ))
        .map(|_| ()),
        Cmd::Name {
            title,
            session,
            last,
        } => resolve_session(session, last).and_then(|id| run_name(&id, &title)),
        Cmd::Clone { session, last } => {
            resolve_session(session, last).and_then(|id| run_clone(&id))
        }
        Cmd::Copy { session, last } => resolve_session(session, last).and_then(|id| run_copy(&id)),
        Cmd::Import { path } => run_import(&path),
        Cmd::Hotkeys => {
            print_hotkeys();
            Ok(())
        }
        Cmd::Thinking {
            level,
            session,
            last,
        } => resolve_session(session, last).and_then(|id| run_thinking(&id, &level)),
        Cmd::Compact {
            session,
            last,
            keep,
        } => resolve_session(session, last).and_then(|id| run_compact(&id, keep)),
        Cmd::Model {
            name,
            session,
            last,
        } => resolve_session(session, last).and_then(|id| run_set_model(&id, &named_model(name))),
        Cmd::Fork {
            session,
            last,
            turn,
        } => resolve_session(session, last).and_then(|id| run_fork(&id, turn)),
        Cmd::Tree { session, last } => resolve_session(session, last).and_then(|id| run_tree(&id)),
        Cmd::Settings { key, value } => run_settings(key, value),
        Cmd::Drafts { session } => durability::show(&session),
        Cmd::Trust => run_trust(),
        Cmd::Reload => run_reload(),
        Cmd::Rpc {
            session,
            last,
            model,
        } => run_rpc(session, last, model),
        Cmd::Doctor => run_doctor(),
        Cmd::Patch { op } => match op {
            PatchCmd::List {
                session,
                last,
                json,
            } => resolve_session(session, last).and_then(|id| run_patch_list(&id, json)),
            PatchCmd::Wear {
                class,
                name,
                knw,
                session,
                last,
            } => resolve_session(session, last)
                .and_then(|id| run_patch_wear(&id, &class, &name, knw)),
            PatchCmd::Drop {
                name,
                class,
                session,
                last,
            } => resolve_session(session, last)
                .and_then(|id| run_patch_drop(&id, &name, class.as_deref())),
            PatchCmd::Classes { json } => run_patch_classes(json),
        },
        Cmd::Id { op } => run_id(op),
        Cmd::Knw { op } => run_knw(op),
        Cmd::Load {
            session,
            last,
            as_id,
            json,
        } => resolve_session(session, last).and_then(|id| run_load(&id, as_id.as_deref(), json)),
        Cmd::Who {
            session,
            last,
            as_id,
            json,
        } => resolve_session(session, last).and_then(|id| run_who(&id, as_id.as_deref(), json)),
        Cmd::Bot { op } => run_bot(op),
        Cmd::Board { json } => run_board(json),
        Cmd::Job { op } => run_job(op),
        Cmd::Room { op } => run_room(op),
    };
    end_programs();
    if let Err(e) = err {
        let _ = writeln!(io::stderr(), "{e}");
        std::process::exit(exit_of(&e));
    }
}

fn end_programs() {
    std::thread::scope(|scope| {
        for end in [mcp::end_all, lsp::end_all, tools::terminal::end_all] {
            scope.spawn(end);
        }
    });
}

fn title_of(text: &str) -> String {
    let t = text.lines().next().unwrap_or("").trim();
    t.chars().take(72).collect()
}

fn loop_provider() -> String {
    let rpc = RPC_PROVIDER.with(|cell| cell.borrow().clone());
    if !rpc.is_empty() {
        return rpc;
    }
    std::env::var("MONOLEX_RUNTIME_PROVIDER").ok()
        .or_else(|| models::default_pair().ok().map(|(provider, _)| provider))
        .unwrap_or_default()
}

fn named_model(model: String) -> String {
    match models::named_pair(&loop_provider(), &model) {
        Some((provider, id)) => {
            RPC_PROVIDER.with(|slot| *slot.borrow_mut() = provider);
            id
        }
        None => model,
    }
}

fn model_or_default(model: Option<String>) -> Result<String, Error> {
    match model {
        Some(model) => Ok(named_model(model)),
        None => Ok(models::boot_pair(std::env::var("MONOLEX_RUNTIME_PROVIDER").ok(), None)?.1),
    }
}

struct Thinking {
    supported_thinking_levels: Vec<String>,
    default_thinking: String,
}
impl Thinking {
    fn supports_thinking(&self, level: &str) -> bool {
        self.supported_thinking_levels.iter().any(|candidate| candidate == level)
    }
}

fn catalog_thinking(provider: &str, model: &str) -> Result<Option<Thinking>, Error> {
    Ok(models::thinking(provider, model)?.map(|(supported_thinking_levels, default_thinking)|
        Thinking { supported_thinking_levels, default_thinking }))
}

fn selected_thinking(provider: &str, model: &str, previous: &str) -> Result<String, Error> {
    if host::worker::current().is_some_and(|config|config.local_runtime.is_some()) {
        return Ok("off".into());
    }
    Ok(match catalog_thinking(provider, model)? {
        Some(catalog) if !catalog.supports_thinking(previous) => catalog.default_thinking,
        _ => previous.to_owned(),
    })
}

fn emit_delta(kind: &str, delta: &str) {
    println!("{}", json!({"type": kind, "delta": delta}));
    let _ = io::stdout().flush();
}

fn tool_names_for(tools: &[monolex_ai::ToolSpec]) -> Vec<&str> {
    tools.iter().map(|t| t.name.as_str()).collect()
}

fn system_for_turn(env: &Envelope, names: &[&str]) -> Result<String,Error> {
    if host::worker::current().is_some() {
        let resources=host::worker::resources().ok_or_else(||Error::Conflict("host resources not bound".into()))?;
        return resources.system.render(names);
    }
    system_prompt::for_turn(
        if env.system_prompt.is_empty() {
            None
        } else {
            Some(env.system_prompt.as_str())
        },
        names,
    )
}

fn rpc_streaming() -> bool {
    TOOL_EMIT.with(|slot| slot.borrow().is_some())
}

fn rpc_stream_turn(
    session_id: &str,
    cache_route: Option<monolex_ai::prompt_cache::InheritedCacheRoute>,
    request: &model_request::ModelRequest,
    tools: &[monolex_ai::ToolSpec],
    attempt: &str,
    local: Option<model_runtime::LocalDispatch<'_>>,
) -> Result<monolex_ai::AssistantTurn, Error> {
    let llm = &request.messages;
    let mut projection = stream_projection::Projection::new(&request.step_id,attempt);
    projection.start(emit_tool);
    let abort = RPC_ABORT.with(|slot| slot.borrow().clone()).unwrap_or_default();
    let mut context = monolex_ai::execution::ExecutionContext::new(Default::default(), abort)
        .with_inherited_cache(cache_route).with_codex_effort(request.codex_effort.clone());
    context.response_history=request.response_history.clone();
    let (mut text, mut thought) = (String::new(), String::new());
    let draft = durability::Draft::new(session_id, attempt);
    let mut on_event=|ev:&monolex_ai::StreamEvent| {
        match ev {
            monolex_ai::StreamEvent::TextDelta(delta)=>{
                text.push_str(delta);
                draft.push(delta);
            }
            monolex_ai::StreamEvent::ThinkingDelta(delta)=>thought.push_str(delta),_=>{}
        }
        projection.event(ev,emit_tool)
    };
    let turn = if let Some(local)=local {
        model_runtime::stream_local(local,session_id,llm,tools,Some(attempt),context,&mut on_event)
    } else {monolex_ai::runtime_turn::native_stream_turn_with_output_limit(
            &request.provider,
            &request.model,
            llm,
            tools,
            request.thinking.as_deref(),
            Some(session_id),
            request.max_output_tokens,
            context,
            &mut on_event,
        ).map_err(Error::from)};
    let turn = match turn {
        Ok(turn) => turn,
        Err(error) => {
            STREAMED_PARTIAL.with(|slot| *slot.borrow_mut() = (text, thought));
            return Err(error.into());
        }
    };
    projection.finish(&turn,emit_tool);
    Ok(turn)
}

fn take_streamed_partial() -> (String, String) {
    STREAMED_PARTIAL.with(|slot| std::mem::take(&mut *slot.borrow_mut()))
}

pub(crate) fn summarization_turn(
    session_id: &str,
    provider: &str,
    model: &str,
    llm: &[monolex_ai::LlmMsg],
    thinking: Option<&str>,
) -> Result<monolex_ai::AssistantTurn, Error> {
    let local=model_runtime::capture(provider,model)?;
    let _auth=if local.is_none(){journal::auth_dispatch::bind(provider,None,None)?}else{None};
    let abort = COMPACT_ABORT.with(|slot| slot.borrow().clone())
        .or_else(|| RPC_ABORT.with(|slot| slot.borrow().clone())).unwrap_or_default();
    let context = monolex_ai::execution::ExecutionContext::new(Default::default(), abort);
    if let Some(local) = &local {
        return model_runtime::stream_local(model_runtime::LocalDispatch::new(local), session_id, llm, &[], None, context, |_| {});
    }
    monolex_ai::runtime_turn::native_stream_turn(provider, model, llm, &[], thinking,
        if provider == "openai-codex" { None } else { Some(session_id) }, context, |_| {}).map_err(Error::from)
}

fn stream_or_complete(
    session_id: &str,
    cache_route: Option<monolex_ai::prompt_cache::InheritedCacheRoute>,
    request: &model_request::ModelRequest,
    local: Option<model_runtime::LocalDispatch<'_>>,
    tools: &[monolex_ai::ToolSpec],
    json_out: bool,
    attempt: &str,
    pending: Option<Arc<journal::PendingAttempt>>,
) -> Result<monolex_ai::AssistantTurn, Error> {
    STREAMED_PARTIAL.with(|slot| *slot.borrow_mut() = Default::default());
    let local=local.map(|dispatch|dispatch.with_pending(pending.clone()));
    let auth=if local.is_none(){journal::auth_dispatch::bind(&request.provider,Some(attempt),pending)?}else{None};
    let result=stream_bound(session_id,cache_route,request,local,tools,json_out,attempt);
    if let Some(auth)=auth { auth.finish()?; }
    if let Err(Error::Model(error))=&result { host::ui_auth_policy::heard(&request.provider,&error.to_string()); }
    result
}

fn stream_bound(
    session_id: &str,
    cache_route: Option<monolex_ai::prompt_cache::InheritedCacheRoute>,
    request: &model_request::ModelRequest,
    local: Option<model_runtime::LocalDispatch<'_>>,
    tools: &[monolex_ai::ToolSpec],
    json_out: bool,
    attempt: &str,
) -> Result<monolex_ai::AssistantTurn, Error> {
    let model = &request.model;
    let llm = &request.messages;
    let thinking = request.thinking.as_deref();
    if rpc_streaming() {
        return rpc_stream_turn(session_id, cache_route, request, tools, attempt,local);
    }
    let abort = RPC_ABORT.with(|slot| slot.borrow().clone()).unwrap_or_default();
    let mut context = monolex_ai::execution::ExecutionContext::new(Default::default(), abort)
        .with_inherited_cache(cache_route).with_codex_effort(request.codex_effort.clone());
    context.response_history=request.response_history.clone();
    if json_out {
            let mut text_emitted = false;
            let mut thinking_emitted = false;
            let draft = durability::Draft::new(session_id, attempt);
            let mut on_event=|ev:&monolex_ai::StreamEvent| match ev {
                monolex_ai::StreamEvent::TextDelta(d)=>{text_emitted=true;draft.push(d);emit_delta("text",d);}
                monolex_ai::StreamEvent::ThinkingDelta(d)=>{thinking_emitted=true;emit_delta("thinking",d);}_=>{}
            };
            let turn = if let Some(local)=local {
                model_runtime::stream_local(local,session_id,llm,tools,Some(attempt),context,&mut on_event)
            }else {monolex_ai::runtime_turn::native_stream_turn_with_output_limit(&request.provider, model, llm, tools, thinking,
                Some(session_id), request.max_output_tokens, context, &mut on_event).map_err(Error::from)}?;
            if !text_emitted && !turn.text.is_empty() { emit_delta("text", &turn.text); }
            if !thinking_emitted && !turn.thinking.is_empty() { emit_delta("thinking", &turn.thinking); }
            return Ok(turn);
    }
    if let Some(local)=local {return model_runtime::stream_local(local,session_id,llm,tools,Some(attempt),context,|_|{});}
    monolex_ai::runtime_turn::native_stream_turn_with_output_limit(&request.provider, model, llm, tools, thinking,
        Some(session_id), request.max_output_tokens, context, |_| {}).map_err(Error::from)
}

fn token_split(msgs: &[ChatMsg]) -> (usize, usize, usize) {
    const CHARS_PER_TOKEN: usize = 4;
    const ESTIMATED_IMAGE_CHARS: usize = 4800;
    let chars = |m: &ChatMsg| m.text.len() + m.images.len() * ESTIMATED_IMAGE_CHARS;
    let total: usize = msgs.iter().map(chars).sum::<usize>().div_ceil(CHARS_PER_TOKEN);
    let output = msgs
        .iter()
        .rev()
        .find(|m| m.role == "assistant")
        .map(|m| chars(m).div_ceil(CHARS_PER_TOKEN))
        .unwrap_or(0);
    let input = total.saturating_sub(output);
    (input, output, total)
}

fn canonical_session(id: &str, seed: &[ChatMsg]) -> Result<session::Session, Error> {
    let root = runtime_root()?;
    let path = session::jsonl_path(&root.join("sessions"), id);
    let cwd = execution_context::current_dir()?.display().to_string();
    session::Session::open_canonical_seeded(&root, path, id, &cwd, seed.iter().map(chat_value))
}

fn execution_session(id: &str, seed: &[ChatMsg]) -> Result<session::Session, Error> {
    let root=runtime_root()?;
    let path=session::jsonl_path(&root.join("sessions"),id);
    if let Some(session)=session::Session::open_execution_canonical(&root,path,id)? {
        return Ok(session);
    }
    canonical_session(id,seed)
}

fn execution_head(id: &str, seed: &[ChatMsg]) -> Result<session::Session, Error> {
    let root=runtime_root()?;
    let path=session::jsonl_path(&root.join("sessions"),id);
    if let Some(session)=session::Session::open_execution_head(&root,path,id)? {
        return Ok(session);
    }
    canonical_session(id,seed)
}

fn append_session(id: &str, seed: &[ChatMsg]) -> Result<session::Session, Error> {
    let root=runtime_root()?;
    let path=session::jsonl_path(&root.join("sessions"),id);
    if let Some(session)=session::Session::open_head(&root,path,id)? {
        return Ok(session);
    }
    canonical_session(id,seed)
}

fn session_execution_cwd(id: &str) -> Result<PathBuf, Error> {
    if let Some(cwd)=session::Session::canonical_cwd(&runtime_root()?,id)? { return Ok(PathBuf::from(cwd)); }
    let env=load_envelope(id)?;
    let sess=canonical_session(id,&env.messages)?;
    if sess.cwd.is_empty() { return Err(Error::Custody("session cwd is empty".into())); }
    Ok(PathBuf::from(sess.cwd))
}

fn history_chats(sess: &session::Session) -> Vec<ChatMsg> {
    sess.context_chats().map(execution_chat).collect()
}

fn execution_chat(c: session::ContextChat) -> ChatMsg {
    ChatMsg {
        provider_content: c.provider_content.and_then(|value| serde_json::from_value(value).ok()),
        role: c.role,
        text: c.text.into(),
        ts: String::new(),
        thinking: c.thinking,
        tool_call_id: c.tool_call_id,
        tool_calls: c.tool_calls.into_iter().map(|(id,name,arguments)| EnvToolCall {id,name,arguments}).collect(),
        images: c.images.into_iter().map(|(data,mime_type)| EnvImage {data:data.into(),mime_type}).collect(),
    }
}

fn to_llm(m: &ChatMsg) -> monolex_ai::LlmMsg {
    monolex_ai::LlmMsg {
        provider_content:m.provider_content.clone(),
        role: m.role.clone(),
        text: m.text.clone().into(),
        thinking: if m.role=="assistant" {m.thinking.clone().into()}else{"".into()},
        ordered_content: None,
        tool_result_is_error: false,
        tool_call_id: m.tool_call_id.clone(),
        tool_calls: m
            .tool_calls
            .iter()
            .map(|c| monolex_ai::InputToolCall {
                id: c.id.clone().into(),
                name: c.name.clone().into(),
                arguments: c.arguments.clone().into(),
            })
            .collect(),
        images: m
            .images
            .iter()
            .map(|i| monolex_ai::ImageBlock {
                data: i.data.clone().into(),
                mime_type: i.mime_type.clone(),
            })
            .collect(),
    }
}

fn run_prompt(
    text: Vec<String>,
    stdin: bool,
    session: Option<String>,
    model: String,
    json_out: bool,
    system: Option<String>,
    quiet: bool,
    as_id: Option<String>,
) -> Result<String, Error> {
    run_admitted_prompt(text, stdin, session, model, json_out, system, quiet, as_id, &[], None)
}

fn run_admitted_prompt(
    text: Vec<String>,
    stdin: bool,
    session: Option<String>,
    model: String,
    json_out: bool,
    system: Option<String>,
    quiet: bool,
    as_id: Option<String>,
    admissions: &[journal::AdmissionRef],
    event_buffer_bytes:Option<usize>,
) -> Result<String, Error> {
    match run_admitted_segment(text,stdin,session,model,json_out,system,quiet,as_id,admissions,event_buffer_bytes,false,None,None,None)? {
        prompt_segment::Exit::Completed(id)=>Ok(id),
        prompt_segment::Exit::Yielded(_)=>Err(Error::Custody("whole-run driver unexpectedly yielded".into())),
    }
}
fn run_admitted_segment(text:Vec<String>,stdin:bool,session:Option<String>,model:String,json_out:bool,
    system:Option<String>,quiet:bool,as_id:Option<String>,admissions:&[journal::AdmissionRef],event_buffer_bytes:Option<usize>,segmented:bool,
    host_journal:Option<&mut journal::Journal>,root_start:Option<host::family::RootStart<'_>>,
    mut started:Option<(Option<host::idle_start::Input>,&std::cell::Cell<bool>,host::idle_start::Warm)>)
    ->Result<prompt_segment::Exit,Error> {
    let frozen=host::worker::current();
    let default_thinking=match &frozen {
        Some(config)=>config.thinking.clone(),
        None=>models::default_thinking()?.unwrap_or_default(),
    };
    let _cwd=match started.as_mut().and_then(|(_,_,warm)|warm.directory.take()) {
        Some(cwd)=>cwd,None=>host::worker::enter_cwd(session.as_deref())?,
    };
    let user = if stdin {
        let buf=String::from_utf8(monolex_ai::budget::read_bytes(io::stdin())?)
            .map_err(|e|Error::Usage(e.to_string()))?;
        buf.trim().to_string()
    } else {
        text.join(" ").trim().to_string()
    };
    if user.is_empty() && !host::ui_input::has_images() {
        return Err(Error::Usage("empty prompt".into()));
    }
    let user = if frozen.is_some() {
        host::worker::resources().ok_or_else(||Error::Conflict("host resources not bound".into()))?.expanded.clone()
    } else {prompt_templates::expand_user(&user)?};
    if user.is_empty() && !host::ui_input::has_images() {
        return Err(Error::Usage("empty prompt".into()));
    }

    let id = session.clone().unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let (started,mut warm)=match started {
        Some((input,entered,warm))=>(input.map(|i|(i,entered)),warm),
        None=>(None,host::idle_start::Warm::default()),
    };
    let mut active_history=warm.active.take().or_else(||host::worker::history_range(&id));
    let admitted_history=warm.basis.is_some();
    let already_committed=started.is_some();
    let register_on_claim = root_start.is_some() || already_committed;
    let custody = match root_start {
        Some(start) => Some(session::InputCustody::Root(start)),
        None if already_committed=>None,
        None => {
            let lease = host::worker::initial_custody(&runtime_root()?, &id)?;
            if segmented {host::worker::retain_custody(lease.clone())?;}
            Some(session::InputCustody::Owned(lease))
        }
    };
    let mut fresh;
    let operation_journal = match host_journal {
        Some(journal) => journal,
        None => {
            fresh = journal::Journal::open(&runtime_root()?)?;
            &mut fresh
        }
    };
    if let Some(session::InputCustody::Owned(lease)) = &custody {
        operation_journal.recover_session(lease)?;
    }
    let (id, mut env) = match session {
        Some(ref id) => {
            let envelope=warm.envelope(operation_journal.connection(),started.as_ref().map(|(s,_)|s));
            let envelope=match envelope {
                Some(envelope)=>envelope,
                None=>load_execution_envelope_with(id,active_history.as_mut().map(|h|&mut h.views))?,
            };
            (id.clone(),envelope)
        },
        None => {
            (
                id.clone(),
                Envelope {
                    revision: Default::default(),
                    provider: None,
                    schema: SCHEMA.into(),
                    id: id.clone(),
                    created_at: now_iso(),
                    updated_at: now_iso(),
                    model: model.clone(),
                    system_prompt: String::new(),
                    title: String::new(),
                    thinking: String::new(),
                    parent_id: String::new(),
                    room: false,
                    messages: vec![],
                },
            )
        }
    };
    let new_model_selection = session.is_none() || env.model != model
        || env.provider.as_deref().is_some_and(|provider| provider != loop_provider());
    env.model = model.clone();
    if let Some(config)=&frozen { env.thinking=config.thinking.clone();env.provider=Some(config.provider.clone()); }
    if env.messages.len()==usize::from(already_committed) {
        if env.thinking.is_empty() {
            env.thinking = default_thinking;
        }
    }
    if frozen.is_none() && (new_model_selection || env.thinking.is_empty()) {
        env.thinking = selected_thinking(&loop_provider(), &model, &env.thinking)?;
    }
    let captured=host::worker::resources();
    let as_id = if let Some(resources)=&captured {resources.as_id.clone()} else if session.is_some() {
        resolve_as(&id, as_id)?
    } else {
        as_id
    };
    let mouths = if let Some(resources)=&captured {resources.mouths.clone()}else{load_mouths(&id)?.mouths};
    let is_room = if let Some(resources)=&captured {resources.room_prefix.is_some()}else{env.room || mouths.len() >= 2};
    if is_room {
        env.room = true;
    }
    let user = if is_room {
        let label = if let Some(resources)=&captured {resources.user_label.clone().unwrap_or_default()}else{match as_id.as_deref() {
            Some(a) => match surface::id_get(a) {
                Ok(m) if !m.name.is_empty() => m.name,
                _ => a.to_string(),
            },
            None => "user".into(),
        }};
        format!("[{label}] {user}")
    } else {
        user
    };
    if let Some(s) = system {
        env.system_prompt = s;
    }
    if env.title.is_empty() {
        env.title = title_of(&user);
    }
    if env.expected_revision().is_none() { save_envelope(&env)?; }
    let combined_start = frozen.as_ref().filter(|config| {
        segmented && !host::worker::process_profile()
            && (register_on_claim || (config.provider == model_runtime::LOCAL_PROVIDER && config.local_runtime.is_some()))
            && matches!(admissions, [input] if input.id != "child")
    });
    let deferred_projection = combined_start.filter(|config| config.local_runtime.is_some());
    let start_work = combined_start.and_then(|_| host::worker::current_work().ok());
    let local=deferred_projection.and_then(|config|config.local_runtime.clone());
    let external = combined_start.filter(|c| journal::auth_dispatch::combines_http(&c.provider,c.auth_policy.dispatch));
    let files=combined_start.filter(|c|register_on_claim && c.local_runtime.is_none() && !is_room && !json_out)
        .and_then(|_|completion::FilePublisher::new(operation_journal.connection(),&id,active_history.as_ref()));
    let _file_scope=completion::FilePublisher::bind(files.as_ref());
    let first_request = warm.first.take().or_else(||external.filter(|_| !is_room).and_then(|_| {
        FirstRequest::prepare(captured.clone()?,active_history.as_mut().map(|h|&mut h.views.model),
            host::worker::context_stamp().as_ref())
    }));
    let mut prepared_peer=None;
    let (operation_id,input,claimed,input_history_revision,input_entry_id,entered)=if let Some((prior,entered))=started {
        (prior.operation,prior.message,prior.claimed,Some(prior.revision),Some(prior.entry),Some(entered))
    } else {
        let operation=uuid::Uuid::new_v4().to_string();
        let input=user_chat(user);
        let root=runtime_root()?;
        if !admitted_history {append_session(&id,&env.messages)?;}
        let payload=initial_payload(&input,&model,&loop_provider(),&env.system_prompt,&env.thinking,
            event_buffer_bytes,host::worker::context_stamp().as_ref(),host::worker::approval_policy().as_ref(),
            host::worker::current_work().ok().as_ref().map(|work|(work,host::worker::process_profile())))?;
        let write_input=deferred_projection.is_none() && files.is_none();
        let Some((claimed,revision,entry))=session::Session::commit_input(&root,&id,operation_journal,&operation,&input,payload,admissions,write_input,
            active_history.as_mut().filter(|_|register_on_claim && write_input).map(|h|h.views.file_for_write()),
            start_work.as_ref(),custody.expect("new input custody"),
            ||prepared_peer=local.and_then(model_runtime::PreparedPeer::start))? else {
            return Err(Error::Custody("execution identity already claimed".into()));
        };
        (operation,input,claimed,Some(revision),Some(entry),None)
    };
    let execution_lease = claimed.custody;
    if register_on_claim { host::worker::retain_custody(execution_lease.clone())?; }
    if let Some(publisher)=&files {
        publisher.schedule(active_history.as_mut().map(|h|&mut h.views),false,None);
    }
    let project_input = || {
        if let Some(config) = deferred_projection {
            if let Err(error) = session::Session::project_canonical(&config.root, &id) {
                session::projection_failed(&id, input_history_revision.unwrap_or_default(), "input", &error);
            }
        }
    };
    if combined_start.is_none() {
        operation_journal.begin_execution(&operation_id)?;
    }
    let segment = if segmented {
        let started = claimed.segment.unwrap_or_else(|| host::worker::current_work().and_then(|work| {
            if combined_start.is_some() {
                operation_journal.begin_segmented_execution(&work, &operation_id, &execution_lease)
            } else {
                operation_journal.start_segment(&work, &operation_id, &execution_lease)
            }
        })).or_else(|error| {
            if combined_start.is_some() {
                operation_journal.finish_failed_start(&operation_id, &error)?;
            }
            Err(error)
        });
        Some(started.inspect_err(|_| project_input())?)
    } else {
        None
    };
    let _peer_segment = host::worker::bind_peer_segment(segment.clone());
    let execution_result = operation_journal.execute_segment(&operation_id, |operation_journal| {
    if let Some(entered)=entered {entered.set(true);}
    let user_message = chat_value(&input);
    publish_user_input(&user_message,&operation_id,input_history_revision,&input_entry_id);
    if frozen.as_ref().is_some_and(|config|config.auto_thinking) && !host::worker::delegated() {
        let levels=models::thinking(&loop_provider(),&model)?.map(|(levels,_)|levels).unwrap_or_default();
        env.thinking=auto_thinking::judge(&input.text,&levels,&env.thinking);
        emit_tool(json!({"type":"thinking_resolved","configured":"auto","level":env.thinking}));
    }
    if !already_committed {env.messages.push(input);}
    run_loop_segment(&id,&model,env,operation_journal,&operation_id,as_id.clone(),&mouths,is_room,
        json_out,quiet,loop_policy::LoopPolicy::new(),segmented,vec![],None,
        combined_start.is_some(),prepared_peer,active_history.as_mut().map(|h|(&mut h.views.model,&h.views.execution)),first_request)
    },|journal,yielded| {
        let lease=segment.as_ref().ok_or_else(||Error::Custody("standalone yield forbidden".into()))?;
        journal.yield_with_task(lease,&yielded.policy,yielded.task.as_ref())?;Ok(())
    }, |tx, completion| completion.commit(tx, &operation_id));
    let completion=match execution_result.inspect_err(|_| project_input())? {
        journal::execution::SegmentExit::Terminal(completion)=>completion,
        journal::execution::SegmentExit::Yielded(_)=>{
            project_input();
            return Ok(prompt_segment::Exit::Yielded(segment.expect("validated segment")));
        }
    };
    if !completion.publishes_history() {
        project_input();
    }
    let env = completion.publish_with(operation_journal.connection(),active_history.as_mut().map(|h|&mut h.views),files).inspect_err(|_| project_input())?;
    if is_room {
        if let Some(a) = as_id.as_deref() {
            let user_m = env.messages.iter().rev().find(|m| m.role == "user" && !hooks::said_this(&m.text));
            let asst_m = env.messages.iter().rev().find(|m| m.role == "assistant");
            fanout_home(&id, &env.title, a, user_m, asst_m)?;
        }
    }
    report_prompt_stop(&id, &env, "text", json_out, quiet);
    Ok(prompt_segment::Exit::Completed(id))
}

fn deliver_steers(id:&str,env:&mut Envelope,operation_journal:&mut journal::Journal,operation_id:&str)->Result<(),Error> {
    let Ok(work)=host::worker::current_work() else {return Ok(());};
    if work.session!=id {return Err(Error::Custody("steer queue belongs to another session".into()));}
    let boundary=if env.messages.last().is_some_and(|message|message.role=="tool") {
        ox_queue::Boundary::AfterTools
    } else {
        ox_queue::Boundary::Turn
    };
    for (seq,text,images) in operation_journal.pending_steer_images(&work.session,&work.operation)? {
        let Some(remarks)=hooks::steered(operation_id,&text) else {operation_journal.refuse_steer(id,seq)?;continue;};
        let words=ox_queue::steering_text(&text,boundary);
        let steer=ChatMsg {provider_content:None,role:"user".into(),text:words.into(),ts:now_iso(),
            thinking:String::new(),tool_call_id:None,tool_calls:vec![],images:images.into_iter().map(|image|EnvImage {mime_type:image.mime_type,data:image.data.into()}).collect()};
        let mut message=chat_value(&steer);
        message["steer"]=json!(true);
        if boundary==ox_queue::Boundary::AfterTools {
            message["interjection"]=json!(true);
            message["raw_user_query"]=json!(text);
        }
        let mut history=execution_session(id,&env.messages)?;
        match history.commit_steer(operation_journal,seq,&message) {
            Ok(_) => {},
            Err(Error::Conflict(_)) if operation_journal.steer_was_cleared(id,seq)? => continue,
            Err(error) => return Err(error),
        }
        drop(history);
        emit_tool(json!({"type":"message_start","message":message,"executionId":work.operation}));
        emit_tool(json!({"type":"message_end","message":message,"executionId":work.operation}));
        env.messages.push(steer);
        hooks::keep(id,env,"UserPromptSubmit",&remarks)?;
    }
    Ok(())
}

fn steers_owed(id:&str,operation_journal:&journal::Journal)->Result<usize,Error> {
    let Ok(work)=host::worker::current_work() else {return Ok(0);};
    if work.session!=id {return Ok(0);}
    Ok(operation_journal.pending_steers(&work.session,&work.operation)?.len())
}

fn publish_user_input(message:&Value, operation:&str, revision:Option<i64>, entry:&Option<String>) {
    for kind in ["message_start","message_end"] {
        emit_tool(json!({"type":kind,"message":message,"executionId":operation,"historyRevision":revision,"historyEntryId":entry}));
    }
}

struct FirstRequest {
    tools: std::rc::Rc<model_request::TurnTools>,
    system: std::sync::mpsc::Receiver<Option<(String,ox_memory::Grant)>>,
}

impl FirstRequest {
    fn prepare(resources:std::sync::Arc<host::resources::Resources>,
        view:Option<&mut history_range::Projection>,stamp:Option<&host::context::Stamp>) -> Option<Self> {
        let quota = view?.request_quota()?;
        let tools = model_request::TurnTools::for_stamp(Some(resources.tool_names.as_deref()?),stamp).ok()?;
        let names: Vec<_> = tools.iter().map(|tool|tool.name.clone()).collect();
        let system = host::worker_io::prepare(move || {
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            let system = resources.system.render(&names).ok()?;
            let grant = quota.reserve(ox_memory::Resources::bytes(system.capacity())).ok()?;
            Some((system,grant))
        })?;
        Some(Self {tools,system})
    }
}

fn run_loop_segment(id:&str,model:&str,mut env:Envelope,operation_journal:&mut journal::Journal,
    operation_id:&str,as_id:Option<String>,mouths:&[String],is_room:bool,json_out:bool,quiet:bool,
    mut policy:loop_policy::LoopPolicy,allow_yield:bool,pending_tools:Vec<monolex_ai::ToolCall>,
    mut saved_response:Option<journal::CommittedReply>, defer_attempt:bool, mut prepared_peer:Option<model_runtime::PreparedPeer>,
    views:Option<(&mut history_range::Projection,&history_range::Projection)>,first_request:Option<FirstRequest>)
    ->Result<journal::execution::SegmentExit<completion::Completion,journal::children::Yield>,Error> {
    let (mut view,execution_view)=match views {Some((model,execution))=>(Some(model),Some(execution)),None=>(None,None)};
    let mut snapshot_range = execution_view.and_then(history_range::Projection::snapshot_range);
    let captured=host::worker::resources();
    let (cache_route, fork_basis) = operation_journal.fork_cache(id);
    let codex_effort = models::codex_effort(&loop_provider(), model, Some(&env.thinking));
    let request_thinking = models::request_thinking(&loop_provider(), model, &env.thinking);
    let max_output_tokens = models::saved().ok().and_then(|saved|
        monolex_ai::model_store::preferences::output_limit(&saved, &loop_provider(), None)).map(u64::from);
    let mut final_assistant=None;
    let mut stop="text";
    let preparing_history = first_request.is_some();
    let mut threshold_enabled = auto_compact_on();
    let (first_tools,mut first_system) = first_request.map(|first|(first.tools,first.system)).unzip();
    let tools = if let Some(tools)=first_tools {tools} else if let Some(resources)=&captured {
        let names=resources.tool_names.as_ref().ok_or_else(||Error::Conflict("accepted tool selection missing".into()))?;
        model_request::TurnTools::selected(Some(names))?
    } else {
    let skill: Vec<String> = load_patches(&id)?
        .patches
        .into_iter()
        .filter(|p| p.class == "skill")
        .map(|p| p.name)
        .collect();
    let limits=host::limits::current();
    let mut names=tools::selected_names((!skill.is_empty()).then_some(&skill));
    names.retain(|name|limits.offers(name));
    model_request::TurnTools::selected(Some(&names))?
    };
    let mut model_cycle=ox_core::ModelCycle::default();
    let kernel_fault=|e:ox_core::Fault|Error::Custody(e.to_string());
    let mut prepared: Option<model_request::ModelRequest> = None;
    if !pending_tools.is_empty() {
        if let exit @ (interpreter::FrontierExit::Child(_)|interpreter::FrontierExit::Preserve)=interpreter::frontier(id,model,&mut env,operation_journal,operation_id,pending_tools,None,json_out,allow_yield)? {
            let task=match exit {interpreter::FrontierExit::Child(task)=>Some(task),_=>None};
            env.updated_at=now_iso();save_envelope(&env)?;
            return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task}));
        }
    }
    if json_out {
        let api = monolex_ai::resolve_api(&loop_provider(), &model)
            .map(|a| a.as_str())
            .unwrap_or("unknown");
        println!(
            "{}",
            json!({"type":"agent_start","session":id,"model":model,"api":api})
        );
        if !env.thinking.is_empty() {
            println!(
                "{}",
                json!({"type":"thinking_level_change","level":env.thinking})
            );
        }
        println!("{}", json!({"type":"turn_start"}));
    }
    loop {
        if saved_response.is_none() && allow_yield && host::worker::quiesce_requested() && !abort_requested() {
            env.updated_at=now_iso();save_envelope(&env)?;
            return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
        }
        let live_sample = saved_response.is_none() && allow_yield;
        let resident_sample = live_sample && operation_journal.resident_work(operation_id)?;
        if resident_sample && !abort_requested() {
            if let Some(action)=operation_journal.begin_recovery(operation_id)? {
                snapshot_range = None;
                let thinking=env.thinking.clone();
                let recovered=recovery_result(compact_envelope(&mut env,model,&thinking,None,"overflow"))?;
                operation_journal.finish_recovery(operation_id,&action)?;
                if !recovered {return Err(match action.purpose {journal::frontier::RecoveryPurpose::Truncated=>Error::Limited,
                    journal::frontier::RecoveryPurpose::Overflow=>Error::Model("retained overflow recovery was ineffective".into())});}
                model_cycle=ox_core::ModelCycle::default();prepared=None;
                continue;
            }
        }
        match policy.next(abort_requested()) {
            loop_policy::Next::Cancelled => {
                end_cancelled_retry(&mut policy.retry);
                env.updated_at = now_iso();
                save_envelope(&env)?;
                return Err(Error::Cancelled("aborted"));
            }
            loop_policy::Next::Sample => {}
        }
        let mut properties=if !resident_sample {
            prepared_peer.take().and_then(model_runtime::PreparedPeer::properties)
        } else { None };
        let sampled = if let Some(reply) = saved_response.take() {
            model_cycle.context_ready(&reply.step, reply.revision).map_err(kernel_fault)?;
            model_cycle.attempt_started(&reply.step, reply.revision, &reply.sampled.attempt_id).map_err(kernel_fault)?;
            model_cycle.response_recorded(&reply.sampled.attempt_id).map_err(kernel_fault)?;
            reply.sampled
        } else {
        if model_cycle.next()==ox_core::ModelDecision::BuildContext {
        tools::with_session_env(tool_session_env(id,model,&env.thinking),|| {
            hooks::opening(id,&mut env,operation_journal,operation_id)?;
            deliver_steers(id,&mut env,operation_journal,operation_id)
        })?;
        let mut compacted = false;
        let request = loop {
        let mut llm: Vec<monolex_ai::LlmMsg> = Vec::new();
        let names = tool_names_for(&tools);
        let sys = match first_system.take().and_then(|work| work.try_recv().ok().flatten()) {
            Some((system,_)) => system,
            None => system_for_turn(&env,&names)?,
        };
        if !sys.is_empty() {
            let role = monolex_ai::api::openai_codex_responses::base_instruction_role(&loop_provider(), model);
            llm.push(monolex_ai::LlmMsg {
                provider_content:None,
                role: role.into(),
                text: sys.into(),
                thinking: "".into(),
                ordered_content: None,
                tool_result_is_error: false,
                tool_call_id: None,
                tool_calls: vec![],
                images: vec![],
            });
        }
        let prefix=if let Some(resources)=&captured {resources.prefix.clone().filter(|p|!p.is_empty())}else{load_prefix_for(&id, &env.title, as_id.as_deref())?};
        if let Some(prefix) = prefix {
            llm.push(monolex_ai::LlmMsg {
                provider_content:None,
                role: "system".into(),
                text: prefix.into(),
                thinking: "".into(),
                ordered_content: None,
                tool_result_is_error: false,
                tool_call_id: None,
                tool_calls: vec![],
                images: vec![],
            });
        }
        if is_room {
            llm.push(monolex_ai::LlmMsg {
                provider_content:None,
                role: "system".into(),
                text: (if let Some(resources)=&captured {resources.room_prefix.clone().unwrap_or_default()}else{group_room_prefix(&env.title, as_id.as_deref(), &mouths)}).into(),
                thinking: "".into(),
                ordered_content: None,
                tool_result_is_error: false,
                tool_call_id: None,
                tool_calls: vec![],
                images: vec![],
            });
        }
        if let Some(basis) = fork_basis.as_ref().filter(|b| !b.delegated && b.use_for(&loop_provider(),model,
                (!env.thinking.is_empty()).then_some(env.thinking.as_str()),codex_effort.is_some(),&tools)) {
            llm = basis.system();
        }
        let notice=operation_journal.prior_terminal_notice(&id,&operation_id)?;
        let (history_revision,llm,runtime_boundaries)=if let Some(quota)=host::worker::context_memory() {
            managed_context::build(operation_journal.history_snapshot()?,&id,quota,llm,is_room,notice.as_deref(),view.as_deref_mut())?
        }else {
        let history_session = execution_session(&id, &env.messages)?;
        let history_revision = history_session.history_revision();
        let history = history_chats(&history_session);
        let room_hist: &[ChatMsg] = if is_room && history.len() > 24 {
            &history[history.len() - 24..]
        } else {
            &history
        };
        let runtime_boundaries=append_model_history(&mut llm,room_hist,notice.as_deref());
        (history_revision,llm.into(),runtime_boundaries)
        };
        let thinking = request_thinking.clone();
        let request = model_request::ModelRequest { step_id: uuid::Uuid::new_v4().to_string(),
            response_history:view.as_deref_mut().filter(|v|v.ready() && !is_room && runtime_boundaries.is_empty()
                && matches!(llm,model_request::MessageList::Managed{..})).and_then(|v|v.response_range(llm.len())),
            codex_effort:codex_effort.clone(), max_output_tokens,
            local_runtime:model_runtime::capture(&loop_provider(),model)?,
            model: model.to_owned(), provider: loop_provider(), messages: llm, thinking, history_revision,runtime_boundaries };
        let plain_history = preparing_history && !is_room && request.runtime_boundaries.is_empty()
            && matches!(request.messages,model_request::MessageList::Managed{..});
        if !compacted && threshold_enabled && request.needs_compaction(&tools,view.as_deref_mut().filter(|_|plain_history))? {
            if allow_yield && host::worker::quiesce_requested() && !abort_requested() {
                env.updated_at=now_iso();save_envelope(&env)?;
                return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
            }
            drop(request);
            properties=None;
            compacted = true;
            snapshot_range = None;
            let thinking = env.thinking.clone();
            match compact_envelope(&mut env, model, &thinking, None, "threshold") {
                Ok(_) | Err(Error::Usage(_)) => {}
                Err(Error::Model(_)) => threshold_enabled = false,
                Err(Error::Deny(_) | Error::Cancelled(_)) if compact_abort_requested() && !abort_requested() => {}
                Err(error) => return Err(error),
            }
            continue;
        }
        break request;
        };
        prepared = Some(request);
        let request=prepared.as_ref().expect("new request");
        model_cycle.context_ready(&request.step_id,request.history_revision.ok_or_else(||Error::Custody("request history revision missing".into()))?)
            .map_err(kernel_fault)?;
        }
        let request = prepared.as_ref().ok_or_else(||Error::Custody("kernel sample has no prepared request".into()))?;
        let remote_child = operation_journal.remote_child(&operation_id)?;
        let local = if resident_sample {
            match model_runtime::prepare_request_runtime(request) {
                Ok(local) => local,
                Err(readiness) => {
                    if !defer_until_ready(operation_journal,operation_id,&mut policy.retry,&readiness)? {return Err(Error::Dependency(readiness));}
                    env.updated_at=now_iso();save_envelope(&env)?;
                    return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
                }
            }
        } else {
            request.local_runtime.as_ref().map(|local| model_runtime::LocalDispatch::new(local).with_properties(properties.take()))
        };
        if allow_yield && host::worker::quiesce_requested() && !abort_requested() {
            env.updated_at=now_iso();save_envelope(&env)?;
            return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
        }
        let revision=request.history_revision.ok_or_else(||Error::Custody("request history revision missing".into()))?;
        let mut attempt_seen=String::new();
        let defer_send = defer_attempt && (local.is_some() || !resident_sample);
        let reuse = view.as_deref_mut().and_then(|v|v.request_reuse(
            request.messages.len(),!remote_child && !is_room && request.runtime_boundaries.is_empty()
                && matches!(request.messages,model_request::MessageList::Managed{..})));
        let snapshot_history = reuse.as_ref().and(view.as_deref());
        match operation_journal.sample_scoped(&operation_id, &request.step_id,
            request.snapshot_view(&tools,snapshot_history), request.local_runtime.as_ref().filter(|_| resident_sample || !allow_yield).map(|_| &policy), defer_send, reuse,
            |attempt, pending| {
                model_cycle.attempt_started(&request.step_id,revision,attempt).map_err(kernel_fault)?;
                attempt_seen=attempt.to_owned();
                let eligible = fork_basis.as_ref().is_none_or(|b| !b.delegated || (b.use_for(&request.provider,model,
                    request.thinking.as_deref(),false,&tools) && b.same_system(&request.messages)));
                stream_or_complete(id, cache_route.clone().filter(|_|eligible), request, local, &tools, json_out,attempt,pending)
                    .map_err(|e| if abort_requested() && !matches!(e,Error::Budget(_)|Error::Limited) { Error::Cancelled("aborted") } else { e })
            }) {
            Ok(t) => {
                model_cycle.response_recorded(&t.attempt_id).map_err(kernel_fault)?;
                t
            }
            Err(e) if is_overflow_error(&e) => {
                model_cycle.failure_recorded(&attempt_seen).map_err(kernel_fault)?;
                if policy.recover_overflow(auto_compact_on()) {
                    snapshot_range = None;
                    discard_failed_assistant(&mut env)?;
                    if allow_yield && operation_journal.resident_work(operation_id)? {
                        operation_journal.defer_recovery(operation_id,journal::frontier::RecoveryPurpose::Overflow,&attempt_seen)?;
                        prepared=None;
                        continue;
                    }
                    let thinking = env.thinking.clone();
                    if recovery_result(compact_envelope(&mut env, &model, &thinking, None, "overflow"))? {
                        model_cycle.recover_context().map_err(kernel_fault)?;
                        prepared = None;
                        continue;
                    }
                }
                return Err(e);
            }
            Err(Error::Dependency(readiness)) if matches!(readiness,model_runtime::Readiness::Waiting {..})
                && allow_yield && operation_journal.resident_work(operation_id)? => {
                model_cycle.failure_recorded(&attempt_seen).map_err(kernel_fault)?;
                discard_failed_assistant(&mut env)?;
                if !defer_until_ready(operation_journal,operation_id,&mut policy.retry,&readiness)? {return Err(Error::Dependency(readiness));}
                env.updated_at=now_iso();save_envelope(&env)?;
                return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
            }
            Err(e) if retryable_error(&e) => {
                snapshot_range = None;
                model_cycle.failure_recorded(&attempt_seen).map_err(kernel_fault)?;
                discard_failed_assistant(&mut env)?;
                if allow_yield && !abort_requested() && operation_journal.resident_work(operation_id)? {
                    match policy.retry.next(auto_retry_on(),RETRY_MAX,retry_base_ms()) {
                        loop_policy::Retry::Wait {attempt,delay_ms}=>{
                            let delay_ms=delay_ms.max(5_000);
                            operation_journal.defer_dependency(operation_id,"network_unavailable",Some(delay_ms))?;
                            announce_retry(attempt,RETRY_MAX,delay_ms,&e.to_string());
                            env.updated_at=now_iso();save_envelope(&env)?;
                            return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
                        },
                        _=>return Err(e),
                    }
                }
                let retry = match &e {
                    Error::Dependency(readiness) => prepare_retry(&mut policy.retry, &e.to_string(), readiness.retry_after_ms()),
                    _ => prepare_outer_retry(&mut policy.retry, &e.to_string()),
                };
                match retry {
                    OuterRetry::Go => continue,
                    OuterRetry::Cancelled => {
                        env.updated_at = now_iso();
                        save_envelope(&env)?;
                        return Err(Error::Cancelled("Retry cancelled"));
                    }
                    OuterRetry::Stop => return Err(e),
                }
            }
            Err(Error::Cancelled(ox_wire::aborted::SETTLED_ERROR)) if abort_requested() => {
                let (text, thought) = take_streamed_partial();
                let at = i64::try_from(now_ms()).unwrap_or(i64::MAX);
                let message = ox_wire::aborted::message(&text, &thought, at);
                assistant_publication::CommittedAssistant::store(
                    append_session(id, &env.messages)?, message, operation_id)?.publish(emit_tool);
                env.updated_at = now_iso();
                save_envelope(&env)?;
                return Err(Error::Cancelled(ox_wire::aborted::SETTLED_ERROR));
            }
            Err(e) => return Err(e),
        }
        };
        let retry_attempt = policy.response_received();
        if retry_attempt > 0 {
            operation_journal.persist_final_reply()?;
            emit_retry_success(retry_attempt);
            set_retry_attempt(0);
        }
        prepared = None;
        let mut turn = sampled.turn;
        let response = policy.route_response(
            turn.stop_reason == "length", !turn.tool_calls.is_empty(), auto_compact_on());
        if turn.stop_reason != "length" {
            turn.tool_calls = tool_batch::normalize(turn.tool_calls).map_err(|message| Error::Model(message.into()))?;
        }
        let continue_for_steer = response == loop_policy::Response::Complete
            && ox_queue::after_response(steers_owed(id, operation_journal)?) == ox_queue::AfterResponse::Continue;
        let more = if response == loop_policy::Response::Complete && !continue_for_steer {
            tools::with_session_env(tool_session_env(id, model, &env.thinking), ||
                hooks::before_end(operation_journal, operation_id, &turn.text))?
        } else { Vec::new() };
        let goes_on = continue_for_steer || !more.is_empty();
        if goes_on {
            operation_journal.persist_final_reply()?;
        }
        env.messages.push(assistant_chat(&turn));
        if let Some(last) = env.messages.last() {
            let mut message = chat_value(last);
            message["stopReason"] = json!(turn.stop_reason);
            if let Some(usage) = turn.usage {
                message["usage"] = usage.to_json();
            }
            if response == loop_policy::Response::Complete && !goes_on {
                final_assistant = Some(assistant_publication::PendingAssistant::prepare_sampled(
                    append_session(&id, &env.messages)?, message, &operation_id,&sampled.attempt_id)?);
            } else if response == loop_policy::Response::Tools {
                let history=append_session(id,&env.messages)?;
                if turn.tool_calls.iter().all(|call| matches!(call.name.as_str(),"read"|"grep"|"find"|"ls"|"pwd"|"now"))
                    && live_sample && !resident_sample && !json_out
                    && host::worker::approval_policy().is_none()
                    && host::worker::terminal_root_work(true).is_some()
                    && !hooks::watched(&turn.tool_calls) {
                    let plan=interpreter::ReadPlan {history,message,attempt:&sampled.attempt_id};
                    interpreter::tools(id,model,&mut env,operation_journal,operation_id,
                        std::mem::take(&mut turn.tool_calls),json_out,&mut model_cycle,Some(plan))?;
                    model_cycle.response_processed().map_err(kernel_fault)?;
                } else {
                    assistant_publication::CommittedAssistant::store_plan(
                        history,message,operation_id,operation_journal,&sampled.attempt_id,id,&turn.tool_calls,None)?.publish(emit_tool);
                }
            } else {
                assistant_publication::CommittedAssistant::store(
                    append_session(&id, &env.messages)?, message, &operation_id)?.publish(emit_tool);
            }
        }
        if json_out {
            for c in &turn.tool_calls {
                println!("{}", json!({"type":"tool_call","id":c.id,"name":c.name}));
            }
        }
        if let loop_policy::Response::Truncated { recover } = response {
            snapshot_range = None;
            discard_failed_assistant(&mut env)?;
            if recover {
                if allow_yield && operation_journal.resident_work(operation_id)? {
                    operation_journal.defer_recovery(operation_id,journal::frontier::RecoveryPurpose::Truncated,&sampled.attempt_id)?;
                    model_cycle=ox_core::ModelCycle::default();
                    continue;
                }
                let thinking = env.thinking.clone();
                if recovery_result(compact_envelope(&mut env, &model, &thinking, None, "overflow"))? {
                    model_cycle.recover_context().map_err(kernel_fault)?;
                    continue;
                }
            }
            stop = "length";
            break;
        }
        if response == loop_policy::Response::Complete {
            if goes_on {
                hooks::keep(id, &mut env, "Stop", &more)?;
                model_cycle = ox_core::ModelCycle::default();
                continue;
            }
            model_cycle.final_response_ready().map_err(kernel_fault)?;
            break;
        }
        if let exit @ (interpreter::FrontierExit::Child(_)|interpreter::FrontierExit::Preserve)=interpreter::frontier(&id,&model,&mut env,operation_journal,&operation_id,turn.tool_calls,Some(model_cycle),json_out,allow_yield)? {
            let task=match exit {interpreter::FrontierExit::Child(task)=>Some(task),_=>None};
            env.updated_at=now_iso();save_envelope(&env)?;
            return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task}));
        }
        model_cycle=ox_core::ModelCycle::default();
        if allow_yield && !abort_requested() && policy.next(false)==loop_policy::Next::Sample {
            if host::worker::work_waiting() || operation_journal.resident_work(operation_id)?
                || completion::FilePublisher::current(id).is_none() {
                env.updated_at=now_iso();save_envelope(&env)?;
                return Ok(journal::execution::SegmentExit::Yielded(journal::children::Yield {policy,task:None}));
            }
        }
    }
    env.updated_at = now_iso();
    if abort_requested() {
        operation_journal.persist_final_reply()?;
        save_envelope(&env)?;
        return Err(Error::Cancelled("aborted"));
    }
    if stop == "length" {
        save_envelope(&env)?;
        let limit_turns = env.messages.iter().filter(|m| m.role == "user").count();
        report_prompt_stop_count(&id,limit_turns,stop,json_out,quiet);
        return Err(Error::Limited);
    }
    let mut completion = completion::Completion::prepare(env, final_assistant)?;
    completion.snapshot_range = snapshot_range;
    Ok(journal::execution::SegmentExit::Terminal(completion))
}

fn append_model_history(llm:&mut Vec<monolex_ai::LlmMsg>,history:&[ChatMsg],notice:Option<&str>)->Vec<usize> {
    let before=history.iter().rposition(|m|m.role=="user" && !hooks::said_this(&m.text)).filter(|i|*i>0);
    let mut boundaries=Vec::new();
    for (index,message) in history.iter().enumerate() {
        if Some(index)==before {
            if let Some(notice)=notice {
                boundaries.push(llm.len());
                llm.push(monolex_ai::LlmMsg{provider_content:None,role:"assistant".into(),text:notice.into(),thinking:"".into(),ordered_content:None,tool_result_is_error:false,tool_call_id:None,tool_calls:vec![],images:vec![]});
            }
        }
        llm.push(to_llm(message));
    }
    boundaries
}

fn report_prompt_stop(id: &str, env: &Envelope, stop: &str, json_out: bool, quiet: bool) {
    let turns = env.messages.iter().filter(|m| m.role == "user").count();
    report_prompt_stop_count(id, turns, stop, json_out, quiet);
}

fn report_prompt_stop_count(id: &str, turns: usize, stop: &str, json_out: bool, quiet: bool) {
    if json_out {
        println!(
            "{}",
            json!({"type":"stop","reason":stop,"session":id,"turns":turns})
        );
        println!("{}", json!({"type":"turn_end","reason":stop}));
        println!("{}", json!({"type":"agent_end","session":id,"turns":turns}));
    } else if !quiet {
        println!("ok session={id} turns={turns} stop={stop}");
    }
}

fn prompt_session(session: Option<String>, last: bool) -> Result<Option<String>, Error> {
    match (session, last) {
        (Some(_), true) => Err(Error::Usage(
            "use --thread/--session or --last, not both".into(),
        )),
        (Some(id), false) => Ok(Some(id)),
        (None, true) => Ok(Some(last_session()?)),
        (None, false) => Ok(None),
    }
}

fn last_assistant(id: &str) -> Result<String, Error> {
    if let Some(text)=session::Session::last_assistant(&runtime_root()?,id)? {
        return Ok(text.unwrap_or_default());
    }
    let env = load_execution_envelope(id)?;
    Ok(env.messages
        .into_iter()
        .rev()
        .find(|m| m.role == "assistant")
        .map(|m| m.text.into_legacy_string())
        .unwrap_or_default())
}

fn run_print(
    text: Vec<String>,
    stdin: bool,
    session: Option<String>,
    last: bool,
    model: String,
    system: Option<String>,
) -> Result<(), Error> {
    let sess = prompt_session(session, last)?;
    let id = run_prompt(
        text, stdin, sess, model, false, system, true, None,
    )?;
    println!("{}", last_assistant(&id)?);
    Ok(())
}

fn run_status(session: &str) -> Result<(), Error> {
    let (env, messages, _) = listing_info_at(&runtime_root()?, session, &envelope_path(session)?)?;
    println!(
        "ok session={} messages={} model={} title={} thinking={}",
        env.id,
        messages,
        env.model,
        env.title,
        env.thinking
    );
    Ok(())
}

fn recency_of(env: &Envelope) -> u128 {
    recency_strings(&env.updated_at,&env.created_at)
}
fn recency_strings(updated:&str,created:&str)->u128 {
    updated
        .parse()
        .ok()
        .or_else(|| created.parse().ok())
        .unwrap_or(0)
}

fn session_ids() -> Result<Vec<String>, Error> {
    let root = sessions_root()?;
    let mut ids: std::collections::BTreeSet<String> = tape::session_ids(&runtime_root()?)?.into_iter().collect();
    if root.is_dir() {
        for entry in fs::read_dir(&root)? {
            let Ok(entry) = entry else { continue };
            if entry.path().join("envelope.json").is_file() {
                ids.insert(entry.file_name().to_string_lossy().into_owned());
            }
        }
    }
    let data_root=runtime_root()?;
    let mut rows: Vec<(u128, String)> = ids.into_iter().map(|id| {
        let ts = if envelope_path(&id).is_err() {0} else {match tape::listing_metadata(&data_root,&id) {
            Ok(Some(meta))=>recency_strings(&meta.updated_at,&meta.created_at),
            Ok(None)=>load_envelope(&id).map(|env|recency_of(&env)).unwrap_or(0),
            Err(_)=>0,
        }};
        (ts, id)
    }).collect();
    rows.sort_by(|a, b| b.0.cmp(&a.0));
    Ok(rows.into_iter().map(|(_, id)| id).collect())
}

fn last_session() -> Result<String, Error> {
    session_ids()?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Custody("no sessions".into()))
}

fn resolve_session(session: Option<String>, last: bool) -> Result<String, Error> {
    match (session, last) {
        (Some(_), true) => Err(Error::Usage(
            "use --thread/--session or --last, not both".into(),
        )),
        (Some(id), false) => Ok(id),
        (None, true) => last_session(),
        (None, false) => Err(Error::Custody(
            "missing --thread/--session (or --last)".into(),
        )),
    }
}

const MOUTH_SCHEMA: &str = "monolex.loop.mouths.v0";

#[derive(Serialize, Deserialize, Clone)]
struct MouthFile {
    schema: String,
    thread_id: String,
    mouths: Vec<String>,
}

fn mouths_path(id: &str) -> Result<PathBuf, Error> {
    if id.is_empty() || id.contains('/') || id.contains('\0') || id.contains("..") {
        return Err(Error::Custody("bad session id".into()));
    }
    Ok(sessions_root()?.join(id).join("mouths.json"))
}

fn load_mouths(id: &str) -> Result<MouthFile, Error> {
    load_mouths_at(&runtime_root()?,id)
}
fn load_mouths_at(root:&Path,id:&str)->Result<MouthFile,Error> {
    if id.is_empty() || id.contains('/') || id.contains('\0') || id.contains("..") {return Err(Error::Custody("bad session id".into()));}
    let p=root.join("sessions").join(id).join("mouths.json");
    let Some(raw)=system_prompt::read_text(&p)? else {
        return Ok(MouthFile {
            schema: MOUTH_SCHEMA.into(),
            thread_id: id.into(),
            mouths: vec![],
        });
    };
    let file: MouthFile = serde_json::from_str(&raw)?;
    if file.thread_id!=id {
        return Err(Error::Custody(format!("bad mouth schema {}", file.schema)));
    }
    Ok(file)
}

fn save_mouths(file: &MouthFile) -> Result<(), Error> {
    let dir = sessions_root()?.join(&file.thread_id);
    fs::create_dir_all(&dir)?;
    chmod(&dir, 0o700)?;
    let path = dir.join("mouths.json");
    let tmp = dir.join("mouths.json.tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(serde_json::to_string_pretty(file)?.as_bytes())?;
        f.write_all(b"\n")?;
    }
    chmod(&tmp, 0o600)?;
    fs::rename(&tmp, &path)?;
    chmod(&path, 0o600)?;
    Ok(())
}

fn resolve_as(thread: &str, as_id: Option<String>) -> Result<Option<String>, Error> {
    let mouths = load_mouths(thread)?.mouths;
    match (as_id, mouths.len()) {
        (Some(a), _) => {
            surface::id_get(&a).map_err(surface::map_err)?;
            Ok(Some(a))
        }
        (None, 1) => Ok(Some(mouths[0].clone())),
        (None, _) => Ok(None),
    }
}

fn run_mouth_bind(thread: &str, idt: &str) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,thread)?;
    mouth_bind_locked(thread,idt)
}
fn mouth_bind_locked(thread:&str,idt:&str)->Result<(),Error> {
    let _ = load_envelope(thread)?;
    surface::id_get(idt).map_err(surface::map_err)?;
    let mut file = load_mouths(thread)?;
    file.thread_id = thread.into();
    if file.mouths.iter().any(|m| m == idt) {
        println!("ok thread={thread} id={idt} already");
        return Ok(());
    }
    file.mouths.push(idt.into());
    save_mouths(&file)?;
    println!("ok thread={thread} id={idt} bound");
    Ok(())
}

fn run_mouth_unbind(thread: &str, idt: &str) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,thread)?;
    let mut file = load_mouths(thread)?;
    file.mouths.retain(|m| m != idt);
    save_mouths(&file)?;
    println!("ok thread={thread} id={idt} unbound");
    Ok(())
}

fn run_mouth_list(thread: &str, json_out: bool) -> Result<(), Error> {
    let file = load_mouths(thread)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&file)?);
        return Ok(());
    }
    if file.mouths.is_empty() {
        println!("(no mouths)");
    } else {
        for m in file.mouths {
            println!("{m}");
        }
    }
    Ok(())
}

fn run_bot(op: BotCmd) -> Result<(), Error> {
    match op {
        BotCmd::Enqueue {
            session,
            last,
            as_id,
            from,
            text,
        } => {
            let tid = resolve_session(session, last)?;
            let as_id = resolve_as(&tid, Some(as_id))?.expect("as");
            let item = surface::bot_enqueue(
                &tid,
                &as_id,
                from.as_deref().unwrap_or("user"),
                &text.join(" "),
            )
            .map_err(surface::map_err)?;
            println!(
                "ok bot={} thread={} as={}",
                item.id, item.thread, item.as_id
            );
            Ok(())
        }
        BotCmd::Status { json } => {
            let q = surface::bot_list().map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&q).map_err(|e| Error::Io(e.to_string()))?
                );
            } else if q.is_empty() {
                println!("(empty queue)");
            } else {
                for i in q {
                    println!("{}  thread={} as={}  {}", i.id, i.thread, i.as_id, i.body);
                }
            }
            Ok(())
        }
        BotCmd::Wake { json } => run_bot_wake(json),
        BotCmd::Round {
            session,
            last,
            cap,
            text,
        } => {
            let tid = resolve_session(session, last)?;
            let mouths = load_mouths(&tid)?.mouths;
            let body = text.join(" ");
            let n = mouths.len().min(cap.max(1));
            for idt in mouths.into_iter().take(n) {
                surface::bot_enqueue(&tid, &idt, "round", &body).map_err(surface::map_err)?;
            }
            for _ in 0..n {
                run_bot_wake(false)?;
            }
            Ok(())
        }
    }
}

fn run_bot_wake(json: bool) -> Result<(), Error> {
    let model = model_or_default(None)?;
    let Some(item) = surface::bot_pop().map_err(surface::map_err)? else {
        println!("(empty queue)");
        return Ok(());
    };
    surface::bot_lock(&item.as_id).map_err(surface::map_err)?;
    let result = run_prompt(
        vec![item.body.clone()],
        false,
        Some(item.thread.clone()),
        model,
        json,
        None,
        json,
        Some(item.as_id.clone()),
    );
    let _ = surface::bot_unlock(&item.as_id);
    result.map(|_| ())
}

fn run_board(json_out: bool) -> Result<(), Error> {
    let root = runtime_root()?;
    let mut rows = Vec::new();
    for id in session_ids()? {
        let env = match load_envelope(&id) {
            Ok(e) => e,
            Err(_) => continue,
        };
        let tape = tape::count(&root, &id).unwrap_or(0);
        let patches = load_patches(&id).map(|f| f.patches.len()).unwrap_or(0);
        let mouths = load_mouths(&id).map(|f| f.mouths.len()).unwrap_or(0);
        rows.push(json!({
            "thread_id": env.id,
            "callsign": env.title,
            "tape": tape,
            "patches": patches,
            "mouths": mouths,
            "model": env.model,
        }));
    }
    if json_out {
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(());
    }
    println!(
        "{:<8} {:>4} {:>3} {:>3}  {}",
        "thread", "tape", "pt", "mo", "callsign"
    );
    for r in rows {
        let id = r["thread_id"].as_str().unwrap_or("");
        let short = if id.len() > 8 { &id[..8] } else { id };
        println!(
            "{:<8} {:>4} {:>3} {:>3}  {}",
            short,
            r["tape"],
            r["patches"],
            r["mouths"],
            r["callsign"].as_str().unwrap_or("")
        );
    }
    Ok(())
}

fn run_job(op: JobCmd) -> Result<(), Error> {
    match op {
        JobCmd::Add {
            session,
            last,
            as_id,
            every,
            text,
        } => {
            let tid = resolve_session(session, last)?;
            let as_id = resolve_as(&tid, Some(as_id))?.expect("as");
            let j =
                surface::job_add(&tid, &as_id, every, &text.join(" ")).map_err(surface::map_err)?;
            println!(
                "ok job={} every={}s thread={} as={}",
                j.id, j.every_secs, j.thread, j.as_id
            );
            Ok(())
        }
        JobCmd::List { json } => {
            let j = surface::job_list().map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&j).map_err(|e| Error::Io(e.to_string()))?
                );
            } else if j.is_empty() {
                println!("(no jobs)");
            } else {
                for i in j {
                    println!(
                        "{}  every={}s last={}  {}  {}",
                        i.id, i.every_secs, i.last_run, i.as_id, i.text
                    );
                }
            }
            Ok(())
        }
        JobCmd::Run { json } => {
            let due = surface::job_due(now_ms()).map_err(surface::map_err)?;
            if due.is_empty() {
                println!("(nothing due)");
                return Ok(());
            }
            for j in due {
                surface::bot_enqueue(&j.thread, &j.as_id, "job", &j.text)
                    .map_err(surface::map_err)?;
                run_bot_wake(json)?;
                surface::job_mark(&j.id, now_ms()).map_err(surface::map_err)?;
            }
            Ok(())
        }
    }
}

fn group_room_prefix(callsign: &str, as_id: Option<&str>, mouths: &[String]) -> String {
    group_room_prefix_using(callsign,as_id,mouths,|id|surface::id_get(id).ok())
}
fn group_room_prefix_using(callsign:&str,as_id:Option<&str>,mouths:&[String],lookup:impl Fn(&str)->Option<surface::IdMeta>)->String {
    let room = if callsign.is_empty() {
        "room"
    } else {
        callsign
    };
    let mut peers = Vec::new();
    for m in mouths {
        let label = match lookup(m) {
            Some(meta) if !meta.name.is_empty() => meta.name,
            _ => m.clone(),
        };
        peers.push(label);
    }
    let you = match as_id {
        Some(a) => match lookup(a) {
            Some(meta) if !meta.name.is_empty() => meta.name,
            _ => a.to_string(),
        },
        None => "a participant".into(),
    };
    let peer_s = if peers.is_empty() {
        String::new()
    } else {
        format!(" - with {}", peers.join(", "))
    };
    format!(
        "[Group chat: \"{room}\"{peer_s}]\nYou are {you} in a shared room tape. This thread_ID is the room. Other threads that only share a book patch do not see these lines. Keep it short. If nothing to add, reply (pass)."
    )
}

fn mint_home_thread(title: &str) -> Result<String, Error> {
    let id = uuid::Uuid::new_v4().to_string();
    let env = Envelope {
        revision: Default::default(),
        provider: None,
        schema: SCHEMA.into(),
        id: id.clone(),
        created_at: now_iso(),
        updated_at: now_iso(),
        model: model_or_default(None)?,
        system_prompt: String::new(),
        title: title_of(title),
        thinking: String::new(),
        parent_id: String::new(),
        room: false,
        messages: vec![],
    };
    save_envelope(&env)?;
    Ok(id)
}

fn ensure_home(idt: &str) -> Result<String, Error> {
    let meta = surface::id_get(idt).map_err(surface::map_err)?;
    if !meta.home_thread.is_empty() {
        return Ok(meta.home_thread);
    }
    let title = if meta.name.is_empty() {
        format!("{idt} home")
    } else {
        format!("{} home", meta.name)
    };
    let hid = mint_home_thread(&title)?;
    surface::id_set_home(idt, &hid).map_err(surface::map_err)?;
    Ok(hid)
}

fn fanout_home(
    room_id: &str,
    room_title: &str,
    speaker: &str,
    user_m: Option<&ChatMsg>,
    asst_m: Option<&ChatMsg>,
) -> Result<(), Error> {
    let home = ensure_home(speaker)?;
    if home == room_id {
        return Ok(());
    }
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&home)?;
    let room = if room_title.is_empty() {
        "room"
    } else {
        room_title
    };
    let tag = format!("[Group chat: \"{room}\"]");
    let mut env = load_envelope(&home)?;
    if let Some(u) = user_m {
        let mut c = u.clone();
        if !c.text.starts_with("[Group chat:") {
            c.text = format!("{tag} {}", c.text).into();
        }
        env.messages.push(c);
        append_history_chat(&home, env.messages.last().unwrap(), None)?;
    }
    if let Some(a) = asst_m {
        let mut c = a.clone();
        if !c.text.starts_with("[Group chat:") {
            c.text = format!("{tag} {}", c.text).into();
        }
        env.messages.push(c);
        append_history_chat(&home, env.messages.last().unwrap(), None)?;
    }
    env.updated_at = now_iso();
    save_envelope(&env)?;
    Ok(())
}

fn mint_room(name: &str) -> Result<String, Error> {
    let id = uuid::Uuid::new_v4().to_string();
    let env = Envelope {
        revision: Default::default(),
        provider: None,
        schema: SCHEMA.into(),
        id: id.clone(),
        created_at: now_iso(),
        updated_at: now_iso(),
        model: model_or_default(None)?,
        system_prompt: String::new(),
        title: title_of(name),
        thinking: String::new(),
        parent_id: String::new(),
        room: true,
        messages: vec![],
    };
    save_envelope(&env)?;
    Ok(id)
}

fn room_append_user(tid: &str, text: &str) -> Result<(), Error> {
    let t = text.trim();
    if t.is_empty() {
        return Err(Error::Usage("empty room say".into()));
    }
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,tid)?;
    let mut env = load_envelope(tid)?;
    env.room = true;
    env.messages.push(ChatMsg {
        provider_content:None,
        role: "user".into(),
        text: format!("[user] {t}").into(),
        ts: now_iso(),
        thinking: String::new(),
        tool_call_id: None,
        tool_calls: vec![],
        images: vec![],
    });
    append_history_chat(tid, env.messages.last().unwrap(), None)?;
    env.updated_at = now_iso();
    save_envelope(&env)?;
    Ok(())
}

fn is_pass(text: &str) -> bool {
    let t = text.trim();
    t.is_empty()
        || t.eq_ignore_ascii_case("(pass)")
        || t.eq_ignore_ascii_case("pass")
        || t.eq_ignore_ascii_case("pass.")
}

fn mouth_handles(idt: &str, name: &str) -> Vec<String> {
    let mut h = Vec::new();
    let n = name.trim().to_ascii_lowercase();
    if !n.is_empty() {
        h.push(n.clone());
        h.push(n.replace(char::is_whitespace, ""));
        if let Some(first) = n.split_whitespace().next() {
            h.push(first.to_string());
        }
    }
    h.push(idt.to_ascii_lowercase());
    h
}

fn parse_room_responders(user_text: &str, mouths: &[String]) -> Vec<String> {
    let lower = user_text.to_ascii_lowercase();
    let everyone = lower.contains("@everyone") || lower.contains("@all");
    let mut mentioned = Vec::new();
    for idt in mouths {
        let name = surface::id_get(idt)
            .ok()
            .map(|m| m.name)
            .unwrap_or_default();
        let hit = mouth_handles(idt, &name)
            .into_iter()
            .any(|h| lower.contains(&format!("@{h}")));
        if hit {
            mentioned.push(idt.clone());
        }
    }
    if everyone || mentioned.is_empty() {
        mouths.to_vec()
    } else {
        mentioned
    }
}

fn format_room_history(tid: &str, limit: usize) -> Result<String, Error> {
    let env = load_envelope(tid)?;
    let n = env.messages.len();
    let start = n.saturating_sub(limit);
    Ok(env.messages[start..]
        .iter()
        .map(|m| format!("{}: {}", m.role, m.text))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn room_round_mouths(
    tid: &str,
    skip: Option<&str>,
    rounds: usize,
) -> Result<(), Error> {
    let model = model_or_default(None)?;
    let mouths = load_mouths(tid)?.mouths;
    let env = load_envelope(tid)?;
    let last_user = env
        .messages
        .iter()
        .rev()
        .find(|m| m.role == "user")
        .map(|m| m.text.as_str())
        .unwrap_or("");
    let responders = parse_room_responders(last_user, &mouths);
    let cue = "(Your turn in this group. Reply shortly, or (pass).)";
    for _ in 0..rounds.max(1) {
        for idt in responders.iter() {
            if skip.map(|s| s == idt.as_str()).unwrap_or(false) {
                continue;
            }
            let home = ensure_home(idt)?;
            let prev_sys = {
                let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&home)?;
                load_envelope(&home)?.system_prompt
            };
            let hist = format_room_history(tid, 24)?;
            let sys = format!(
                "{}\n\nRoom tape (oldest first):\n{hist}",
                group_room_prefix(&env.title, Some(idt), &mouths)
            );
            run_prompt(
                vec![cue.into()],
                false,
                Some(home.clone()),
                model.clone(),
                false,
                Some(sys),
                false,
                Some(idt.clone()),
            )?;
            let reply = {
                let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&home)?;
                let mut home_env = load_envelope(&home)?;
                home_env.system_prompt = prev_sys;
                save_envelope(&home_env)?;
                last_assistant(&home)?
            };
            if is_pass(&reply) {
                continue;
            }
            let name = match surface::id_get(idt) {
                Ok(m) if !m.name.is_empty() => m.name,
                _ => idt.clone(),
            };
            let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,tid)?;
            let mut room = load_envelope(tid)?;
            room.messages.push(ChatMsg {
                provider_content:None,
                role: "user".into(),
                text: format!("[{name}] {reply}").into(),
                ts: now_iso(),
                thinking: String::new(),
                tool_call_id: None,
                tool_calls: vec![],
                images: vec![],
            });
            room.updated_at = now_iso();
            save_envelope(&room)?;
        }
    }
    Ok(())
}

fn run_room(op: RoomCmd) -> Result<(), Error> {
    match op {
        RoomCmd::Create { name } => {
            let id = mint_room(&name)?;
            println!("{id}");
            Ok(())
        }
        RoomCmd::Add { idt, session, last } => {
            let tid = resolve_session(session, last)?;
            let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&tid)?;
            surface::id_get(&idt).map_err(surface::map_err)?;
            let mut env = load_envelope(&tid)?;
            env.room = true;
            save_envelope(&env)?;
            mouth_bind_locked(&tid, &idt)
        }
        RoomCmd::Say {
            as_id,
            session,
            last,
            text,
            rounds,
        } => {
            let tid = resolve_session(session, last)?;
            let model = model_or_default(None)?;
            {
            let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&tid)?;
            let mut env = load_envelope(&tid)?;
            env.room = true;
            env.model = model.clone();
            save_envelope(&env)?;
            }
            let skip = as_id.clone();
            if let Some(a) = as_id {
                run_prompt(
                    text,
                    false,
                    Some(tid.clone()),
                    model,
                    false,
                    None,
                    false,
                    Some(a),
                )?;
            } else {
                room_append_user(&tid, &text.join(" "))?;
            }
            room_round_mouths(&tid, skip.as_deref(), rounds.max(1))?;
            Ok(())
        }
        RoomCmd::Log { session, last } => {
            let tid = resolve_session(session, last)?;
            run_read(&tid, false)
        }
        RoomCmd::Round {
            session,
            last,
            cap,
            text,
        } => {
            let tid = resolve_session(session, last)?;
            {
            let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,&tid)?;
            let mut env = load_envelope(&tid)?;
            env.room = true;
            save_envelope(&env)?;
            }
            run_bot(BotCmd::Round {
                session: Some(tid),
                last: false,
                cap,
                text,
            })
        }
    }
}

fn listing_info_at(root:&Path,id:&str,legacy_path:&Path)->Result<(tape::ListingMetadata,usize,Option<Envelope>),Error> {
    if let Some(meta)=tape::listing_metadata(root,id)? {
        if let Some(stats)=session::Session::context_stats(root,id)? {return Ok((meta,stats.messages,None));}
    }
    let env=load_envelope_at(root,id,legacy_path)?;
    let meta=tape::ListingMetadata {id:env.id.clone(),created_at:env.created_at.clone(),
        updated_at:env.updated_at.clone(),model:env.model.clone(),title:env.title.clone(),thinking:env.thinking.clone()};
    Ok((meta,env.messages.len(),Some(env)))
}
fn run_sessions(json_out: bool) -> Result<(), Error> {
    let root=runtime_root()?;let mut rows=Vec::new();
    for id in session_ids()? {
        let info=envelope_path(&id).and_then(|path|listing_info_at(&root,&id,&path));
        match info {
            Ok((meta,messages,legacy)) if json_out=>{
                let first = match session::Session::first_user_text(&root, &id) {
                    Ok(Some(first)) => first,
                    Ok(None) => match canonical_session(&id, legacy.as_ref().map_or(&[][..], |env| &env.messages[..])) {
                        Ok(sess) => sess.get_entries().into_iter()
                            .find(|e| e.pointer("/message/role").and_then(serde_json::Value::as_str) == Some("user"))
                            .map(|e| session::entry_user_text(&e)).unwrap_or_default(),
                        Err(_) => continue,
                    },
                    Err(_) => continue,
                };
                rows.push(json!({
                    "id": meta.id,
                    "thread_id": meta.id,
                    "title": meta.title,
                    "callsign": meta.title,
                    "messages": messages,
                    "model": meta.model,
                    "updated_at": meta.updated_at,
                    "firstMessage": first,
                }));
            },
            Ok((meta,messages,_))=>println!("{}  m={}  {}",meta.id,messages,meta.title),
            Err(_) if !json_out=>println!("{id} unreadable"),
            Err(_)=>{},
        }
    }
    if json_out {println!("{}",serde_json::to_string_pretty(&rows)?);}
    Ok(())
}

fn run_read(session: &str, json_out: bool) -> Result<(), Error> {
    let env = load_envelope(session)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&env)?);
        return Ok(());
    }
    println!("# {}", env.id);
    println!("model: {}", env.model);
    if !env.title.is_empty() {
        println!("title: {}", env.title);
    }
    if !env.system_prompt.is_empty() {
        println!("system: {}", env.system_prompt);
    }
    if !env.thinking.is_empty() {
        println!("thinking: {}", env.thinking);
    }
    println!();
    for m in &env.messages {
        match m.role.as_str() {
            "user" => println!("user: {}", m.text),
            "assistant" => {
                if !m.thinking.trim().is_empty() {
                    println!("thinking: {}", trunc_chars(&m.thinking, 800));
                }
                for c in &m.tool_calls {
                    println!("assistant.tool_call: {}", c.name);
                }
                if !m.text.trim().is_empty() {
                    println!("assistant: {}", m.text);
                }
            }
            "tool" => {
                let preview = m.text.lines().next().unwrap_or("");
                println!(
                    "tool: {} chars  {}",
                    m.text.chars().count(),
                    trunc_chars(preview, 80)
                );
            }
            other => println!("{other}: {}", m.text),
        }
        println!();
    }
    Ok(())
}

fn trunc_chars(s: &str, n: usize) -> String {
    let t: String = s.chars().take(n).collect();
    if s.chars().count() > n {
        format!("{t}…")
    } else {
        t
    }
}

fn run_export(session: &str) -> Result<(), Error> {
    let env = load_envelope(session)?;
    println!("# {}", env.id);
    println!("model: {}", env.model);
    if !env.system_prompt.is_empty() {
        println!("system: {}", env.system_prompt);
    }
    println!();
    for m in &env.messages {
        match m.role.as_str() {
            "user" => println!("## user\n\n{}\n", m.text),
            "assistant" => {
                if !m.tool_calls.is_empty() {
                    let names: Vec<_> = m.tool_calls.iter().map(|c| c.name.as_str()).collect();
                    println!("## assistant (tools: {})\n", names.join(", "));
                } else {
                    println!("## assistant\n");
                }
                if !m.text.trim().is_empty() {
                    println!(
                        "{}
",
                        m.text
                    );
                }
            }
            "tool" => println!("## tool\n\n({} chars)\n", m.text.chars().count()),
            other => println!("## {}\n\n{}\n", other, m.text),
        }
    }
    Ok(())
}

fn run_doctor() -> Result<(), Error> {
    let root = runtime_root()?;
    let auth = data_paths::shared_auth_path().map_err(Error::Custody)?;
    let auth_ok = auth.is_file();
    let n = session_ids()?.len();
    let niia = std::env::var("MONOLEX_RUNTIME_NIIA").unwrap_or_else(|_| "niia".into());
    let niia_ok = std::process::Command::new(&niia)
        .arg("--help")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    let tape = tape::path(&root);
    let tape_n = tape::count_all(&root).unwrap_or(0);
    let ids = surface::id_list().map(|v| v.len()).unwrap_or(0);
    let knws = surface::knw_list().map(|v| v.len()).unwrap_or(0);
    let bots = surface::bot_list().map(|v| v.len()).unwrap_or(0);
    let jobs = surface::job_list().map(|v| v.len()).unwrap_or(0);
    println!(
        "ok auth={} sessions={} tape_db={} tape_rows={} idt={} knw={} bot_q={} jobs={} niia={} niia_ok={}",
        if auth_ok { "yes" } else { "no" },
        n,
        if tape.is_file() { "yes" } else { "no" },
        tape_n,
        ids,
        knws,
        bots,
        jobs,
        niia,
        niia_ok
    );
    Ok(())
}

fn run_thinking(id: &str, level: &str) -> Result<(), Error> {
    let level = rpc::parse_thinking_level(level).map_err(Error::Usage)?;
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    env.thinking = level;
    env.updated_at = now_iso();
    save_envelope(&env)?;
    println!(
        "ok session={} thinking={} http=reasoning_effort",
        env.id, env.thinking
    );
    Ok(())
}

fn message_groups(msgs: Vec<ChatMsg>) -> Vec<Vec<ChatMsg>> {
    let mut groups: Vec<Vec<ChatMsg>> = Vec::new();
    for m in msgs {
        if m.role == "user" || groups.is_empty() {
            if m.role == "user" {
                groups.push(vec![m]);
            } else if let Some(g) = groups.last_mut() {
                g.push(m);
            } else {
                groups.push(vec![m]);
            }
        } else if let Some(g) = groups.last_mut() {
            g.push(m);
        }
    }
    groups
}

fn compact_messages(msgs: Vec<ChatMsg>, keep: usize) -> Vec<ChatMsg> {
    if keep == 0 {
        return vec![];
    }
    let groups = message_groups(msgs);
    let skip = groups.len().saturating_sub(keep);
    groups.into_iter().skip(skip).flatten().collect()
}

fn fork_messages(msgs: Vec<ChatMsg>, turn: usize) -> Vec<ChatMsg> {
    if turn == 0 {
        return vec![];
    }
    message_groups(msgs)
        .into_iter()
        .take(turn)
        .flatten()
        .collect()
}

pub(crate) struct ManualCompaction {
    pub summary: String,
    pub first_kept: String,
    pub tokens_before: usize,
    pub compacted: usize,
    pub kept: usize,
}

pub(crate) fn compact_session(
    id: &str,
    model: &str,
    thinking: &str,
    instructions: Option<&str>,
) -> Result<ManualCompaction, Error> {
    let mut env = load_execution_envelope(id)?;
    let before = env.messages.len();
    let (summary, first_kept, tokens_before) =
        compact_envelope(&mut env, model, thinking, instructions, "manual")?;
    let kept = env.messages.len().saturating_sub(1);
    Ok(ManualCompaction {
        summary,
        first_kept,
        tokens_before,
        compacted: before.saturating_sub(kept),
        kept,
    })
}

fn compact_envelope(
    env: &mut Envelope,
    model: &str,
    thinking: &str,
    custom: Option<&str>,
    reason: &str,
) -> Result<(String, String, usize), Error> {
    let session_id = env.id.clone();
    compact_envelope_with(env,reason,|messages,previous| {
        compaction::generate_summary(&session_id,messages,previous,custom,&loop_provider(),model,Some(thinking))
    })
}

fn compact_envelope_with(
    env:&mut Envelope,reason:&str,
    summarize:impl FnOnce(&[compaction::CompactionMsg],Option<&str>)->Result<String,Error>,
)->Result<(String,String,usize),Error> {
    if compact_abort_requested() {
        return Err(Error::Deny("compaction aborted".into()));
    }
    let msgs: Vec<compaction::CompactionMsg> = env
        .messages
        .iter()
        .map(|m| compaction::CompactionMsg {
            role: m.role.as_str().into(),
            text: m.text.as_str().into(),
        })
        .collect();
    if msgs.is_empty() {
        return Err(Error::Usage("nothing to compact".into()));
    }
    let tokens_before: usize = msgs.iter().map(compaction::estimate_tokens).sum();
    let cut = compaction::find_cut_point(&msgs, compaction::DEFAULT_KEEP_RECENT_TOKENS);
    if cut.first_kept_index == 0 {
        return Err(Error::Usage("nothing to compact".into()));
    }
    let mut sess = execution_session(&env.id, &env.messages)?;
    let will_retry = reason == "overflow";
    let mut activity=CompactionActivity::enter(COMPACTING.with(|slot|slot.borrow().clone()),Some(reason));
    emit_compaction_start(reason);
    let previous = sess.context_entry_refs().iter().rev()
        .find(|e| e.get("type").and_then(serde_json::Value::as_str) == Some("compaction"))
        .and_then(|e| e.get("summary").and_then(serde_json::Value::as_str)).map(str::to_owned);
    let summary = match summarize(&msgs[..cut.first_kept_index],previous.as_deref()) {
        Ok(s) => s,
        Err(e) => {
            activity.finish();
            emit_compaction_end_err(reason, compact_abort_requested(), false, Some(&e.to_string()));
            return Err(e);
        }
    };
    let commit_gate=host::ui_compaction::commit_gate();
    let mut commit_guard=commit_gate.as_ref().map(|gate|gate.lock()).transpose()?;
    if compact_abort_requested() {
        activity.finish();
        emit_compaction_end_err(reason, true, false, Some("compaction aborted"));
        return Err(Error::Deny("compaction aborted".into()));
    }
    let msg_ids = sess.context_entry_ids();
    let first_kept = msg_ids
        .get(cut.first_kept_index)
        .cloned()
        .ok_or_else(|| Error::Custody("compaction cut does not map to canonical history".into()))?;
    sess.append_compaction(&summary, &first_kept, tokens_before);
    sess.flush_with_snapshot_revision().map_err(Error::Custody)?;
    if let Some(guard)=&mut commit_guard { guard.committed(); }
    let mut kept = vec![ChatMsg {
        provider_content:None,
        role: "user".into(),
        text: session::compaction_summary_text(&summary).into(),
        ts: now_iso(),
        thinking: String::new(),
        tool_call_id: None,
        tool_calls: vec![],
        images: vec![],
    }];
    kept.extend(env.messages.drain(cut.first_kept_index..));
    env.messages = kept;
    env.updated_at = now_iso();
    save_envelope(env).map_err(|error|Error::Custody(format!(
        "compaction history committed; envelope persistence failed; reload canonical context before further work: {error}"
    )))?;
    activity.finish();
    emit_compaction_end_ok(reason, will_retry, &summary, &first_kept, tokens_before);
    Ok((summary, first_kept, tokens_before))
}

fn run_compact(id: &str, keep: usize) -> Result<(), Error> {
    if keep == 0 {
        return Err(Error::Usage("compact --keep must be >= 1".into()));
    }
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    let before = env.messages.len();
    env.messages = compact_messages(env.messages, keep);
    let mut history = canonical_session(id, &load_envelope(id)?.messages)?;
    history.replace_active_context(&env.messages.iter().map(chat_value).collect::<Vec<_>>());
    history.flush().map_err(Error::Custody)?;
    env.updated_at = now_iso();
    save_envelope(&env)?;
    println!(
        "ok session={} messages {} -> {} keep={}",
        env.id,
        before,
        env.messages.len(),
        keep
    );
    Ok(())
}

fn run_set_model(id: &str, name: &str) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    env.model = name.to_string();
    env.provider = Some(loop_provider());
    env.thinking = selected_thinking(&loop_provider(), name, &env.thinking)?;
    env.updated_at = now_iso();
    save_envelope(&env)?;
    println!("ok session={} model={}", env.id, env.model);
    Ok(())
}

fn run_fork(id: &str, turn: usize) -> Result<(), Error> {
    if turn == 0 {
        return Err(Error::Usage("fork --turn must be >= 1".into()));
    }
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    env.parent_id = id.to_string();
    env.messages = fork_messages(env.messages, turn);
    env.id = uuid::Uuid::new_v4().to_string();
    env.revision.replace(None);
    env.created_at = now_iso();
    env.updated_at = env.created_at.clone();
    if !env.title.is_empty() {
        env.title = format!("{} (fork)", env.title);
    }
    let root = sessions_root()?;
    {
        let sess = canonical_session(id, &load_envelope(id)?.messages)?;
        let users = sess.user_fork_messages();
        let entry_id = users
            .get("messages")
            .and_then(|m| m.as_array())
            .and_then(|arr| arr.get(turn.saturating_sub(1)))
            .and_then(|e| e.get("entryId"))
            .and_then(|x| x.as_str());
        if let Some(entry_id) = entry_id {
            let dest = session::jsonl_path(&root, &env.id);
            let cwd = std::env::current_dir()
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            let fork = sess
                .create_branched_session(entry_id, dest, &env.id)
                .map_err(Error::Custody)?;
            fork.restore_fork_selection(&mut env);
            let _ = cwd;
        }
    }
    save_envelope(&env)?;
    println!("{}", env.id);
    Ok(())
}

fn run_tree(id: &str) -> Result<(), Error> {
    if let Some(tree)=session::Session::tree_envelope(&runtime_root()?,id)? {
        println!("{}",serde_json::to_string_pretty(&tree)?);return Ok(());
    }
    let sess = canonical_session(id, &load_envelope(id)?.messages)?;
    println!("{}", serde_json::to_string_pretty(&sess.get_tree())?);
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct LoopSettings {
    #[serde(default="default_event_buffer_bytes")]
    event_buffer_bytes:usize,
    #[serde(default)]
    durability: durability::Policy,
    #[serde(default)]
    remote_agents: access::RemoteAgents,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remote_agents_folder: Option<PathBuf>,
    #[serde(default)]
    file_scope: access::FileScope,
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

fn default_event_buffer_bytes()->usize {16*1024*1024}
impl Default for LoopSettings {
    fn default()->Self {Self {event_buffer_bytes:default_event_buffer_bytes(),durability:Default::default(),
        remote_agents:Default::default(),remote_agents_folder:None,file_scope:Default::default(),extra:Default::default()}}
}

fn load_settings() -> Result<LoopSettings, Error> { read_settings_at(&runtime_root()?) }

fn read_settings_at(root: &Path) -> Result<LoopSettings, Error> {
    let p = root.join("settings.json");
    read_settings(&p).map_err(|error| Error::Usage(format!("{} was not read: {error}", p.display())))
}

fn read_settings(p: &Path) -> Result<LoopSettings, Error> {
    if !p.try_exists()? { return Ok(LoopSettings::default()); }
    if !p.is_file(){return Err(Error::Usage("not a regular file".into()));}
    Ok(serde_json::from_str(&fs::read_to_string(p)?)?)
}

fn loop_settings() -> LoopSettings { load_settings().unwrap_or_default() }

fn save_settings(root: &Path, s: &LoopSettings) -> Result<(), Error> {
    fs::create_dir_all(root)?;
    chmod(root, 0o700)?;
    let p = root.join("settings.json");
    atomic_file::replace(&p,|f| {
        f.write_all(serde_json::to_string_pretty(s)?.as_bytes())?;
        f.write_all(b"\n")?;
        Ok(())
    })?;
    chmod(&p, 0o600)?;
    Ok(())
}

fn host_root() -> Result<PathBuf, Error> {
    if let Some(root) = ox_native::setting("RUNTIME_ROOT").or_else(|| ox_native::setting("HOST_ROOT")) { return Ok(root.into()); }
    let home = std::env::home_dir().ok_or_else(|| Error::Custody("HOME unset".into()))?;
    Ok(ox_native::store(&home))
}

fn run_settings(key: Option<String>, value: Option<String>) -> Result<(), Error> {
    let remote = key.as_deref().is_some_and(|key| key.starts_with("remote_agents"));
    let root = if remote { host_root()? } else { runtime_root()? };
    let mut s = read_settings_at(&root)?;
    match (key.as_deref(), value.as_deref()) {
        (None, None) => {
            let host = read_settings_at(&host_root()?)?;
            s.remote_agents = host.remote_agents;
            s.remote_agents_folder = host.remote_agents_folder;
            println!("{}", serde_json::to_string_pretty(&s)?);
        }
        (Some(k), None) => {
            let v = match k {
                "event_buffer_bytes"=>s.event_buffer_bytes.to_string(),
                "remote_agents" => s.remote_agents.name().into(),
                "remote_agents_folder" => s.remote_agents_folder.as_ref().map_or_else(|| "~".into(), |path| path.display().to_string()),
                "file_scope" => s.file_scope.name().into(),
                "durability" => serde_json::to_string(&s.durability)?,
                "durability.mode" => s.durability.mode.clone(),
                "durability.flushIntervalMs" => s.durability.interval().map_or_else(|| "off".into(), |d| d.as_millis().to_string()),
                _ => return Err(Error::Usage(format!("unknown settings key {k}"))),
            };
            println!("{k}={v}");
        }
        (Some(k), Some(v)) => {
            match k {
                "durability" | "durability.mode" => s.durability.set_mode(v)?,
                "durability.flushIntervalMs" => s.durability.set_interval(v)?,
                "remote_agents" => s.remote_agents = access::RemoteAgents::parse(v)?,
                "remote_agents_folder" => s.remote_agents_folder = Some(v.into()),
                "file_scope" => s.file_scope = access::FileScope::parse(v)?,
                "event_buffer_bytes"=>{
                    s.event_buffer_bytes=v.parse().map_err(|_|Error::Usage("event_buffer_bytes must be a positive integer".into()))?;
                }
                _ => return Err(Error::Usage(format!("unknown settings key {k}"))),
            }
            save_settings(&root, &s)?;
            if k == "file_scope" {
                let host = host_root()?;
                let mut held = read_settings_at(&host)?;
                held.file_scope = s.file_scope;
                save_settings(&host, &held)?;
            }
            println!("ok {k}={v}");
            if remote { println!("for the Host at {}", root.display()); }
        }
        (None, Some(_)) => {
            return Err(Error::Usage("settings value needs a key".into()));
        }
    }
    Ok(())
}

fn run_name(id: &str, title: &str) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    env.title = title_of(title);
    env.updated_at = now_iso();
    save_envelope(&env)?;
    println!(
        "ok session={} thread={} title={} callsign={}",
        env.id, env.id, env.title, env.title
    );
    Ok(())
}

fn run_clone(id: &str) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let mut env = load_envelope(id)?;
    let source = canonical_session(id, &env.messages)?;
    env.id = uuid::Uuid::new_v4().to_string();
    env.revision.replace(None);
    env.created_at = now_iso();
    env.updated_at = env.created_at.clone();
    env.parent_id = id.to_string();
    if !env.title.is_empty() && !env.title.ends_with("(clone)") {
        env.title = format!("{} (clone)", env.title);
    }
    if let Some(leaf) = source.get_leaf_id() {
        let branch = source.create_branched_session(&leaf, session::jsonl_path(&sessions_root()?, &env.id), &env.id).map_err(Error::Custody)?;
        env.messages = history_chats(&branch);
    }
    save_envelope(&env)?;
    println!("{}", env.id);
    Ok(())
}

fn run_copy(id: &str) -> Result<(), Error> {
    let text = last_assistant(id)?;
    print!("{text}");
    if !text.ends_with('\n') {
        println!();
    }
    let _ = std::process::Command::new("pbcopy")
        .stdin(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut c| {
            if let Some(mut sin) = c.stdin.take() {
                use std::io::Write;
                sin.write_all(text.as_bytes())?;
            }
            c.wait()?;
            Ok(())
        });
    Ok(())
}

fn run_import(path: &str) -> Result<(), Error> {
    let raw = fs::read_to_string(path)?;
    let mut env: Envelope = serde_json::from_str(&raw)?;
    env.id = uuid::Uuid::new_v4().to_string();
    env.revision.replace(None);
    env.created_at = now_iso();
    env.updated_at = env.created_at.clone();
    save_envelope(&env)?;
    println!("{}", env.id);
    Ok(())
}

fn print_hotkeys() {
    println!("loop: login logout new prompt continue print rpc last read export");
    println!(
        "loop: sessions status|session name clone copy import models doctor allowlist hotkeys"
    );
    println!(
        "loop: --last resumes newest thread; missing --thread/--session on continue is exit 3"
    );
    println!("tui:  --list --read --send --print --export --doctor --last");
    println!("tui:  j/k list  enter open  i send  b back  q quit");
    println!("model-control: thinking compact model settings fork tree");
    println!("extension-split: reload skills plugins; skip: share-gist changelog");
}

#[derive(Clone)]
struct LiveLoop {
    session: Arc<Mutex<Option<String>>>,
    model: Arc<Mutex<String>>,
    provider: Arc<Mutex<String>>,
    thinking: Arc<Mutex<String>>,
    steering: Arc<Mutex<String>>,
    follow_up: Arc<Mutex<String>>,
    auto_compact: Arc<Mutex<bool>>,
    auto_retry: Arc<Mutex<bool>>,
    abort: Arc<AtomicBool>,
    #[allow(dead_code)]
    retry_abort: Arc<AtomicBool>,
    streaming: Arc<AtomicBool>,
    compacting: Arc<AtomicBool>,
    bash_abort: Arc<AtomicBool>,
    compact_abort: Arc<AtomicBool>,
}

impl LiveLoop {
    fn new(session: Option<String>, model: String, provider: String, thinking: String) -> Self {
        Self {
            session: Arc::new(Mutex::new(session)),
            model: Arc::new(Mutex::new(model)),
            provider: Arc::new(Mutex::new(provider)),
            thinking: Arc::new(Mutex::new(thinking)),
            steering: Arc::new(Mutex::new("all".into())),
            follow_up: Arc::new(Mutex::new("one-at-a-time".into())),
            auto_compact: Arc::new(Mutex::new(true)),
            auto_retry: Arc::new(Mutex::new(true)),
            abort: Arc::new(AtomicBool::new(false)),
            retry_abort: Arc::new(AtomicBool::new(false)),
            streaming: Arc::new(AtomicBool::new(false)),
            compacting: Arc::new(AtomicBool::new(false)),
            bash_abort: Arc::new(AtomicBool::new(false)),
            compact_abort: Arc::new(AtomicBool::new(false)),
        }
    }

    fn current_env(&self) -> Result<Envelope, String> {
        let id = self
            .session
            .lock()
            .expect("rpc session")
            .clone()
            .ok_or_else(|| "no session".to_string())?;
        load_envelope(&id).map_err(|e| e.to_string())
    }

    fn select_envelope(&self, env: &Envelope) {
        if let Some(provider) = &env.provider {
            *self.provider.lock().expect("rpc provider") = provider.clone();
        }
        *self.model.lock().expect("rpc model") = env.model.clone();
        *self.thinking.lock().expect("rpc thinking") = env.thinking.clone();
        *self.session.lock().expect("rpc session") = Some(env.id.clone());
    }

    fn jsonl(&self) -> Result<session::Session, String> {
        let id = self
            .session
            .lock()
            .expect("rpc session")
            .clone()
            .ok_or_else(|| "no session".to_string())?;
        if id.is_empty() {
            return Err("no session".into());
        }
        let env = self.current_env()?;
        canonical_session(&id, &env.messages).map_err(|e| e.to_string())
    }

    fn compact_selected(&self, custom: Option<&str>) -> Result<serde_json::Value, String> {
        let provider = self.provider.lock().expect("rpc provider").clone();
        let _scope = ManualCompactionScope::enter(provider, self.compact_abort.clone());
        let id = self.session.lock().expect("rpc session").clone().ok_or_else(|| "no session".to_string())?;
        let root = runtime_root().map_err(|error| error.to_string())?;
        let _lease = execution_lease::ExecutionLease::acquire_admin(&root, &id).map_err(|error| error.to_string())?;
        let mut env = load_envelope(&id).map_err(|error| error.to_string())?;
        let model = self.model.lock().expect("rpc model").clone();
        let thinking = self.thinking.lock().expect("rpc thinking").clone();
        let _activity = CompactionActivity::enter(Some(self.compacting.clone()), None);
        let (summary, first_kept, tokens_before) = compact_envelope(&mut env, &model, &thinking, custom, "manual")
            .map_err(|error| error.to_string())?;
        Ok(json!({"summary":summary,"firstKeptEntryId":first_kept,"tokensBefore":tokens_before}))
    }

    fn reset_prompt_cancellation(&self) {
        self.abort.store(false, Ordering::SeqCst);
        self.bash_abort.store(false, Ordering::SeqCst);
        self.compact_abort.store(false, Ordering::SeqCst);
        self.retry_abort.store(false, Ordering::SeqCst);
    }
}

impl rpc::Loop for LiveLoop {
    fn event_buffer_bytes(&self)->Result<usize,String> {Ok(loop_settings().event_buffer_bytes)}
    fn admit_prompt_bounded(&self,prompt:&mut rpc::PromptInput,request:&serde_json::Value)->Result<(serde_json::Value,bool),String> {
        if self.session_id().is_empty() {self.new_session()?;}
        let root=runtime_root().map_err(|e|e.to_string())?;
        rpc::admit_to_journal_bounded(&root,&self.session_id(),prompt,request)
    }

    fn admit_prompt(&self, prompt: &mut rpc::PromptInput, request: &serde_json::Value) -> Result<(serde_json::Value, bool), String> {
        if self.session_id().is_empty() {
            self.new_session()?;
        }
        let root = runtime_root().map_err(|e| e.to_string())?;
        rpc::admit_to_journal(&root, &self.session_id(), prompt, request)
    }

    fn cancel_prompts(&self, prompts: &[&rpc::PromptInput]) -> Result<(), String> {
        let inputs: Vec<_> = prompts.iter().flat_map(|p| p.admissions.iter().cloned()).collect();
        let root = runtime_root().map_err(|e| e.to_string())?;
        journal::Journal::open(&root).and_then(|mut j| j.cancel_inputs(&inputs)).map_err(|e| e.to_string())
    }

    fn get_operation(&self, session: &str, id: &str) -> Result<serde_json::Value, String> {
        let root = runtime_root().map_err(|e| e.to_string())?;
        journal::Journal::open(&root).and_then(|j| j.get_admission(&journal::AdmissionRef {
            session_id:session.into(), id:id.into(),
        })).map_err(|e| e.to_string())
    }

    fn spawn_prompt(
        &self,
        prompt: rpc::PromptInput,
        emit: rpc::Emit,
    ) -> JoinHandle<Result<String, String>> {
        let session = prompt.admissions.first().map(|a| a.session_id.clone())
            .or_else(|| self.session.lock().expect("rpc session").clone());
        let model = self.model.lock().expect("rpc model").clone();
        let provider = self.provider.lock().expect("rpc provider").clone();
        let streaming = self.streaming.clone();
        let abort = self.abort.clone();
        let slot = self.session.clone();
        let compact = *self.auto_compact.lock().expect("rpc auto compact");
        self.reset_prompt_cancellation();
        let compacting = self.compacting.clone();
        let bash_abort = self.bash_abort.clone();
        let compact_abort = self.compact_abort.clone();
        let retry_abort = self.retry_abort.clone();
        let auto_retry = *self.auto_retry.lock().expect("rpc auto retry");
        let message = prompt.text;
        let admissions = prompt.admissions;
        let event_buffer_bytes=prompt.event_buffer_bytes;
        let started_session = session.clone();
        let images: Vec<EnvImage> = prompt
            .images
            .into_iter()
            .map(|i| EnvImage {
                data: i.data.into(),
                mime_type: i.mime_type,
            })
            .collect();
        thread::spawn(move || {
            TOOL_EMIT.with(|cell| *cell.borrow_mut() = Some(emit));
            RPC_PROVIDER.with(|cell| *cell.borrow_mut() = provider);
            RPC_ABORT.with(|cell| *cell.borrow_mut() = Some(abort.clone()));
            COMPACTING.with(|cell| *cell.borrow_mut() = Some(compacting.clone()));
            COMPACT_ABORT.with(|cell| *cell.borrow_mut() = Some(compact_abort));
            AUTO_COMPACT.with(|c| c.set(compact));
            AUTO_RETRY.with(|c| c.set(auto_retry));
            RETRY_ABORT.with(|cell| *cell.borrow_mut() = Some(retry_abort));
            set_retry_base_ms(RETRY_BASE_MS_DEFAULT);
            set_prompt_images(images);
            tools::set_abort(Some(abort.clone()));
            tools::set_bash_abort(Some(bash_abort));
            streaming.store(true, Ordering::SeqCst);
            let r = panic::catch_unwind(AssertUnwindSafe(|| {
                run_admitted_prompt(
                    vec![message],
                    false,
                    session,
                    model,
                    false,
                    None,
                    true,
                    None,
                    &admissions,
                    event_buffer_bytes,
                )
            }));
            if !matches!(&r, Ok(Ok(_))) && compacting.load(Ordering::SeqCst) {
                emit_compaction_end_err("threshold", false, false, Some("compaction interrupted"));
                compacting.store(false, Ordering::SeqCst);
            }
            TOOL_EMIT.with(|cell| *cell.borrow_mut() = None);
            RPC_PROVIDER.with(|cell| cell.borrow_mut().clear());
            RPC_ABORT.with(|cell| *cell.borrow_mut() = None);
            COMPACTING.with(|cell| *cell.borrow_mut() = None);
            COMPACT_ABORT.with(|cell| *cell.borrow_mut() = None);
            RETRY_ABORT.with(|cell| *cell.borrow_mut() = None);
            set_prompt_images(Vec::new());
            tools::set_abort(None);
            tools::set_bash_abort(None);
            streaming.store(false, Ordering::SeqCst);
            if !matches!(&r,Ok(Ok(_))) && !admissions.is_empty() {
                let reason=if r.is_err() {"panic_before_claim"} else {"worker_failed_before_claim"};
                let closed=runtime_root().and_then(|root|journal::Journal::open(&root)?.reject_unclaimed(&admissions,reason));
                if let Err(cleanup)=closed {
                    let original=match &r {Ok(Err(e))=>e.to_string(),_=>"runtime panic".into()};
                    return Err(format!("{original}; unclaimed admission closure failed: {cleanup}"));
                }
            }
            match r {
                Ok(Ok(id)) => {
                    let mut selected = slot.lock().expect("rpc session");
                    if *selected == started_session {
                        *selected = Some(id.clone());
                    }
                    drop(selected);
                    last_assistant(&id).map_err(|e| e.to_string())
                }
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("runtime panic".into()),
            }
        })
    }

    fn abort(&self) {
        self.abort.store(true, Ordering::SeqCst);
        self.compact_abort.store(true, Ordering::SeqCst);
    }

    fn session_id(&self) -> String {
        self.session
            .lock()
            .expect("rpc session")
            .clone()
            .unwrap_or_default()
    }

    fn last_assistant(&self) -> Option<String> {
        self.last_assistant_checked().ok().flatten()
    }

    fn last_assistant_checked(&self)->Result<Option<String>,String> {
        let Some(id)=self.session.lock().expect("rpc session").clone() else {return Ok(None);};
        let root=runtime_root().map_err(|e|e.to_string())?;
        if let Some(text)=session::Session::last_assistant(&root,&id).map_err(|e|e.to_string())? {return Ok(text);}
        match last_assistant(&id) {
            Ok(text)=>Ok(Some(text)),
            Err(error)=>Err(error.to_string()),
        }
    }

    fn session_revision(&self) -> Result<Option<i64>, String> {
        let id=self.session_id();if id.is_empty() { return Ok(None); }
        let root=runtime_root().map_err(|e|e.to_string())?;
        if let Some(revision)=tape::canonical_revisions(&root,&id).map_err(|e|e.to_string())?.0 {return Ok(Some(revision));}
        Ok(self.current_env()?.expected_revision())
    }

    fn history_revision(&self) -> Result<Option<i64>, String> {
        let id=self.session_id();if id.is_empty() { return Ok(None); }
        let root=runtime_root().map_err(|e|e.to_string())?;
        if let Some(revision)=tape::canonical_revisions(&root,&id).map_err(|e|e.to_string())?.1 {return Ok(Some(revision));}
        Ok(self.jsonl()?.history_revision())
    }

    fn is_streaming(&self) -> bool {
        self.streaming.load(Ordering::SeqCst)
    }

    fn new_session(&self) -> Result<serde_json::Value, String> {
        let id = uuid::Uuid::new_v4().to_string();
        let env = Envelope {
            revision: Default::default(),
            provider: Some(self.provider.lock().expect("rpc provider").clone()),
            schema: SCHEMA.into(),
            id: id.clone(),
            created_at: now_iso(),
            updated_at: now_iso(),
            model: self.model.lock().expect("rpc model").clone(),
            system_prompt: String::new(),
            title: String::new(),
            thinking: self.thinking.lock().expect("rpc thinking").clone(),
            parent_id: String::new(),
            room: false,
            messages: vec![],
        };
        save_envelope(&env).map_err(|e| e.to_string())?;
        canonical_session(&id, &[]).map_err(|e| e.to_string())?.flush()?;
        *self.session.lock().expect("rpc session") = Some(id.clone());
        Ok(json!({"cancelled": false}))
    }

    fn set_model(&self, provider: &str, model_id: &str) -> Result<serde_json::Value, String> {
        let thinking = selected_thinking(provider, model_id, &self.thinking_level()).map_err(|error| error.to_string())?;
        let session_id = self.session.lock().expect("rpc session").clone();
        let _lease=if let Some(id)=&session_id {
            let root=runtime_root().map_err(|e|e.to_string())?;
            Some(execution_lease::ExecutionLease::acquire_admin(&root,id).map_err(|e|e.to_string())?)
        }else{None};
        if let Some(id) = session_id {
            if let Some((env,history_revision))=commit_control_update(&id,|env| {
                env.model=model_id.to_string();env.provider=Some(provider.to_string());env.thinking=thinking.clone();
                json!({"type":"model_change","provider":provider,"modelId":model_id,"thinkingLevel":thinking})
            }).map_err(|e|e.to_string())? {
                *self.model.lock().expect("rpc model")=model_id.to_string();
                *self.provider.lock().expect("rpc provider")=provider.to_string();
                *self.thinking.lock().expect("rpc thinking")=thinking.clone();
                project_control_update(&env,history_revision).map_err(|e|e.to_string())?;
                return Ok(json!({"provider":provider,"id":model_id,"thinkingLevel":thinking}));
            }
            let mut env = load_envelope(&id).map_err(|e| e.to_string())?;
            env.model = model_id.to_string();
            env.provider = Some(provider.to_string());
            env.thinking = thinking.clone();
            env.updated_at = now_iso();
            save_envelope(&env).map_err(|e| e.to_string())?;
            let mut sess = self.jsonl()?;
            sess.append_model_change(provider, model_id);
            sess.append_thinking_level_change(&thinking);
            sess.flush()?;
        }
        *self.model.lock().expect("rpc model") = model_id.to_string();
        *self.provider.lock().expect("rpc provider") = provider.to_string();
        *self.thinking.lock().expect("rpc thinking") = thinking.clone();
        Ok(json!({"provider": provider, "id": model_id, "thinkingLevel":thinking}))
    }

    fn compact(&self, custom: Option<&str>) -> Result<serde_json::Value, String> {
        self.compact_abort.store(false, Ordering::SeqCst);
        self.compact_selected(custom)
    }

    fn spawn_compact(&self, custom: Option<String>) -> Result<Option<rpc::CompactionTask>, String> {
        if host::worker::current().is_some() {
            return Ok(None);
        }
        self.compact_abort.store(false, Ordering::SeqCst);
        let runtime = self.clone();
        let thread = thread::Builder::new().name("ox-compaction".into())
            .spawn(move || runtime.compact_selected(custom.as_deref())).map_err(|error| error.to_string())?;
        Ok(Some(rpc::CompactionTask::new(thread, self.compact_abort.clone())))
    }

    fn thinking_level(&self) -> String {
        self.thinking.lock().expect("rpc thinking").clone()
    }

    fn set_thinking_level(&self, level: &str) -> Result<serde_json::Value, String> {
        let level = rpc::parse_thinking_level(level)?;
        let session_id = self.session.lock().expect("rpc session").clone();
        let _lease=if let Some(id)=&session_id {
            let root=runtime_root().map_err(|e|e.to_string())?;
            Some(execution_lease::ExecutionLease::acquire_admin(&root,id).map_err(|e|e.to_string())?)
        }else{None};
        if let Some(id) = session_id {
            if let Some((env,history_revision))=commit_control_update(&id,|env| {
                env.thinking=level.clone();json!({"type":"thinking_level_change","thinkingLevel":level})
            }).map_err(|e|e.to_string())? {
                *self.thinking.lock().expect("rpc thinking")=level;
                project_control_update(&env,history_revision).map_err(|e|e.to_string())?;
                return Ok(json!({}));
            }
            let mut env = load_envelope(&id).map_err(|e| e.to_string())?;
            env.thinking = level.clone();
            env.updated_at = now_iso();
            save_envelope(&env).map_err(|e| e.to_string())?;
            let mut sess = self.jsonl()?;
            sess.append_thinking_level_change(&level);
            sess.flush()?;
        }
        *self.thinking.lock().expect("rpc thinking") = level;
        Ok(json!({}))
    }

    fn available_models(&self) -> serde_json::Value {
        match models::listed() {
            Ok((rows, warnings)) => json!({"models": rows.into_iter().map(|model| {
                let mut row = json!({"provider": model.provider, "id": model.id});
                if let Some(window) = model.context_window { row["contextWindow"] = json!(window); }
                row
            }).collect::<Vec<_>>(), "catalogWarnings": warnings}),
            Err(error) => json!({"models": [], "catalogError": error.to_string()}),
        }
    }

    fn available_thinking_levels(&self) -> Result<Vec<String>, String> {
        let provider = self.provider.lock().expect("rpc provider").clone();
        let model = self.model.lock().expect("rpc model").clone();
        Ok(catalog_thinking(&provider, &model).map_err(|error| error.to_string())?
            .map(|catalog| catalog.supported_thinking_levels)
            .unwrap_or_else(|| rpc::THINKING_LEVELS.iter().map(|level| (*level).to_owned()).collect()))
    }

    fn cycle_model(&self) -> Result<serde_json::Value, String> {
        let current = self.model.lock().expect("rpc model").clone();
        let provider = self.provider.lock().expect("rpc provider").clone();
        let models = models::rows().map_err(|error| error.to_string())?;
        let i = models
            .iter()
            .position(|(p, m)| p == &provider && m == &current)
            .unwrap_or(0);
        let (next_p, next_m) = if models.is_empty() {
            (provider.as_str(), current.as_str())
        } else {
            let (p, m) = &models[(i + 1) % models.len()];
            (p.as_str(), m.as_str())
        };
        self.set_model(next_p, next_m)?;
        Ok(json!({
            "model": {"provider": next_p, "id": next_m},
            "thinkingLevel": self.thinking_level(),
            "isScoped": false
        }))
    }

    fn cycle_thinking_level(&self) -> Result<serde_json::Value, String> {
        let cur = self.thinking_level();
        let levels = self.available_thinking_levels()?;
        if levels.is_empty() { return Err("selected model has no thinking levels".into()); }
        let i = levels
            .iter()
            .position(|l| *l == cur)
            .unwrap_or(0);
        let next = &levels[(i + 1) % levels.len()];
        self.set_thinking_level(next)?;
        Ok(json!({"level": next}))
    }

    fn steering_mode(&self) -> String {
        self.steering.lock().expect("rpc steering").clone()
    }

    fn follow_up_mode(&self) -> String {
        self.follow_up.lock().expect("rpc follow_up").clone()
    }

    fn set_steering_mode(&self, mode: &str) -> Result<serde_json::Value, String> {
        match mode {
            "all" | "one-at-a-time" => {
                *self.steering.lock().expect("rpc steering") = mode.into();
                Ok(json!({}))
            }
            _ => Err("mode: all|one-at-a-time".into()),
        }
    }

    fn set_follow_up_mode(&self, mode: &str) -> Result<serde_json::Value, String> {
        match mode {
            "all" | "one-at-a-time" => {
                *self.follow_up.lock().expect("rpc follow_up") = mode.into();
                Ok(json!({}))
            }
            _ => Err("mode: all|one-at-a-time".into()),
        }
    }

    fn bash(
        &self,
        command: &str,
        exclude_from_context: bool,
        emit: &(dyn Fn(serde_json::Value) + Send + Sync),
    ) -> Result<serde_json::Value, String> {
        if self.session_id().is_empty() { self.new_session()?; }
        let id = self.session_id();
        let root=runtime_root().map_err(|e|e.to_string())?;
        let _lease=execution_lease::ExecutionLease::acquire_admin(&root,&id).map_err(|e|e.to_string())?;
        let _cwd=execution_context::CwdScope::enter(session_execution_cwd(&id).map_err(|e|e.to_string())?)
            .map_err(|e|e.to_string())?;
        let model = self.model.lock().expect("rpc model").clone();
        let thinking = self.thinking_level();
        let req = id.clone();
        let out = tools::with_session_env(tool_session_env(&id, &model, &thinking), || {
            tools::exec_bash_chunked(
                &json!({"command": command}).to_string(),
                Some(&|delta: &str| {
                    emit(json!({
                        "type": "bash_execution_update",
                        "id": req,
                        "delta": delta,
                    }));
                }),
            )
        });
        let cancelled = out.status == tools::ToolStatus::Cancelled;
        let truncated = out.text.contains("[truncated]");
        let exit_code = out.exit_code.map(i64::from);
        let result = json!({
            "output": out.display_output.as_ref().unwrap_or(&out.text),
            "exitCode": exit_code,
            "cancelled": cancelled,
            "truncated": truncated,
            "status":out.status,
            "isError":out.is_error()
        });
        {
            let mut sess = canonical_session(&id,&[]).map_err(|e|e.to_string())?;
            let mut message=session::bash_execution_message(
                command,
                &out.text,
                exit_code,
                cancelled,
                truncated,
                None,
                exclude_from_context,
            );
            if let Some(display)=&out.display_output {message["displayOutput"]=json!(display);}
            sess.append_message(message);
            sess.flush()?;
        }
        Ok(result)
    }

    fn set_auto_compaction(&self, enabled: bool) -> Result<serde_json::Value, String> {
        *self.auto_compact.lock().expect("rpc auto compact") = enabled;
        Ok(json!({}))
    }

    fn set_auto_retry(&self, enabled: bool) -> Result<serde_json::Value, String> {
        *self.auto_retry.lock().expect("rpc auto retry") = enabled;
        Ok(json!({}))
    }

    fn abort_retry(&self) -> Result<serde_json::Value, String> {
        self.retry_abort.store(true, Ordering::SeqCst);
        Ok(json!({}))
    }

    fn abort_bash(&self) {
        self.bash_abort.store(true, Ordering::SeqCst);
    }

    fn abort_compaction(&self) {
        self.compact_abort.store(true, Ordering::SeqCst);
    }

    fn is_compacting(&self) -> bool {
        self.compacting.load(Ordering::SeqCst)
    }

    fn session_name(&self) -> Option<String> {
        let title = match tape::canonical_title(&runtime_root().ok()?,&self.session_id()).ok()? {
            Some(title)=>title,
            None=>self.current_env().ok()?.title,
        };
        if title.is_empty() {
            None
        } else {
            Some(title)
        }
    }

    fn auto_compaction_enabled(&self) -> bool {
        *self.auto_compact.lock().expect("rpc auto compact")
    }

    fn session_file(&self) -> Option<String> {
        let id = self.session.lock().ok()?.clone()?;
        let root = sessions_root().ok()?;
        Some(session::jsonl_path(&root, &id).display().to_string())
    }

    fn auto_retry_enabled(&self) -> bool {
        *self.auto_retry.lock().expect("rpc auto retry")
    }

    fn retry_attempt(&self) -> u32 {
        crate::retry_attempt()
    }

    fn message_count(&self) -> usize {
        if let Ok(root)=runtime_root() {
            match session::Session::context_stats(&root,&self.session_id()) {
                Ok(Some(stats))=>return stats.messages,
                Err(_)=>return 0,
                Ok(None)=>{},
            }
        }
        self.current_env().map(|e| e.messages.len()).unwrap_or(0)
    }

    fn session_stats(&self) -> serde_json::Value {
        if let Ok(root)=runtime_root() {
            match session::Session::context_stats(&root,&self.session_id()) {
                Ok(Some(stats))=>{
                    let total=stats.chars.div_ceil(4);
                    let output=stats.output_chars.unwrap_or(0).div_ceil(4);
                    return json!({"sessionFile":self.session_file(),"sessionId":self.session_id(),
                        "userMessages":stats.users,"assistantMessages":stats.assistants,
                        "toolCalls":stats.tool_calls,"toolResults":stats.tool_results,"totalMessages":stats.messages,
                        "tokens":{"input":total.saturating_sub(output),"output":output,"cacheRead":0,"cacheWrite":0,"total":total},"cost":0});
                },
                Err(error)=>return json!({"sessionId":self.session_id(),"error":error.to_string()}),
                Ok(None)=>{},
            }
        }
        let env = self.current_env().ok();
        let msgs = env.as_ref().map(|e| e.messages.as_slice()).unwrap_or(&[]);
        let user = msgs.iter().filter(|m| m.role == "user").count();
        let assistant = msgs.iter().filter(|m| m.role == "assistant").count();
        let tool_calls: usize = msgs.iter().map(|m| m.tool_calls.len()).sum();
        let tool_results = msgs.iter().filter(|m| m.role == "tool").count();
        let (input, output, total) = token_split(msgs);
        json!({
            "sessionFile": self.session_file(),
            "sessionId": self.session_id(),
            "userMessages": user,
            "assistantMessages": assistant,
            "toolCalls": tool_calls,
            "toolResults": tool_results,
            "totalMessages": msgs.len(),
            "tokens": {"input":input,"output":output,"cacheRead":0,"cacheWrite":0,"total":total},
            "cost": 0
        })
    }

    fn export_html(&self, output_path: Option<&str>) -> Result<serde_json::Value, String> {
        let root=runtime_root().map_err(|e|e.to_string())?;
        if let Some(path)=export_html::export_canonical(&root,&self.session_id(),output_path)? {return Ok(json!({"path":path}));}
        let sess = self.jsonl()?;
        let path =
            export_html::export_session(&sess.session_data(), &self.session_id(), output_path)?;
        Ok(json!({"path": path}))
    }

    fn switch_session(
        &self,
        path: &str,
        cwd_override: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let requested = Path::new(path);
        let id = if requested.file_name().and_then(|s| s.to_str()) == Some("session.jsonl") {
            requested.parent().and_then(Path::file_name).and_then(|s| s.to_str()).unwrap_or(path)
        } else { requested.file_stem().and_then(|s| s.to_str()).unwrap_or(path) };
        let root=runtime_root().map_err(|e|e.to_string())?;
        let _custody=execution_lease::ExecutionLease::acquire_admin(&root,id).map_err(|e|e.to_string())?;
        let env = load_envelope(id).map_err(|e| e.to_string())?;
        let mut sess = canonical_session(id, &env.messages).map_err(|e| e.to_string())?;
        if let Some(cwd)=cwd_override {
            let _validated=execution_context::CwdScope::enter(cwd).map_err(|e|e.to_string())?;
            let cwd=execution_context::current_dir().map_err(|e|e.to_string())?;
            sess.set_execution_cwd(&cwd)?;
        }
        if cwd_override.is_none() {
            {
                let fallback = std::env::current_dir()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default();
                if let Some(issue) =
                    session::missing_session_cwd_issue(&sess.cwd, &fallback, Some(path))
                {
                    return Err(json!({
                        "code": "missing_session_cwd",
                        "error": session::format_missing_session_cwd_error(&issue),
                        "sessionCwd": issue.session_cwd,
                        "fallbackCwd": issue.fallback_cwd,
                        "sessionFile": path,
                    })
                    .to_string());
                }
            }
        }
        let _validated=execution_context::CwdScope::enter(&sess.cwd).map_err(|e|e.to_string())?;
        self.select_envelope(&env);
        Ok(json!({"cancelled": false}))
    }

    fn fork(&self, entry_id: &str) -> Result<serde_json::Value, String> {
        self.fork_locked(Some(entry_id))
    }

    fn clone_session(&self) -> Result<serde_json::Value, String> {
        self.fork_locked(None)?;
        Ok(json!({"cancelled": false}))
    }

    fn fork_messages(&self) -> serde_json::Value {
        match runtime_root().and_then(|root|session::Session::messages_envelope(&root,&self.session_id(),true)) {
            Ok(Some(messages))=>return messages,
            Err(error)=>return json!({"error":error.to_string()}),
            Ok(None)=>{},
        }
        match self.jsonl() {
            Ok(sess) => sess.user_fork_messages(),
            Err(_) => json!({"messages": []}),
        }
    }

    fn entries(&self, since: Option<&str>) -> Result<serde_json::Value, String> {
        let root=runtime_root().map_err(|e|e.to_string())?;
        if let Some(mut entries)=session::Session::entries_envelope(&root,&self.session_id(),since).map_err(|e|e.to_string())? {
            ui_output::page(&mut entries);return Ok(entries);
        }
        let sess = self.jsonl()?;
        let mut entries = sess.get_entries();
        if let Some(since) = since {
            let idx = entries
                .iter()
                .position(|e| e.get("id").and_then(|x| x.as_str()) == Some(since))
                .ok_or_else(|| format!("Entry not found: {since}"))?;
            entries = entries.split_off(idx + 1);
        }
        ui_output::entries(&mut entries);
        Ok(json!({"entries": entries, "leafId": sess.get_leaf_id()}))
    }

    fn tree(&self) -> serde_json::Value {
        match runtime_root().and_then(|root|session::Session::tree_envelope(&root,&self.session_id())) {
            Ok(Some(mut tree))=>{ui_output::tree(&mut tree);return tree;},
            Err(error)=>return json!({"error":error.to_string()}),
            Ok(None)=>{},
        }
        match self.jsonl() {
            Ok(sess) => {let mut tree=sess.get_tree();ui_output::tree(&mut tree);tree},
            Err(_) => json!({"tree": [], "leafId": serde_json::Value::Null}),
        }
    }

    fn history_page(&self, after: i64, limit: usize, bytes: usize) -> Result<serde_json::Value, String> {
        let root = runtime_root().map_err(|e| e.to_string())?;
        let mut page=session::Session::history_page(&root, &self.session_id(), after, limit, bytes)?;
        ui_output::page(&mut page);Ok(page)
    }

    fn set_session_name(&self, name: &str) -> Result<serde_json::Value, String> {
        let name = name.trim();
        if name.is_empty() {
            return Err("Session name cannot be empty".into());
        }
        let id=self.session_id();let root=runtime_root().map_err(|e|e.to_string())?;
        let _lease=execution_lease::ExecutionLease::acquire_admin(&root,&id).map_err(|e|e.to_string())?;
        if let Some(snapshot)=tape::load_snapshot_metadata(&root,&id).map_err(|e|e.to_string())? {
            let mut env:Envelope=serde_json::from_str(&snapshot.metadata).map_err(|e|e.to_string())?;
            if env.id!=id {return Err("invalid canonical envelope metadata".into());}
            env.committed(snapshot.revision);env.title=name.to_string();env.updated_at=now_iso();
            save_envelope_metadata_at(&env,&root,&envelope_path(&id).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
            return Ok(json!({}));
        }
        let mut env = self.current_env()?;
        env.title = name.to_string();
        env.updated_at = now_iso();
        save_envelope(&env).map_err(|e| e.to_string())?;
        Ok(json!({}))
    }

    fn messages(&self) -> serde_json::Value {
        match runtime_root().and_then(|root|session::Session::messages_envelope(&root,&self.session_id(),false)) {
            Ok(Some(messages))=>return messages,
            Err(error)=>return json!({"error":error.to_string()}),
            Ok(None)=>{},
        }
        match self.jsonl() {
            Ok(sess) => json!({"messages": sess.message_values()}),
            Err(_) => json!({"messages": []}),
        }
    }

    fn commands(&self) -> serde_json::Value {
        json!({"commands": []})
    }

    fn reload(&self) -> Result<serde_json::Value, String> {
        Ok(json!({"tools": tools::catalog_value()}))
    }
}

impl LiveLoop {
    fn fork_locked(&self,requested:Option<&str>)->Result<serde_json::Value,String> {
        use crate::rpc::Loop;
        let id=self.session_id();let root=runtime_root().map_err(|e|e.to_string())?;
        let _lease=execution_lease::ExecutionLease::acquire_admin(&root,&id).map_err(|e|e.to_string())?;
        let sess=self.jsonl()?;
        let entry_id=match requested {Some(id)=>id.to_string(),None=>sess.get_leaf_id().ok_or_else(||"Cannot clone session: no current entry selected".to_string())?};
        let entry=sess.get_entry(&entry_id).cloned().ok_or_else(||"Invalid entry ID for forking".to_string())?;
        let text=session::entry_user_text(&entry);let new_id=uuid::Uuid::new_v4().to_string();
        let branched=sess.create_branched_session(&entry_id,session::jsonl_path(&root.join("sessions"),&new_id),&new_id)?;
        let mut env=self.current_env()?;env.parent_id=env.id.clone();env.id=new_id.clone();env.revision.replace(None);
        if requested.is_some() { branched.restore_fork_selection(&mut env); }
        env.created_at=now_iso();env.updated_at=env.created_at.clone();env.messages=history_chats(&branched);
        save_envelope(&env).map_err(|e|e.to_string())?;
        self.select_envelope(&env);
        Ok(json!({"text":text,"cancelled":false}))
    }
}

fn run_rpc(session: Option<String>, last: bool, model: Option<String>) -> Result<(), Error> {
    if std::env::var("MONOLEX_RUNTIME_RPC_FIXTURE").ok().as_deref() == Some("1") {
        return rpc::serve(io::stdin(), io::stdout(), &rpc::FixtureLoop::new())
            .map_err(Error::from);
    }
    let sess = if session.is_some() || last {
        Some(resolve_session(session, last)?)
    } else {
        None
    };
    let saved = if let Some(id) = sess.as_deref() {
        let env = match tape::load_snapshot_metadata(&runtime_root()?, id)? {
            Some(snapshot) => {
                let env: Envelope = serde_json::from_str(&snapshot.metadata)?;
                if env.id != id {
                    return Err(Error::Custody("canonical envelope identity/schema mismatch".into()));
                }
                env
            }
            None => load_envelope(id)?,
        };
        Some(env)
    } else {
        None
    };
    let legacy = saved.as_ref().is_some_and(|env| env.provider.is_none());
    let named_provider = std::env::var("MONOLEX_RUNTIME_PROVIDER").ok()
        .or_else(|| saved.as_ref().and_then(|env| env.provider.clone()));
    let named_model = model.or_else(|| saved.as_ref().map(|env| env.model.clone()));
    let (default_provider, default_model) = match (&named_provider, &named_model) {
        (Some(_), Some(_)) if !legacy => None,
        _ => Some(models::default_pair()?),
    }.unzip();
    let provider = named_provider.or_else(|| default_provider.clone()).unwrap_or_default();
    let model = named_model.or(default_model).unwrap_or_default();
    let thinking = saved.as_ref().map(|env| env.thinking.as_str())
        .filter(|value| !value.is_empty()).unwrap_or("off").to_string();
    let same_saved_pair = saved.as_ref().is_some_and(|saved| saved.model == model
        && saved.provider.as_ref().or(default_provider.as_ref()) == Some(&provider) && !saved.thinking.is_empty());
    let thinking = if same_saved_pair { thinking } else { selected_thinking(&provider, &model, &thinking)? };
    let host = LiveLoop::new(sess, model, provider, thinking);
    rpc::serve(io::stdin(), io::stdout(), &host).map_err(Error::from)
}

fn run_trust() -> Result<(), Error> {
    let cwd = std::env::current_dir()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "?".into());
    println!("cwd {cwd}");
    println!("jail cwd-only for file tools; bash is a tool");
    println!(
        "niia {}",
        std::env::var("MONOLEX_RUNTIME_NIIA").unwrap_or_else(|_| "niia".into())
    );
    for t in tools::CATALOG {
        println!("tool {} kind={} argv={:?}", t.name, t.kind, t.argv);
    }
    Ok(())
}

fn run_reload() -> Result<(), Error> {
    println!("reload catalog (compiled APIs, not plugins)");
    tools::print_json();
    run_trust()?;
    Ok(())
}

fn runtime_root() -> Result<PathBuf, Error> {
    if let Some(config)=host::worker::current() {return Ok(config.root.clone());}
    let home = ox_native::home().ok_or_else(|| Error::Custody("HOME unset".into()))?;
    let override_root = ox_native::setting("RUNTIME_ROOT").map(PathBuf::from);
    Ok(data_paths::data_root(Path::new(&home), override_root.as_deref()))
}

fn sessions_root() -> Result<PathBuf, Error> {
    Ok(runtime_root()?.join("sessions"))
}

fn tool_session_env(id: &str, model: &str, thinking: &str) -> tools::SessionEnv {
    let session_file = sessions_root()
        .ok()
        .map(|root| session::jsonl_path(&root, id).display().to_string());
    tools::SessionEnv {
        session_id: id.to_string(),
        session_file,
        provider: loop_provider(),
        model: model.to_string(),
        thinking_level: if thinking.is_empty() || thinking == "off" {
            None
        } else {
            Some(thinking.to_string())
        },
        model_accepts_images: model_accepts_images(&loop_provider(), model.trim()),
    }
}

fn model_accepts_images(provider: &str, model: &str) -> bool {
    match monolex_ai::providers::catalog::catalog_model(provider, model) {
        Ok(Some(known)) => known.input.contains(&monolex_ai::models::ModelInput::Image),
        _ => model.starts_with("grok-4") || model.starts_with("grok-build"),
    }
}

fn chat_value(m: &ChatMsg) -> serde_json::Value {
    if m.role == "compaction" {
        return json!({"role":"compactionSummary","summary":m.text,"timestamp":m.ts});
    }
    let mut value=session::message_from_borrowed_parts(
        &m.role,
        &m.text,
        &m.ts,
        m.tool_call_id.as_deref(),
        m.tool_calls.iter().map(|c|(c.id.as_str(),c.name.as_str(),c.arguments.as_str())),
        m.images.iter().map(|i|(i.data.as_str(),i.mime_type.as_str())),
        &m.thinking,
    );
    if let Some(content)=&m.provider_content {value["providerContent"]=json!(content);}
    value
}

fn append_history_chat(id: &str, m: &ChatMsg, result: Option<&serde_json::Value>) -> Result<(), Error> {
    let seed = load_envelope(id)?.messages;
    let mut sess = canonical_session(id, &seed)?;
    let mut value = chat_value(m);
    if let Some(result) = result {
        value["status"] = result["status"].clone();
        value["exitCode"] = result["exitCode"].clone();
        value["isError"] = json!(result["status"] != "succeeded");
    }
    sess.append_message(value);
    sess.flush().map_err(Error::Custody)?;
    Ok(())
}

fn envelope_path(id: &str) -> Result<PathBuf, Error> {
    if id.is_empty() || id.contains('/') || id.contains('\0') || id.contains("..") {
        return Err(Error::Custody("bad session id".into()));
    }
    Ok(sessions_root()?.join(id).join("envelope.json"))
}

fn load_envelope(id: &str) -> Result<Envelope, Error> {
    let p = envelope_path(id)?;
    load_envelope_at(&runtime_root()?, id, &p)
}

fn load_execution_envelope(id: &str) -> Result<Envelope, Error> {
    load_execution_envelope_with(id,None)
}
fn load_execution_envelope_with(id:&str, view:Option<&mut history_range::Views>)->Result<Envelope,Error> {
    let root=runtime_root()?;
    let legacy=envelope_path(id)?;
    let Some(snapshot)=tape::load_snapshot_metadata(&root,id)? else {
        if let Some(view) = view { view.execution.clear(); }
        return load_envelope_at(&root,id,&legacy);
    };
    let path=session::jsonl_path(&root.join("sessions"),id);
    let chats=match view {
        Some(view)=>session::Session::execution_chats(&root,path,id,view)?,
        None=>session::Session::open_execution_canonical(&root,path,id)?.as_ref().map(history_chats),
    };
    let Some(chats)=chats else {
        return load_envelope_at(&root,id,&legacy);
    };
    let mut env:Envelope=serde_json::from_str(&snapshot.metadata)?;
    if env.id!=id {return Err(Error::Custody("canonical envelope identity/schema mismatch".into()));}
    env.messages=chats;
    env.committed(snapshot.revision);
    Ok(env)
}

fn load_envelope_at(root: &Path, id: &str, legacy_path: &Path) -> Result<Envelope, Error> {
    let history=session::Session::open_execution_canonical(root,
        session::jsonl_path(&root.join("sessions"),id),id)?;
    let snapshot=if history.is_some() {tape::load_snapshot_metadata(root,id)?}else{tape::load_snapshot(root,id)?};
    if let Some(snapshot) = snapshot {
        let mut env: Envelope = serde_json::from_str(&snapshot.metadata)?;
        if env.id != id {
            return Err(Error::Custody("canonical envelope identity/schema mismatch".into()));
        }
        env.messages = snapshot.messages;
        if let Some(history) = history {
            env.messages = history_chats(&history);
        }
        env.committed(snapshot.revision);
        return Ok(env);
    }
    let file = fs::File::open(legacy_path).map_err(|_| Error::Custody(format!("missing {id}")))?;
    let mut env: Envelope = serde_json::from_reader(io::BufReader::new(file))?;
    if env.id != id {
        return Err(Error::Custody("legacy envelope identity/schema mismatch".into()));
    }
    let tape = tape::load(root, id)?;
    if !tape.is_empty() {
        env.messages = tape;
    }
    match tape::save_snapshot(root, id, None, &serde_json::to_string(&env.metadata())?, &env.messages) {
        Ok(revision) => env.committed(revision),
        Err(Error::Conflict(_)) => return load_envelope_at(root, id, legacy_path),
        Err(e) => return Err(e),
    }
    Ok(env)
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
struct PatchRow {
    class: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    knw: Option<String>,
}

#[derive(Serialize, Deserialize, Clone)]
struct PatchFile {
    schema: String,
    thread_id: String,
    patches: Vec<PatchRow>,
}

fn parse_patch_class(class: &str) -> Result<String, Error> {
    let c = class.trim().to_ascii_lowercase();
    if c == "iff" || c == "callsign" {
        return Err(Error::Usage(
            "IFF/callsign is the callsign command, not patch wear".into(),
        ));
    }
    if PATCH_CLASSES.iter().any(|k| *k == c) {
        return Ok(c);
    }
    Err(Error::Usage(format!(
        "unknown patch class {class}; want {PATCH_CLASSES:?} (iff = callsign)"
    )))
}

fn patches_path(id: &str) -> Result<PathBuf, Error> {
    if id.is_empty() || id.contains('/') || id.contains('\0') || id.contains("..") {
        return Err(Error::Custody("bad session id".into()));
    }
    Ok(sessions_root()?.join(id).join("patches.json"))
}

fn load_patches(id: &str) -> Result<PatchFile, Error> {
    load_patches_at(&runtime_root()?,id)
}
fn load_patches_at(root:&Path,id:&str)->Result<PatchFile,Error> {
    if id.is_empty() || id.contains('/') || id.contains('\0') || id.contains("..") {return Err(Error::Custody("bad session id".into()));}
    let p=root.join("sessions").join(id).join("patches.json");
    let Some(raw)=system_prompt::read_text(&p)? else {
        return Ok(PatchFile {
            schema: PATCH_SCHEMA.into(),
            thread_id: id.into(),
            patches: vec![],
        });
    };
    let file: PatchFile = serde_json::from_str(&raw)?;
    if file.thread_id!=id {
        return Err(Error::Custody(format!("bad patch schema {}", file.schema)));
    }
    Ok(file)
}

fn save_patches(file: &PatchFile) -> Result<(), Error> {
    let dir = sessions_root()?.join(&file.thread_id);
    fs::create_dir_all(&dir)?;
    chmod(&dir, 0o700)?;
    let path = dir.join("patches.json");
    let tmp = dir.join("patches.json.tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(serde_json::to_string_pretty(file)?.as_bytes())?;
        f.write_all(b"\n")?;
    }
    chmod(&tmp, 0o600)?;
    fs::rename(&tmp, &path)?;
    chmod(&path, 0o600)?;
    Ok(())
}

fn run_patch_classes(json_out: bool) -> Result<(), Error> {
    if json_out {
        println!("{}", serde_json::to_string_pretty(&PATCH_CLASSES)?);
    } else {
        for c in PATCH_CLASSES {
            println!("{c}");
        }
        println!("iff  (use: callsign)");
    }
    Ok(())
}

fn run_patch_list(id: &str, json_out: bool) -> Result<(), Error> {
    let _ = load_envelope(id)?;
    let file = load_patches(id)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&file)?);
        return Ok(());
    }
    if file.patches.is_empty() {
        println!("(no patches)");
        return Ok(());
    }
    for p in file.patches {
        match &p.knw {
            Some(k) => println!("{}  {}  knw={}", p.class, p.name, k),
            None => println!("{}  {}", p.class, p.name),
        }
    }
    Ok(())
}

fn run_patch_wear(id: &str, class: &str, name: &str, knw: Option<String>) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let _ = load_envelope(id)?;
    let class = parse_patch_class(class)?;
    let name = title_of(name);
    if name.is_empty() {
        return Err(Error::Usage("empty patch name".into()));
    }
    if class == "skill" && !tools::known_tool(&name) {
        return Err(Error::Usage(format!("skill {name} is not a compiled tool")));
    }
    if let Some(ref k) = knw {
        surface::knw_get(k).map_err(surface::map_err)?;
    }
    let mut file = load_patches(id)?;
    file.thread_id = id.into();
    if let Some(existing) = file
        .patches
        .iter_mut()
        .find(|p| p.class == class && p.name == name)
    {
        if knw.is_some() {
            existing.knw = knw.clone();
            save_patches(&file)?;
            println!("ok thread={id} class={class} name={name} knw updated");
        } else {
            println!("ok thread={id} class={class} name={name} already");
        }
        return Ok(());
    }
    file.patches.push(PatchRow {
        class: class.clone(),
        name: name.clone(),
        knw,
    });
    save_patches(&file)?;
    println!("ok thread={id} class={class} name={name} wore");
    Ok(())
}

fn run_patch_drop(id: &str, name: &str, class: Option<&str>) -> Result<(), Error> {
    let _lease=execution_lease::ExecutionLease::acquire_admin(&runtime_root()?,id)?;
    let _ = load_envelope(id)?;
    let name = title_of(name);
    let class = match class {
        Some(c) => Some(parse_patch_class(c)?),
        None => None,
    };
    let mut file = load_patches(id)?;
    file.patches.retain(|p| {
        if p.name != name {
            return true;
        }
        match &class {
            Some(c) => p.class != *c,
            None => false,
        }
    });
    save_patches(&file)?;
    println!("ok thread={id} dropped={name}");
    Ok(())
}

fn patch_binds(id: &str) -> Result<Vec<surface::PatchBind>, Error> {
    Ok(load_patches(id)?
        .patches
        .into_iter()
        .map(|p| surface::PatchBind {
            class: p.class,
            name: p.name,
            knw: p.knw,
        })
        .collect())
}

fn turn_binds(thread: &str, as_id: Option<&str>) -> Result<Vec<surface::PatchBind>, Error> {
    let mut binds = patch_binds(thread)?;
    if let Some(a) = as_id {
        if let Ok(meta) = surface::id_get(a) {
            if !meta.home_thread.is_empty() {
                for p in patch_binds(&meta.home_thread)? {
                    let dup = binds
                        .iter()
                        .any(|b| b.class == p.class && b.name == p.name && b.knw == p.knw);
                    if !dup {
                        binds.push(p);
                    }
                }
            }
        }
    }
    Ok(binds)
}

fn load_prefix_for(
    thread: &str,
    callsign: &str,
    as_id: Option<&str>,
) -> Result<Option<String>, Error> {
    let load = surface::compose_load(thread, callsign, as_id, &turn_binds(thread, as_id)?, 4000)
        .map_err(surface::map_err)?;
    let prefix = load
        .get("prefix")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    if prefix.is_empty() {
        Ok(None)
    } else {
        Ok(Some(prefix))
    }
}

fn run_load(id: &str, as_id: Option<&str>, json_out: bool) -> Result<(), Error> {
    let env = load_envelope(id)?;
    let as_id = resolve_as(id, as_id.map(|s| s.to_string()))?;
    let load = surface::compose_load(
        id,
        &env.title,
        as_id.as_deref(),
        &turn_binds(id, as_id.as_deref())?,
        4000,
    )
    .map_err(surface::map_err)?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&load)?);
        return Ok(());
    }
    let prefix = load.get("prefix").and_then(|v| v.as_str()).unwrap_or("");
    if prefix.trim().is_empty() {
        println!("(empty load)");
    } else {
        print!("{prefix}");
        if !prefix.ends_with('\n') {
            println!();
        }
    }
    Ok(())
}

fn run_who(id: &str, as_id: Option<&str>, json_out: bool) -> Result<(), Error> {
    let env = load_envelope(id)?;
    let file = load_patches(id)?;
    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "thread_id": env.id,
                "callsign": env.title,
                "model": env.model,
                "messages": env.messages.len(),
                "as": as_id,
                "patches": file.patches,
            }))?
        );
        return Ok(());
    }
    println!("thread   {}", env.id);
    println!(
        "callsign {}",
        if env.title.is_empty() {
            "-"
        } else {
            &env.title
        }
    );
    println!("model    {}", env.model);
    println!("messages {}", env.messages.len());
    if let Some(a) = as_id {
        let m = surface::id_get(a).map_err(surface::map_err)?;
        println!("as       {} frozen={}", m.id, m.frozen);
    } else {
        println!("as       -");
    }
    if file.patches.is_empty() {
        println!("patches  (none)");
    } else {
        println!("patches");
        for p in file.patches {
            match p.knw {
                Some(k) => println!("  {}  {}  {}", p.class, p.name, k),
                None => println!("  {}  {}", p.class, p.name),
            }
        }
    }
    Ok(())
}

fn read_knw_body(body: Option<String>, file: Option<String>, stdin: bool) -> Result<String, Error> {
    if stdin {
        let mut buf = String::new();
        io::stdin().read_to_string(&mut buf)?;
        return Ok(buf);
    }
    if let Some(p) = file {
        return Ok(fs::read_to_string(p)?);
    }
    Ok(body.unwrap_or_default())
}

fn run_id(op: IdCmd) -> Result<(), Error> {
    match op {
        IdCmd::Create { name, json } => {
            let m = surface::id_create(name.as_deref().unwrap_or("")).map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&m).map_err(|e| Error::Io(e.to_string()))?
                );
            } else {
                println!("{}", m.id);
            }
            Ok(())
        }
        IdCmd::List { json } => {
            let rows = surface::id_list().map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&rows).map_err(|e| Error::Io(e.to_string()))?
                );
            } else if rows.is_empty() {
                println!("(no identities)");
            } else {
                for m in rows {
                    println!("{}  frozen={}  {}", m.id, m.frozen, m.name);
                }
            }
            Ok(())
        }
        IdCmd::Get { idt, json } => {
            let m = surface::id_get(&idt).map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&m).map_err(|e| Error::Io(e.to_string()))?
                );
            } else {
                println!("id     {}", m.id);
                println!("name   {}", m.name);
                println!("frozen {}", m.frozen);
            }
            Ok(())
        }
        IdCmd::Freeze { idt } => {
            let m = surface::id_freeze(&idt).map_err(surface::map_err)?;
            println!("ok id={} frozen=true", m.id);
            Ok(())
        }
        IdCmd::ShardPath { idt } => {
            println!(
                "{}",
                surface::id_shard_path(&idt)
                    .map_err(surface::map_err)?
                    .display()
            );
            Ok(())
        }
        IdCmd::Remember { idt, text } => {
            surface::id_remember(&idt, &text.join(" ")).map_err(surface::map_err)?;
            println!("ok id={idt} remembered");
            Ok(())
        }
        IdCmd::Home { idt } => {
            println!("{}", ensure_home(&idt)?);
            Ok(())
        }
        IdCmd::Bind { idt, session, last } => {
            resolve_session(session, last).and_then(|tid| run_mouth_bind(&tid, &idt))
        }
        IdCmd::Unbind { idt, session, last } => {
            resolve_session(session, last).and_then(|tid| run_mouth_unbind(&tid, &idt))
        }
        IdCmd::Mouths {
            session,
            last,
            json,
        } => resolve_session(session, last).and_then(|tid| run_mouth_list(&tid, json)),
    }
}

fn run_knw(op: KnwCmd) -> Result<(), Error> {
    match op {
        KnwCmd::Create {
            name,
            body,
            file,
            steward,
            json,
        } => {
            let body = read_knw_body(body, file, false)?;
            let m = surface::knw_create(
                name.as_deref().unwrap_or(""),
                &body,
                steward.as_deref().unwrap_or(""),
            )
            .map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&m).map_err(|e| Error::Io(e.to_string()))?
                );
            } else {
                println!("{}", m.id);
            }
            Ok(())
        }
        KnwCmd::List { json } => {
            let rows = surface::knw_list().map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&rows).map_err(|e| Error::Io(e.to_string()))?
                );
            } else if rows.is_empty() {
                println!("(no knowledge)");
            } else {
                for m in rows {
                    println!("{}  sealed={}  {}", m.id, m.sealed, m.name);
                }
            }
            Ok(())
        }
        KnwCmd::Get { knw, json } => {
            let m = surface::knw_get(&knw).map_err(surface::map_err)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&m).map_err(|e| Error::Io(e.to_string()))?
                );
            } else {
                println!("id     {}", m.id);
                println!("name   {}", m.name);
                println!("sealed {}", m.sealed);
            }
            Ok(())
        }
        KnwCmd::Slice { knw, budget } => {
            print!(
                "{}",
                surface::knw_slice(&knw, budget).map_err(surface::map_err)?
            );
            Ok(())
        }
        KnwCmd::Seal { knw } => {
            let m = surface::knw_seal(&knw).map_err(surface::map_err)?;
            println!("ok knw={} sealed=true", m.id);
            Ok(())
        }
        KnwCmd::Write {
            knw,
            body,
            file,
            stdin,
            as_id: _,
        } => {
            let body = read_knw_body(body, file, stdin)?;
            surface::knw_write(&knw, &body).map_err(surface::map_err)?;
            println!("ok knw={knw} wrote");
            Ok(())
        }
        KnwCmd::Globalize { knw, off } => {
            let m = surface::knw_globalize(&knw, !off).map_err(surface::map_err)?;
            println!("ok knw={} globalize={}", m.id, m.globalize);
            Ok(())
        }
    }
}

fn save_envelope(env: &Envelope) -> Result<(), Error> {
    let root = runtime_root()?;
    let path = envelope_path(&env.id)?;
    save_envelope_at(env, &root, &path)
}

fn commit_control_update(id:&str,change:impl FnOnce(&mut Envelope)->serde_json::Value)->Result<Option<(Envelope,i64)>,Error> {
    let root=runtime_root()?;
    let Some(snapshot)=tape::load_snapshot_metadata(&root,id)? else {return Ok(None);};
    let mut env:Envelope=serde_json::from_str(&snapshot.metadata)?;
    if env.id!=id {return Err(Error::Custody("invalid canonical control metadata".into()));}
    env.committed(snapshot.revision);let entry=change(&mut env);env.updated_at=now_iso();
    let metadata=serde_json::to_string_pretty(&env.metadata())?;
    let Some((revision,history_revision))=session::Session::commit_control_metadata(&root,id,&metadata,entry)? else {return Ok(None);};
    env.committed(revision);Ok(Some((env,history_revision)))
}

fn project_control_update(env:&Envelope,history_revision:i64)->Result<(),Error> {
    let root=runtime_root()?;let revision=env.expected_revision().ok_or_else(||Error::Custody("control revision missing".into()))?;
    project_envelope_metadata(&env.id,&root,&envelope_path(&env.id)?,revision)?;
    if let Err(e)=session::Session::project_canonical(&root,&env.id) {
        session::projection_failed(&env.id,history_revision,"history",&e);
    }
    Ok(())
}

fn save_envelope_at(env: &Envelope, root: &Path, path: &Path) -> Result<(), Error> {
    let metadata = serde_json::to_string_pretty(&env.metadata())?;
    let revision = tape::save_snapshot(&root, &env.id, env.expected_revision(), &metadata, &env.messages)?;
    env.committed(revision);
    project_envelope_metadata(&env.id,root,path,revision)
}

fn save_envelope_metadata_at(env:&Envelope,root:&Path,path:&Path)->Result<(),Error> {
    let metadata=serde_json::to_string_pretty(&env.metadata())?;
    let revision=tape::update_snapshot_metadata(root,&env.id,&metadata)?;
    env.committed(revision);
    project_envelope_metadata(&env.id,root,path,revision)
}

fn project_envelope_metadata(id:&str,root:&Path,path:&Path,revision:i64)->Result<(),Error> {
    if let Some(publisher)=completion::FilePublisher::current(id) {
        publisher.schedule(None,true,None);
        return Ok(());
    }
    let projection = (|| -> Result<(), Error> {
        let replaced=completion::project_metadata(root,id,path);
        atomic_file::flush(path)?;
        replaced?;
        let db = tape::path(root);
        if db.is_file() { chmod(&db, 0o600)?; }
        Ok(())
    })();
    if let Err(e) = projection {
        session::projection_failed(id, revision, "metadata", &e);
    }
    Ok(())
}

#[cfg(windows)]
fn chmod(_: &Path, _: u32) -> Result<(), Error> {
    Ok(())
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(mode);
    fs::set_permissions(path, perms)?;
    Ok(())
}

fn now_iso() -> String {
    now_ms().to_string()
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

#[derive(Debug)]
enum Error {
    Dependency(model_runtime::Readiness),
    Budget(String),
    Conflict(String),
    Cancelled(&'static str),
    Limited,
    Deny(String),
    Model(monolex_ai::ModelMessage),
    Custody(String),
    Usage(String),
    Io(String),
    Sqlite(rusqlite::Error),
    Transaction(Box<journal::transaction::Failure>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Dependency(readiness)=>write!(f,"{}",readiness.said()),
            Error::Transaction(error)=>write!(f,"{error}"),
            Error::Sqlite(error)=>write!(f,"{error}"),
            Error::Cancelled(reason) => write!(f, "{reason}"),
            Error::Limited => write!(f, "max-turns reached"),
            Error::Model(message) => write!(f, "{message}"),
            Error::Deny(s)
            | Error::Budget(s)
            | Error::Conflict(s)
            | Error::Custody(s)
            | Error::Usage(s)
            | Error::Io(s) => write!(f, "{s}"),
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e.to_string())
    }
}

impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Error::Sqlite(e)
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Io(e.to_string())
    }
}

impl From<monolex_auth::Error> for Error {
    fn from(e: monolex_auth::Error) -> Self {
        match e {
            monolex_auth::Error::Deny(s) => Error::Deny(s),
            monolex_auth::Error::Model(s) => Error::Model(s.into()),
            monolex_auth::Error::Custody(s) => Error::Custody(s),
            monolex_auth::Error::Usage(s) => Error::Usage(s),
            monolex_auth::Error::Io(s) => Error::Io(s),
            monolex_auth::Error::Limited(s) => Error::Budget(s),
        }
    }
}

impl From<monolex_ai::Error> for Error {
    fn from(e: monolex_ai::Error) -> Self {
        let network = match e.network_failure() {
            Some(monolex_ai::NetworkFailureKind::Connect
                | monolex_ai::NetworkFailureKind::Timeout
                | monolex_ai::NetworkFailureKind::ResponseRead) => true,
            _ => false,
        };
        let interrupted = matches!(&e, monolex_ai::Error::Model(message) if message.http_status().is_none()
            && ["stream ended before", "SSE ended before", "stream ended without", "stream closed without terminal marker"]
                .iter().any(|text| message.as_str().contains(text)));
        if network || interrupted {
            return Error::Dependency(model_runtime::Readiness::Waiting {
                reason: model_runtime::WaitReason::NetworkUnavailable,
                retry_after_ms: 5_000,
                detail: Some(e.to_string()),
            });
        }
        match e {
            monolex_ai::Error::Limited(s)=>Error::Budget(s),
            monolex_ai::Error::Deny(s) => Error::Deny(s),
            monolex_ai::Error::Model(s) => Error::Model(s),
            monolex_ai::Error::Custody(s) => Error::Custody(s),
            monolex_ai::Error::Usage(s) => Error::Usage(s),
            monolex_ai::Error::Io(s) => Error::Io(s),
        }
    }
}

fn exit_of(e: &Error) -> i32 {
    match e {
        Error::Model(_) | Error::Io(_) | Error::Sqlite(_) | Error::Transaction(_) => 1,
        Error::Dependency(_) | Error::Deny(_) | Error::Cancelled(_) | Error::Limited | Error::Budget(_) => 2,
        Error::Custody(_) | Error::Conflict(_) => 3,
        Error::Usage(_) => 4,
    }
}

