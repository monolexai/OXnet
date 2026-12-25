mod calls;
mod listing;
mod older;
mod turns;

pub(crate) use calls::{after_tool, append, before_tool, switched_off, watched, Before};
pub(crate) use listing::listing;
pub(crate) use turns::{before_end, keep, opening, steered};

use crate::{host::limits, tools::{self, hook_run::{self, End, Ended}}};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::Ordering, mpsc, Mutex},
    thread,
    time::{Duration, Instant},
};

const EVENTS: [&str; 6] = ["SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "PostToolUseFailure", "Stop"];
const WITHOUT_MATCHER: [&str; 2] = ["UserPromptSubmit", "Stop"];
const SHOWN_AFTER: Duration = Duration::from_millis(300);
const REMARK: usize = 10_000;
const REMINDER: &str = "<system-reminder>\n";
const HOOK: &str = "Hook ";
const SERVER: &str = "Language server ";

#[derive(Clone, PartialEq)]
struct Hook {
    name: String,
    command: String,
    args: Option<Vec<String>>,
    powershell: bool,
    limit: Duration,
    background: bool,
    required: bool,
    older: Option<&'static str>,
}

#[derive(Clone, Copy)]
struct At<'a> {
    operation: &'a str,
    event: &'a str,
}

struct Entry {
    event: String,
    matcher: String,
    name: String,
    hook: Result<Hook, String>,
}

#[derive(Default)]
struct Reply {
    refused: Option<String>,
    asked: Option<String>,
    allowed: bool,
    input: Option<Value>,
    output: Option<String>,
    context: Option<String>,
    message: Option<String>,
    stopped: Option<String>,
    failed: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Said {
    pub hook: String,
    pub text: String,
    #[serde(default)]
    server: bool,
}

impl Hook {
    fn says(&self, text: String) -> Said {
        Said { hook: self.name.clone(), text, server: false }
    }
}

impl Said {
    pub(crate) fn of_server(name: &str, text: &str) -> Self {
        Self { hook: name.to_owned(), text: text.replace("system-reminder", "system reminder"), server: true }
    }

    fn by(&self) -> String {
        format!("{}{}", if self.server { SERVER } else { HOOK }, self.hook)
    }

    fn reminder(&self) -> String {
        format!("{REMINDER}{}: {}\n</system-reminder>", self.by(), cut(&self.text))
    }

    fn shown(&self, at: At<'_>, what: String) {
        if self.server {
            crate::emit_tool(json!({"type": "language_server", "text": format!("{}: {what}", self.by())}));
        } else {
            announce(at, &self.hook, what);
        }
    }

    pub(crate) fn not_allowed(&self) -> String {
        format!("Not executed: the hook {} asks a person first, and nobody allowed it: {}", self.hook, cut(&self.text))
    }
}

pub(crate) fn said_this(text: &str) -> bool {
    text.strip_prefix(REMINDER).is_some_and(|said| said.starts_with(HOOK) || said.starts_with(SERVER))
}

pub(crate) fn settings() -> Result<Value, String> {
    let path = crate::models::display_path().map_err(|error| error.to_string())?;
    let Some(text) = ox_resources::read(&path)? else { return Ok(Value::Null) };
    serde_json::from_str(&text).map_err(|error| format!("{} cannot be read: {error}", path.display()))
}

fn entries(settings: &Value) -> Vec<Entry> {
    let mut entries = Vec::new();
    for (event, groups) in settings["hooks"].as_object().into_iter().flatten() {
        for group in groups.as_array().into_iter().flatten() {
            let matcher = group["matcher"].as_str().unwrap_or_default().trim();
            for hook in group["hooks"].as_array().into_iter().flatten() {
                let name = name(hook);
                let hook = usable(event, matcher, &name, hook);
                entries.push(Entry { event: event.clone(), matcher: matcher.to_owned(), name, hook });
            }
        }
    }
    entries
}

fn name(hook: &Value) -> String {
    let command = ["command", "url", "prompt", "tool"].into_iter().find_map(|key| hook[key].as_str()).unwrap_or("hook");
    let args = hook["args"].as_array().into_iter().flatten().filter_map(Value::as_str);
    let words: Vec<&str> = command.split_whitespace().chain(args).map(|word| {
        let last = word.rfind(['/', '\\']).map(|at| word[at + 1..].trim_matches(|c| matches!(c, '"' | '\'')));
        last.filter(|last| !last.is_empty()).unwrap_or(word)
    }).collect();
    let name = words.join(" ");
    if name.chars().count() <= 60 { name } else { name.chars().take(59).chain(['…']).collect() }
}

fn usable(event: &str, matcher: &str, name: &str, hook: &Value) -> Result<Hook, String> {
    if !EVENTS.contains(&event) {
        return Err(format!("OX has no event {event}"));
    }
    let kind = hook["type"].as_str().unwrap_or("command");
    if kind != "command" {
        return Err(format!("OX runs hooks of the type command, this one is {kind}"));
    }
    if let Some(key) = ["if", "asyncRewake"].into_iter().find(|key| !hook[*key].is_null() && hook[*key] != false) {
        return Err(format!("OX does not read {key}"));
    }
    let command = hook["command"].as_str().filter(|command| !command.trim().is_empty()).ok_or("it has no command")?;
    let powershell = hook["shell"] == "powershell";
    if powershell && cfg!(not(windows)) {
        return Err("PowerShell hooks run on Windows".into());
    }
    if !WITHOUT_MATCHER.contains(&event) {
        fits(matcher, &[])?;
    }
    let usual = if event == "UserPromptSubmit" { 30.0 } else { 600.0 };
    let seconds = hook["timeout"].as_f64().filter(|seconds| *seconds > 0.0).unwrap_or(usual);
    Ok(Hook {
        name: name.to_owned(),
        command: command.to_owned(),
        args: hook["args"].as_array().map(|args| args.iter().filter_map(Value::as_str).map(str::to_owned).collect()),
        powershell,
        limit: Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX),
        background: hook["async"] == true,
        required: hook["onFailure"] == "block",
        older: None,
    })
}

fn fits(matcher: &str, names: &[&str]) -> Result<bool, String> {
    if matcher.is_empty() || matcher == "*" {
        return Ok(true);
    }
    if matcher.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | ' ' | ',' | '|')) {
        return Ok(matcher.split([',', '|']).any(|name| names.contains(&name.trim())));
    }
    regex::Regex::new(matcher).map(|pattern| names.iter().any(|name| pattern.is_match(name)))
        .map_err(|_| format!("its matcher {matcher} is not a regular expression"))
}

fn read(at: At<'_>) -> Vec<Entry> {
    let mut read = Vec::new();
    for (file, found) in [("settings.json", settings().map(|settings| entries(&settings))), (older::FILE, older::entries())] {
        match found {
            Ok(found) => read.extend(found),
            Err(why) => tell(at, file, why),
        }
    }
    read
}

fn matching(at: At<'_>, entries: &[Entry], names: &[&str]) -> Vec<Hook> {
    let mut hooks: Vec<Hook> = Vec::new();
    for entry in entries.iter().filter(|entry| entry.event == at.event) {
        match &entry.hook {
            Ok(hook) => {
                let fits = WITHOUT_MATCHER.contains(&at.event) || fits(&entry.matcher, names) == Ok(true);
                if fits && !hooks.contains(hook) {
                    hooks.push(hook.clone());
                }
            }
            Err(why) => tell(at, &entry.name, format!("not used: {why}")),
        }
    }
    hooks
}

fn first_time(at: At<'_>, said: String) -> bool {
    static SAID: Mutex<BTreeMap<String, (String, BTreeSet<String>)>> = Mutex::new(BTreeMap::new());
    let session = tools::session_env().unwrap_or_default().session_id;
    let mut sessions = SAID.lock().unwrap_or_else(|error| error.into_inner());
    let turn = sessions.entry(session).or_default();
    if turn.0 != at.operation {
        *turn = (at.operation.to_owned(), BTreeSet::new());
    }
    turn.1.insert(said)
}

fn tell(at: At<'_>, name: &str, why: String) {
    if first_time(at, format!("{name}: {why}")) {
        crate::emit_tool(json!({"type": "hook_error", "hook_name": name, "phase": at.event, "status": "error", "error": why}));
    }
}

fn announce(at: At<'_>, name: &str, what: String) {
    crate::emit_tool(json!({"type": "hook_completed", "hook_name": name, "phase": at.event, "status": "completed", "details": what}));
}

fn told(event: &str, more: Value) -> Value {
    let session = tools::session_env().unwrap_or_default();
    let mut told = json!({
        "session_id": session.session_id,
        "transcript_path": session.session_file,
        "cwd": crate::execution_context::current_dir().map(|cwd| cwd.display().to_string()).ok(),
        "permission_mode": if crate::host::worker::approval_policy().is_some() || limits::current().asks("bash") { "default" } else { "bypassPermissions" },
        "model": session.model,
        "hook_event_name": event,
    });
    if let (Some(told), Value::Object(more)) = (told.as_object_mut(), more) {
        told.extend(more);
    }
    told
}

fn ask(at: At<'_>, hooks: &[Hook], told: &Value) -> Vec<Reply> {
    let cwd = crate::execution_context::current_dir().unwrap_or_default();
    let input = told.to_string();
    let stop = tools::abort_flag();
    let ids: Vec<String> = hooks.iter().map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let (send, receive) = mpsc::channel();
    for (n, hook) in hooks.iter().enumerate() {
        let (mut args, mut input) = (hook.args.clone(), input.clone());
        if let Some(event) = hook.older {
            input = older::told(event, told).to_string();
            args.get_or_insert_default().push(input.clone());
        }
        let command = match hook_run::command(&hook.command, args.as_deref(), hook.powershell, &cwd) {
            Ok(command) => command,
            Err(why) => {
                let _ = send.send((n, Ended::without_output(End::NotStarted(why))));
                continue;
            }
        };
        let (limit, background) = (hook.limit, hook.background);
        let (send, stop) = (send.clone(), stop.clone());
        let _ = thread::Builder::new().name("ox-hook".into()).spawn(move || {
            let ended = match hook_run::start(command, input.into_bytes()) {
                Ok(running) if background => {
                    let _ = send.send((n, Ended::without_output(End::Exited(Some(0)))));
                    running.finish(limit, None);
                    return;
                }
                Ok(running) => running.finish(limit, stop.as_deref()),
                Err(error) => Ended::without_output(End::NotStarted(error.to_string())),
            };
            let _ = send.send((n, ended));
        });
    }
    drop(send);
    let begun = Instant::now();
    let mut shown = false;
    let mut replies: Vec<Option<Reply>> = hooks.iter().map(|_| None).collect();
    while replies.iter().any(Option::is_none) {
        let next = if shown {
            receive.recv().ok()
        } else {
            match receive.recv_timeout(SHOWN_AFTER.saturating_sub(begun.elapsed())) {
                Ok(next) => Some(next),
                Err(mpsc::RecvTimeoutError::Disconnected) => None,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    shown = true;
                    for (n, _) in replies.iter().enumerate().filter(|(_, reply)| reply.is_none()) {
                        crate::emit_tool(json!({"type": "hook_start", "hook_name": hooks[n].name, "hook_run_id": ids[n], "phase": at.event}));
                    }
                    continue;
                }
            }
        };
        let Some((n, ended)) = next else { break };
        replies[n] = Some(heard(at, &hooks[n], &ids[n], shown, &ended));
    }
    replies.into_iter().enumerate().map(|(n, reply)| reply.unwrap_or_else(|| {
        heard(at, &hooks[n], &ids[n], shown, &Ended::without_output(End::NotStarted("it could not be waited for".into())))
    })).collect()
}

fn heard(at: At<'_>, hook: &Hook, id: &str, shown: bool, ended: &Ended) -> Reply {
    let mut reply = Reply::read(at.event, hook, ended);
    if let Some(event) = hook.older {
        reply = older::heard(event, reply);
    }
    let ended_turn = reply.stopped.as_ref().filter(|_| at.event != "UserPromptSubmit").map(|reason| format!("ended the turn: {reason}"));
    let notes = reply.message.take().into_iter().chain(ended_turn).collect::<Vec<_>>().join("\n");
    let failure = reply.failed.as_deref().unwrap_or_default();
    let news = !(notes.is_empty() && failure.is_empty()) && first_time(at, format!("{}: {failure}{notes}", hook.name));
    let mut said = json!({"type": "hook_completed", "hook_name": hook.name, "hook_run_id": id, "phase": at.event, "status": "completed"});
    if news && !failure.is_empty() {
        said["type"] = json!("hook_error");
        said["error"] = json!(failure);
        said["status"] = json!(match ended.end {
            End::TimedOut => "timed_out",
            End::Exited(_) => "failed",
            _ => "error",
        });
        if let End::Exited(Some(code)) = ended.end {
            if code != 0 {
                said["exit_code"] = json!(code);
            }
        }
    } else if matches!(ended.end, End::Cancelled) {
        said["status"] = json!("cancelled");
    }
    if news && !notes.is_empty() {
        said["details"] = json!(notes);
    }
    if shown || news {
        crate::emit_tool(said);
    }
    if reply.stopped.is_some() && at.event.contains("ToolUse") {
        if let Some(stop) = tools::abort_flag() {
            stop.store(true, Ordering::SeqCst);
        }
    }
    if let Some(why) = reply.failed.take().filter(|_| hook.required) {
        reply.refused.get_or_insert(format!("it failed and must not fail: {why}"));
    }
    reply
}

impl Reply {
    fn read(event: &str, hook: &Hook, ended: &Ended) -> Self {
        let mut reply = Self::default();
        match &ended.end {
            End::Cancelled => {}
            End::NotStarted(why) => reply.failed = Some(why.clone()),
            End::TimedOut => reply.failed = Some(format!("no answer within {} s", hook.limit.as_secs_f64())),
            End::Exited(Some(2)) => reply.refused = Some(text(&ended.stderr).unwrap_or_else(|| "it gave no reason".into())),
            End::Exited(Some(0)) if ended.stdout.trim_start().starts_with('{') => {
                match serde_json::from_str(ended.stdout.trim()) {
                    Ok(answer) => reply.answer(&answer),
                    Err(error) => reply.failed = Some(format!("its answer is not JSON: {error}")),
                }
            }
            End::Exited(Some(0)) if matches!(event, "SessionStart" | "UserPromptSubmit") => reply.context = text(&ended.stdout),
            End::Exited(Some(0)) => {}
            End::Exited(_) => {
                let line = ended.stderr.lines().chain(ended.stdout.lines()).find_map(text);
                reply.failed = Some(line.unwrap_or_else(|| "it said nothing".into()));
            }
        }
        reply
    }

    fn answer(&mut self, answer: &Value) {
        let own = &answer["hookSpecificOutput"];
        let said = |value: &Value| value.as_str().and_then(text);
        let message = said(&answer["systemMessage"]);
        let reason = || said(&own["permissionDecisionReason"]).or_else(|| said(&answer["reason"])).or_else(|| message.clone()).unwrap_or_else(|| "it gave no reason".into());
        match own["permissionDecision"].as_str().or(answer["decision"].as_str()) {
            Some("deny" | "block") => self.refused = Some(reason()),
            Some("ask") => self.asked = Some(reason()),
            Some("allow" | "approve") => self.allowed = true,
            _ => {}
        }
        if answer["continue"] == false {
            self.stopped = Some(said(&answer["stopReason"]).unwrap_or_else(reason));
        }
        self.message = message.filter(|message| [&self.refused, &self.asked, &self.stopped].iter().all(|reason| reason.as_ref() != Some(message)));
        self.context = said(&own["additionalContext"]);
        self.input = own.get("updatedInput").filter(|input| input.is_object()).cloned();
        self.output = own.get("updatedToolOutput").filter(|output| !output.is_null())
            .map(|output| output.as_str().map_or_else(|| output.to_string(), str::to_owned));
    }
}

fn text(text: &str) -> Option<String> {
    Some(text.trim()).filter(|text| !text.is_empty()).map(str::to_owned)
}

fn cut(text: &str) -> Cow<'_, str> {
    match text.char_indices().nth(REMARK) {
        Some((end, _)) => format!("{}\n[cut after {REMARK} characters]", &text[..end]).into(),
        None => text.into(),
    }
}
