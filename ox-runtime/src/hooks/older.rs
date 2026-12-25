use super::{Entry, Hook, Reply};
use serde_json::{json, Value};
use std::time::Duration;

pub(super) const FILE: &str = "process-hooks.json";
const EVENTS: [(&str, &str, u64); 4] = [
    ("session_start", "SessionStart", 30),
    ("before_tool", "PreToolUse", 5),
    ("after_tool", "PostToolUse", 5),
    ("after_tool", "PostToolUseFailure", 5),
];

pub(super) fn entries() -> Result<Vec<Entry>, String> {
    let path = crate::system_prompt::agent_dir().join(FILE);
    let Some(text) = ox_resources::read(&path)? else { return Ok(Vec::new()) };
    let records: Vec<Value> = serde_json::from_str(&text).map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
    let mut entries = Vec::new();
    for record in &records {
        let Some((name, program)) = record["name"].as_str().zip(record["executable"].as_str()) else { continue };
        let args: Vec<String> = record["args"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned).collect();
        for (called, event, seconds) in EVENTS {
            let fits = name.strip_prefix("ext_").and_then(|rest| rest.strip_prefix(called)).is_some_and(|rest| rest.is_empty() || rest.starts_with('_'));
            if !fits {
                continue;
            }
            entries.push(Entry { event: event.to_owned(), matcher: String::new(), name: name.to_owned(), hook: Ok(Hook {
                name: name.to_owned(),
                command: program.to_owned(),
                args: Some(args.clone()),
                powershell: false,
                limit: Duration::from_secs(seconds),
                background: false,
                required: false,
                older: Some(called),
            }) });
        }
    }
    Ok(entries)
}

fn native(tool: &str) -> String {
    match tool {
        "Glob" => "find".to_owned(),
        "Bash" | "PowerShell" | "Read" | "Write" | "Edit" | "LS" | "Grep" => tool.to_lowercase(),
        own => own.to_owned(),
    }
}

pub(super) fn told(event: &str, told: &Value) -> Value {
    if event == "session_start" {
        return json!({"event": event, "source": told["source"], "sessionId": told["session_id"], "sessionFile": told["transcript_path"], "cwd": told["cwd"]});
    }
    json!({"event": event, "tool": native(told["tool_name"].as_str().unwrap_or_default()), "arguments": told["tool_input"], "result": told["tool_response"]["status"]})
}

pub(super) fn heard(event: &str, reply: Reply) -> Reply {
    Reply {
        failed: reply.failed.or(reply.refused),
        context: reply.context.filter(|_| event == "session_start"),
        ..Reply::default()
    }
}
