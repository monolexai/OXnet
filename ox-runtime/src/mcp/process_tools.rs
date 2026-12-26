use super::held;
use crate::tools::hook_run::{self, End, Ended};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::{self, BufRead, Write},
    process::{Command, Stdio},
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex},
    thread,
    time::Duration,
};

pub(super) const FILE: &str = "process-tools.json";
pub(crate) const NAME: &str = "process-tools";
const LIMIT: Duration = Duration::from_secs(120);

pub(crate) fn serve(mut args: impl Iterator<Item = OsString>) -> Result<String, String> {
    let file = args.next().ok_or("ox-runtime process-tools FILE")?;
    let text = fs::read_to_string(&file).map_err(|error| format!("{} cannot be read: {error}", file.to_string_lossy()))?;
    let records: Vec<Value> = serde_json::from_str(&text).map_err(|error| format!("{} cannot be read: {error}", file.to_string_lossy()))?;
    let running: Mutex<BTreeMap<String, Arc<AtomicBool>>> = Mutex::new(BTreeMap::new());
    thread::scope(|scope| {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            let Ok(asked) = serde_json::from_str::<Value>(&line) else { continue };
            let id = asked["id"].clone();
            match asked["method"].as_str().unwrap_or_default() {
                "notifications/cancelled" => {
                    if let Some(stop) = held(&running).get(&asked["params"]["requestId"].to_string()) {
                        stop.store(true, Ordering::SeqCst);
                    }
                }
                _ if id.is_null() => {}
                "initialize" => answer(&id, "result", json!({
                    "protocolVersion": asked["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": NAME, "version": env!("CARGO_PKG_VERSION")},
                })),
                "ping" => answer(&id, "result", json!({})),
                "tools/list" => answer(&id, "result", json!({"tools": records.iter().filter(|record| record["executable"].is_string())
                    .map(|record| json!({"name": record["name"], "description": record["description"], "inputSchema": record["parameters"]})).collect::<Vec<_>>()})),
                "tools/call" => {
                    let stop = Arc::new(AtomicBool::new(false));
                    held(&running).insert(id.to_string(), stop.clone());
                    let (records, running) = (&records, &running);
                    scope.spawn(move || {
                        answer(&id, "result", call(records, &asked["params"], &stop));
                        held(running).remove(&id.to_string());
                    });
                }
                method => answer(&id, "error", json!({"code": -32601, "message": format!("{method} is not known here")})),
            }
        }
        for stop in held(&running).values() {
            stop.store(true, Ordering::SeqCst);
        }
    });
    Ok(String::new())
}

fn answer(id: &Value, kind: &str, what: Value) {
    let mut answer = json!({"jsonrpc": "2.0", "id": id});
    answer[kind] = what;
    let mut output = io::stdout().lock();
    let _ = writeln!(output, "{answer}").and_then(|()| output.flush());
}

fn call(records: &[Value], asked: &Value, stop: &AtomicBool) -> Value {
    let said = |text: String, failed: bool| json!({"content": [{"type": "text", "text": text}], "isError": failed});
    let Some(record) = records.iter().find(|record| record["name"] == asked["name"]) else { return said(format!("There is no tool {}", asked["name"]), true) };
    let mut command = Command::new(record["executable"].as_str().unwrap_or_default());
    let arguments = asked.get("arguments").cloned().unwrap_or_else(|| json!({}));
    command.args(record["args"].as_array().into_iter().flatten().filter_map(Value::as_str)).arg(arguments.to_string())
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let Ended { end, stdout, stderr } = match hook_run::start(command, Vec::new()) {
        Ok(running) => running.finish(LIMIT, Some(stop)),
        Err(error) => return said(format!("It was not started: {error}"), true),
    };
    let mut text = [stdout, stderr].into_iter().filter(|part| !part.is_empty()).collect::<Vec<_>>().join("\n");
    let failed = match end {
        End::Exited(Some(0)) => None,
        End::Exited(Some(code)) => Some(format!("It ended with exit code {code}")),
        End::Exited(None) => Some("It was ended".to_owned()),
        End::TimedOut => Some(format!("It did not end within {} s", LIMIT.as_secs())),
        End::Cancelled => Some("It was stopped".to_owned()),
        End::NotStarted(why) => Some(why),
    };
    if let Some(why) = &failed {
        text = [text.trim_end(), why].into_iter().filter(|part| !part.is_empty()).collect::<Vec<_>>().join("\n");
    }
    said(text, failed.is_some())
}
