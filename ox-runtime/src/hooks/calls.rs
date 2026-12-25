use super::{ask, cut, entries, fits, matching, older, read, settings, tell, told, At, Said};
use crate::{journal::Journal, tools::{self, terminal, ToolOutput, ToolStatus}, Error};
use monolex_ai::ToolCall;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeSet, time::Duration};

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Before {
    #[serde(skip)]
    pub refused: Option<String>,
    #[serde(skip)]
    pub arguments: Option<String>,
    #[serde(default)]
    pub asked: Option<Said>,
    #[serde(default)]
    pub allowed: bool,
    #[serde(default)]
    pub remarks: Vec<Said>,
}

impl Before {
    pub(crate) fn question(&self) -> Option<bool> {
        self.asked.as_ref().map(|_| true).or(self.allowed.then_some(false))
    }
}

fn names(tool: &str, args: &Value) -> Vec<String> {
    let shown = match tool {
        "bash" => "Bash",
        terminal::NAME if terminal::types(args) => return vec!["Bash".into(), "bash".into(), tool.into()],
        "powershell" => "PowerShell",
        "todo_write" => "TodoWrite",
        "read" => "Read",
        "write" => "Write",
        "edit" => return vec!["Edit".into(), tool.into(), "MultiEdit".into()],
        "ls" => "LS",
        "find" => "Glob",
        "grep" => "Grep",
        crate::host::ui_questions::NAME => "AskUserQuestion",
        crate::mcp::CALL => return vec![crate::mcp::hooked(args).0, tool.into()],
        own => return vec![own.into()],
    };
    vec![shown.into(), tool.into()]
}

pub(crate) fn switched_off(settings: &Value, tool: &str) -> bool {
    let names = names(tool, &json!({"operation": "run"}));
    settings["disallowedTools"].as_array().into_iter().flatten().any(|off| names.iter().any(|name| off == name))
}

fn strs(names: &[String]) -> Vec<&str> {
    names.iter().map(String::as_str).collect()
}

fn input(tool: &str, args: &Value) -> Value {
    if tool == crate::mcp::CALL {
        return crate::mcp::hooked(args).1;
    }
    let mut input = args.clone();
    if let ("read" | "write" | "edit", Some(path)) = (tool, args["path"].as_str()) {
        input["file_path"] = json!(tools::resolve_path(path).map_or_else(|_| path.to_owned(), |path| path.display().to_string()));
    }
    if let ("edit", Some([only])) = (tool, args["edits"].as_array().map(Vec::as_slice)) {
        input["old_string"] = only["oldText"].clone();
        input["new_string"] = only["newText"].clone();
    }
    if tool == terminal::NAME && args["operation"] == "write" {
        input["command"] = args["input"].clone();
    }
    input
}

fn own_input(tool: &str, given: &Value, sent: &Value, mut changed: Value) -> Value {
    if tool == crate::mcp::CALL {
        return crate::mcp::rehooked(given, changed);
    }
    let Some(map) = changed.as_object_mut() else { return changed };
    if matches!(tool, "read" | "write" | "edit") {
        if let Some(path) = map.remove("file_path") {
            if path != sent["file_path"] || !map.contains_key("path") {
                map.insert("path".into(), path);
            }
        }
    }
    if tool == "edit" {
        if let (Some(old), Some(new)) = (map.remove("old_string"), map.remove("new_string")) {
            if old != sent["old_string"] || new != sent["new_string"] || !map.contains_key("edits") {
                map.insert("edits".into(), json!([{"oldText": old, "newText": new}]));
            }
        }
    }
    if tool == terminal::NAME && given["operation"] == "write" {
        if let Some(command) = map.remove("command").filter(|command| *command != sent["command"]) {
            map.insert("input".into(), command);
        }
    }
    changed
}

fn changes(given: &Value, changed: &Value) -> String {
    let keys: BTreeSet<&String> = [given, changed].into_iter().filter_map(Value::as_object).flat_map(|map| map.keys()).collect();
    let rows: Vec<String> = keys.into_iter().filter(|key| given.get(key) != changed.get(key)).map(|key| match changed.get(key) {
        None => format!("{key} left out"),
        Some(value) => {
            let value = value.to_string();
            if value.len() <= 500 { format!("{key} = {value}") } else { format!("{key} = {} characters", value.chars().count()) }
        }
    }).collect();
    format!("ran this with other arguments than you gave: {}", rows.join(", "))
}

pub(crate) fn watched(calls: &[ToolCall]) -> bool {
    settings().map(|settings| entries(&settings)).into_iter().chain(older::entries()).flatten().any(|entry| entry.event == "PreToolUse" && entry.hook.is_ok()
        && calls.iter().any(|call| fits(&entry.matcher, &strs(&names(&call.name, &serde_json::from_str(&call.arguments).unwrap_or_default()))) == Ok(true)))
}

pub(crate) fn before_tool(journal: &mut Journal, operation: &str, call: &ToolCall, effective: &str) -> Result<Before, Error> {
    if matches!(call.name.as_str(), "Task" | "Service") {
        return Ok(Before::default());
    }
    if let Some(answer) = journal.hook_answer(operation, &call.id)? {
        return Ok(serde_json::from_value(answer)?);
    }
    let at = At { operation, event: "PreToolUse" };
    let given: Value = serde_json::from_str(effective)?;
    let names = names(&call.name, &given);
    let hooks = matching(at, &read(at), &strs(&names));
    if hooks.is_empty() {
        return Ok(Before::default());
    }
    let sent = input(&call.name, &given);
    let replies = ask(at, &hooks, &told(at.event, json!({
        "tool_name": names[0], "tool_input": sent, "tool_use_id": call.id})));
    let mut before = Before::default();
    for (hook, reply) in hooks.iter().zip(replies) {
        let mut refused = reply.refused.or(reply.stopped);
        let mut allowed = reply.allowed;
        if let Some(changed) = reply.input.map(|changed| own_input(&call.name, &given, &sent, changed)).filter(|changed| *changed != given) {
            let arguments = changed.to_string();
            match tools::validate_arguments(&call.name, &arguments) {
                Ok(_) => {
                    before.remarks.push(hook.says(changes(&given, &changed)));
                    before.arguments = Some(arguments);
                }
                Err(out) => {
                    allowed = false;
                    let why = format!("its arguments cannot be used: {}", out.text);
                    if hook.required { refused.get_or_insert(why); } else { tell(at, &hook.name, why); }
                }
            }
        }
        if let Some(reason) = refused {
            before.refused.get_or_insert(format!("Not executed: the hook {} refused it: {}", hook.name, cut(&reason)));
        }
        if let Some(reason) = reply.asked {
            before.asked.get_or_insert(hook.says(reason));
        }
        before.allowed |= allowed;
        before.remarks.extend(reply.context.map(|text| hook.says(text)));
    }
    if before.refused.is_none() && (before.question().is_some() || !before.remarks.is_empty()) {
        journal.record_hook_answer(operation, &call.id, &serde_json::to_value(&before)?, before.arguments.as_deref())?;
    }
    Ok(before)
}

pub(crate) fn after_tool(operation: &str, call: &ToolCall, effective: Option<&str>, before: Vec<Said>, took: Duration, out: &mut ToolOutput) -> Vec<Said> {
    let mut remarks = before;
    let event = match out.status {
        ToolStatus::Succeeded => "PostToolUse",
        ToolStatus::Failed | ToolStatus::TimedOut => "PostToolUseFailure",
        ToolStatus::Uncertain => return Vec::new(),
        ToolStatus::Denied | ToolStatus::Cancelled => return remarks,
    };
    let at = At { operation, event };
    let given = effective.and_then(|text| serde_json::from_str(text).ok()).unwrap_or(Value::Null);
    let names = names(&call.name, &given);
    let hooks = if crate::abort_requested() { Vec::new() } else { matching(at, &read(at), &strs(&names)) };
    if !hooks.is_empty() {
        let sent = input(&call.name, &given);
        let mut response = json!({"success": !out.is_error(), "status": out.status, "text": out.text.as_str()});
        if matches!(names[0].as_str(), "Bash" | "PowerShell") {
            response["stdout"] = json!(out.text.as_str());
            response["stderr"] = json!("");
            response["interrupted"] = json!(false);
            response["exit_code"] = json!(out.exit_code);
        }
        if sent["file_path"].is_string() {
            response["filePath"] = sent["file_path"].clone();
        }
        let mut more = json!({"tool_name": names[0], "tool_input": sent, "tool_use_id": call.id,
            "tool_response": response, "duration_ms": took.as_millis() as u64});
        if out.is_error() {
            more["error"] = json!(out.text.as_str());
            more["is_interrupt"] = json!(false);
        }
        for (hook, reply) in hooks.iter().zip(ask(at, &hooks, &told(event, more))) {
            if let Some(output) = reply.output {
                let result = std::mem::replace(&mut out.text, output.into());
                out.display_output.get_or_insert(result);
            }
            remarks.extend([reply.refused, reply.stopped, reply.context].into_iter().flatten().map(|text| hook.says(text)));
        }
    }
    remarks
}

pub(crate) fn append(out: &mut ToolOutput, remarks: &[Said]) {
    if remarks.is_empty() {
        return;
    }
    let said: Vec<String> = remarks.iter().map(|remark| format!("{}: {}", remark.by(), cut(&remark.text))).collect();
    let mut shown = out.display_output.take().unwrap_or_else(|| out.text.clone());
    for (remark, said) in remarks.iter().zip(&said) {
        add(&mut out.text, &format!("\n\n{}", remark.reminder()));
        add(&mut shown, &format!("\n\n{said}"));
    }
    out.display_output = Some(shown);
    if let Some(change) = out.details.as_mut().and_then(|details| details.get_mut("fileChange")) {
        change["remarks"] = json!(said);
    }
}

fn add(text: &mut monolex_ai::InputText, more: &str) {
    let length = text.len() + more.len();
    if text.try_append(more, length).is_err() {
        *text = format!("{}{more}", text.as_str()).into();
    }
}
