use crate::{err, Client, Result};
use ox_host_wire::host::MessageCounts;
use serde_json::{json, Value};

fn count_entries(entries: &[Value]) -> MessageCounts {
    let mut counts = MessageCounts::default();
    for entry in entries {
        if entry["type"] != "message" { continue; }
        let message = &entry["message"];
        let role = message["role"].as_str().unwrap_or("");
        let calls = message["content"].as_array().map_or(0, |blocks|
            blocks.iter().filter(|block| block["type"] == "toolCall").count());
        counts.add(role, calls as u64);
    }
    counts
}

fn project(session: &str, snapshot: &Value, counts: MessageCounts) -> Result<Value> {
    if snapshot["session"] != session || snapshot["history_head"]["header"]["id"] != session {
        return Err(err("statistics snapshot belongs to another session"));
    }
    let mut result = json!({"sessionId":session,
        "sessionFile":"Native host canonical history (path not reported)",
        "totalMessages":counts.total_messages,"messageCount":counts.total_messages,
        "userMessages":counts.user_messages,"assistantMessages":counts.assistant_messages,
        "toolResults":counts.tool_results,"toolCalls":counts.tool_calls,
        "historyRevision":snapshot["history_revision"],"sessionRevision":snapshot["session_revision"],
        "messageCountScope":"canonical_archive_all_branches",
        "usageAvailable":false,"usageComplete":false,"usageUnavailable":true,
        "usageUnavailableReason":"The native host does not report aggregate session usage; latest-attempt usage is separate",
        "costAvailable":false,"costComplete":false});
    if let Some(title) = snapshot["metadata"]["title"].as_str() {
        result["sessionName"] = json!(title);
    }
    Ok(result)
}

fn apply_usage(result: &mut Value, usage: &Value) {
    let Some(records) = usage["records"].as_array() else { return; };
    let totals = ox_wire::usage::totals(records.iter().map(|record| (record, true)));
    let Some(object) = result.as_object_mut() else { return; };
    object.remove("usageUnavailable");
    object.remove("usageUnavailableReason");
    for (key, value) in totals.as_object().into_iter().flatten() {
        if key == "tokens" && value.is_null() { continue; }
        object.insert(key.clone(), value.clone());
    }
    if usage["truncated"] == true {
        object.insert("usageComplete".into(), Value::Bool(false));
        object.insert("cost".into(), Value::Null);
        object.insert("costAvailable".into(), Value::Bool(false));
        object.insert("costComplete".into(), Value::Bool(false));
    }
}

impl Client {
    pub(crate) fn ui_session_stats(&mut self) -> Result<Value> {
        let usage = self.session_usage();
        let mut after = self.wire.call(json!({"type":"get_snapshot","session":self.session,"counts":true}))?;
        let counts = match serde_json::from_value(after["messageCounts"].take()) {
            Ok(counts) => counts,
            Err(_) => count_entries(&self.history()?.0),
        };
        let mut result = project(&self.session, &after, counts)?;
        if let Some(usage) = usage { apply_usage(&mut result, &usage); }
        Ok(result)
    }
    fn session_usage(&mut self) -> Option<Value> {
        let mut usage = self.wire.call(json!({"type":"get_session_usage","session":self.session})).ok()?;
        while usage["more"] == true {
            let Some(after) = usage["after"].as_i64() else { break; };
            let Ok(mut page) = self.wire.call(json!({"type":"get_session_usage","session":self.session,"after":after})) else { break; };
            let records = page["records"].take();
            if let (Some(all), Some(more)) = (usage["records"].as_array_mut(), records.as_array()) {
                all.extend(more.iter().cloned());
            }
            for key in ["more", "after", "truncated"] {
                usage[key] = page[key].take();
            }
        }
        Some(usage)
    }
}

