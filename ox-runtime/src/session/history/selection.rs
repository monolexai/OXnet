use rusqlite::{params, Connection};
use serde_json::{json, Value};

pub(in crate::session) fn record(message: &mut Value, selection: Value) {
    if selection["provider"] == "openai-codex" {
        message["codexSelection"] = json!({"model":selection["model"],"thinking":selection["thinking"]});
    }
    message["modelSelection"] = selection;
}

pub(in crate::session) fn recover(db: &Connection, source: &str, entries: &mut [Value]) {
    let Ok(mut lookup) = db.prepare_cached(
        "WITH RECURSIVE lineage(id) AS (
             VALUES (?1) UNION SELECT COALESCE(parent.session_id,NULLIF(json_extract(h.metadata,'$.parent_id'),''))
             FROM lineage JOIN session_documents d ON d.session_id=lineage.id
             LEFT JOIN session_documents parent ON parent.session_id=json_extract(d.document,'$.header.parentSession')
             LEFT JOIN session_heads h ON h.thread_id=d.session_id)
         SELECT json_extract(o.payload,'$.provider'),json_extract(o.payload,'$.model'),json_extract(o.payload,'$.thinking')
         FROM lineage JOIN operation_history_links l ON l.session_id=lineage.id AND l.entry_id=?2
         JOIN operations o ON o.id=l.operation_id JOIN history_nodes n ON n.session_id=l.session_id AND n.id=l.entry_id
         WHERE json_extract(CAST(n.payload AS TEXT),'$.timestamp')=?3 LIMIT 1"
    ) else { return };
    for entry in entries {
        let message = &entry["message"];
        if message["role"] != "user" || message.get("modelSelection").is_some() || message.get("codexSelection").is_some() {
            continue;
        }
        if let Ok(selection) = lookup.query_row(params![source, entry["id"].as_str(), entry["timestamp"].as_str()], |row| {
            Ok(json!({"provider":row.get::<_,String>(0)?,"model":row.get::<_,String>(1)?,"thinking":row.get::<_,String>(2)?}))
        }) {
            record(&mut entry["message"], selection);
        }
    }
}

pub(in crate::session) fn at(entries: &[Value]) -> Option<(&str, &str, String)> {
    let mut destination = None;
    let mut thinking = None;
    let mut selected_input = false;
    for entry in entries {
        let message = &entry["message"];
        let (pair, level) = match entry["type"].as_str() {
            Some("model_change") => (entry["provider"].as_str().zip(entry["modelId"].as_str()), entry["thinkingLevel"].as_str()),
            Some("thinking_level_change") => (None, entry["thinkingLevel"].as_str()),
            Some("message") if message["role"] == "user" => {
                if message["steer"] == true { continue; }
                let selection = if let Some(s) = message.get("modelSelection") {
                    (s["provider"].as_str().zip(s["model"].as_str()), s["thinking"].as_str())
                } else {
                    let s = &message["codexSelection"];
                    (s["model"].as_str().map(|m| ("openai-codex", m)), s["thinking"].as_str())
                };
                selected_input = selection.0.is_some();
                selection
            }
            Some("message") if message["role"] == "assistant" && !selected_input => {
                let origin = &message["providerContent"]["origin"];
                let pair = origin["provider"].as_str().zip(origin["model"].as_str())
                    .or_else(|| message["provider"].as_str().zip(message["model"].as_str()));
                (pair, None)
            }
            _ => continue,
        };
        if pair.is_some() && pair != destination {
            destination = pair;
            thinking = None;
        }
        if level.is_some() { thinking = level; }
    }
    let (provider, model) = destination?;
    let level = thinking.filter(|value| !value.is_empty()).map(str::to_owned).unwrap_or_else(||
        crate::models::thinking(provider, model).ok().flatten().map(|(_, default)| default).unwrap_or_else(|| "off".into()));
    Some((provider, model, level))
}
