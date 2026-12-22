use monolex_ai::ToolCall;
use std::collections::HashMap;

pub fn normalize(calls: Vec<ToolCall>) -> Result<Vec<ToolCall>, String> {
    let mut seen: HashMap<String, (String, serde_json::Value)> = HashMap::new();
    let mut normalized = Vec::new();
    for call in calls {
        if call.id.is_empty() || call.name.is_empty() {
            return Err("tool call requires a nonempty ID and name".into());
        }
        if call.id.len()>oxv1_kernel::MAX_REPLAY_ID_BYTES {return Err("tool call ID exceeds replay bound".into());}
        let args: serde_json::Value = serde_json::from_str(&call.arguments)
            .map_err(|_| "tool call arguments are not complete JSON".to_string())?;
        if let Some((name, previous_args)) = seen.get(&call.id) {
            if name != &call.name || previous_args != &args {
                return Err(
                    "conflicting tool calls share an ID; batch rejected before execution".into(),
                );
            }
            continue;
        }
        seen.insert(call.id.clone(), (call.name.clone(), args));
        normalized.push(call);
    }
    Ok(normalized)
}

