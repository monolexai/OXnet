use super::{ToolOutput, CATALOG};
use crate::host::context::Profile;
use serde_json::Value;

pub(crate) fn arguments(name: &str, raw: &str) -> Result<String, ToolOutput> {
    match crate::host::worker::context_stamp() {
        Some(stamp)=>arguments_for_stamp(name,raw,&stamp),
        None=>arguments_with_profile(name,raw,Profile::Local),
    }
}
pub(crate) fn arguments_for_stamp(name:&str,raw:&str,stamp:&crate::host::context::Stamp)->Result<String,ToolOutput>{
    descendant_arguments(name,raw,stamp)?;
    arguments_with_profile(name,raw,stamp.profile())
}
fn descendant_arguments(name:&str,raw:&str,stamp:&crate::host::context::Stamp)->Result<(),ToolOutput>{
    if name=="Task" && stamp.descendant_node(){
        let value:Value=serde_json::from_str(raw).map_err(|_|ToolOutput::denied("invalid descendant Task"))?;
        if value.get("remote").is_none(){return Err(ToolOutput::denied("remote descendant Tasks require a prepared remote destination"));}
    }
    Ok(())
}
fn arguments_with_profile(name: &str, raw: &str, profile: Profile) -> Result<String, ToolOutput> {
    if let Some(said) = serde_json::from_str(raw).ok().and_then(|value| monolex_ai::tool_arguments::unreadable(&value)) {
        return Err(ToolOutput::denied(said));
    }
    if super::native_discovery::known(name) {
        return super::native_discovery::validate(name,raw).map(|_|raw.to_owned());
    }
    if name==crate::host::ui_questions::NAME {
        crate::host::ui_questions::validate_arguments(raw)?;
        return Ok(raw.to_owned());
    }
    let local = CATALOG.iter().find(|t| t.name == name);
    static SHARED:std::sync::OnceLock<Vec<Value>>=std::sync::OnceLock::new();
    let shared = SHARED.get_or_init(ox_tool_specs::definitions).iter()
        .find(|value| value.pointer("/function/name").and_then(Value::as_str) == Some(name));
    if local.is_none() && shared.is_none() {
        return Err(ToolOutput::denied(format!(
            "denied: {name} not on allowlist"
        )));
    }
    let value: Value = serde_json::from_str(raw)
        .map_err(|_| ToolOutput::denied("invalid tool arguments: expected JSON"))?;
    if name=="Role" {serde_json::from_str::<crate::journal::roles::Request>(raw).map_err(|_|ToolOutput::denied("invalid role discovery request"))?;}
    if name == "Peer" {
        serde_json::from_str::<ox_host_wire::host::PeerRequest>(raw).map_err(|_| {
            ToolOutput::denied("invalid Peer operation or operation-specific fields")
        })?;
    }
    let mut schema: Value = match (local, shared) {
        (Some(tool), _) => serde_json::from_str(tool.parameters)
            .map_err(|_| ToolOutput::denied("invalid sealed tool schema"))?,
        (_, Some(value)) => value
            .pointer("/function/parameters")
            .cloned()
            .ok_or_else(|| ToolOutput::denied("invalid shared tool schema"))?,
        _ => unreachable!(),
    };
    if name=="Task" {
        super::role_schema(&mut schema);
        super::profile_schema(&mut schema,profile);
        if crate::journal::remote_children::machine(&value).is_some() {
            if value["kind"]=="service" || value["adapter"]=="history_search" || value.get("context").is_some_and(|v|v!="fresh")
                || ["role","limits","max_turns"].iter().any(|k|value.get(*k).is_some()) {
                return Err(ToolOutput::denied("a Task on another machine is a fresh model task; it takes name, prompt, cwd, model, thinking, tools and parallel"));
            }
        } else if let Some(selection)=value.get("remote") {
            ox_host_wire::remote::decode_request::<Value>(raw.as_bytes()).map_err(|_|ToolOutput::denied("remote Task contains duplicate, unsafe or oversized JSON"))?;
            let selected:ox_host_wire::remote_child::Selection=serde_json::from_value(selection.clone()).map_err(|_|ToolOutput::denied("invalid remote destination selection"))?;
            selected.validate().map_err(|_|ToolOutput::denied("invalid remote credit selection"))?;
            if (value["parallel"]==true && profile!=Profile::Mixed) || value["kind"]=="service" || value["adapter"]=="history_search"
                || value.get("context").is_some_and(|v|v!="fresh")
                || ["role","cwd","model","thinking","limits","max_turns"].iter().any(|k|value.get(*k).is_some()) {
                return Err(ToolOutput::denied("remote Task requires the accepted serial fresh leaf grammar"));
            }
        }
    }
    let mut effective = ox_tool_specs::normalize_arguments(name, &value);
    if name == crate::mcp::CALL {crate::mcp::unpacked(&mut effective);}
    check(&schema, &effective)
        .map_err(|reason| ToolOutput::denied(format!("invalid tool arguments: {reason}")))?;
    Ok(if effective == value { raw.to_owned() } else { effective.to_string() })
}
fn check(schema: &Value, value: &Value) -> Result<(), &'static str> {
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        if !values.contains(value) {
            return Err("value outside enum");
        }
    }
    match schema["type"].as_str() {
        Some("object") => {
            let object = value.as_object().ok_or("expected object")?;
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for key in required.iter().filter_map(Value::as_str) {
                    if !object.contains_key(key) {
                        return Err("missing required field");
                    }
                }
            }
            if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
                for (key, rule) in properties {
                    if let Some(actual) = object.get(key) {
                        check(rule, actual)?;
                    }
                }
            }
            Ok(())
        }
        Some("array") => {
            let items = value.as_array().ok_or("expected array")?;
            if let Some(rule) = schema.get("items") {
                for item in items {
                    check(rule, item)?;
                }
            }
            Ok(())
        }
        Some("string") if value.is_string() => Ok(()),
        Some("number") if value.is_number() => Ok(()),
        Some("integer")
            if value
                .as_f64()
                .is_some_and(|n| n.is_finite() && n.fract() == 0.0) =>
        {
            Ok(())
        }
        Some("boolean") if value.is_boolean() => Ok(()),
        _ => Err("type mismatch or unsupported sealed schema"),
    }
}

