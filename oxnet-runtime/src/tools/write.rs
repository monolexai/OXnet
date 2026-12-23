use super::path::resolve;
use super::ToolOutput;
use serde_json::{json, Value};
use std::path::Path;

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

enum Prior {
    New,
    Text(String),
    Unreadable,
}

fn prior(path: &Path) -> Prior {
    match std::fs::read_to_string(path) {
        Ok(text) => Prior::Text(text),
        Err(_) if path.exists() => Prior::Unreadable,
        Err(_) => Prior::New,
    }
}

fn details(path: &Path, display: &str, prior: Prior, content: &str) -> Value {
    let change = match prior {
        Prior::New => ox_file_change::added(path, &json!(display), content),
        Prior::Text(old) => ox_file_change::updated(path, Some(display), &old, content),
        Prior::Unreadable => ox_file_change::omitted(path, Some(display), ox_file_change::PRIOR_UNREADABLE),
    };
    json!({"bytes":content.len(),"fileChange":change})
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(path) = v
        .get("path")
        .or_else(|| v.get("file_path"))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("write failed: path required");
    };
    let Some(content) = v.get("content").and_then(|x| x.as_str()) else {
        return ToolOutput::failed("write failed: content required");
    };
    let p = match resolve(path) {
        Ok(p) => p,
        Err(e) => return ToolOutput::denied(e),
    };
    let before = prior(&p);
    match crate::rewind::write(&p, content.as_bytes()) {
        Ok(()) => ToolOutput::text(format!(
            "Successfully wrote {} bytes to {path}",
            content.len()
        )).with_details(details(&p, path, before, content)),
        Err(e) => ToolOutput::failed(format!("write failed: {e}")),
    }
}
