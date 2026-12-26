use super::path::resolve;
use super::truncate::{format_size, truncate_head, DEFAULT_MAX_BYTES};
use super::ToolOutput;
use serde_json::Value;
use std::fs;

const DEFAULT_LIMIT: usize = 500;

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let path = v.get("path").and_then(|x| x.as_str()).unwrap_or(".");
    let effective_limit = v
        .get("limit")
        .and_then(|x| x.as_u64())
        .map(|n| n as usize)
        .unwrap_or(DEFAULT_LIMIT)
        .max(1);
    let dir = match resolve(path) {
        Ok(p) => p,
        Err(e) => return ToolOutput::denied(e),
    };
    if !dir.exists() {
        return ToolOutput::failed(format!("Path not found: {}", dir.display()));
    }
    if !dir.is_dir() {
        return ToolOutput::failed(format!("Not a directory: {}", dir.display()));
    }
    let rd = match fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) => return ToolOutput::failed(format!("Cannot read directory: {e}")),
    };
    let mut entries: Vec<String> = rd
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));
    let mut results = Vec::new();
    let mut entry_limit_reached = false;
    for entry in entries {
        if results.len() >= effective_limit {
            entry_limit_reached = true;
            break;
        }
        let full = dir.join(&entry);
        let suffix = if full.is_dir() { "/" } else { "" };
        results.push(format!("{entry}{suffix}"));
    }
    if results.is_empty() {
        return ToolOutput::text("(empty directory)");
    }
    let raw_output = results.join("\n");
    let truncation = truncate_head(&raw_output, usize::MAX, DEFAULT_MAX_BYTES);
    let mut output = truncation.content;
    let mut notices = Vec::new();
    if entry_limit_reached {
        notices.push(format!(
            "{effective_limit} entries limit reached. Use limit={} for more",
            effective_limit * 2
        ));
    }
    if truncation.truncated {
        notices.push(format!("{} limit reached", format_size(DEFAULT_MAX_BYTES)));
    }
    if !notices.is_empty() {
        output.push_str("\n\n[");
        output.push_str(&notices.join(". "));
        output.push(']');
    }
    ToolOutput::text(output)
}
