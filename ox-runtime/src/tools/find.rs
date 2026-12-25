use super::path::resolve;
use super::truncate::{format_size, truncate_head, DEFAULT_MAX_BYTES};
use super::ToolOutput;
use serde_json::Value;
use std::path::Path;

const DEFAULT_LIMIT: usize = 1000;

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

fn inside_git(dir: &Path) -> bool {
    let mut cur = dir.to_path_buf();
    loop {
        if cur.join(".git").exists() {
            return true;
        }
        if !cur.pop() {
            return false;
        }
    }
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(pattern) = v
        .get("pattern")
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("find failed: pattern required");
    };
    let search_dir = v.get("path").and_then(|x| x.as_str()).unwrap_or(".");
    let effective_limit = v
        .get("limit")
        .and_then(|x| x.as_u64())
        .map(|n| n as usize)
        .unwrap_or(DEFAULT_LIMIT)
        .max(1);
    let search_path = match resolve(search_dir) {
        Ok(p) => p,
        Err(e) => return ToolOutput::denied(e),
    };
    if !search_path.exists() {
        return ToolOutput::failed(format!("Path not found: {}", search_path.display()));
    }
    let lines = match search(pattern, &search_path, effective_limit) {
        Ok(v) => v,
        Err(e) => return ToolOutput::failed(format!("find failed: {e}")),
    };
    if lines.is_empty() {
        return ToolOutput::text("No files found matching pattern");
    }
    let result_limit_reached = lines.len() >= effective_limit;
    let raw_output = lines.join("\n");
    let truncation = truncate_head(&raw_output, usize::MAX, DEFAULT_MAX_BYTES);
    let mut result_output = truncation.content;
    let mut notices = Vec::new();
    if result_limit_reached {
        notices.push(format!(
            "{effective_limit} results limit reached. Use limit={} for more, or refine pattern",
            effective_limit * 2
        ));
    }
    if truncation.truncated {
        notices.push(format!("{} limit reached", format_size(DEFAULT_MAX_BYTES)));
    }
    if !notices.is_empty() {
        result_output.push_str("\n\n[");
        result_output.push_str(&notices.join(". "));
        result_output.push(']');
    }
    ToolOutput::text(result_output)
}

fn search(pattern: &str, dir: &Path, limit: usize) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let full_path = pattern.contains('/');
    let effective =
        if full_path && !pattern.starts_with('/') && !pattern.starts_with("**/") && pattern != "**"
        {
            format!("**/{pattern}")
        } else {
            pattern.to_owned()
        };
    let matcher = super::glob::compile(&effective)?;
    let mut builder = ignore::WalkBuilder::new(dir);
    builder
        .hidden(false)
        .follow_links(false)
        .require_git(inside_git(dir))
        .add_custom_ignore_filename(".fdignore");
    let mut results = Vec::new();
    for entry in builder.build() {
        let Ok(entry) = entry else { continue; };
        if entry.depth() == 0 {
            continue;
        }
        let candidate = if full_path {
            entry.path().as_os_str()
        } else {
            entry.file_name()
        };
        if !matcher.is_match(&ox_native::slashed(candidate)) {
            continue;
        }
        let relative = String::from_utf8_lossy(&ox_native::slashed(entry.path().strip_prefix(dir)?.as_os_str())).into_owned();
        results.push(if entry.file_type().is_some_and(|kind| kind.is_dir()) {
            relative + "/"
        } else {
            relative
        });
    }
    results.sort();
    results.truncate(limit);
    Ok(results)
}
