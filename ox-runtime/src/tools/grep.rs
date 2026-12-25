use super::path::resolve;
use super::truncate::{
    format_size, truncate_head, truncate_line, DEFAULT_MAX_BYTES, GREP_MAX_LINE_LENGTH,
};
use super::ToolOutput;
use grep_regex::RegexMatcherBuilder;
use grep_searcher::{sinks, BinaryDetection, SearcherBuilder};
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};

const DEFAULT_LIMIT: usize = 100;

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

fn candidates(root: &Path, glob: Option<&str>, directory: bool) -> Result<Vec<PathBuf>, ignore::Error> {
    if !directory {
        return Ok(vec![root.to_owned()]);
    }
    let mut builder = ignore::WalkBuilder::new(root);
    builder.hidden(false).follow_links(false);
    if let Some(glob) = glob.filter(|glob| !glob.is_empty()) {
        let mut overrides = ignore::overrides::OverrideBuilder::new(root);
        overrides.add(glob)?;
        builder.overrides(overrides.build()?);
    }
    let mut files: Vec<PathBuf> = builder
        .build()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_some_and(|kind| kind.is_file()))
        .map(|entry| entry.into_path())
        .collect();
    files.sort();
    Ok(files)
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(pattern) = v
        .get("pattern")
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("grep failed: pattern required");
    };
    let search_dir = v.get("path").and_then(|x| x.as_str()).unwrap_or(".");
    let glob = v.get("glob").and_then(|x| x.as_str());
    let ignore_case = v
        .get("ignoreCase")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let literal = v.get("literal").and_then(|x| x.as_bool()).unwrap_or(false);
    let context = v.get("context").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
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
    let is_directory = search_path.is_dir();
    let matcher = match RegexMatcherBuilder::new()
        .case_insensitive(ignore_case)
        .fixed_strings(literal)
        .multi_line(true)
        .line_terminator(Some(b'\n'))
        .build(pattern)
    {
        Ok(matcher) => matcher,
        Err(e) => return ToolOutput::failed(format!("grep failed: {e}")),
    };
    let files = match candidates(&search_path, glob, is_directory) {
        Ok(files) => files,
        Err(e) => return ToolOutput::failed(format!("grep failed: {e}")),
    };
    let detection = if is_directory {
        BinaryDetection::quit(0)
    } else {
        BinaryDetection::convert(0)
    };
    let mut searcher = SearcherBuilder::new()
        .line_number(true)
        .binary_detection(detection)
        .build();
    let mut matches = Vec::new();
    for path in files {
        let name = path.display().to_string();
        let searched = searcher.search_path(
            &matcher,
            &path,
            sinks::Bytes(|number, _| {
                matches.push((name.clone(), number as usize));
                Ok(matches.len() <= effective_limit)
            }),
        );
        if let (Err(e), false) = (searched, is_directory) {
            return ToolOutput::failed(format!("grep failed: {e}"));
        }
        if matches.len() > effective_limit {
            break;
        }
    }
    let match_limit_reached = matches.len() > effective_limit;
    matches.truncate(effective_limit);
    if matches.is_empty() {
        return ToolOutput::text("(no matches)");
    }
    let format_path = |file_path: &str| -> String {
        if is_directory {
            let rel = std::path::Path::new(file_path)
                .strip_prefix(&search_path)
                .map(|p| p.to_string_lossy().replace('\\', "/"))
                .unwrap_or_else(|_| {
                    std::path::Path::new(file_path)
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| file_path.to_string())
                });
            rel
        } else {
            std::path::Path::new(file_path)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| file_path.to_string())
        }
    };
    let mut output_lines = Vec::new();
    let mut lines_truncated = false;
    for (file_path, line_number) in &matches {
        let relative_path = format_path(file_path);
        let Ok(file_text) = fs::read_to_string(file_path) else {
            output_lines.push(format!(
                "{relative_path}:{line_number}: (unable to read file)"
            ));
            continue;
        };
        let normalized = file_text.replace("\r\n", "\n").replace('\r', "\n");
        let file_lines: Vec<&str> = normalized.split('\n').collect();
        if file_lines.is_empty() {
            output_lines.push(format!(
                "{relative_path}:{line_number}: (unable to read file)"
            ));
            continue;
        }
        let start = if context > 0 {
            line_number.saturating_sub(context).max(1)
        } else {
            *line_number
        };
        let end = if context > 0 {
            (*line_number + context).min(file_lines.len())
        } else {
            *line_number
        };
        for current in start..=end {
            let line_text = file_lines.get(current - 1).copied().unwrap_or("");
            let (truncated_text, was) = truncate_line(line_text, GREP_MAX_LINE_LENGTH);
            if was {
                lines_truncated = true;
            }
            if current == *line_number {
                output_lines.push(format!("{relative_path}:{current}: {truncated_text}"));
            } else {
                output_lines.push(format!("{relative_path}-{current}- {truncated_text}"));
            }
        }
    }
    let raw = output_lines.join("\n");
    let truncation = truncate_head(&raw, usize::MAX, DEFAULT_MAX_BYTES);
    let mut result = truncation.content;
    let mut notices = Vec::new();
    if match_limit_reached {
        notices.push(format!(
            "{effective_limit} match limit reached. Use limit={} for more",
            effective_limit * 2
        ));
    }
    if truncation.truncated {
        notices.push(format!("{} limit reached", format_size(DEFAULT_MAX_BYTES)));
    }
    if lines_truncated {
        notices.push(format!("lines truncated to {GREP_MAX_LINE_LENGTH} chars"));
    }
    if !notices.is_empty() {
        result.push_str("\n\n[");
        result.push_str(&notices.join(". "));
        result.push(']');
    }
    ToolOutput::text(result)
}
