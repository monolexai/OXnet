use super::edit_diff::{
    apply_edits_to_normalized_content, detect_line_ending, normalize_to_lf, restore_line_endings,
    split_bom, Edit,
};
use super::path::resolve;
use super::ToolOutput;
use serde_json::Value;
use std::fs;

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

fn is_single_edit(v: &Value) -> Option<Edit> {
    let old = v.get("oldText").or_else(|| v.get("old_string"))?.as_str()?;
    let new = v.get("newText").or_else(|| v.get("new_string"))?.as_str()?;
    Some(Edit {
        old_text: old.to_string(),
        new_text: new.to_string(),
    })
}

fn prepare_edits(v: &Value) -> Result<Vec<Edit>, String> {
    let mut edits = Vec::new();
    if let Some(raw) = v.get("edits") {
        if let Some(s) = raw.as_str() {
            if let Ok(parsed) = serde_json::from_str::<Value>(s) {
                if let Some(arr) = parsed.as_array() {
                    for item in arr {
                        if let Some(e) = is_single_edit(item) {
                            edits.push(e);
                        }
                    }
                } else if let Some(e) = is_single_edit(&parsed) {
                    edits.push(e);
                }
            }
        } else if let Some(arr) = raw.as_array() {
            for item in arr {
                if let Some(e) = is_single_edit(item) {
                    edits.push(e);
                }
            }
        } else if let Some(e) = is_single_edit(raw) {
            edits.push(e);
        }
    }
    if let Some(e) = is_single_edit(v) {
        edits.push(e);
    }
    if edits.is_empty() {
        return Err(
            "Add at least one oldText and newText pair to the edits array.".into(),
        );
    }
    Ok(edits)
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(path) = v
        .get("path")
        .or_else(|| v.get("file_path"))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("edit failed: path required");
    };
    let edits = match prepare_edits(&v) {
        Ok(e) => e,
        Err(e) => return ToolOutput::failed(e),
    };
    let p = match resolve(path) {
        Ok(p) => p,
        Err(e) => return ToolOutput::denied(e),
    };
    let raw_content = match fs::read_to_string(&p) {
        Ok(s) => s,
        Err(e) => return ToolOutput::failed(format!("Could not edit file: {path}. {e}.")),
    };
    let (bom, content) = split_bom(&raw_content);
    let original_ending = detect_line_ending(content);
    let normalized = normalize_to_lf(content);
    let applied = match apply_edits_to_normalized_content(&normalized, &edits, path) {
        Ok(a) => a,
        Err(e) => return ToolOutput::failed(e),
    };
    let final_content = format!(
        "{bom}{}",
        restore_line_endings(&applied.new_content, original_ending)
    );
    match crate::rewind::write(&p, final_content.as_bytes()) {
        Ok(()) => ToolOutput::text(format!(
            "Successfully replaced {} block(s) in {path}.",
            edits.len()
        )).with_details(details(&p, path, &normalized, &applied, edits.len())),
        Err(e) => ToolOutput::failed(format!("Could not edit file: {path}. {e}.")),
    }
}

fn details(path: &std::path::Path, display: &str, normalized: &str, applied: &super::edit_diff::AppliedEditsResult, replacements: usize) -> Value {
    let fuzzy = applied.base_content != normalized;
    let display = serde_json::json!(display);
    ox_file_change::edited(path, &display, &applied.base_content, &applied.new_content, replacements, fuzzy)
        .unwrap_or_else(|_| serde_json::json!({"replacements":replacements,"usedFuzzyMatch":fuzzy,
            "fileChange":ox_file_change::omitted(path, display.as_str(),
                "Diff omitted because it exceeded the bounded display or patch limit")}))
}
