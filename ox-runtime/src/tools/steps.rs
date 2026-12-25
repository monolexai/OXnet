use super::ToolOutput;
use serde_json::Value;

pub(super) const NAME: &str = "todo_write";

pub(super) fn execute(raw: &str) -> ToolOutput {
    let asked: Value = serde_json::from_str(raw).unwrap_or_default();
    let steps = asked["todos"].as_array().map(Vec::as_slice).unwrap_or_default();
    let count = |status: &str| steps.iter().filter(|step| step["status"] == status).count();
    ToolOutput::text(format!("{} completed, {} in progress, {} pending", count("completed"), count("in_progress"), count("pending")))
}
