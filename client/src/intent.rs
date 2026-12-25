use ox_wire::ui::Intent;
use serde_json::Value;

pub fn payload_free(value: &Value) -> Option<Intent> {
    let Ok(Some(intent)) = Intent::parse(value) else {
        return None;
    };
    matches!(
        intent,
        Intent::Abort
            | Intent::GetState
            | Intent::GetSnapshot
            | Intent::GetTree
            | Intent::GetForkMessages
            | Intent::GetAvailableModels { .. }
            | Intent::GetAvailableThinkingLevels
            | Intent::CycleThinkingLevel
            | Intent::GetSessionStats
            | Intent::GetSkills
            | Intent::GetTemplates
            | Intent::Attach { .. }
            | Intent::Probe
            | Intent::Shutdown
    )
    .then_some(intent)
}

pub fn asks_for_a_host(kind: &str) -> bool {
    matches!(kind, "prompt" | "steer" | "follow_up" | "submit_queued" | "retry" | "bash" | "btw" | "compact" | "loop"
        | "execution_decision" | "resume_admission" | "new_session" | "switch_session" | "fork" | "navigate_tree"
        | "clone" | "rewind" | "rewind_exact" | "set_model" | "set_thinking_level" | "set_model_thinking_level"
        | "cycle_model" | "cycle_thinking_level")
}

pub fn dispatch_kind(value: &Value) -> &str {
    match payload_free(value) {
        Some(intent) => intent.kind(),
        None => value["type"].as_str().unwrap_or(""),
    }
}

