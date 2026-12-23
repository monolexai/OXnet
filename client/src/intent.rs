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
            | Intent::Attach
            | Intent::Probe
            | Intent::Shutdown
    )
    .then_some(intent)
}

pub fn dispatch_kind(value: &Value) -> &str {
    match payload_free(value) {
        Some(intent) => intent.kind(),
        None => value["type"].as_str().unwrap_or(""),
    }
}

