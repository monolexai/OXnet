use crate::{err, Client, Result, Sink};
use serde_json::{json, Value};

const PROMPT: &str = "Suggest one likely next user message based on this conversation. Return only one line, at most 500 characters. If no useful suggestion is clear, return exactly __SKIP__. Never call tools or answer the suggestion.";

#[derive(Default)]
pub(crate) struct PredictionState {
    pub(crate) override_enabled: Option<bool>,
    pub(crate) pending: Option<(String, u64)>,
}

fn clean_suggestion(text: &str) -> Option<String> {
    let text = text.trim();
    (!text.is_empty()
        && text != "__SKIP__"
        && text.chars().count() <= 500
        && !text.chars().any(char::is_control))
    .then(|| text.to_owned())
}

impl Client {
    pub(crate) fn prediction_enabled(&mut self) -> bool {
        if let Some(value) = self.prediction.override_enabled {
            return value;
        }
        self.ui_defaults_state()
            .ok()
            .and_then(|v| v["savedDefaults"]["predictionEnabled"].as_bool())
            .unwrap_or(false)
    }

    pub(crate) fn set_prediction_command(&mut self, q: &Value) -> Result<Value> {
        let enabled = q["enabled"]
            .as_bool()
            .ok_or_else(|| err("enabled must be boolean"))?;
        let persist = match q.get("persist") {
            None | Some(Value::Bool(false)) => false,
            Some(Value::Bool(true)) => true,
            _ => return Err(err("persist must be boolean")),
        };
        self.prediction.override_enabled = Some(enabled);
        if !enabled {
            self.prediction.pending = None;
        }
        if persist && self.info["common_ui"]["model_defaults"] == true {
            let writer = self.writer()?;
            let _ = self.wire.call(json!({
                "type": "set_model_defaults",
                "writer": writer,
                "change": { "kind": "prediction", "enabled": enabled }
            }));
        }
        Ok(json!({ "predictionEnabled": enabled }))
    }

    pub(crate) fn maybe_start_prediction(&mut self) {
        if self.info["common_ui"]["btw"] != true
            || self.pending.is_some()
            || self.pending_bash.is_some()
            || self.pending_compaction.is_some()
            || self.looping.active()
            || !self.steering.is_empty()
            || !self.follow_ups.is_empty()
            || !self.prediction_enabled()
        {
            return;
        }
        let Ok(writer) = self.writer() else { return };
        let gen = writer["generation"].as_u64().unwrap_or(0);
        let op = format!("pred-{}", uuid::Uuid::new_v4());
        if self
            .wire
            .call(json!({
                "type": "start_side_question",
                "writer": writer,
                "operation": op,
                "question": PROMPT
            }))
            .is_ok()
        {
            self.prediction.pending = Some((op, gen));
        }
    }

    pub(crate) fn poll_prediction(&mut self, sink: &mut Sink) -> Result<()> {
        let Some((op, gen)) = self.prediction.pending.clone() else {
            return Ok(());
        };
        if self.pending.is_some() || !self.prediction_enabled() {
            self.prediction.pending = None;
            return Ok(());
        }
        let Ok(value) = self.wire.call(json!({
            "type": "get_side_question",
            "session": self.session,
            "operation": op
        })) else {
            return Ok(());
        };
        match value["state"].as_str() {
            Some("running") => {}
            Some("completed") => {
                self.prediction.pending = None;
                if let Some(answer) = value["result"]["answer"].as_str().and_then(clean_suggestion) {
                    sink.emit(&json!({
                        "type": "prediction",
                        "text": answer,
                        "sessionGeneration": gen
                    }))?;
                }
            }
            _ => {
                self.prediction.pending = None;
            }
        }
        Ok(())
    }
}
