use crate::{err, Client, Result, Sink};
use ox_wire::ui::OutboundSignal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::Write;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Document {
    pub(crate) id: String,
    pub(crate) path: String,
    pub(crate) content: String,
}

#[derive(Default)]
pub(crate) struct PlanState {
    pub(crate) enabled: bool,
    pub(crate) document: Option<Document>,
}

impl Client {
    pub(crate) fn expected_target(&self) -> Value {
        json!({
            "instanceId": self.info["boot"],
            "sessionId": self.session,
            "sessionGeneration": self.writer.as_ref().and_then(|w| w["generation"].as_u64()).unwrap_or(0)
        })
    }

    pub(crate) fn capture_plan_from_assistant(&mut self, text: &str, sink: &mut Sink) {
        if !self.plan.enabled {
            return;
        }
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        let dir = self.profile.with_extension("plans");
        if std::fs::create_dir_all(&dir).is_err() {
            return;
        }
        let id = uuid::Uuid::new_v4().to_string();
        let path = dir.join(format!("{id}.md"));
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        if let Ok(mut file) = opts.open(&path) {
            if file.write_all(trimmed.as_bytes()).and_then(|_| file.sync_all()).is_ok() {
                let doc = Document {
                    id,
                    path: path.to_string_lossy().into_owned(),
                    content: trimmed.to_owned(),
                };
                self.plan.document = Some(doc.clone());
                let _ = sink.emit(&json!({ "type": "plan_proposed", "document": doc }));
            }
        }
    }

    pub(crate) fn plan_command(&mut self, q: &Value, sink: &mut Sink) -> Result<Value> {
        let operation = q["action"].as_str().unwrap_or("status");
        let notes = q["notes"].as_str().map(str::to_owned);
        let document_id = q["documentId"].as_str();
        let expected = self.expected_target();
        if operation == "status" {
            return Ok(json!({
                "enabled": self.plan.enabled,
                "document": self.plan.document,
                "expected": expected
            }));
        }
        if matches!(operation, "refine" | "approve" | "cancel")
            && document_id.is_some_and(|id| self.plan.document.as_ref().is_none_or(|d| d.id != id))
        {
            return Err(err("the reviewed plan changed; refresh it before acting"));
        }
        match operation {
            "enter" => {
                if !self.plan.enabled {
                    self.plan.enabled = true;
                    self.plan.document = None;
                    let _ = self.apply_role_mention("@plan");
                }
            }
            "cancel" => {
                self.plan.enabled = false;
                self.plan.document = None;
            }
            "refine" | "approve" if !self.plan.enabled => {}
            "refine" | "approve" => {
                let doc = self
                    .plan
                    .document
                    .clone()
                    .ok_or_else(|| err("no proposed plan to review"))?;
                let prompt_text = if operation == "refine" {
                    notes
                        .filter(|n| !n.trim().is_empty())
                        .ok_or_else(|| err("refine needs nonempty review notes"))?
                } else {
                    format!("Execute the approved plan:\n\n{}", doc.content)
                };
                if operation == "approve" {
                    self.plan.enabled = false;
                }
                self.plan.document = None;
                self.start_with_images(&prompt_text, "prompt", &[])?;
                sink.signal(&OutboundSignal::AgentStart)?;
            }
            _ => return Err(err("plan action must be enter, status, refine, approve or cancel")),
        }
        let state = json!({
            "enabled": self.plan.enabled,
            "document": self.plan.document,
            "action": operation,
            "expected": self.expected_target()
        });
        let _ = sink.emit(&json!({
            "type": "plan_state",
            "enabled": self.plan.enabled,
            "document": self.plan.document
        }));
        Ok(state)
    }
}
