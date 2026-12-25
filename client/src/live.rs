use serde_json::{json, Value};

#[derive(Default)]
pub(crate) struct Live {
    turn: u64,
    seq: u64,
    writing: bool,
    started: u64,
    updated: u64,
    content: Vec<Value>,
    tools: Vec<Value>,
}

impl Live {
    pub fn receive(&mut self, event: &Value) {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as u64);
        let assistant = event["message"]["role"] == "assistant";
        let piece = &event["assistantMessageEvent"];
        let delta = piece["delta"].as_str().unwrap_or("");
        match event["type"].as_str() {
            Some("message_start") if assistant => {
                *self = Self { turn: self.turn + 1, writing: true, started: now, ..Self::default() };
            }
            Some("message_end") if assistant => self.writing = false,
            Some("message_update") => match piece["type"].as_str() {
                Some("text_delta") => self.append("text", delta),
                Some("thinking_delta") => self.append("thinking", delta),
                Some("toolcall_start") => self.content.push(json!({"type":"toolCall","id":piece["id"],
                    "name":piece["toolName"],"arguments":""})),
                Some("toolcall_delta") => {
                    let call = self.content.iter_mut().find(|part| part["type"] == "toolCall" && part["id"] == piece["id"]);
                    if let Some(Value::String(arguments)) = call.map(|call| &mut call["arguments"]) { arguments.push_str(delta); }
                }
                _ => return,
            },
            Some("tool_execution_start") => self.tools.push(json!({"toolCallId":event["toolCallId"],
                "toolName":event["toolName"],"args":event["args"],"partial":""})),
            Some("tool_execution_update") => {
                let text = event["partialResult"]["content"].as_array().into_iter().flatten()
                    .filter_map(|part| part["text"].as_str()).collect::<Vec<_>>().join("\n");
                if let Some(tool) = self.tools.iter_mut().find(|tool| tool["toolCallId"] == event["toolCallId"]) {
                    tool["partial"] = Value::String(text);
                }
            }
            Some("tool_execution_end") => self.tools.retain(|tool| tool["toolCallId"] != event["toolCallId"]),
            _ => return,
        }
        self.seq += 1;
        self.updated = now;
    }

    fn append(&mut self, kind: &str, delta: &str) {
        match self.content.last_mut().filter(|part| part["type"] == kind) {
            Some(part) => if let Value::String(text) = &mut part[kind] { text.push_str(delta); },
            None => self.content.push(json!({"type":kind,(kind):delta})),
        }
    }

    pub fn asks(&self) -> bool {
        self.tools.iter().any(|tool| tool["toolName"] == "request_user_input")
    }

    pub fn value(&self, work: &str) -> Option<Value> {
        (self.seq > 0).then(|| json!({"turn":format!("{work}:{}",self.turn),"seq":self.seq,
            "state":if self.writing || !self.tools.is_empty() {"streaming"} else {"ended"},
            "startedAtMs":self.started,"updatedAtMs":self.updated,
            "message":{"role":"assistant","content":self.content},"tool":self.tools.last()}))
    }
}
