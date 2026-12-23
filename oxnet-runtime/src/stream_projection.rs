use monolex_ai::{AssistantTurn, StreamEvent};
use serde_json::{json, Value};

pub(crate) struct Projection<'a> {
    step: &'a str,
    attempt: &'a str,
    seq: u64,
    thinking: bool,
    tools: Vec<String>,
}

impl<'a> Projection<'a> {
    pub fn new(step: &'a str, attempt: &'a str) -> Self {
        Self {
            step,
            attempt,
            seq: 0,
            thinking: false,
            tools: Vec::new(),
        }
    }
    fn send(&mut self, mut event: Value, emit: &mut impl FnMut(Value)) {
        self.seq = self.seq.saturating_add(1);
        event["stepId"] = json!(self.step);
        event["attemptId"] = json!(self.attempt);
        event["streamSeq"] = json!(self.seq);
        event["provisional"] = json!(true);
        emit(event);
    }
    pub fn start(&mut self, mut emit: impl FnMut(Value)) {
        self.send(
            json!({"type":"message_start","message":{"role":"assistant","content":[]}}),
            &mut emit,
        );
    }
    pub fn event(&mut self, event: &StreamEvent, mut emit: impl FnMut(Value)) {
        let delta = match event {
            StreamEvent::TextDelta(d) => {
                json!({"type":"text_delta","contentIndex":usize::from(self.thinking),"delta":d})
            }
            StreamEvent::ThinkingDelta(d) => {
                if !self.thinking {
                    self.thinking = true;
                    self.send(json!({"type":"message_update","assistantMessageEvent":{"type":"thinking_start","contentIndex":0}}),&mut emit);
                }
                json!({"type":"thinking_delta","contentIndex":0,"delta":d})
            }
            StreamEvent::ToolcallStart { id, name } => {
                self.tools.push(id.clone());
                json!({"type":"toolcall_start","contentIndex":usize::from(self.thinking)+self.tools.len(),"id":id,"toolName":name})
            }
            StreamEvent::ToolcallDelta { id, delta } => {
                let index = self.tools.iter().position(|known| known == id).or_else(|| {
                    if id.is_empty() {
                        self.tools.len().checked_sub(1)
                    } else {
                        None
                    }
                });
                let Some(index) = index else {
                    return;
                };
                json!({"type":"toolcall_delta","contentIndex":usize::from(self.thinking)+index+1,"id":self.tools[index],"delta":delta})
            }
            _ => return,
        };
        self.send(
            json!({"type":"message_update","assistantMessageEvent":delta}),
            &mut emit,
        );
    }
    pub fn finish(&mut self, turn: &AssistantTurn, mut emit: impl FnMut(Value)) {
        for (index, call) in turn.tool_calls.iter().enumerate() {
            self.send(json!({"type":"message_update","assistantMessageEvent":{"type":"toolcall_end",
                "contentIndex":usize::from(!turn.thinking.is_empty())+index+1,
                "toolCall":{"type":"toolCall","id":call.id,"name":call.name,
                    "arguments":serde_json::from_str::<Value>(&call.arguments).unwrap_or(Value::Null)}}}),&mut emit);
        }
    }
}

