use crate::{err, Client, Result, Sink};
use serde_json::{json, Value};

impl Client {
    pub(crate) fn start_side_question(&mut self, request: &Value) -> Result<Value> {
        let question = request["question"]
            .as_str()
            .ok_or_else(|| err("side question text missing"))?;
        if question.trim().is_empty() {
            let value=self.wire.call(json!({"type":"get_side_question","session":self.session,"operation":""}))?;
            match value["state"].as_str() {
                Some("empty" | "unavailable")=>return Ok(value),
                Some("completed")=>return Ok(value["result"].clone()),
                Some("running")=>{
                    let id=value["sideSessionId"].as_str().ok_or_else(||err("side operation ID missing"))?;
                    self.side_questions.entry(id.into()).or_default().push(request.clone());
                    return Ok(json!({"pending":true,"sideSessionId":id}));
                }
                _=>return Err(err(value["error"].as_str().unwrap_or("Previous side answer is unavailable"))),
            }
        }
        let operation = request["sideSessionId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let writer = self.writer()?;
        self.side_questions.entry(operation.clone()).or_default().push(request.clone());
        let result = self
            .wire
            .call(json!({"type":"start_side_question","writer":writer,
            "operation":operation,"question":question}));
        match result {
            Ok(mut value) => {value["pending"]=json!(true);Ok(value)},
            Err(error) if crate::wire::refusal(error.as_ref()).is_some() => {
                self.side_questions.remove(&operation);
                Err(error)
            }
            Err(_) => Ok(json!({"state":"unconfirmed","sideSessionId":operation,"pending":true})),
        }
    }

    pub(crate) fn poll_side_questions(&mut self, sink: &mut Sink) -> Result<()> {
        let mut finished = Vec::new();
        for (operation, requests) in &self.side_questions {
            let value = match self.wire.call(
                json!({"type":"get_side_question","session":self.session,"operation":operation}),
            ) {
                Ok(value) => value,
                Err(_) => continue,
            };
            let result = match value["state"].as_str() {
                Some("running") => continue,
                Some("completed") => Ok(value["result"].clone()),
                Some("unavailable") => Ok(value.clone()),
                Some("failed") => Err(err(value["error"]
                    .as_str()
                    .unwrap_or("side question failed"))),
                _ => Err(err(format!(
                    "Side question {operation} has no recoverable answer"
                ))),
            };
            for request in requests {
                sink.response(request,match &result {Ok(data)=>Ok(data.clone()),Err(error)=>Err(err(error.to_string()))})?;
            }
            finished.push(operation.clone());
        }
        for operation in finished {
            self.side_questions.remove(&operation);
        }
        Ok(())
    }
}
