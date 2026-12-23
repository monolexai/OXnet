use crate::{Client,Result,err};
use serde_json::{Value,json};
impl Client {
    pub(super) fn delegate_models(&mut self,q:&Value)->Result<Value>{
        if q["sessionId"]!=self.session {
            return Err(err("native model delegation selection changed"));
        }
        let writer=self.writer()?;
        self.wire.call(json!({"type":"delegate_models","writer":writer}))
    }
}

