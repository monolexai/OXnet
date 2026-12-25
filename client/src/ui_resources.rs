use crate::{err,Client,Result};
use serde_json::{json,Value};

impl Client {
    pub(crate) fn resource_catalog(&mut self)->Result<Value> {
        self.wire.call(json!({"type":"get_resources","session":self.session}))
    }
    pub(crate) fn set_project_trust(&mut self,q:&Value)->Result<Value> {
        let choice=q["choice"].as_str().ok_or_else(||err("trust choice required"))?;
        if !matches!(choice,"trust"|"trust-parent"|"untrust") {return Err(err("invalid trust choice"));}
        let writer=self.writer()?;
        self.wire.call(json!({"type":"set_project_trust","writer":writer,"choice":choice}))
    }
}
