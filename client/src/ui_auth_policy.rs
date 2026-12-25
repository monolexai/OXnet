use crate::{err,Client,Result};
use serde_json::{json,Value};

fn patch(request:&Value)->Result<Value> {
    match request.get("persist") {None|Some(Value::Bool(false))=>{},_=>return Err(err("authentication policy supports this session only"))}
    match request["type"].as_str() {
        Some("set_account_policy")=>{
            let pin=match request.get("pinCurrent") {None=>false,Some(Value::Bool(v))=>*v,_=>return Err(err("pinCurrent must be boolean"))};
            if pin && request.get("policy").is_some() {return Err(err("pinCurrent and policy are mutually exclusive"));}
            if !pin && !request["policy"].is_object() {return Err(err("account policy required"));}
            let mut command=json!({"type":"set_auth_policy","pin_current":pin});
            if !pin {command["account_policy"]=request["policy"].clone();}
            Ok(command)
        }
        Some("set_auth_dispatch_policy")=>{
            let policy=request["policy"].as_str().filter(|v|matches!(*v,"capture_time"|"send_time")).ok_or_else(||err("auth dispatch policy must be capture_time or send_time"))?;
            Ok(json!({"type":"set_auth_policy","dispatch_policy":policy}))
        }
        _=>Err(err("unsupported authentication policy action")),
    }
}
impl Client {
    pub(crate) fn ui_auth_policy_state(&mut self)->Result<Value> {
        self.wire.call(json!({"type":"get_auth_policy","session":self.session}))
    }
    pub(crate) fn set_ui_auth_policy(&mut self,request:&Value)->Result<Value> {
        let mut command=patch(request)?;
        command["writer"]=serde_json::to_value(self.writer()?)?;
        self.wire.call(command)
    }
}
