use crate::{err, Client, Result};
use serde_json::{json, Value};

fn setting_patch(request: &Value) -> Result<Value> {
    match request["type"].as_str() {
        Some("set_transport")=>{
            let transport=request["transport"].as_str().filter(|v|!v.is_empty()).ok_or_else(||err("transport must be named"))?;
            return Ok(json!({"type":"set_session_transport","transport":transport}));
        },
        Some("set_http_idle_timeout")=>{
            let timeout=match request.get("timeoutMs") {
                Some(Value::Null)=>0,
                Some(value)=>value.as_u64().ok_or_else(||err("timeoutMs must be an unsigned integer or null"))?,
                None=>return Err(err("timeoutMs required")),
            };
            return Ok(json!({"type":"set_session_transport","http_idle_timeout_ms":timeout}));
        },
        _=>{},
    }
    let field = match request["type"].as_str() {
        Some("set_auto_retry") => "auto_retry",
        Some("set_auto_compaction") => "auto_compact",
        _ => return Err(err("unsupported session setting")),
    };
    let enabled=request["enabled"].as_bool().ok_or_else(||err("enabled must be a boolean"))?;
    let mut patch=json!({"type":"set_session_settings"});
    patch[field]=json!(enabled);
    Ok(patch)
}

impl Client {
    pub(crate) fn ui_settings_state(&mut self) -> Result<Value> {
        self.wire.call(json!({"type":"get_session_settings","session":self.session}))
    }

    pub(crate) fn set_ui_setting(&mut self, request: &Value) -> Result<Value> {
        let mut command=setting_patch(request)?;
        command["writer"]=serde_json::to_value(self.writer()?)?;
        if command["type"]=="set_session_settings" {command["session"]=json!(self.session);}
        self.wire.call(command)
    }
}

