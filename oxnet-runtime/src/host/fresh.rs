use super::worker::Config;
use crate::Error;
use oxv1_wire::fresh::Settings;
use rusqlite::{Connection,OptionalExtension,TransactionBehavior,params};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use std::path::{Path,PathBuf};

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_keyed_roots(key TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);")?;Ok(())
}
fn digest(value:&Value)->String {format!("sha256:{:x}",Sha256::digest(oxv1_wire::fresh::canonical_bytes(value).expect("JSON Value serializes")))}
fn scope(config:&Config,settings:&Settings,effective_thinking:&str)->Result<(),Error> {
    settings.validate().map_err(Error::Usage)?;
    reject_ambient_auth(&settings.provider)?;
    let context=crate::auth_context::host_value();
    validate_auth_context(&context,&settings.auth_dir)?;
    for path in [&settings.session_dir,&settings.agent_dir,&settings.auth_dir] {
        if !std::fs::metadata(path)?.is_dir() {return Err(Error::Deny("native scope paths must be directories".into()));}
    }
    let expected=|name:&str|->Result<PathBuf,Error>{
        std::env::var_os(name).map(PathBuf::from).ok_or_else(||Error::Deny(format!("explicit {name} required for fresh native scope")))
    };
    if settings.session_dir!=config.root || settings.agent_dir!=expected("OX_CODING_AGENT_DIR")? || settings.auth_dir!=expected("OX_AUTH_DIR")?
        || settings.provider!=config.provider || settings.model!=config.model || effective_thinking!=config.thinking {
        return Err(Error::Deny("selected shared host differs from requested fresh native scope".into()));
    }Ok(())
}
fn validate_auth_context(context:&Value,auth_dir:&Path)->Result<(),Error> {
    if context["backend"]!="file" || context["auth_path"]!=json!(auth_dir.join("auth.json")) {
        return Err(Error::Deny("fresh directory scope requires the native file authentication backend at the selected path".into()));
    }Ok(())
}
fn reject_ambient_auth(provider:&str)->Result<(),Error> {
    reject_ambient_auth_with(provider,|name|std::env::var_os(name).is_some_and(|v|!v.is_empty()))
}
fn reject_ambient_auth_with(provider:&str,present:impl Fn(&str)->bool)->Result<(),Error> {
    if matches!(provider,"google-vertex"|"amazon-bedrock") {return Err(Error::Deny("fresh native scope does not support ambient credential-chain providers".into()));}
    if monolex_auth::env_keys(provider).iter().any(|name|present(name)) {
        return Err(Error::Deny("fresh native scope rejects process credential overrides".into()));
    }Ok(())
}
pub(super) fn create(db:&mut Connection,boot:&str,config:&Config,key:&str,request_digest:&str,flavor:&str,cwd:&str,settings:&Settings)->Result<Value,Error> {
    if !oxv1_wire::fresh::valid_key(key) || !oxv1_wire::fresh::valid_digest(request_digest) || flavor!="ox-v1" {return Err(Error::Usage("invalid keyed native create identity".into()));}
    let path=Path::new(cwd);
    if !oxv1_wire::fresh::valid_path(path) || !path.is_dir() {return Err(Error::Usage("fresh cwd must be an exact canonical directory".into()));}
    let request=json!({"key":key,"request_digest":request_digest,"flavor":flavor,"cwd":cwd,"settings":settings});
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current:String=tx.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
    if current!=boot {return Err(Error::Custody("keyed creation host boot changed".into()));}
    let prior:Option<(String,String)>=tx.query_row("SELECT request,receipt FROM host_keyed_roots WHERE key=?1",[key],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old,receipt))=prior {
        if old!=request.to_string() {return Err(Error::Conflict("native create key has a different immutable request".into()));}
        let mut receipt:Value=serde_json::from_str(&receipt)?;
        scope(config,settings,receipt_thinking(&receipt))?;
        receipt["replayed"]=json!(true);tx.commit()?;return Ok(receipt);
    }
    let effective_thinking=super::transport::startup_thinking(&settings.provider,&settings.model,settings.thinking.clone(),"")?;
    scope(config,settings,&effective_thinking)?;
    let session=uuid::Uuid::new_v4().to_string();let timestamp=crate::session::iso_now();
    let metadata=json!({"schema":crate::SCHEMA,"id":session,"created_at":timestamp,"updated_at":timestamp,"title":"","provider":settings.provider,"model":settings.model,"thinking":effective_thinking,"messages":[]});
    crate::session::bootstrap_root_in(&tx,&session,&metadata.to_string(),cwd)?;
    let mut receipt=json!({"schema":"oxv1.keyed-session-create.v1","key":key,"request_digest":request_digest,"flavor":flavor,"cwd":cwd,"settings":settings,"effective_thinking":effective_thinking,"session":session,"created_boot":boot});
    receipt["receipt_digest"]=json!(digest(&receipt));
    tx.execute("INSERT INTO host_keyed_roots VALUES(?1,?2,?3)",params![key,request.to_string(),receipt.to_string()])?;
    tx.commit()?;receipt["replayed"]=json!(false);Ok(receipt)
}
fn receipt_thinking(receipt:&Value)->&str {
    match receipt.get("effective_thinking") {
        Some(value)=>value.as_str().unwrap_or(""),
        None=>receipt["settings"]["thinking"].as_str().unwrap_or("off"),
    }
}
pub(super) fn query(db:&Connection,config:&Config,key:&str,request_digest:&str)->Result<Value,Error> {
    let tx=db.unchecked_transaction()?;
    let result=query_in(&tx,config,key,request_digest)?;
    tx.commit()?;Ok(result)
}
fn query_in(db:&Connection,config:&Config,key:&str,request_digest:&str)->Result<Value,Error> {
    if !oxv1_wire::fresh::valid_key(key) || !oxv1_wire::fresh::valid_digest(request_digest) {return Err(Error::Usage("invalid keyed query identity".into()));}
    let raw:Option<String>=db.query_row("SELECT receipt FROM host_keyed_roots WHERE key=?1",[key],|r|r.get(0)).optional()?;
    let Some(raw)=raw else {return Ok(json!({"schema":"oxv1.keyed-session-create.v1","found":false,"key":key,"request_digest":request_digest}));};
    let mut receipt:Value=serde_json::from_str(&raw)?;
    if receipt["request_digest"]!=request_digest {return Err(Error::Conflict("native create query digest differs".into()));}
    scope(config,&serde_json::from_value(receipt["settings"].clone())?,receipt_thinking(&receipt))?;
    receipt["found"]=json!(true);receipt["replayed"]=json!(true);Ok(receipt)
}

