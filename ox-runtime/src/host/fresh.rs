use crate::Error;
use ox_host_wire::fresh::Settings;
use rusqlite::{Connection,OptionalExtension,TransactionBehavior,params};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use std::path::Path;

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_keyed_roots(key TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);")?;Ok(())
}
fn digest(value:&Value)->String {format!("sha256:{:x}",Sha256::digest(ox_host_wire::fresh::canonical_bytes(value).expect("JSON Value serializes")))}
pub(super) fn create(db:&mut Connection,boot:&str,key:&str,request_digest:&str,flavor:&str,cwd:&str,settings:&Settings)->Result<Value,Error> {
    if !ox_host_wire::fresh::valid_key(key) || !ox_host_wire::fresh::valid_digest(request_digest) {return Err(Error::Usage("invalid keyed native create identity".into()));}
    let path=Path::new(cwd);
    if !ox_host_wire::fresh::valid_path(path) || !path.is_dir() {return Err(Error::Usage("fresh cwd must be an exact canonical directory".into()));}
    let request=json!({"key":key,"request_digest":request_digest,"flavor":flavor,"cwd":cwd,"settings":settings});
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current:String=tx.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
    if current!=boot {return Err(Error::Custody("keyed creation host boot changed".into()));}
    let prior:Option<(String,String)>=tx.query_row("SELECT request,receipt FROM host_keyed_roots WHERE key=?1",[key],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old,receipt))=prior {
        if old!=request.to_string() {return Err(Error::Conflict("native create key has a different immutable request".into()));}
        let mut receipt:Value=serde_json::from_str(&receipt)?;
        receipt["replayed"]=json!(true);tx.commit()?;return Ok(receipt);
    }
    let effective_thinking=super::transport::startup_thinking(&settings.provider,&settings.model,settings.thinking.clone(),"")?;
    let session=uuid::Uuid::new_v4().to_string();let timestamp=crate::session::iso_now();
    let metadata=json!({"schema":crate::SCHEMA,"id":session,"created_at":timestamp,"updated_at":timestamp,"title":"","provider":settings.provider,"model":settings.model,"thinking":effective_thinking,"messages":[]});
    crate::session::bootstrap_root_in(&tx,&session,&metadata.to_string(),cwd)?;
    let mut receipt=json!({"schema":"oxv1.keyed-session-create.v1","key":key,"request_digest":request_digest,"flavor":flavor,"cwd":cwd,"settings":settings,"effective_thinking":effective_thinking,"session":session,"created_boot":boot});
    receipt["receipt_digest"]=json!(digest(&receipt));
    tx.execute("INSERT INTO host_keyed_roots VALUES(?1,?2,?3)",params![key,request.to_string(),receipt.to_string()])?;
    tx.commit()?;receipt["replayed"]=json!(false);Ok(receipt)
}
pub(super) fn query(db:&Connection,key:&str,request_digest:&str)->Result<Value,Error> {
    if !ox_host_wire::fresh::valid_key(key) || !ox_host_wire::fresh::valid_digest(request_digest) {return Err(Error::Usage("invalid keyed query identity".into()));}
    let raw:Option<String>=db.query_row("SELECT receipt FROM host_keyed_roots WHERE key=?1",[key],|r|r.get(0)).optional()?;
    let Some(raw)=raw else {return Ok(json!({"schema":"oxv1.keyed-session-create.v1","found":false,"key":key,"request_digest":request_digest}));};
    let mut receipt:Value=serde_json::from_str(&raw)?;
    if receipt["request_digest"]!=request_digest {return Err(Error::Conflict("native create query digest differs".into()));}
    receipt["found"]=json!(true);receipt["replayed"]=json!(true);Ok(receipt)
}

