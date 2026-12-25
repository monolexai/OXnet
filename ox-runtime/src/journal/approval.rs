use super::*;
use ox_host_wire::host::Writer;
use ox_core::{ApprovalBinding,ApprovalCycle,ApprovalVerdict};
use sha2::{Digest,Sha256};
use serde_json::json;

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS approval_requests(
        id TEXT PRIMARY KEY,operation_id TEXT NOT NULL,call_id TEXT NOT NULL,
        writer TEXT NOT NULL,intent_digest TEXT NOT NULL,issued_ms INTEGER NOT NULL,
        expires_ms INTEGER NOT NULL,decision TEXT NOT NULL CHECK(decision IN ('pending','approved','denied','expired','cancelled','stale')),
        consumed INTEGER NOT NULL DEFAULT 0 CHECK(consumed IN (0,1)),UNIQUE(operation_id,call_id));
        CREATE TABLE IF NOT EXISTS approval_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,
        request_id TEXT NOT NULL,kind TEXT NOT NULL);")?;Ok(())
}
struct Saved {id:String,writer:Writer,digest:String,issued:u64,expires:u64,decision:String,consumed:bool}
pub(crate) fn observation(db:&Connection,session:&str,op:&str,call:&str)->Result<Value,Error> {
    if session.is_empty() || session.len()>128 || op.is_empty() || op.len()>128
        || call.is_empty() {
        return Err(Error::Usage("invalid approval observation identity".into()));
    }
    let tx=db.unchecked_transaction()?;
    let belongs:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM operations WHERE id=?1 AND session_id=?2)",params![op,session],|r|r.get(0))?;
    if !belongs {return Err(Error::Conflict("approval execution not found in session".into()));}
    let Some(saved)=read(&tx,op,call)? else {tx.commit()?;return Ok(json!({"approval":null}));};
    let reviewable=!saved.consumed && matches!(saved.decision.as_str(),"pending"|"approved")
        && match intent_digest(&tx,op,call) {
            Ok(digest)=>digest==saved.digest,
            Err(Error::Conflict(_))=>false,
            Err(error)=>return Err(error),
        };
    let intent=if reviewable {
        let (name,args):(Option<String>,Option<String>)=tx.query_row(
            "SELECT name,CASE WHEN typeof(arguments)='text' THEN arguments END
            FROM tool_plans WHERE operation_id=?1 AND call_id=?2",params![op,call],|r|Ok((r.get(0)?,r.get(1)?)))?;
        json!({"tool":name,"arguments":args.map(|args|serde_json::from_str::<Value>(&args)).transpose()?})
    }else{Value::Null};
    let asked=super::plan::hook_answer_in(&tx,op,call)?.map_or(Value::Null,|answer|answer["asked"].clone());
    let limits:Option<String>=tx.query_row("SELECT json_extract(payload,'$.config.limits') FROM admissions WHERE execution_id=?1 AND session_id=?2",
        params![op,session],|r|r.get(0)).optional()?.flatten();
    let limits=limits.map(|limits|serde_json::from_str::<Value>(&limits)).transpose()?;
    let result=json!({"approval":{"id":saved.id,"execution":op,"call":call,"writer":saved.writer,
        "intent_digest":saved.digest,"issued_ms":saved.issued,"expires_ms":saved.expires,"asked":asked,"limits":limits,
        "recorded_decision":saved.decision,"consumed":saved.consumed,"intent":intent},"observation_only":true});
    tx.commit()?;Ok(result)
}
pub(crate) struct ApprovalSnapshot {
    pub id:String,
    pub expires_ms:u64,
    pub verdict:ApprovalVerdict,
}
fn read(db:&Connection,op:&str,call:&str)->Result<Option<Saved>,Error> {
    let row:Option<(String,Option<String>,String,u64,u64,String,bool)>=db.query_row(
        "SELECT id,CASE WHEN typeof(writer)='text' THEN writer END,
        intent_digest,issued_ms,expires_ms,decision,consumed
        FROM approval_requests WHERE operation_id=?1 AND call_id=?2",params![op,call],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?;
    row.map(|(id,writer,digest,issued,expires,decision,consumed)| {
        if id.is_empty() {
            return Err(Error::Custody("invalid approval metadata".into()));
        }
        let writer=serde_json::from_str(&writer.ok_or_else(||Error::Custody("invalid approval writer type".into()))?)
            .map_err(|_|Error::Custody("invalid approval writer".into()))?;
        Ok(Saved {id,writer,digest,issued,expires,decision,consumed})
    }).transpose()
}
fn binding(saved:&Saved,op:&str,call:&str)->Result<ApprovalBinding,Error> {
    let mut digest=[0u8;32];
    for (i,chunk) in saved.digest.as_bytes().chunks_exact(2).enumerate() {
        let text=std::str::from_utf8(chunk).map_err(|_|Error::Custody("invalid approval digest".into()))?;
        digest[i]=u8::from_str_radix(text,16).map_err(|_|Error::Custody("invalid approval digest".into()))?;
    }
    Ok(ApprovalBinding {boot:saved.writer.boot.clone(),session:saved.writer.session.clone(),generation:saved.writer.generation,
        writer_epoch:saved.writer.epoch,execution:op.into(),call:call.into(),intent_digest:digest})
}
fn intent_digest(tx:&Transaction<'_>,op:&str,call:&str)->Result<String,Error> {
    use std::io::Read;
    let row:Option<(i64,i64,String)>=tx.query_row("SELECT p.rowid,o.rowid,substr(p.name,1,1025)
        FROM tool_plans p JOIN operations o ON o.id=p.operation_id
        WHERE p.operation_id=?1 AND p.call_id=?2 AND p.state='planned' AND o.state='admitted'",
        params![op,call],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (plan,operation,name)=row.ok_or_else(||Error::Conflict("approval requires an active pending plan".into()))?;
    let spec=crate::tools::specs().into_iter().find(|s|s.name==name)
        .ok_or_else(||Error::Deny("approval tool is not in compiled catalog".into()))?;
    let mut hash=Sha256::new();hash.update(b"oxv1-approval-intent-v1");
    hash.update(serde_json::to_vec(&(op,call,name,spec.parameters))?);
    for (table,column,rowid) in [("tool_plans","arguments",plan),("operations","payload",operation)] {
        let mut blob=tx.blob_open(rusqlite::DatabaseName::Main,table,column,rowid,true)?;
        hash.update((blob.len() as u64).to_le_bytes());let mut buffer=[0;8192];
        loop {let n=blob.read(&mut buffer)?;if n==0 {break;}hash.update(&buffer[..n]);}
    }
    Ok(format!("{:x}",hash.finalize()))
}
fn scope(tx:&Transaction<'_>,writer:&Writer,op:&str,now:u64)->Result<(),Error> {
    crate::host::store::check_writer(tx,writer,now)?;
    active(tx,writer,op)
}
fn active(tx:&Transaction<'_>,writer:&Writer,op:&str)->Result<(),Error> {
    let admission:Option<String>=tx.query_row("SELECT a.id FROM operations o JOIN admissions a ON a.execution_id=o.id
        WHERE o.id=?1 AND o.session_id=?2 AND o.state='admitted' AND a.state='running' AND length(a.id)<=128",
        params![op,writer.session],|r|r.get(0)).optional()?;
    let admission=admission.ok_or_else(||Error::Custody("approval requires an active host execution".into()))?;
    let work=super::adoption::current_work(tx,&writer.session,&admission)?;
    if work.boot!=writer.boot || work.generation!=writer.generation {
        return Err(Error::Custody("approval does not belong to current host execution".into()));
    }Ok(())
}
impl Journal {
    pub(crate) fn approval_snapshot(&self,op:&str,call:&str,work:&ox_host_wire::host::Work,
        clock:impl FnOnce()->u64)->Result<Option<ApprovalSnapshot>,Error> {
        let tx=self.0.unchecked_transaction()?;
        let Some(saved)=read(&tx,op,call)? else {tx.commit()?;return Ok(None);};
        let matches:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM operations o JOIN admissions a ON a.execution_id=o.id
            WHERE o.id=?1 AND o.session_id=?2 AND a.id=?3)",
            params![op,work.session,work.operation],|r|r.get(0))?;
        let matches=matches && super::adoption::dispatch_matches(&tx,work)?;
        if !matches || saved.writer.boot!=work.boot || saved.writer.session!=work.session || saved.writer.generation!=work.generation {
            return Err(Error::Custody("approval observation belongs to another Work".into()));
        }
        let now=clock();
        let verdict=match saved.decision.as_str() {
            "denied"=>ApprovalVerdict::Denied,"expired"=>ApprovalVerdict::Expired,
            "cancelled"=>ApprovalVerdict::Cancelled,"stale"=>ApprovalVerdict::Stale,
            _ if now>=saved.expires=>ApprovalVerdict::Expired,
            _=>{
                match active(&tx,&saved.writer,op) {
                    Ok(())=>{},Err(Error::Custody(_))=>{
                        tx.commit()?;return Ok(Some(ApprovalSnapshot {id:saved.id,expires_ms:saved.expires,verdict:ApprovalVerdict::Stale}));
                    },Err(error)=>return Err(error),
                }
                let unchanged=match intent_digest(&tx,op,call) {
                    Ok(digest)=>digest==saved.digest,
                    Err(Error::Conflict(_))=>false,
                    Err(error)=>return Err(error),
                };
                if !unchanged {ApprovalVerdict::Stale}
                else if saved.decision=="approved" {ApprovalVerdict::Approved}
                else {ApprovalVerdict::Waiting}
            },
        };
        tx.commit()?;Ok(Some(ApprovalSnapshot {id:saved.id,expires_ms:saved.expires,verdict}))
    }
    pub(crate) fn request_approval(&mut self,writer:&Writer,op:&str,call:&str,ttl_ms:u64,clock:impl FnOnce()->u64)->Result<String,Error> {
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;let now=clock();scope(&tx,writer,op,now)?;
        let digest=intent_digest(&tx,op,call)?;
        if let Some(prior)=read(&tx,op,call)? {
            if prior.writer.boot==writer.boot {
                if prior.digest!=digest {return Err(Error::Conflict("approval request binding changed".into()));}
                return Ok(prior.id);
            }
            tx.execute("DELETE FROM approval_requests WHERE id=?1",[&prior.id])?;
        }
        let expires=now.saturating_add(ttl_ms).min(i64::MAX as u64);
        let saved=Saved {id:uuid::Uuid::new_v4().to_string(),writer:writer.clone(),digest,issued:now,expires,decision:"pending".into(),consumed:false};
        let inserted=tx.execute("INSERT INTO approval_requests(id,operation_id,call_id,writer,intent_digest,issued_ms,expires_ms,decision)
            VALUES(?1,?2,?3,?4,?5,?6,?7,'pending')",params![saved.id,op,call,serde_json::to_string(writer)?,saved.digest,now,expires])?;
        if inserted!=1 {return Err(Error::Custody("approval request was not inserted".into()));}
        tx.execute("INSERT INTO approval_events(request_id,kind) VALUES(?1,'requested')",[&saved.id])?;
        tx.commit()?;Ok(saved.id)
    }
    pub(crate) fn reply_approval(&mut self,connection:u64,writer:&Writer,op:&str,call:&str,id:&str,approve:bool,clock:impl FnOnce()->u64)->Result<ApprovalVerdict,Error> {
        self.reply_approval_checked(connection,writer,op,call,id,approve,clock,|_|Ok(()))
    }
    pub(crate) fn reply_approval_checked(&mut self,connection:u64,writer:&Writer,op:&str,call:&str,id:&str,approve:bool,
        clock:impl FnOnce()->u64,check:impl FnOnce(&ox_host_wire::host::Work)->Result<(),Error>)->Result<ApprovalVerdict,Error> {
        if connection!=writer.connection {return Err(Error::Deny("approval reply connection mismatch".into()));}
        if op.is_empty() || op.len()>128 || id.is_empty() || id.len()>128
            || call.is_empty() {
            return Err(Error::Usage("invalid approval reply identity".into()));
        }
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;let now=clock();scope(&tx,writer,op,now)?;
        let admission:String=tx.query_row("SELECT id FROM admissions WHERE execution_id=?1 AND session_id=?2 AND length(id)<=128",
            params![op,writer.session],|r|r.get(0))?;
        let work=super::adoption::current_work(&tx,&writer.session,&admission)?;
        check(&work)?;
        let saved=read(&tx,op,call)?.ok_or_else(||Error::Custody("approval request missing".into()))?;
        if saved.id!=id || saved.digest!=intent_digest(&tx,op,call)? {
            return Err(Error::Conflict("approval reply scope or intent changed".into()));
        }
        let binding=binding(&saved,op,call)?;
        let mut cycle=ApprovalCycle::new(binding.clone(),saved.issued,saved.expires).map_err(|e|Error::Custody(e.to_string()))?;
        let verdict=cycle.decide(&binding,now,approve).map_err(|e|Error::Custody(e.to_string()))?;
        let text=match verdict {ApprovalVerdict::Approved=>"approved",ApprovalVerdict::Denied=>"denied",ApprovalVerdict::Expired=>"expired",_=>unreachable!()};
        if saved.decision!="pending" && saved.decision!=text {
            return Ok(match saved.decision.as_str() {"approved"=>ApprovalVerdict::Approved,"denied"=>ApprovalVerdict::Denied,
                "expired"=>ApprovalVerdict::Expired,"cancelled"=>ApprovalVerdict::Cancelled,_=>ApprovalVerdict::Stale});
        }
        if saved.decision=="pending" {
            let changed=tx.execute("UPDATE approval_requests SET decision=?2 WHERE id=?1 AND decision='pending'",params![id,text])?;
            if changed!=1 {return Err(Error::Conflict("approval decision was not recorded".into()));}
            tx.execute("INSERT INTO approval_events(request_id,kind) VALUES(?1,?2)",params![id,text])?;
        }
        tx.commit()?;cycle.committed(verdict);Ok(verdict)
    }
}
pub(super) fn consume(tx:&Transaction<'_>,op:&str,call:&str,authority:Option<&dyn Fn()->u64>)->Result<(),Error> {
    let Some(saved)=read(tx,op,call)? else {
        return if authority.is_some() {Err(Error::Deny("required approval record missing".into()))}else{Ok(())};
    };
    let clock=authority.ok_or_else(||Error::Deny("tool requires an exact current approval".into()))?;
    let now=clock();active(tx,&saved.writer,op)?;
    if saved.decision!="approved" || saved.consumed || now>=saved.expires
        || saved.digest!=intent_digest(tx,op,call)? {return Err(Error::Deny("tool approval is pending, denied, consumed, expired or for another intent".into()));}
    let changed=tx.execute("UPDATE approval_requests SET consumed=1 WHERE id=?1 AND decision='approved' AND consumed=0",[&saved.id])?;
    if changed!=1 {return Err(Error::Conflict("approval was not consumed".into()));}
    tx.execute("INSERT INTO approval_events(request_id,kind) VALUES(?1,'consumed')",[&saved.id])?;Ok(())
}

pub(super) fn record_nonexecution(tx:&Transaction<'_>,op:&str,call:&str,outcome:crate::tools::OutcomeView<'_>)->Result<(),Error> {
    let Some(reason)=outcome.approval_decision() else {return Ok(());};
    let (text,verdict)=match reason {
        Some("denied")=>("denied",ApprovalVerdict::Denied),
        Some("expired")=>("expired",ApprovalVerdict::Expired),
        Some("cancelled")=>("cancelled",ApprovalVerdict::Cancelled),
        Some("stale")=>("stale",ApprovalVerdict::Stale),
        _=>return Ok(()),
    };
    let Some(saved)=read(tx,op,call)? else {return Ok(());};
    let not_started:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans p JOIN effects e USING(operation_id,call_id)
        WHERE p.operation_id=?1 AND p.call_id=?2 AND p.state='nonexecuted'
        AND json_extract(e.intent,'$.dispatch')='not_started')",params![op,call],|r|r.get(0))?;
    if saved.consumed || !not_started || saved.decision!="pending" {return Ok(());}
    let binding=binding(&saved,op,call)?;
    let mut cycle=ApprovalCycle::new(binding.clone(),saved.issued,saved.expires).map_err(|e|Error::Custody(e.to_string()))?;
    if verdict==ApprovalVerdict::Denied {
        cycle.decide(&binding,saved.issued,false).map_err(|e|Error::Custody(e.to_string()))?;
    } else {cycle.invalidate(verdict);}
    let changed=tx.execute("UPDATE approval_requests SET decision=?2 WHERE id=?1 AND decision=?3 AND consumed=0",params![saved.id,text,saved.decision])?;
    if changed!=1 {return Err(Error::Conflict("approval invalidation not recorded".into()));}
    let event=tx.execute("INSERT INTO approval_events(request_id,kind) VALUES(?1,?2)",params![saved.id,text])?;
    if event!=1 {return Err(Error::Custody("approval invalidation receipt not recorded".into()));}Ok(())
}

