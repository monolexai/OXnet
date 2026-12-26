use super::*;
use super::retention::{IntentMetadata,OperationKey};
use super::mail::{intent_digest,page_charge,MAX_RECEIPT};
use serde::{Deserialize,Serialize};
use std::collections::BTreeSet;

const MAX_ROWS:usize=64;
const MAX_RETENTION_MS:u64=10*366*24*60*60*1000;

pub(super) fn init_schema(tx:&Transaction<'_>)->Result<(),Error>{
    tx.execute_batch("CREATE TABLE remote_source_archives(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,operation_id TEXT NOT NULL,
        message_id TEXT NOT NULL,record TEXT NOT NULL,intent TEXT,
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id),
        UNIQUE(source_account,source_device,source_endpoint,message_id));
        CREATE TABLE remote_dispatch_knowledge(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,operation_id TEXT NOT NULL,
        record TEXT NOT NULL,PRIMARY KEY(source_account,source_device,source_endpoint,operation_id));")?;
    Ok(())
}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct DispatchKnowledge {
    pub key:OperationKey,pub intent_digest:String,pub root_store_id:String,
    pub first_store_incarnation:String,pub earliest_event:u64,pub terminal_digest:Option<String>,pub record_digest:String,
}
impl DispatchKnowledge {
    fn calculate(&self)->Result<String,Error>{Ok(digest(&encode(&(
        "ox.remote.dispatch-knowledge.v1",&self.key,&self.intent_digest,&self.root_store_id,&self.first_store_incarnation,
        self.earliest_event,&self.terminal_digest))?))}
}
pub(crate) fn knowledge(db:&Connection,key:&OperationKey)->Result<Option<DispatchKnowledge>,Error>{
    let raw:Option<String>=db.query_row("SELECT record FROM remote_dispatch_knowledge WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],|r|row_text(r,0,16*1024)).optional()?;
    let Some(raw)=raw else{return Ok(None)};
    let value:DispatchKnowledge=decode(&raw)?;
    Ok(Some(value))
}
pub(super) fn note_dispatch(tx:&Transaction<'_>,intent:&MessageIntent)->Result<(),Error>{
    let key=OperationKey::from_intent(intent);let checksum=intent_digest(intent)?;
    if knowledge(tx,&key)?.is_some() {
        return Ok(())
    }
    let earliest:u64=tx.query_row("SELECT MIN(seq) FROM remote_events WHERE domain_id=?1 AND kind='dispatch_unknown' AND digest=?2",
        params![intent.operation_id,checksum],|r|r.get(0))?;
    let identity=store_identity(tx)?;
    let mut value=DispatchKnowledge{key:key.clone(),intent_digest:checksum,root_store_id:identity.root_store_id,
        first_store_incarnation:identity.store_incarnation,earliest_event:earliest,terminal_digest:None,record_digest:String::new()};
    value.record_digest=value.calculate()?;
    tx.execute("INSERT INTO remote_dispatch_knowledge VALUES(?1,?2,?3,?4,?5)",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id,encode(&value)?])?;
    event(tx,&intent.operation_id,"dispatch_knowledge_v1",&value.intent_digest)?;
    Ok(())
}
pub(super) fn settle_dispatch(tx:&Transaction<'_>,intent:&MessageIntent,decision:&ox_host_wire::remote_decision::MessageDecision)->Result<(),Error>{
    let key=OperationKey::from_intent(intent);let Some(mut value)=knowledge(tx,&key)? else{return Ok(())};
    let checksum=decision.receipt_digest().to_owned();
    if value.terminal_digest.is_some(){return Ok(());}
    value.terminal_digest=Some(checksum);value.record_digest=value.calculate()?;
    tx.execute("UPDATE remote_dispatch_knowledge SET record=?5 WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id,encode(&value)?])?;
    Ok(())
}

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct Archive {
    pub key:OperationKey,pub original:IntentMetadata,pub intent_digest:String,pub root_store_id:String,
    pub closed_store_incarnation:String,pub expired_at_ms:u64,pub closed_at_ms:u64,pub purge_after_ms:u64,
    pub payload_compacted:bool,pub record_digest:String,
}
impl Archive {
    fn calculate(&self)->Result<String,Error>{Ok(digest(&encode(&(
        "ox.remote.source-expired-never-dispatched.v1",&self.key,&self.original,&self.intent_digest,&self.root_store_id,
        &self.closed_store_incarnation,self.expired_at_ms,self.closed_at_ms,self.purge_after_ms,self.payload_compacted))?))}
}
pub(crate) fn archive(db:&Connection,key:&OperationKey)->Result<Option<Archive>,Error>{
    let raw:Option<String>=db.query_row("SELECT record FROM remote_source_archives
        WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],
        |r|row_text(r,0,16*1024)).optional()?;
    let Some(raw)=raw else{return Ok(None)};
    let value:Archive=decode(&raw)?;
    Ok(Some(value))
}
pub(super) fn message_fenced(db:&Connection,intent:&MessageIntent)->Result<bool,Error>{
    let s=&intent.source_work.endpoint;
    let key:Option<String>=db.query_row("SELECT operation_id FROM remote_source_archives WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND message_id=?4",
        params![s.account_subject,s.device_id,s.endpoint_id,intent.message_id],|r|row_text(r,0,36)).optional()?;
    Ok(key.is_some())
}
pub(crate) fn archives(db:&Connection,limit:usize,after:Option<&OperationKey>)->Result<Vec<Archive>,Error>{
    if limit==0 || limit>MAX_ROWS{return Err(invalid("source archive page must contain 1..64 rows"));}
    if let Some(key)=after{validate_keys(std::slice::from_ref(key))?;}
    let empty=OperationKey{source_account:String::new(),source_device:String::new(),source_endpoint:String::new(),operation_id:String::new()};
    let cursor=after.unwrap_or(&empty);
    let keys=db.prepare("SELECT source_account,source_device,source_endpoint,operation_id FROM remote_source_archives
        WHERE (source_account,source_device,source_endpoint,operation_id)>(?1,?2,?3,?4)
        ORDER BY source_account,source_device,source_endpoint,operation_id LIMIT ?5")?
        .query_map(params![cursor.source_account,cursor.source_device,cursor.source_endpoint,cursor.operation_id,limit],|r|Ok(OperationKey{source_account:r.get(0)?,source_device:r.get(1)?,source_endpoint:r.get(2)?,operation_id:r.get(3)?}))?
        .collect::<Result<Vec<_>,_>>()?;
    let mut result=Vec::new();let mut bytes=2;
    for key in keys {
        let value=archive(db,&key)?.ok_or_else(||corrupt("source archive row disappeared"))?;
        if !page_charge(&mut bytes,&value)? {break;}result.push(value);
    }
    Ok(result)
}

#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub(crate) enum Action {CloseExpiredNeverDispatched,CompactClosedPayload}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct Row {pub key:OperationKey,pub expected_digest:String,pub dependency_digest:String}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct Plan {pub store_incarnation:String,pub planned_at_ms:u64,pub retention_ms:u64,pub action:Action,pub rows:Vec<Row>,pub plan_digest:String}
fn validate_keys(keys:&[OperationKey])->Result<(),Error>{
    if keys.is_empty() || keys.len()>MAX_ROWS{return Err(invalid("source maintenance selection must contain 1..64 rows"));}
    let mut unique=BTreeSet::new();
    for key in keys {
        if key.source_account.is_empty() || key.source_account.len()>256 || key.source_account.chars().any(char::is_control)
            || key.source_device.is_empty() || key.source_device.len()>256 || key.source_device.chars().any(char::is_control)
            || !ox_host_wire::remote::canonical_uuid(&key.source_endpoint) || !ox_host_wire::remote::canonical_uuid(&key.operation_id)
            || !unique.insert(key) {return Err(invalid("invalid or duplicate source maintenance identity"));}
    }
    Ok(())
}
fn dependencies(db:&Connection,key:&OperationKey)->Result<String,Error>{
    let pins:u64=db.query_row("SELECT COUNT(*) FROM remote_retention_pins WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],|r|r.get(0))?;
    let authorizations:u64=db.query_row("SELECT COUNT(*) FROM remote_continuation_authorizations WHERE
        json_extract(intent,'$.source_work.endpoint.account_subject')=?1 AND json_extract(intent,'$.source_work.endpoint.device_id')=?2
        AND json_extract(intent,'$.source_work.endpoint.endpoint_id')=?3 AND json_extract(intent,'$.operation_id')=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],|r|r.get(0))?;
    if pins!=0 || authorizations!=0{return Err(Error::Deny("source maintenance has retained pin or continuation dependencies".into()));}
    Ok(digest(&encode(&(key,pins,authorizations))?))
}
fn expired_candidate(db:&Connection,key:&OperationKey,now:u64)->Result<MessageIntent,Error>{
    let row:Option<(String,String,Option<String>,Option<String>)>=db.query_row("SELECT o.intent,o.state,o.acceptance,p.receipt FROM remote_outbox o
        JOIN remote_operations p USING(source_account,source_device,source_endpoint,operation_id)
        WHERE o.source_account=?1 AND o.source_device=?2 AND o.source_endpoint=?3 AND o.operation_id=?4 AND p.direction='outbound'",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],
        |r|Ok((row_text(r,0,MAX_STORED_JSON)?,row_text(r,1,32)?,row_optional_text(r,2,MAX_RECEIPT)?,row_optional_text(r,3,MAX_RECEIPT)?))).optional()?;
    let (raw,state,accepted,decision)=row.ok_or_else(||Error::Deny("source expiry requires its native queued outbox".into()))?;
    let intent:MessageIntent=decode(&raw)?;
    if state!="queued" || accepted.is_some() || decision.is_some()
        || intent.requested_expiry_ms.0>now || intent.source_work.endpoint.root_store_id!=store_identity(db)?.root_store_id {
        return Err(Error::Deny("source expiry cannot settle a live, dispatched or foreign original".into()));
    }
    if knowledge(db,key)?.is_some(){return Err(Error::Deny("any prior dispatch knowledge prevents local expiry closure".into()));}
    let prior:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM remote_events WHERE domain_id=?1 AND kind='dispatch_unknown' AND digest=?2)",
        params![intent.operation_id,intent_digest(&intent)?],|r|r.get(0))?;
    if prior{return Err(Error::Deny("legacy unresolved dispatch prevents source expiry closure".into()));}
    dependencies(db,key)?;Ok(intent)
}
fn plan_digest(plan:&Plan)->Result<String,Error>{Ok(digest(&encode(&("ox.remote.source-maintenance-plan.v1",&plan.store_incarnation,
    plan.planned_at_ms,plan.retention_ms,&plan.action,&plan.rows))?))}
pub(crate) fn plan(db:&Connection,keys:&[OperationKey],now:u64,retention_ms:u64,action:Action)->Result<Plan,Error>{
    validate_keys(keys)?;integer(now)?;integer(retention_ms)?;
    if now==0 || now.checked_add(retention_ms).is_none_or(|n|n>9_007_199_254_740_991)
        || retention_ms<retention::MIN_RETENTION_MS || retention_ms>MAX_RETENTION_MS {
        return Err(invalid("source payload retention must be bounded between seven days and ten years"));
    }
    let mut rows=Vec::new();
    for key in keys {
        let expected_digest=match action {
            Action::CloseExpiredNeverDispatched=>intent_digest(&expired_candidate(db,key,now)?)?,
            Action::CompactClosedPayload=>{
                let archived=archive(db,key)?.ok_or_else(||Error::Deny("source payload is not archived".into()))?;
                if archived.payload_compacted {continue;}
                if now<archived.purge_after_ms || now.checked_sub(archived.closed_at_ms).is_none_or(|n|n<retention_ms) {
                    return Err(Error::Deny("source archival retention has not elapsed".into()));
                }
                archived.record_digest
            },
        };
        rows.push(Row{key:key.clone(),expected_digest,dependency_digest:dependencies(db,key)?});
    }
    let mut value=Plan{store_incarnation:store_identity(db)?.store_incarnation,planned_at_ms:now,retention_ms,action,rows,plan_digest:String::new()};
    value.plan_digest=plan_digest(&value)?;Ok(value)
}
pub(crate) fn apply(tx:&Transaction<'_>,selected:&Plan,now:u64)->Result<serde_json::Value,Error>{
    tx.execute_batch("SAVEPOINT remote_source_maintenance")?;
    match apply_inner(tx,selected,now){
        Ok(value)=>{tx.execute_batch("RELEASE remote_source_maintenance")?;Ok(value)},
        Err(error)=>{tx.execute_batch("ROLLBACK TO remote_source_maintenance; RELEASE remote_source_maintenance")?;Err(error)},
    }
}
fn apply_inner(tx:&Transaction<'_>,selected:&Plan,now:u64)->Result<serde_json::Value,Error>{
    let keys:Vec<_>=selected.rows.iter().map(|row|row.key.clone()).collect();
    let fresh=plan(tx,&keys,now,selected.retention_ms,selected.action.clone())?;
    if fresh.rows!=selected.rows{return Err(Error::Conflict("source maintenance rows or dependencies changed".into()));}
    let identity=store_identity(tx)?;
    for row in &selected.rows {
        let key=&row.key;
        match selected.action {
            Action::CloseExpiredNeverDispatched=>{
                let intent=expired_candidate(tx,key,now)?;
                let mut archived=Archive{key:key.clone(),original:IntentMetadata::from_intent(&intent),intent_digest:intent_digest(&intent)?,
                    root_store_id:identity.root_store_id.clone(),closed_store_incarnation:identity.store_incarnation.clone(),
                    expired_at_ms:intent.requested_expiry_ms.0,closed_at_ms:now,purge_after_ms:now.checked_add(selected.retention_ms).ok_or_else(||invalid("source retention clock overflow"))?,
                    payload_compacted:false,record_digest:String::new()};
                archived.record_digest=archived.calculate()?;
                tx.execute("INSERT INTO remote_source_archives VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![key.source_account,key.source_device,key.source_endpoint,key.operation_id,intent.message_id,encode(&archived)?,encode(&intent)?])?;
                let deleted=tx.execute("DELETE FROM remote_outbox WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND state='queued' AND acceptance IS NULL",
                    params![key.source_account,key.source_device,key.source_endpoint,key.operation_id])?;
                let operation=tx.execute("DELETE FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND receipt IS NULL AND direction='outbound'",
                    params![key.source_account,key.source_device,key.source_endpoint,key.operation_id])?;
                if deleted!=1 || operation!=1{return Err(corrupt("source expiry original changed before closure"));}
                event(tx,&key.operation_id,"source_expired_never_dispatched",&archived.intent_digest)?;
            },
            Action::CompactClosedPayload=>{
                let mut archived=archive(tx,key)?.ok_or_else(||corrupt("source archive disappeared"))?;
                archived.payload_compacted=true;archived.record_digest=archived.calculate()?;
                if tx.execute("UPDATE remote_source_archives SET record=?5,intent=NULL WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND intent IS NOT NULL",
                    params![key.source_account,key.source_device,key.source_endpoint,key.operation_id,encode(&archived)?])?!=1{return Err(corrupt("source payload compaction changed before commit"));}
                event(tx,&key.operation_id,"source_payload_compacted",&archived.intent_digest)?;
            },
        }
    }
    Ok(serde_json::json!({"schema":"ox.remote.source-maintenance-report.v1","action":selected.action,
        "rows":selected.rows.len(),"receiver_decision_created":false,"unknown_work_removed":false,"credit_refunded":false}))
}

pub(super) fn retirement_expectations(db:&Connection,endpoint:&EndpointRef)->Result<Vec<String>,Error>{
    let mut result=Vec::new();
    let mut query=db.prepare("SELECT source_account,source_device,source_endpoint,operation_id FROM remote_dispatch_knowledge ORDER BY source_account,source_device,source_endpoint,operation_id")?;
    let keys=query.query_map([],|r|Ok(OperationKey{source_account:r.get(0)?,source_device:r.get(1)?,source_endpoint:r.get(2)?,operation_id:r.get(3)?}))?.collect::<Result<Vec<_>,_>>()?;
    for key in keys {
        let value=knowledge(db,&key)?.ok_or_else(||corrupt("retirement dispatch knowledge disappeared"))?;
        if key.source_account==endpoint.account_subject && key.source_device==endpoint.device_id && key.source_endpoint==endpoint.endpoint_id {
            if value.terminal_digest.is_none(){return Err(Error::Deny("namespace retains unresolved original dispatch".into()));}
            dependencies(db,&key)?;result.push(value.record_digest);
        }
    }
    let mut query=db.prepare("SELECT source_account,source_device,source_endpoint,operation_id FROM remote_source_archives ORDER BY source_account,source_device,source_endpoint,operation_id")?;
    let keys=query.query_map([],|r|Ok(OperationKey{source_account:r.get(0)?,source_device:r.get(1)?,source_endpoint:r.get(2)?,operation_id:r.get(3)?}))?.collect::<Result<Vec<_>,_>>()?;
    for key in keys {
        let value=archive(db,&key)?.ok_or_else(||corrupt("retirement source archive disappeared"))?;
        if stable_endpoint(&value.original.source_work.endpoint,endpoint) || stable_endpoint(&value.original.target,endpoint){
            dependencies(db,&key)?;result.push(value.record_digest);
        }
    }
    Ok(result)
}
