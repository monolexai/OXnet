use crate::Error;
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::{Value,json};
use ox_host_wire::host::PeerRef;

fn corrupt()->Error {Error::Custody("invalid canonical graph observation binding".into())}
fn optional_text(row:&rusqlite::Row<'_>,column:usize,limit:usize)->Result<Option<String>,Error> {
    match row.get_ref(column)? {
        rusqlite::types::ValueRef::Null=>Ok(None),
        rusqlite::types::ValueRef::Text(raw) if raw.len()<=limit=>
            Ok(Some(std::str::from_utf8(raw).map_err(|_|corrupt())?.to_owned())),
        _=>Err(corrupt()),
    }
}
fn text(row:&rusqlite::Row<'_>,column:usize,limit:usize)->Result<String,Error> {
    optional_text(row,column,limit)?.ok_or_else(corrupt)
}
fn reference(session:String,operation:String)->Result<PeerRef,Error> {
    let r=PeerRef{session,operation};r.validate().map_err(|_|corrupt())?;Ok(r)
}
fn execution_outcome(db:&Connection,actor:&PeerRef,execution:Option<&str>)->Result<Value,Error> {
    let (pending,quarantined):(bool,bool)=db.prepare_cached("SELECT
        EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2),
        EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2)")?.query_row(
        params![actor.session,actor.operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut kind=None;let mut cause=None;let mut operation_state=None;
    if let Some(execution)=execution {
        let mut query=db.prepare_cached("SELECT o.state,x.kind,x.cause FROM operations o LEFT JOIN execution_outcomes x ON x.operation_id=o.id
            WHERE o.id=?1 AND o.session_id=?2")?;
        let mut rows=query.query(params![execution,actor.session])?;
        let row=rows.next()?.ok_or_else(corrupt)?;
        let state=text(row,0,16)?;kind=optional_text(row,1,32)?;cause=optional_text(row,2,32)?;
        operation_state=Some(state);
    }
    let uncertain=quarantined || kind.as_deref()==Some("uncertain");
    let status=if uncertain {"uncertain"}else if pending {"verification_pending"}
        else if kind.is_some() {"terminal_recorded"}else if execution.is_some() {"in_progress"}else {"unclaimed"};
    Ok(json!({"kind":kind,"cause":cause,"operation_state":operation_state,"status":status,
        "uncertain":uncertain,"host_verification_pending":pending,"quarantined":quarantined}))
}
fn physical(db:&Connection,actor:&PeerRef,execution:Option<&str>,segment_row:Option<&(u64,i64,String)>,outcome:&Value)->Result<Value,Error> {
    let ready:Option<Option<String>>=db.prepare_cached("SELECT reference FROM host_events WHERE session_id=?1 AND kind='worker_ready' AND json_extract(reference,'$.work.operation')=?2
        ORDER BY seq DESC LIMIT 1")?.query_row(params![actor.session,actor.operation],|r|r.get(0)).optional()?;
    let (value,source)=if let Some(raw)=ready {
        (Some(serde_json::from_str::<Value>(&raw.ok_or_else(corrupt)?).map_err(|_|corrupt())?),"worker_ready")
    }else if let Some(execution)=execution {
            let raw:Option<String>=db.prepare_cached("SELECT json_extract(payload,'$.worker_execution') FROM operations WHERE id=?1 AND session_id=?2")?.query_row(
                params![execution,actor.session],|r|r.get(0))?;
            (raw.map(|raw|serde_json::from_str::<Value>(&raw).map_err(|_|corrupt())).transpose()?,"admission_start")
    }else {(None,"unobserved")};
    let Some(value)=value else {return Ok(json!({"pid":null,"liveness":"not_checked","source":"unobserved","binding":"unobserved"}));};
    let pid=value["pid"].as_u64();
    let work:ox_host_wire::host::Work=serde_json::from_value(value["work"].clone()).map_err(|_|corrupt())?;
    let executor=value["executor"].as_str();
    let segment=if source=="worker_ready" {value["segment"].as_u64()}else {None};
    let current=crate::journal::adoption::current_work(db,&actor.session,&actor.operation)?;
    let boot_current:bool=db.prepare_cached("SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)")?.query_row([&work.boot],|r|r.get(0))?;
    let current_segment=segment_row.is_some_and(|(revision,_,state)| {
        let witnessed=if source=="worker_ready" {segment==Some(*revision)}else {*revision==1};
        work==current && witnessed && boot_current && state=="running"
            && outcome["uncertain"]!=true && outcome["kind"].is_null()
    });
    let binding=if current_segment {"current_segment_record"}
        else if execution.is_none() && work==current && boot_current {"preclaim_dispatch_record"}else {"historical_execution_record"};
    Ok(json!({"pid":pid,"executor":executor,"source":source,"recorded_segment":segment,
        "boot":work.boot,"generation":work.generation,"dispatch":work.dispatch,"binding":binding,"liveness":"not_checked"}))
}
pub(crate) fn page(db:&Connection,session:&str,operation:&str,after:i64,limit:u16)->Result<Value,Error> {
    let selected=reference(session.into(),operation.into()).map_err(|_|Error::Usage("invalid graph selector".into()))?;
    if limit>64 {return Err(Error::Usage("graph page requires after>=0 and limit1..64".into()));}
    let tx=db.unchecked_transaction()?;
    let (family,depth)=tx.prepare_cached("SELECT f.family,COALESCE(f.depth,0) FROM admissions a
        LEFT JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
        WHERE a.session_id=?1 AND a.id=?2")?
        .query_row(params![session,operation],|row|Ok((optional_text(row,0,128),row.get::<_,u32>(1)?))).optional()?
        .ok_or_else(||Error::Conflict("graph admission not found".into()))?;
    let family=family?;
    let root=if let Some(family)=family.as_ref().filter(|_|depth!=0) {
        let (_,s,a)=super::family::graph_policy(&tx,family)?;reference(s,a)?
    }else {selected.clone()};
    let mut query=tx.prepare_cached("WITH members(session_id,admission_id,depth) AS (
        SELECT session_id,admission_id,depth FROM admission_families WHERE family=?2
        UNION ALL SELECT ?3,?4,0 WHERE ?2 IS NULL
        )
        SELECT a.seq,a.session_id,a.id,a.state,a.execution_id,
        COALESCE(json_extract(a.payload,'$.config.executor'),'in_process'),
        m.depth FROM members m JOIN admissions a ON a.session_id=m.session_id AND a.id=m.admission_id
        WHERE a.seq>?1
        ORDER BY a.seq LIMIT ?5")?;
    let mut rows=query.query(params![after,family,session,operation,u32::from(limit)+1])?;
    let mut nodes=Vec::new();let mut next=after;let mut more=false;
    while let Some(row)=rows.next()? {
        if nodes.len()==usize::from(limit) {more=true;break;}
        let seq:i64=row.get(0)?;
        let actor=reference(text(row,1,128)?,text(row,2,128)?)?;
        let state=text(row,3,16)?;
        let execution=optional_text(row,4,128)?;
        if execution.as_ref().is_some_and(|s|!super::runtime::identity(s)) {return Err(corrupt());}
        let executor:String=row.get(5)?;
        let depth:u32=row.get(6)?;
        let parent:Option<(String,String,String,String,u64,i64,String)>=tx.prepare_cached("SELECT a.session_id,a.id,c.parent_execution,c.call_id,c.parent_revision,c.ordinal,c.state
            FROM execution_children c JOIN admissions a ON a.execution_id=c.parent_execution WHERE c.child_session=?1 AND ?2='child'")?.query_row(
            params![actor.session,actor.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?;
        let parent=match parent {Some((s,a,execution,call,revision,ordinal,state))=>{
            let parent=reference(s,a)?;
            json!({"admission":parent,"execution":execution,"call":call,"revision":revision,"ordinal":ordinal,"dependency":state})
        },None=>Value::Null};
        let segment:Option<(u64,i64,String)>=if let Some(execution)=&execution {
            tx.prepare_cached("SELECT revision,lease_epoch,state FROM execution_segments WHERE operation_id=?1 AND session_id=?2")?.query_row(
                params![execution,actor.session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?
        }else {None};
        let outcome=execution_outcome(&tx,&actor,execution.as_deref())?;
        let physical=physical(&tx,&actor,execution.as_deref(),segment.as_ref(),&outcome)?;
        let segment=match segment {Some((revision,epoch,state))=>{
            json!({"revision":revision,"epoch":epoch,"state":state})
        },None=>Value::Null};
        let (links,pending,acknowledged,revoked):(u64,u64,u64,u64)=tx.prepare_cached("SELECT
            (SELECT COUNT(*) FROM peer_links WHERE linked=1 AND ((left_session=?1 AND left_operation=?2) OR (right_session=?1 AND right_operation=?2))),
            (SELECT COUNT(*) FROM peer_messages WHERE target_session=?1 AND target_operation=?2 AND state='pending'),
            (SELECT COUNT(*) FROM peer_messages WHERE target_session=?1 AND target_operation=?2 AND state='acknowledged'),
            (SELECT COUNT(*) FROM peer_messages WHERE target_session=?1 AND target_operation=?2 AND state='revoked')")?.query_row(
            params![actor.session,actor.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        let outcome_label=if outcome["uncertain"]==true {"uncertain"}else {outcome["kind"].as_str().unwrap_or("unsettled")};
        let gate=super::lifecycle::state(&tx,&actor.session)?;
        nodes.push(json!({"seq":seq,"admission":actor,"root":root,"depth":depth,"parent":parent,"state":state,
            "executor":executor,"execution":execution,"outcome":outcome_label,"execution_outcome":outcome,"segment":segment,"physical":physical,"gate":gate,
            "mail":{"scope":"retained_all_boots","linked":links,"received_pending":pending,"received_acknowledged":acknowledged,"received_revoked":revoked}}));next=seq;
    }
    let logical_nodes:u64=if after==0 && !more {
        nodes.len() as u64
    }else if let Some(id)=&family {
        tx.prepare_cached("SELECT COUNT(*) FROM admission_families f
            JOIN admissions a ON a.session_id=f.session_id AND a.id=f.admission_id
            WHERE f.family=?1")?.query_row([id],|row|row.get(0))?
    }else {1};
    let result=json!({"selected":selected,"root":root,"family":family,"nodes":nodes,"after":after,"next":next,"has_more":more,
        "snapshot":"page_scoped","observation_only":true,"logical_nodes":logical_nodes,
        "physical_liveness":"not_checked","resource_residency_observation":"separate_host_hello_snapshot"});
    drop(rows);drop(query);tx.commit()?;Ok(result)
}

