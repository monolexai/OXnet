use crate::Error;
use ox_host_wire::host::{Failure,Writer};
use rusqlite::{Connection,OptionalExtension,params};
use serde::Serialize;
use serde_json::{Value,json};

pub(crate) const STOP_LIMIT:usize=ox_host_wire::DEFAULT_MAX_FRAME_BYTES/4096;
pub(crate) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_agent_gates(
        session_id TEXT PRIMARY KEY,open INTEGER NOT NULL CHECK(open IN (0,1)),
        revision INTEGER NOT NULL CHECK(revision>0),writer TEXT NOT NULL);")?;Ok(())
}
#[derive(Debug,Clone,Serialize,PartialEq,Eq)]
pub(crate) struct Gate {pub session:String,pub open:bool,pub revision:u64}
fn stored(db:&Connection,session:&str)->Result<(Gate,Option<Writer>),Error> {
    if !super::runtime::identity(session) {return Err(Error::Usage("invalid agent identity".into()));}
    let row:Option<(i64,i64,Option<String>)>=db.prepare_cached("SELECT open,revision,writer FROM host_agent_gates WHERE session_id=?1")?
        .query_row([session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((open,revision,raw))=row else {return Ok((Gate{session:session.into(),open:true,revision:0},None));};
    let writer:Writer=serde_json::from_str(&raw.ok_or_else(||Error::Custody("missing agent gate writer".into()))?)
        .map_err(|_|Error::Custody("malformed agent gate writer".into()))?;
    Ok((Gate{session:session.into(),open:open==1,revision:revision as u64},Some(writer)))
}
pub(crate) fn state(db:&Connection,session:&str)->Result<Gate,Error> {stored(db,session).map(|v|v.0)}
pub(crate) fn ensure_open(db:&Connection,session:&str)->Result<(),Error> {
    if !state(db,session)?.open {return Err(Error::Deny("agent is closed to new admission".into()));}Ok(())
}
pub(super) fn set(db:&rusqlite::Transaction<'_>,writer:&Writer,open:bool,expected:u64,now:u64)->Result<Value,Error> {
    super::store::check_writer(db,writer,now)?;
    let (prior,_)=stored(db,&writer.session)?;
    if expected.checked_add(1)==Some(prior.revision) && prior.open==open {
        return Ok(json!({"gate":prior,"replayed":true}));
    }
    let next=prior.revision.checked_add(1).filter(|n|*n<=i64::MAX as u64)
        .ok_or_else(||Error::Usage("agent gate revision exceeds storage range".into()))?;
    db.execute("INSERT INTO host_agent_gates(session_id,open,revision,writer) VALUES(?1,?2,?3,?4)
        ON CONFLICT(session_id) DO UPDATE SET open=excluded.open,revision=excluded.revision,writer=excluded.writer",
        params![writer.session,open,next,serde_json::to_string(writer)?])?;
    Ok(json!({"gate":Gate{session:writer.session.clone(),open,revision:next},"replayed":false}))
}
pub(crate) fn operations(db:&Connection,session:&str)->Result<Vec<String>,Error> {
    let mut stmt=db.prepare("SELECT id FROM admissions
        WHERE session_id=?1 AND state IN ('queued','running') ORDER BY seq LIMIT ?2")?;
    let rows=stmt.query_map(params![session,STOP_LIMIT+1],|r|r.get::<_,Option<String>>(0))?.collect::<Result<Vec<_>,_>>()?;
    if rows.len()>STOP_LIMIT {return Err(Error::Budget("stop-agent selection exceeds bounded receipt capacity".into()));}
    Ok(rows.into_iter().filter_map(|id|id.filter(|s|super::runtime::identity(s))).collect())
}
pub(crate) fn stop(session:&str,operations:Vec<String>,mut cancel:impl FnMut(String)->Result<Value,Failure>)->Value {
    let mut results=Vec::with_capacity(operations.len());let mut all_ok=true;
    for operation in operations {
        let result=match cancel(operation.clone()) {
            Ok(receipt)=>{
                let state=receipt["state"].as_str().filter(|s|s.len()<=16);
                let confirmed=state==Some("cancelled") && receipt["executionId"].is_null();
                json!({"operation":operation,"ok":true,"signal_sent":receipt["signal_sent"]==true,
                    "state":state,"completion_confirmed":confirmed,"durable":confirmed})
            },
            Err(failure)=>{all_ok=false;json!({"operation":operation,"ok":false,"failure":failure,"completion_confirmed":false})},
        };results.push(result);
    }
    json!({"session":session,"selection":"single_snapshot","selection_limit":STOP_LIMIT,
        "ok":all_ok,"operations":results,"terminal_completion_requires_readback":true})
}

