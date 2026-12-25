use super::worker::{self, Config};
use crate::{
    journal::{segment::Lease, Journal},
    tools::ToolOutput,
    Error,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
fn hash(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes.as_ref()))
}
pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS service_requests(child_session TEXT PRIMARY KEY,request TEXT NOT NULL,digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS service_results(child_session TEXT PRIMARY KEY,execution_id TEXT NOT NULL UNIQUE,
        request_digest TEXT NOT NULL,outcome TEXT NOT NULL,digest TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('ready','rejected')),
        delivery TEXT NOT NULL DEFAULT 'pending' CHECK(delivery IN ('pending','joined','rejected_stale')));")?;
    Ok(())
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
struct Source {
    history: i64,
    envelope: i64,
    head_digest: String,
    resources_digest: String,
    policy: String,
}
#[derive(Clone, Serialize, Deserialize, Debug)]
pub(crate) struct Request {
    version: u32,
    adapter: String,
    child: String,
    parent: Lease,
    call: String,
    source: Source,
    query: String,
}
fn source(db: &Connection, parent: &Lease) -> Result<Source, Error> {
    let (history,envelope,head,resources_digest):(i64,i64,String,String)=db.query_row("SELECT h.revision,e.revision,h.document,r.digest
        FROM session_documents h JOIN session_heads e ON e.thread_id=h.session_id JOIN host_admission_resources r ON r.session_id=h.session_id
        WHERE h.session_id=?1 AND r.operation_id=?2",
        params![parent.work.session,parent.work.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    Ok(Source {
        history,
        envelope,
        head_digest: hash(head),
        resources_digest,
        policy: super::domains::POLICY.into(),
    })
}
pub(crate) fn create(
    tx: &Transaction<'_>,
    parent: &Lease,
    call: &str,
    child: &str,
    query: &str,
) -> Result<(), Error> {
    if query.trim().is_empty() {
        return Err(Error::Budget("history_search query is empty".into()));
    }
    let req = Request {
        version: 1,
        adapter: "history_search".into(),
        child: child.into(),
        parent: parent.clone(),
        call: call.into(),
        source: source(tx, parent)?,
        query: query.into(),
    };
    let raw = serde_json::to_string(&req)?;
    tx.execute(
        "INSERT INTO service_requests VALUES(?1,?2,?3)",
        params![child, raw, hash(&raw)],
    )?;
    Ok(())
}
pub(crate) fn load(db: &Connection, child: &str) -> Result<Option<Request>, Error> {
    let row:Option<String>=db.query_row("SELECT request FROM service_requests WHERE child_session=?1",[child],|r|r.get(0)).optional()?;
    let Some(raw) = row else {
        return Ok(None);
    };
    let req: Request = serde_json::from_str(&raw)?;
    Ok(Some(req))
}
fn check() -> Result<(), Error> {
    if crate::abort_requested() {
        return Err(Error::Cancelled("native service cancelled"));
    }
    Ok(())
}
fn compute(config: &Config, req: &Request) -> Result<Value, Error> {
    check()?;
    let quota = worker::context_memory()
        .ok_or_else(|| Error::Custody("native service context quota missing".into()))?;
    let selected = crate::session::managed::load_checked(
        &config.root,
        &req.parent.work.session,
        quota.clone(),
        check,
    )?
    .ok_or_else(|| Error::Custody("native service selected source unavailable".into()))?;
    let mut matches = Vec::new();
    let mut more = false;
    for doc in selected.entries.iter() {
        check()?;
        let entry = doc.root();
        if let Some(message) =
            crate::managed_context::entry(entry, quota.clone())?
        {
            let role = &message.role;
            let text = message.text.as_str();
            let Some(at) = text.find(&req.query) else {
                continue;
            };
            if matches.len() == 8 {
                more = true;
                break;
            }
            let mut start = at.saturating_sub(128);
            while !text.is_char_boundary(start) {
                start += 1;
            }
            let mut end = (start + 2048).min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            matches.push(
                json!({"entryId":entry.get("id").and_then(|v|v.as_str()),"role":role,
                "text":&text[start..end],"clipped":start!=0 || end!=text.len()}),
            );
        }
    }
    let body = json!({"adapter":"history_search","version":1,"sourceSession":req.parent.work.session,"sourceRevision":selected.revision,
        "query":req.query,"matches":matches,"moreMatches":more,"matchUnit":"entry","caseSensitive":true});
    check()?;
    Ok(ToolOutput::text(serde_json::to_string(&body)?).into_record())
}
pub(crate) fn run(
    work: &ox_host_wire::host::Work,
    config: &Config,
    req: Request,
) -> Result<crate::prompt_segment::Exit, Error> {
    let custody = Arc::new(crate::execution_lease::ExecutionLease::acquire(
        &config.root,
        &work.session,
    )?);
    worker::retain_custody(custody.clone())?;
    let mut journal = Journal::open(&config.root)?;
    let execution = uuid::Uuid::new_v4().to_string();
    let raw = serde_json::to_string(&req)?;
    let request_digest = hash(&raw);
    journal.claim_native_service(work,&execution,&json!({"nativeService":req.adapter,"serviceRequest":request_digest,
        "model":null,"provider":null,"event_buffer_bytes":config.event_bytes}))?;
    journal.execute_finalized(&execution,|j| {
        j.start_segment(work,&execution,&custody)?;
        let result=compute(config,&req)?;
        Ok(result)
    },|tx,outcome| {
        let rejection=if crate::abort_requested() {Some("cancelled")}else{None};
        if let Some(reason)=rejection {*outcome=ToolOutput::denied(format!("Native service result rejected: {reason}")).into_record();}
        let raw=serde_json::to_string(outcome)?;
        tx.execute("INSERT INTO service_results(child_session,execution_id,request_digest,outcome,digest,state) VALUES(?1,?2,?3,?4,?5,?6)",
            params![req.child,execution,request_digest,raw,hash(&raw),if rejection.is_some(){"rejected"}else{"ready"}])?;Ok(())
    })?;
    Ok(crate::prompt_segment::Exit::Completed(work.session.clone()))
}
pub(crate) fn outcome(
    db: &Connection,
    child: &str,
    execution: &str,
) -> Result<Option<Value>, Error> {
    if load(db, child)?.is_none() {
        return Ok(None);
    }
    let row:Option<String>=db.query_row("SELECT outcome FROM service_results WHERE child_session=?1 AND execution_id=?2",
        params![child,execution],|r|r.get(0)).optional()?;
    let raw=row.ok_or_else(||Error::Custody("native service result missing or invalid digest metadata".into()))?;
    Ok(Some(serde_json::from_str(&raw)?))
}
pub(crate) fn joined(tx: &Transaction<'_>, child: &str) -> Result<(), Error> {
    tx.execute("UPDATE service_results SET delivery='joined' WHERE child_session=?1 AND delivery='pending'",[child])?;
    Ok(())
}
