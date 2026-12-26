use super::store::Store;
use crate::Error;
use rusqlite::{Connection,params,OptionalExtension};
use serde_json::{Value,json};

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_events(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,kind TEXT NOT NULL,reference TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS host_events_session ON host_events(session_id,seq);
        CREATE INDEX IF NOT EXISTS host_events_worker_ready ON host_events(session_id,seq) WHERE kind='worker_ready';
        CREATE INDEX IF NOT EXISTS host_approval_source ON host_events(json_extract(reference,'$.source'),json_extract(reference,'$.seq')) WHERE kind='approval';
        DROP TRIGGER IF EXISTS host_approval_reference_bound;
        DROP TRIGGER IF EXISTS host_approval_publication;
        CREATE TRIGGER IF NOT EXISTS host_approval_publication AFTER INSERT ON approval_events BEGIN
            INSERT INTO host_events(session_id,kind,reference)
                SELECT o.session_id,'approval',json_object('source','approval_events','seq',NEW.seq,
                    'execution',a.operation_id,'call',a.call_id,'approval',a.id,'kind',NEW.kind)
                FROM approval_requests a JOIN operations o ON o.id=a.operation_id WHERE a.id=NEW.request_id; END;
        CREATE TRIGGER IF NOT EXISTS host_verification_quarantine_publication AFTER INSERT ON host_verification_quarantine BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'quarantine',
                json_object('operation',NEW.operation_id,'reason','worker_receipt_unverified')); END;
        DROP TRIGGER IF EXISTS host_adoption_publication;
        CREATE TRIGGER IF NOT EXISTS host_adoption_publication AFTER INSERT ON execution_adoptions BEGIN
            INSERT INTO host_events(session_id,kind,reference)
                SELECT session_id,'adoption',json_object('source','execution_adoptions','seq',NEW.seq,
                    'operation',id,'execution',NEW.execution_id,'revision',NEW.from_revision,'boot',NEW.to_boot)
                FROM admissions WHERE execution_id=NEW.execution_id; END;
        CREATE TRIGGER IF NOT EXISTS host_admission_publication AFTER INSERT ON admission_events BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'admission',
                json_object('source','admission_events','seq',NEW.seq,'operation',NEW.admission_id,'kind',NEW.kind)); END;
        CREATE TRIGGER IF NOT EXISTS host_steer_publication AFTER INSERT ON host_steers BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'steer',
                json_object('source','host_steers','seq',NEW.seq,'operation',NEW.operation_id,
                    'steer',NEW.steer_id,'kind','queued')); END;
        CREATE TRIGGER IF NOT EXISTS host_steer_delivery_publication AFTER UPDATE OF delivered ON host_steers
            WHEN NEW.delivered=1 AND OLD.delivered=0 BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'steer',
                json_object('source','host_steers','seq',NEW.seq,'operation',NEW.operation_id,
                    'steer',NEW.steer_id,'kind','delivered')); END;
        CREATE TRIGGER IF NOT EXISTS host_steer_cancel_publication AFTER UPDATE OF cancelled ON host_steers
            WHEN NEW.cancelled=1 AND OLD.cancelled=0 BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'steer',
                json_object('source','host_steers','seq',NEW.seq,'operation',NEW.operation_id,
                    'steer',NEW.steer_id,'kind','cancelled')); END;
        CREATE TRIGGER IF NOT EXISTS host_compaction_publication AFTER INSERT ON host_compactions BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'compaction',
                json_object('source','host_compactions','seq',NEW.seq,'compaction',NEW.compaction_id,
                    'reason',NEW.reason,'kind','started')); END;
        CREATE TRIGGER IF NOT EXISTS host_compaction_end_publication AFTER UPDATE OF finished ON host_compactions
            WHEN NEW.finished=1 AND OLD.finished=0 BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'compaction',
                json_object('source','host_compactions','seq',NEW.seq,'compaction',NEW.compaction_id,
                    'reason',NEW.reason,'kind','finished','revision',NEW.revision,
                    'compacted',NEW.compacted,'kept',NEW.kept,'error',NEW.error)); END;
        DROP TRIGGER IF EXISTS host_journal_publication;
        CREATE TRIGGER IF NOT EXISTS host_journal_publication AFTER INSERT ON journal_events BEGIN
            INSERT INTO host_events(session_id,kind,reference)
                SELECT session_id,'execution',json_object('source','journal_events','seq',NEW.seq,'execution',NEW.operation_id,'kind',NEW.kind)
                FROM operations WHERE id=NEW.operation_id; END;
        CREATE TRIGGER IF NOT EXISTS host_writer_grant_publication AFTER INSERT ON host_writers BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'writer',
                json_object('boot',NEW.boot,'generation',NEW.generation,'epoch',NEW.epoch,'expires',NEW.expires)); END;
        CREATE TRIGGER IF NOT EXISTS host_writer_change_publication AFTER UPDATE ON host_writers BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'writer',
                json_object('boot',NEW.boot,'generation',NEW.generation,'epoch',NEW.epoch,'expires',NEW.expires)); END;")?;
    let _=db.execute_batch("CREATE INDEX IF NOT EXISTS host_events_turn_ended ON host_events(session_id,json_extract(reference,'$.operation')) WHERE kind='turn_ended_with_host';");
    Ok(())
}
pub(super) fn backfill_approvals(db:&Connection)->Value {
    if let Err(error)=db.execute_batch("SAVEPOINT approval_publication") {
        return json!({"state":"deferred","error":error.to_string(),"observation_only":true});
    }
    let repair=||->Result<(usize,i64),Error> {
        let orphans:i64=db.query_row("SELECT COUNT(*) FROM approval_events e
            LEFT JOIN approval_requests a ON a.id=e.request_id LEFT JOIN operations o ON o.id=a.operation_id
            WHERE a.id IS NULL OR o.id IS NULL",[],|r|r.get(0))?;
        let published=db.execute("INSERT INTO host_events(session_id,kind,reference)
            SELECT o.session_id,'approval',json_object('source','approval_events','seq',e.seq,
                'execution',a.operation_id,'call',a.call_id,'approval',a.id,'kind',e.kind)
            FROM approval_events e JOIN approval_requests a ON a.id=e.request_id JOIN operations o ON o.id=a.operation_id
            WHERE NOT EXISTS(SELECT 1 FROM host_events h WHERE h.kind='approval'
                AND json_extract(h.reference,'$.source')='approval_events' AND json_extract(h.reference,'$.seq')=e.seq)
            ORDER BY e.seq",[])?;
        Ok((published,orphans))
    };
    match repair() {
        Ok((published,orphans))=>match db.execute_batch("RELEASE approval_publication") {
            Ok(())=>json!({"state":if orphans==0 {"current"} else {"partial"},"published":published,
                "orphan_source_events":orphans,"observation_only":true}),
            Err(error)=>{let _=db.execute_batch("ROLLBACK TO approval_publication; RELEASE approval_publication");
                json!({"state":"deferred","error":error.to_string(),"observation_only":true})},
        },
        Err(error)=>{
            let _=db.execute_batch("ROLLBACK TO approval_publication; RELEASE approval_publication");
            json!({"state":"deferred","error":error.to_string(),"observation_only":true})
        }
    }
}
pub(super) fn init_history(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TRIGGER IF NOT EXISTS host_envelope_insert_publication AFTER INSERT ON session_heads BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.thread_id,'envelope',json_object('revision',NEW.revision)); END;
        CREATE TRIGGER IF NOT EXISTS host_envelope_update_publication AFTER UPDATE ON session_heads BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.thread_id,'envelope',json_object('revision',NEW.revision)); END;
        CREATE TRIGGER IF NOT EXISTS host_history_insert_publication AFTER INSERT ON session_documents BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'history',json_object('revision',NEW.revision)); END;
        CREATE TRIGGER IF NOT EXISTS host_history_update_publication AFTER UPDATE ON session_documents BEGIN
            INSERT INTO host_events(session_id,kind,reference) VALUES(NEW.session_id,'history',json_object('revision',NEW.revision)); END;")?;Ok(())
}
impl Store {
    pub fn operation(&self,input:&crate::journal::AdmissionRef,include_message:bool)->Result<Value,Error> {
        operation(&mut *self.db()?,input,include_message)
    }
    pub fn snapshot(&self,session:&str,counts:bool)->Result<Value,Error> {
        snapshot(&mut *self.db()?,session,counts.then_some(&mut CountCache::default()))
    }
    pub fn events(&self,session:&str,after:u64)->Result<Value,Error> {
        events(&mut *self.db()?,session,after)
    }
}

pub(super) fn operation(db:&mut Connection,input:&crate::journal::AdmissionRef,include_message:bool)->Result<Value,Error> {
    let tx=db.transaction()?;
    let receipt=crate::journal::intake::receipt(&tx,input)?;
    let mut receipt=operation_status(&tx,input,receipt)?;
    if let Some(bash)=super::human_bash::receipt(&tx,&input.session_id,&input.id)? {
        receipt["humanBash"]=bash;
    }
    if receipt["state"] == "completed" {
        let entry:Option<(String,i64,i64)> = tx.prepare_cached(
            "SELECT n.id,n.seq,d.revision FROM completion_links c
             JOIN history_nodes n ON n.session_id=c.session_id AND n.id=c.entry_id
             JOIN session_documents d ON d.session_id=c.session_id
             WHERE c.operation_id=?1 AND c.session_id=?2")?.query_row(
            params![receipt["executionId"].as_str(), input.session_id],
            |row| Ok((row.get(0)?, row.get::<_,i64>(1)?-1, row.get(2)?)),
        ).optional()?;
        if let Some((entry, after, revision)) = entry {
            receipt["completionEntry"] = json!({"id":entry,"after":after,"revision":revision});
            if include_message {
                attach_completion_message(&tx, &mut receipt, &input.session_id, &entry, after);
            }
        }
    }
    tx.commit()?;Ok(receipt)
}

fn attach_completion_message(tx:&rusqlite::Transaction<'_>, receipt:&mut Value, session:&str, entry:&str, after:i64) {
    let limit = crate::session::HISTORY_PAGE_BYTES;
    let Ok(used) = crate::bounded_json::measure(receipt,limit) else {return};
    let Some(remaining) = limit.checked_sub(used + br#","message":"#.len()) else {return};
    let Some(message) = crate::session::Session::completion_message_in(tx,session,entry,after,remaining) else {return};
    if crate::bounded_json::measure(&message,remaining).is_ok() {
        receipt["completionEntry"]["message"] = message;
    }
}

pub(super) fn operation_summary_in(db:&Connection,input:&crate::journal::AdmissionRef)->Result<Value,Error> {
    operation_status(db,input,crate::journal::intake::receipt_summary(db,input)?)
}

fn operation_status(db:&Connection,input:&crate::journal::AdmissionRef,mut receipt:Value)->Result<Value,Error> {
    let custody_operation=receipt["batchLeader"].as_str().unwrap_or(&input.id);
    let (pending,quarantined,settled):(bool,bool,bool)=db.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM host_unfinished_verification v JOIN host_dispatches d
        ON d.session_id=v.session_id AND d.operation_id=v.operation_id JOIN host_incarnation h ON h.singleton=1
        WHERE v.session_id=?1 AND v.operation_id=?2 AND COALESCE((SELECT x.to_boot FROM execution_adoptions x
            JOIN admissions a ON a.execution_id=x.execution_id WHERE a.session_id=d.session_id AND a.id=d.operation_id ORDER BY x.seq DESC LIMIT 1),d.boot)!=h.boot),
         EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2),
         EXISTS(SELECT 1 FROM host_events WHERE session_id=?1 AND kind='turn_ended_with_host'
            AND json_extract(reference,'$.operation')=?3)")?
        .query_row(params![input.session_id,custody_operation,input.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if pending {
        receipt["hostRecovery"]=json!({"state":"quarantined","reason":"dispatch_verification_pending",
            "integrity_unknown":true,"replay_allowed":false});
    }
    if quarantined {
        receipt["hostRecovery"]=json!({"state":"quarantined","reason":"worker_receipt_unverified",
            "integrity_unknown":true,"replay_allowed":false});
    }
    if settled {receipt["endedWithWorker"]=json!(true);}
    let unresolved=!settled && (matches!(receipt["state"].as_str(),Some("queued"|"running"))
        || receipt["executionOutcome"]["kind"]=="uncertain");
    if unresolved {
        let custody_operation=receipt["batchLeader"].as_str().unwrap_or(&input.id);
        let old:bool=db.prepare_cached("SELECT EXISTS(SELECT 1 FROM host_dispatches d JOIN host_incarnation h ON h.singleton=1
            WHERE d.session_id=?1 AND d.operation_id=?2 AND COALESCE((SELECT x.to_boot FROM execution_adoptions x
                JOIN admissions a ON a.execution_id=x.execution_id WHERE a.session_id=d.session_id AND a.id=d.operation_id ORDER BY x.seq DESC LIMIT 1),d.boot)!=h.boot)")?
            .query_row(params![input.session_id,custody_operation],|r|r.get(0))?;
        if old {
            receipt["hostRecovery"]=json!({"state":"quarantined","reason":"prior_boot_dispatch",
                "outcome_unknown":true,"replay_allowed":false});
        }
    }
    Ok(receipt)
}
#[derive(Default)]
pub(super) struct CountCache {
    source: Option<[u8; 16]>,
    sessions: std::collections::HashMap<String, (i64, ox_host_wire::host::MessageCounts)>,
}

fn message_counts(db: &Connection, session: &str, cache: &mut CountCache) -> Result<Value, Error> {
    #[derive(serde::Deserialize)]
    struct Entry<'a> {
        #[serde(borrow)]
        message: Message<'a>,
    }
    #[derive(serde::Deserialize)]
    struct Message<'a> {
        #[serde(default)]
        role: String,
        #[serde(borrow)]
        content: Option<&'a serde_json::value::RawValue>,
    }
    #[derive(serde::Deserialize)]
    struct Block {
        #[serde(default)]
        r#type: String,
    }
    let source = db.prepare_cached("SELECT token FROM history_range_rewrites WHERE rowid=1")
        .and_then(|mut query| query.query_row([], |row| row.get(0))).ok();
    if source != cache.source {
        cache.sessions.clear();
        cache.source = source;
    }
    let (mut seq, mut counts) = cache.sessions.remove(session).unwrap_or_default();
    let mut query = db.prepare_cached(
        "SELECT n.seq, CASE WHEN p.attempt_id<>'' THEN NULL ELSE n.payload END
         FROM history_nodes n
         LEFT JOIN effect_history_links e ON e.session_id=n.session_id AND e.entry_id=n.id
         LEFT JOIN tool_plans p ON p.operation_id=e.operation_id AND p.call_id=e.call_id
         WHERE n.session_id=?1 AND n.seq>?2 AND n.kind='message' ORDER BY n.seq"
    ).or_else(|_| db.prepare_cached(
        "SELECT seq,payload FROM history_nodes
         WHERE session_id=?1 AND seq>?2 AND kind='message' ORDER BY seq"
    ))?;
    let mut rows = query.query(params![session, seq])?;
    while let Some(row) = rows.next()? {
        seq = row.get(0)?;
        let payload = row.get_ref(1)?;
        if payload == rusqlite::types::ValueRef::Null {
            counts.add("toolResult", 0);
            continue;
        }
        let Ok(bytes) = payload.as_bytes() else { continue };
        let Ok(Entry { message }) = serde_json::from_slice::<Entry>(bytes) else { continue };
        let calls = message.content.filter(|_| message.role == "assistant")
            .and_then(|raw| serde_json::from_str::<Vec<Block>>(raw.get()).ok())
            .map_or(0, |blocks| blocks.iter().filter(|block| block.r#type == "toolCall").count());
        counts.add(&message.role, calls as u64);
    }
    let result = serde_json::to_value(&counts)?;
    if source.is_some() {
        cache.sessions.insert(session.to_owned(), (seq, counts));
    }
    Ok(result)
}

pub(super) fn snapshot(db:&mut Connection,session:&str,counts:Option<&mut CountCache>)->Result<Value,Error> {
    let Some(cache)=counts else {return snapshot_head(db,session);};
    let tx=db.transaction()?;
    let mut result=snapshot_head(&tx,session)?;
    result["messageCounts"]=message_counts(&tx,session,cache)?;
    tx.commit()?;
    Ok(result)
}

fn snapshot_head(db:&Connection,session:&str)->Result<Value,Error> {
    let mut query=db.prepare_cached("SELECT s.revision,
        s.metadata,h.revision,
        CASE WHEN h.format_version>=2 THEN h.document END,
        (SELECT COALESCE(MAX(seq),0) FROM host_events)
        FROM session_heads s LEFT JOIN session_documents h ON h.session_id=s.thread_id
        WHERE s.thread_id=?1")?;
    let mut rows=query.query([session])?;
    let row=rows.next()?.ok_or_else(||Error::Custody("session snapshot missing".into()))?;
    let revision:i64=row.get(0)?;
    let history_revision:Option<i64>=row.get(2)?;
    let cursor:i64=row.get(4)?;
    let mut unreadable=Vec::new();
    let metadata=match row.get_ref(1)?.as_str_or_null().map_err(rusqlite::Error::from)?.map(serde_json::from_str::<Value>) {
        Some(Ok(metadata))=>metadata,
        _=>{unreadable.push("session metadata is malformed");json!({})},
    };
    let head=match row.get_ref(3)?.as_str_or_null().map_err(rusqlite::Error::from)?.map(serde_json::from_str::<Value>) {
        Some(Ok(head))=>head,
        _=>{unreadable.push("history head is missing, malformed or needs migration");json!({"version":2,"leaf_id":null,"count":0})},
    };
    let mut result=json!({"session":session,"session_revision":revision,
        "history_revision":history_revision.unwrap_or(0),
        "event_cursor":cursor,"stream_version":1,"provisional":{"recoverable":false,"resync_required":true}});
    result["metadata"]=metadata;
    result["history_head"]=head;
    if !unreadable.is_empty() {result["unreadable"]=json!(unreadable);}
    Ok(result)
}
pub(super) fn events(db:&mut Connection,session:&str,after:u64)->Result<Value,Error> {
        const PAGE: usize = 32;
        const BYTES: usize = ox_host_wire::DEFAULT_MAX_FRAME_BYTES/2;
        let after=i64::try_from(after).map_err(|_|Error::Usage("event cursor out of range".into()))?;
        let (events,more)={
            let mut stmt=db.prepare_cached("SELECT seq,kind,reference
                FROM host_events WHERE session_id=?1 AND seq>?2
                UNION ALL SELECT NULL,NULL,NULL WHERE ?2>COALESCE((SELECT MAX(seq) FROM host_events),0)
                ORDER BY seq LIMIT ?3")?;
            let mut rows=stmt.query(params![session,after,(PAGE+1) as i64])?;
            let (mut events,mut bytes,mut more)=(Vec::new(),0usize,false);
            while let Some(row)=rows.next()? {
                let Some(seq)=row.get::<_,Option<i64>>(0)? else {return Err(Error::Conflict("event cursor is ahead of this canonical stream".into()));};
                let (kind,raw)=(row.get::<_,String>(1)?,row.get::<_,String>(2)?);
                if events.len()==PAGE || (!events.is_empty() && bytes+raw.len()>BYTES) {more=true;break;}
                bytes+=raw.len();
                match serde_json::from_str::<Value>(&raw) {
                    Ok(reference)=>events.push(json!({"event_seq":seq,"kind":kind,"reference":reference})),
                    Err(_)=>events.push(json!({"event_seq":seq,"kind":kind,"reference":null,"unavailable":"malformed_reference"})),
                }
            }
            (events, more)
        };
        let next=events.last().and_then(|e|e["event_seq"].as_i64()).unwrap_or(after);
        Ok(json!({"session":session,"events":events,"next_cursor":next,"has_more":more,"stream_version":1}))
    }

