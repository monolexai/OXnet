use super::*;
use crate::execution_lease::ExecutionLease;
use ox_host_wire::host::Work;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS execution_segments (
        operation_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, boot TEXT NOT NULL,
        generation INTEGER NOT NULL, dispatch INTEGER NOT NULL, revision INTEGER NOT NULL CHECK(revision>0),
        lease_epoch INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN ('running','yielded','returned','terminal')),
        continuation TEXT, digest TEXT, cancel_revision INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS segment_events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,operation_id TEXT NOT NULL,revision INTEGER NOT NULL,
        kind TEXT NOT NULL,payload TEXT NOT NULL,UNIQUE(operation_id,revision,kind));")?;
    Ok(())
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Lease {
    pub work: Work,
    pub execution: String,
    pub revision: u64,
    pub epoch: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Saved {
    pub version: u32,
    pub lease: Lease,
    pub retry_attempt: u32,
    pub recovery_used: bool,
    pub history_revision: i64,
    pub envelope_revision: i64,
    pub source_digest: String,
    pub frozen_digest: String,
    pub cancel_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resident_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier: Option<super::frontier::Frontier>,
}
impl Saved {
    pub(super) fn capture(
        tx: &Transaction<'_>,
        lease: &Lease,
        policy: &ox_core::LoopPolicy,
        resident_policy: Option<String>,
    ) -> Result<Self, Error> {
        let source = source(tx, lease)?;
        Self::capture_from(tx, lease, policy, resident_policy, source)
    }
    pub(super) fn capture_from(
        tx: &Transaction<'_>,
        lease: &Lease,
        policy: &ox_core::LoopPolicy,
        resident_policy: Option<String>,
        source: (String, i64, i64),
    ) -> Result<Self, Error> {
        let snapshot = policy.snapshot();
        let (source_digest, history_revision, envelope_revision) = source;
        let version = if resident_policy.is_some() { 3 } else { 2 };
        let frontier = if resident_policy.is_some() {
            Some(super::frontier::snapshot_in(tx, lease)?)
        } else {
            None
        };
        let cancel_revision = tx.query_row(
            "SELECT cancel_revision FROM execution_segments WHERE operation_id=?1",
            [&lease.execution],
            |row| row.get(0),
        )?;
        Ok(Self {
            version,
            lease: lease.clone(),
            retry_attempt: snapshot.retry_attempt,
            recovery_used: snapshot.recovery_used,
            history_revision,
            envelope_revision,
            source_digest,
            frozen_digest: frozen_for(tx, lease, version)?,
            cancel_revision,
            resident_policy,
            frontier,
        })
    }

    pub(crate) fn policy(&self) -> ox_core::LoopPolicy {
        ox_core::LoopPolicy::restore(
            ox_core::PolicySnapshot {
                recovery_used: self.recovery_used,
                retry_attempt: self.retry_attempt,
            },
        )
    }

    pub(crate) fn response_attempt(&self) -> Option<&str> {
        let frontier = self.frontier.as_ref()?;
        if frontier.kind == super::frontier::Kind::StoredResponse {
            return frontier.attempt.as_deref();
        }
        None
    }
}
fn matches(tx: &Transaction<'_>, lease: &Lease, state: &str) -> Result<bool, Error> {
    Ok(tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments WHERE operation_id=?1 AND state=?2)",
        params![lease.execution,state],|r|r.get(0))?)
}
pub(super) fn event(tx: &Transaction<'_>, lease: &Lease, kind: &str, payload: &str) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO segment_events(operation_id,revision,kind,payload) VALUES(?1,?2,?3,?4)",
        params![lease.execution, lease.revision, kind, payload],
    )?;
    Ok(())
}
pub(super) fn return_recorded(tx: &Transaction<'_>, saved: &Saved) -> Result<(), Error> {
    let raw = crate::bounded_json::encode(saved, 16384, false)?;
    let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
    tx.execute("UPDATE execution_segments SET state='returned',continuation=?2,digest=?3 WHERE operation_id=?1",
        params![saved.lease.execution, raw, digest])?;
    event(tx, &saved.lease, "returned", "{}")
}
pub(crate) fn source(tx: &Transaction<'_>, lease: &Lease) -> Result<(String, i64, i64), Error> {
    require_source_boot(tx, lease)?;
    source_content(tx, lease)
}
fn require_source_boot(tx: &Transaction<'_>, lease: &Lease) -> Result<(), Error> {
    let current: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)",
        [&lease.work.boot],
        |r| r.get(0),
    )?;
    if !current {
        return Err(Error::Custody(
            "segment belongs to another host boot".into(),
        ));
    }
    Ok(())
}
pub(super) fn source_content(
    tx: &Transaction<'_>,
    lease: &Lease,
) -> Result<(String, i64, i64), Error> {
    use std::io::Read;
    let row = source_row(tx, lease)?;
    let mut hash = Sha256::new();
    let mut blob = tx.blob_open(
        rusqlite::DatabaseName::Main,
        "operations",
        "payload",
        row,
        true,
    )?;
    let mut scratch = [0; 8192];
    loop {
        let n = blob.read(&mut scratch)?;
        if n == 0 {
            break;
        }
        hash.update(&scratch[..n]);
    }
    drop(blob);
    let mut events = tx.prepare(
        "SELECT seq,kind,payload FROM journal_events WHERE operation_id=?1 ORDER BY seq",
    )?;
    let mut rows = events.query([&lease.execution])?;
    while let Some(row) = rows.next()? {
        hash.update(row.get::<_, i64>(0)?.to_le_bytes());
        for index in [1, 2] {
            let bytes = row
                .get_ref(index)?
                .as_str()
                .map_err(|e| Error::Custody(e.to_string()))?
                .as_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
    }
    let (history, envelope) = source_revisions(tx, lease)?;
    Ok((format!("{:x}", hash.finalize()), history, envelope))
}
fn source_row(tx: &Transaction<'_>, lease: &Lease) -> Result<i64, Error> {
    Ok(tx.prepare_cached("SELECT o.rowid FROM operations o JOIN execution_starts s ON s.operation_id=o.id
        JOIN admissions a ON a.execution_id=o.id WHERE o.id=?1 AND o.session_id=?2 AND o.state='admitted'
        AND a.session_id=?2 AND a.id=?3 AND a.state='running'")?
        .query_row(params![lease.execution,lease.work.session,lease.work.operation],|r|r.get(0))?)
}
fn source_revisions(tx: &Transaction<'_>, lease: &Lease) -> Result<(i64, i64), Error> {
    let revisions:(i64,i64)=tx.query_row("SELECT h.revision,e.revision FROM session_documents h JOIN session_heads e ON e.thread_id=h.session_id WHERE h.session_id=?1",[&lease.work.session],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let unresolved:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM effects e WHERE operation_id=?1 AND outcome IS NULL
        AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=e.operation_id AND c.call_id=e.call_id AND c.parent_revision=?2
            AND json_extract(e.intent,'$.effect_kind')='internal_child' AND json_extract(e.intent,'$.child_session')=c.child_session)
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_relations r WHERE r.parent_execution=e.operation_id AND r.call_id=e.call_id AND r.parent_revision=?2 AND r.state='waiting'
            AND json_extract(e.intent,'$.effect_kind')='remote_child' AND json_extract(e.intent,'$.child_id')=r.child_id AND json_extract(e.intent,'$.contract_digest')=r.contract_digest))
        OR EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL)
        OR EXISTS(SELECT 1 FROM tool_plans p WHERE operation_id=?1 AND state='dispatched'
            AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.parent_revision=?2
                AND c.attempt_id=p.attempt_id AND ((p.ordinal>c.ordinal AND p.state='planned') OR p.call_id=c.call_id))
            AND NOT EXISTS(SELECT 1 FROM family_remote_child_relations r WHERE r.parent_execution=p.operation_id AND r.parent_revision=?2 AND r.call_id=p.call_id
                AND r.attempt_id=p.attempt_id AND r.ordinal=p.ordinal AND r.state='waiting'))
        OR EXISTS(SELECT 1 FROM execution_outcomes WHERE operation_id=?1)")?.query_row(params![lease.execution,lease.revision],|r|r.get(0))?;
    if unresolved {
        return Err(Error::Custody(
            "segment boundary contains unresolved or terminal work".into(),
        ));
    }
    if crate::host::continuity::policy_digest(tx, &lease.work.session, &lease.work.operation)?
        .is_some()
    {
        super::frontier::validate_planned_in(tx, lease)?;
    } else {
        let planned:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans p WHERE operation_id=?1 AND p.state='planned' AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.parent_revision=?2 AND c.attempt_id=p.attempt_id AND p.ordinal>c.ordinal))",params![lease.execution,lease.revision],|r|r.get(0))?;
        if planned {
            return Err(Error::Custody(
                "legacy segment contains pending planned tools".into(),
            ));
        }
    }
    Ok(revisions)
}
pub(super) fn frozen_digest(tx: &Transaction<'_>, lease: &Lease) -> Result<String, Error> {
    use std::io::Read;
    let mut hash = Sha256::new();
    hash.update(b"oxv1-frozen-continuation-v2");
    let mut scratch = [0u8; 8192];
    for (table, column, key) in [
        ("admissions", "payload", "id"),
        ("host_admission_resources", "snapshot", "operation_id"),
        ("host_admission_context", "stamp", "operation_id"),
    ] {
        let row: i64 = tx.query_row(
            &format!("SELECT rowid FROM {table} WHERE session_id=?1 AND {key}=?2"),
            params![lease.work.session, lease.work.operation],
            |r| r.get(0),
        )?;
        let mut blob = tx.blob_open(rusqlite::DatabaseName::Main, table, column, row, true)?;
        hash.update(table.as_bytes());
        hash.update((blob.len() as u64).to_le_bytes());
        loop {
            let n = blob.read(&mut scratch)?;
            if n == 0 {
                break;
            }
            hash.update(&scratch[..n]);
        }
    }
    let policy:(String,u32,u64,String,String)=tx.query_row("SELECT f.family,e.requests_limit,e.elapsed_limit_ms,e.clock,p.policy
        FROM admission_families f JOIN execution_families e ON e.id=f.family JOIN family_resource_policies p ON p.family=f.family
        WHERE f.session_id=?1 AND f.admission_id=?2 AND length(f.family)<=128 AND length(e.clock)<1024 AND length(p.policy)<256",
        params![lease.work.session,lease.work.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    hash.update(serde_json::to_vec(&policy)?);
    Ok(format!("{:x}", hash.finalize()))
}
pub(super) fn frozen_for(
    tx: &Transaction<'_>,
    lease: &Lease,
    version: u32,
) -> Result<String, Error> {
    let base = frozen_digest(tx, lease)?;
    if version == 2 {
        return Ok(base);
    }
    let has_batch:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_admission_batch')",[],|r|r.get(0))?;
    let members = if has_batch {
        crate::host::queue_batch::membership(
            tx,
            &lease.work.session,
            &lease.work.operation,
            Some(&lease.execution),
        )?
        .map(|(leader, members)| {
            if leader != lease.work.operation {
                Err(Error::Custody(
                    "continuation is not native batch leader".into(),
                ))
            } else {
                Ok(members)
            }
        })
        .transpose()?
        .unwrap_or_else(|| vec![lease.work.operation.clone()])
    } else {
        vec![lease.work.operation.clone()]
    };
    let mut hash = Sha256::new();
    hash.update(b"oxv1-frozen-continuation-v3");
    hash.update(base.as_bytes());
    for member in members {
        crate::host::continuity::compatible(tx, &lease.work.session, &member)?;
        hash.update((member.len() as u64).to_le_bytes());
        hash.update(member.as_bytes());
        hash.update(
            crate::host::continuity::policy_digest(tx, &lease.work.session, &member)?
                .unwrap_or_default()
                .as_bytes(),
        );
    }
    Ok(format!("{:x}", hash.finalize()))
}
impl Journal {
    pub(crate) fn start_segment(
        &mut self,
        work: &Work,
        execution: &str,
        custody: &ExecutionLease,
    ) -> Result<Lease, Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let lease = Self::start_segment_in(&tx, work, execution, custody, false)?;
        tx.commit()?;
        Ok(lease)
    }

    pub(crate) fn begin_segmented_execution(
        &mut self,
        work: &Work,
        execution: &str,
        custody: &ExecutionLease,
    ) -> Result<Lease, Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let lease = Self::begin_segmented_execution_in(&tx, work, execution, custody)?;
        tx.commit()?;
        Ok(lease)
    }

    pub(crate) fn start_segment_with_input(
        tx: &Transaction<'_>,
        work: &Work,
        execution: &str,
        custody: &ExecutionLease,
        registered:bool,
    ) -> Result<Result<Lease, Error>, Error> {
        tx.execute_batch("SAVEPOINT first_segment")?;
        let start = if registered {Self::begin_reserved_segment(tx,work,execution,custody)} else {
            Self::write_execution_start(tx, execution)
                .and_then(|()| Self::start_segment_in(tx, work, execution, custody, true))
        };
        if start.is_err() {
            tx.execute_batch("ROLLBACK TO first_segment")?;
        }
        tx.execute_batch("RELEASE first_segment")?;
        Ok(start)
    }

    fn begin_segmented_execution_in(
        tx: &Transaction<'_>,
        work: &Work,
        execution: &str,
        custody: &ExecutionLease,
    ) -> Result<Lease, Error> {
        Self::write_execution_start(tx, execution)?;
        Self::checkpoint_in(tx, execution)?;
        Self::start_segment_in(tx, work, execution, custody, false)
    }

    fn start_segment_in(
        tx: &Transaction<'_>,
        work: &Work,
        execution: &str,
        custody: &ExecutionLease,
        fresh_input: bool,
    ) -> Result<Lease, Error> {
        let lease = Lease {
            work: work.clone(),
            execution: execution.into(),
            revision: 1,
            epoch: custody.epoch,
        };
        if fresh_input {
            require_source_boot(tx, &lease)?;
            source_row(tx, &lease)?;
            source_revisions(tx, &lease)?;
        } else {
            source(tx, &lease)?;
        }
        let dispatched:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_dispatches WHERE session_id=?1 AND operation_id=?2 AND boot=?3 AND generation=?4 AND dispatch=?5)",
            params![work.session,work.operation,work.boot,work.generation,work.dispatch],|r|r.get(0))?;
        if !dispatched {
            return Err(Error::Custody("segment dispatch missing".into()));
        }
        Self::record_first_segment(tx,lease)
    }

    pub(crate) fn begin_reserved_segment(tx:&Transaction<'_>,work:&Work,execution:&str,custody:&ExecutionLease)->Result<Lease,Error> {
        Self::record_execution_start(tx,execution)?;
        Self::record_first_segment(tx,Lease {work:work.clone(),execution:execution.into(),revision:1,epoch:custody.epoch})
    }

    fn record_first_segment(tx:&Transaction<'_>,lease:Lease)->Result<Lease,Error> {
        let work=&lease.work;
        tx.prepare_cached("INSERT INTO execution_segments(operation_id,session_id,boot,generation,dispatch,revision,lease_epoch,state) VALUES(?1,?2,?3,?4,?5,1,?6,'running')")?
            .execute(params![lease.execution,work.session,work.boot,work.generation,work.dispatch,lease.epoch])?;
        event(tx, &lease, "started", "{}")?;
        Ok(lease)
    }
    pub(crate) fn yield_segment(
        &mut self,
        lease: &Lease,
        policy: &ox_core::LoopPolicy,
    ) -> Result<Saved, Error> {
        self.yield_with_task(lease, policy, None)
    }
    pub(crate) fn yield_with_task(
        &mut self,
        lease: &Lease,
        policy: &ox_core::LoopPolicy,
        task: Option<&monolex_ai::ToolCall>,
    ) -> Result<Saved, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !matches(&tx, lease, "running")? {
            if matches(&tx, lease, "yielded")? || matches(&tx, lease, "returned")? {
                let raw:String=tx.query_row("SELECT continuation FROM execution_segments WHERE operation_id=?1",[&lease.execution],|r|r.get(0))?;
                return Ok(serde_json::from_str(&raw)?);
            }
            return Err(Error::Custody("segment yield lease mismatch".into()));
        }
        let remote_task=task.map(super::remote_children::requested).transpose()?.unwrap_or(false);
        let mixed=task.map(|first|super::children::mixed::group(&tx,lease,first)).transpose()?.flatten();
        let resident_policy = crate::host::continuity::policy_digest(
            &tx,&lease.work.session,&lease.work.operation,
        )?;
        let family:Option<String>=if resident_policy.is_some(){Some(tx.query_row(
            "SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
            params![lease.work.session,lease.work.operation],|r|r.get(0))?)}else{None};
        let started = if let Some(calls)=mixed {
            family.as_deref().ok_or_else(||Error::Deny("mixed Task batch requires resident v3 continuity".into()))?;
            for call in &calls {
                if super::remote_children::requested(call)? {super::remote_children::create_in(&tx,lease,call)?;}
                else {super::children::create(&tx,lease,call)?;}
            }
            calls
        } else if remote_task {
            family.as_deref().ok_or_else(||Error::Deny("remote Task requires resident v3 continuity".into()))?;
            super::remote_children::create_in(&tx,lease,task.expect("remote task"))?;
            task.cloned().into_iter().collect()
        } else if let Some(task) = task {
            super::children::create_batch(&tx, lease, task)?
        } else {
            Vec::new()
        };
        let saved = Saved::capture(&tx, lease, policy, resident_policy)?;
        let encoded = crate::bounded_json::encode_checkpoint(&saved)?;
        let raw = encoded.as_str();
        let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
        tx.execute("UPDATE execution_segments SET state='yielded',continuation=?2,digest=?3 WHERE operation_id=?1",params![lease.execution,raw,hash])?;
        event(&tx, lease, "yielded", raw)?;
        tx.commit()?;
        for call in started {
            let args: serde_json::Value = serde_json::from_str(&call.arguments).unwrap_or_default();
            crate::emit_tool(serde_json::json!({"type":"tool_execution_start","toolCallId":call.id,"toolName":call.name,"args":args}));
        }
        Ok(saved)
    }
    pub(crate) fn return_segment(&mut self, lease: &Lease) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if matches(&tx, lease, "returned")? {
            tx.commit()?;
            return Ok(());
        }
        if !matches(&tx, lease, "yielded")? {
            return Err(Error::Custody(
                "worker return has no matching durable yield".into(),
            ));
        }
        tx.execute(
            "UPDATE execution_segments SET state='returned' WHERE operation_id=?1",
            [&lease.execution],
        )?;
        event(&tx, lease, "returned", "{}")?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn resume_segment(
        &mut self,
        lease: &Lease,
    ) -> Result<Option<(Lease, Saved)>, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !matches(&tx, lease, "returned")? && !matches(&tx, lease, "yielded")? {
            return Err(Error::Custody(
                "resume requires matching yield and worker return".into(),
            ));
        }
        let (raw,cancel):(Option<String>,u64)=tx.query_row("SELECT continuation,
            cancel_revision FROM execution_segments WHERE operation_id=?1",[&lease.execution],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let raw = raw.ok_or_else(|| Error::Custody("continuation missing".into()))?;
        let saved: Saved = serde_json::from_str(&raw)?;
        if cancel != 0 {
            return Err(Error::Cancelled("segment cancelled or stale continuation"));
        }
        let waiting:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_children WHERE parent_execution=?1 AND parent_revision=?2 AND state='waiting')",params![lease.execution,lease.revision],|r|r.get(0))?;
        if waiting || super::remote_children::waiting(&tx,&lease.execution,lease.revision)? {
            return Ok(None);
        }
        source(&tx, lease)?;
        let revision = lease
            .revision
            .checked_add(1)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or_else(|| Error::Custody("segment revision exhausted".into()))?;
        let next = Lease {
            revision,
            ..lease.clone()
        };
        tx.execute(
            "UPDATE execution_segments SET state='running',revision=?2 WHERE operation_id=?1",
            params![lease.execution, revision],
        )?;
        event(&tx, &next, "resumed", "{}")?;
        super::committed::report(super::committed::resumed(&tx, &next, &saved));
        tx.commit()?;
        Ok(Some((next, saved)))
    }
    pub(crate) fn cancel_segment(&mut self, lease: &Lease) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed=tx.execute("UPDATE execution_segments SET cancel_revision=1 WHERE operation_id=?1 AND cancel_revision=0",[&lease.execution])?;
        if changed == 1 {
            event(&tx, lease, "cancelled", "{}")?;
        }
        tx.commit()?;
        Ok(())
    }
}

pub(super) fn refresh_join(
    tx: &Transaction<'_>,
    op: &str,
    revision: u64,
    quota: Option<std::sync::Arc<ox_memory::Quota>>,
) -> Result<crate::bounded_json::ReservedJson, Error> {
    let raw:String=tx.query_row("SELECT continuation FROM execution_segments WHERE operation_id=?1 AND revision=?2",params![op,revision],|r|r.get(0))?;
    let mut saved: Saved = serde_json::from_str(&raw)?;
    (
        saved.source_digest,
        saved.history_revision,
        saved.envelope_revision,
    ) = source(tx, &saved.lease)?;
    if saved.version == 3 {
        saved.frontier = Some(super::frontier::snapshot_in(tx, &saved.lease)?);
    }
    let encoded = match quota {
        Some(quota) => crate::bounded_json::encode_checkpoint_in(&saved, quota)?,
        None => crate::bounded_json::encode_checkpoint(&saved)?,
    };
    let digest = format!("{:x}", Sha256::digest(encoded.as_bytes()));
    tx.execute(
        "UPDATE execution_segments SET continuation=?2,digest=?3 WHERE operation_id=?1",
        params![op, encoded.as_str(), digest],
    )?;
    let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_children WHERE parent_execution=?1 AND parent_revision=?2 AND state='waiting')",params![op,revision],|r|r.get(0))?;
    if !pending && !super::remote_children::waiting(tx,op,revision)? {
        event(tx, &saved.lease, "child_joined", "{}")?;
    }
    Ok(encoded)
}

