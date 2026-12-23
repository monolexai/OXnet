use super::segment::Lease;
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    AwaitModel,
    StoredResponse,
    AwaitRecovery,
    PlannedTools,
    AwaitChild,
    AwaitRemote,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Frontier {
    pub version: u32,
    pub kind: Kind,
    pub attempt: Option<String>,
    pub next_ordinal: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency_wait: Option<Dependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_recovery: Option<Recovery>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RecoveryPurpose {
    Overflow,
    Truncated,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Recovery {
    pub version: u32,
    pub id: String,
    pub revision: u64,
    pub purpose: RecoveryPurpose,
    pub attempt: String,
    pub history_revision: i64,
    pub envelope_revision: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Dependency {
    pub version: u32,
    pub revision: u64,
    pub reason: String,
    pub next_probe_ms: Option<i64>,
}
pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS execution_dependency_waits(
        execution_id TEXT NOT NULL,revision INTEGER NOT NULL,record TEXT NOT NULL,
        PRIMARY KEY(execution_id,revision));
        CREATE TABLE IF NOT EXISTS execution_recovery_actions(
        execution_id TEXT NOT NULL,id TEXT PRIMARY KEY,revision INTEGER NOT NULL,
        record TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('pending','started','completed')),
        UNIQUE(execution_id,revision));",
    )?;
    Ok(())
}
fn wait_in(db: &Connection, execution: &str) -> Result<Option<Dependency>, Error> {
    let mut q=db.prepare("SELECT record FROM execution_dependency_waits WHERE execution_id=?1 ORDER BY revision DESC LIMIT 1")?;
    let mut rows = q.query([execution])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let record: Dependency = serde_json::from_str(&text(row, 0)?)?;
    Ok(Some(record))
}
fn recovery_in(db: &Connection, execution: &str) -> Result<Option<Recovery>, Error> {
    let mut q=db.prepare("SELECT record,state FROM execution_recovery_actions WHERE execution_id=?1 ORDER BY revision DESC LIMIT 1")?;
    let mut rows = q.query([execution])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let action: Recovery = serde_json::from_str(&text(row, 0)?)?;
    match text(row, 1)?.as_str() {
        "started" => Err(corrupt("recovery action outcome is unresolved")),
        "pending" => Ok(Some(action)),
        _ => Ok(None),
    }
}
pub(crate) fn dependency_ready(
    db: &Connection,
    session: &str,
    admission: &str,
) -> Result<bool, Error> {
    let execution: Option<String> = db
        .query_row(
            "SELECT execution_id FROM admissions WHERE session_id=?1 AND id=?2",
            params![session, admission],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(execution) = execution else {
        return Ok(true);
    };
    let Some(wait) = wait_in(db, &execution)? else {
        return Ok(true);
    };
    let now = crate::now_ms().min(i64::MAX as u128) as i64;
    Ok(wait
        .next_probe_ms
        .is_some_and(|next| next <= now || next.saturating_sub(now) > 60_000))
}
fn wait_observation_unavailable(reason: &str) -> Value {
    json!({"schema":"oxv1.current-dependency-waits.v1","state":"not_assessed","total":null,"reasons":{},"reason":reason,"truncated":false})
}
pub(crate) fn observe_dependency_waits(db: &Connection) -> Result<Value, Error> {
    if db.is_autocommit() {
        let tx = db.unchecked_transaction()?;
        let result = observe_dependency_waits_in(&tx)?;
        tx.commit()?;
        Ok(result)
    } else {
        observe_dependency_waits_in(db)
    }
}
fn observe_dependency_waits_in(db: &Connection) -> Result<Value, Error> {
    let tables:u64=db.query_row("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN
        ('host_incarnation','execution_dependency_waits','execution_segments','admissions','operations','execution_outcomes',
         'execution_epochs','session_documents','session_heads','host_dispatches','execution_adoptions')",[],|r|r.get(0))?;
    if tables != 11 {
        return Ok(wait_observation_unavailable("schema_unavailable"));
    }
    let assessed = (|| -> Result<(u64, std::collections::BTreeMap<String, u64>), Error> {
        let mut boot_query = db.prepare("SELECT boot FROM host_incarnation WHERE singleton=1")?;
        let mut boots = boot_query.query([])?;
        let boot_row = boots
            .next()?
            .ok_or_else(|| corrupt("current dependency observation has no host incarnation"))?;
        let boot = text(boot_row, 0)?;
        let mut q=db.prepare("SELECT s.operation_id,s.session_id,s.boot,s.generation,s.dispatch,s.revision,
            s.continuation,w.revision
            FROM execution_dependency_waits w JOIN execution_segments s ON s.operation_id=w.execution_id
            JOIN operations o ON o.id=s.operation_id AND o.session_id=s.session_id
            WHERE o.state='admitted' AND s.state='returned' AND s.cancel_revision=0
            AND s.boot=?1
            AND EXISTS(SELECT 1 FROM admissions a WHERE a.execution_id=s.operation_id AND a.session_id=s.session_id AND a.state='running')
            AND w.revision=(SELECT MAX(latest.revision) FROM execution_dependency_waits latest WHERE latest.execution_id=w.execution_id)
            AND NOT EXISTS(SELECT 1 FROM execution_outcomes outcome WHERE outcome.operation_id=s.operation_id)
            ORDER BY s.operation_id")?;
        let mut rows = q.query([boot])?;
        let mut total = 0u64;
        let mut reasons = std::collections::BTreeMap::new();
        while let Some(row) = rows.next()? {
            let revision: u64 = row.get(5)?;
            let wait_revision: u64 = row.get(7)?;
            if wait_revision < revision {
                continue;
            }
            let execution = text(row, 0)?;
            let session = text(row, 1)?;
            let boot = text(row, 2)?;
            let raw = text(row, 6)?;
            let saved: super::segment::Saved = serde_json::from_str(&raw)?;
            let work = oxv1_wire::host::Work {
                boot,
                session,
                operation: saved.lease.work.operation.clone(),
                generation: row.get(3)?,
                dispatch: row.get(4)?,
            };
            let wait =
                wait_in(db, &execution)?.ok_or_else(|| corrupt("dependency wait disappeared"))?;
            let Some(frontier) = saved.frontier.as_ref() else {
                continue;
            };
            if saved.cancel_revision != 0
                || frontier.kind != Kind::AwaitModel
                || frontier.attempt.is_some()
                || frontier.next_ordinal.is_some()
                || frontier.pending_recovery.is_some()
                || frontier.dependency_wait.as_ref() != Some(&wait)
                || saved.policy().next(false) != oxv1_kernel::Next::Sample
                || !super::adoption::dispatch_matches(db, &work)?
            {
                continue;
            }
            *reasons.entry(wait.reason).or_insert(0u64) += 1;
            total += 1;
        }
        Ok((total, reasons))
    })();
    Ok(match assessed {
        Ok((total, reasons)) => {
            json!({"schema":"oxv1.current-dependency-waits.v1","state":"assessed","total":total,"reasons":reasons,"truncated":false})
        }
        Err(Error::Sqlite(_) | Error::Io(_) | Error::Transaction(_)) => {
            wait_observation_unavailable("source_unavailable")
        }
        Err(_) => wait_observation_unavailable("checkpoint_unverified"),
    })
}
fn corrupt(reason: &str) -> Error {
    Error::Custody(format!("retained frontier: {reason}"))
}
fn text(row: &rusqlite::Row<'_>, index: usize) -> Result<String, Error> {
    let bytes = match row.get_ref(index)? {
        rusqlite::types::ValueRef::Text(b) => b,
        _ => return Err(corrupt("invalid text storage")),
    };
    Ok(std::str::from_utf8(bytes)
        .map_err(|_| corrupt("invalid UTF-8"))?
        .into())
}
pub(crate) fn snapshot_in(tx: &Transaction<'_>, lease: &Lease) -> Result<Frontier, Error> {
    let mut q=tx.prepare("SELECT call_id,attempt_id,ordinal,state FROM tool_plans WHERE operation_id=?1 AND state IN ('planned','dispatched') ORDER BY attempt_id,ordinal")?;
    let mut rows = q.query([&lease.execution])?;
    let mut pending = Vec::new();
    let mut remote_wait=false;
    while let Some(row) = rows.next()? {
        let call = text(row, 0)?;
        let attempt = text(row, 1)?;
        let ordinal: i64 = row.get(2)?;
        let state = text(row, 3)?;
        if state == "dispatched" {
            let child:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_children c JOIN effects e ON e.operation_id=c.parent_execution AND e.call_id=c.call_id
                WHERE c.parent_execution=?1 AND c.parent_revision=?2 AND c.call_id=?3 AND c.attempt_id=?4 AND c.ordinal=?5
                AND c.state='waiting' AND e.outcome IS NULL AND json_extract(e.intent,'$.effect_kind')='internal_child'
                AND json_extract(e.intent,'$.child_session')=c.child_session)",params![lease.execution,lease.revision,call,attempt,ordinal],|r|r.get(0))?;
            let remote=super::remote_children::verify_wait(tx,lease,&call)?;
            remote_wait|=remote;
            if !child && !remote {
                return Err(corrupt("dispatched effect is not a native waiting child"));
            }
        } else {
            let effect: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM effects WHERE operation_id=?1 AND call_id=?2)",
                params![lease.execution, call],
                |r| r.get(0),
            )?;
            if effect {
                return Err(corrupt("unexecuted plan already has effect"));
            }
        }
        pending.push((attempt, ordinal, state));
    }
    let dependency_wait = wait_in(tx, &lease.execution)?;
    let pending_recovery = recovery_in(tx, &lease.execution)?;
    if pending.is_empty() {
        return Ok(Frontier {
            version: 1,
            kind: if pending_recovery.is_some() {
                Kind::AwaitRecovery
            } else {
                Kind::AwaitModel
            },
            attempt: None,
            next_ordinal: None,
            dependency_wait,
            pending_recovery,
        });
    }
    let attempt = &pending[0].0;
    let waiting = pending.iter().any(|p| p.2 == "dispatched");
    let next = pending
        .iter()
        .find(|p| p.2 == "planned")
        .map(|p| p.1 as u32);
    Ok(Frontier {
        version: 1,
        kind: if remote_wait {
            Kind::AwaitRemote
        } else if waiting {
            Kind::AwaitChild
        } else {
            Kind::PlannedTools
        },
        attempt: Some(attempt.clone()),
        next_ordinal: next,
        dependency_wait,
        pending_recovery,
    })
}
pub(crate) fn validate_planned_in(tx: &Transaction<'_>, lease: &Lease) -> Result<(), Error> {
    snapshot_in(tx, lease).map(|_| ())
}
impl Journal {
    pub(crate) fn defer_recovery(
        &mut self,
        execution: &str,
        purpose: RecoveryPurpose,
        attempt: &str,
    ) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (revision,history_revision,envelope_revision):(u64,i64,i64)=tx.query_row("SELECT s.revision,h.revision,e.revision FROM execution_segments s JOIN session_documents h ON h.session_id=s.session_id JOIN session_heads e ON e.thread_id=s.session_id WHERE s.operation_id=?1 AND s.state='running'",[execution],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if let Some(prior) = recovery_in(&tx, execution)? {
            if prior.purpose != purpose || prior.attempt != attempt {
                return Err(corrupt("changed recovery action replay"));
            }
            return Ok(());
        }
        let action = Recovery {
            version: 1,
            id: uuid::Uuid::new_v4().to_string(),
            revision,
            purpose,
            attempt: attempt.into(),
            history_revision,
            envelope_revision,
        };
        tx.execute(
            "INSERT INTO execution_recovery_actions VALUES(?1,?2,?3,?4,'pending')",
            params![
                execution,
                action.id,
                revision,
                serde_json::to_string(&action)?
            ],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn begin_recovery(&mut self, execution: &str) -> Result<Option<Recovery>, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(action) = recovery_in(&tx, execution)? else {
            return Ok(None);
        };
        let lease = crate::host::worker::peer_segment()?;
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments s JOIN host_incarnation h ON h.boot=s.boot
            WHERE s.operation_id=?1 AND s.session_id=?2 AND s.boot=?3 AND s.state='running')",params![execution,lease.work.session,lease.work.boot],|r|r.get(0))?;
        if !exact {
            return Err(corrupt("recovery owner or source changed"));
        }
        let changed=tx.execute("UPDATE execution_recovery_actions SET state='started' WHERE execution_id=?1 AND id=?2 AND state='pending'",params![execution,action.id])?;
        if changed != 1 {
            return Err(corrupt("recovery action changed before dispatch"));
        }
        tx.commit()?;
        Ok(Some(action))
    }
    pub(crate) fn finish_recovery(
        &mut self,
        execution: &str,
        action: &Recovery,
    ) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments WHERE operation_id=?1 AND state='running')",[execution],|r|r.get(0))?;
        if !exact {
            return Err(corrupt("recovery completion owner changed"));
        }
        let changed=tx.execute("UPDATE execution_recovery_actions SET state='completed' WHERE execution_id=?1 AND id=?2 AND state='started'",params![execution,action.id])?;
        if changed != 1 {
            return Err(corrupt("recovery completion differs"));
        }
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn resident_work(&self, execution: &str) -> Result<bool, Error> {
        let row: Option<(String, String)> = self
            .0
            .query_row(
                "SELECT session_id,id FROM admissions WHERE execution_id=?1",
                [execution],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match row {
            Some((s, a)) => Ok(crate::host::continuity::policy_for(&self.0, &s, &a)?.is_some()),
            None => Ok(false),
        }
    }
    pub(crate) fn defer_dependency(
        &mut self,
        execution: &str,
        reason: &str,
        retry_after_ms: Option<u64>,
    ) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let revision: u64 = tx.query_row(
            "SELECT revision FROM execution_segments WHERE operation_id=?1 AND state='running'",
            [execution],
            |r| r.get(0),
        )?;
        let next = retry_after_ms.map(|ms| {
            (crate::now_ms().min(i64::MAX as u128) as i64)
                .saturating_add(ms.clamp(5000, 60000) as i64)
        });
        let record = Dependency {
            version: 1,
            revision,
            reason: reason.into(),
            next_probe_ms: next,
        };
        tx.execute(
            "INSERT OR IGNORE INTO execution_dependency_waits VALUES(?1,?2,?3)",
            params![execution, revision, serde_json::to_string(&record)?],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn frontier_tools(
        &mut self,
        prior: &Lease,
    ) -> Result<Vec<monolex_ai::ToolCall>, Error> {
        let tx = self.0.transaction()?;
        let frontier = snapshot_in(&tx, prior)?;
        if matches!(frontier.kind,Kind::AwaitChild|Kind::AwaitRemote) {
            return Err(corrupt("child has not joined"));
        }
        let Some(attempt) = frontier.attempt else {
            return Ok(Vec::new());
        };
        let mut q=tx.prepare("SELECT call_id,name,arguments FROM tool_plans WHERE operation_id=?1 AND attempt_id=?2 AND state='planned' ORDER BY ordinal")?;
        let mut rows = q.query(params![prior.execution, attempt])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(monolex_ai::ToolCall {
                id: text(row, 0)?,
                name: text(row, 1)?,
                arguments: text(row, 2)?,
            });
        }
        Ok(out)
    }
    pub(crate) fn quiesce_checkpoints(&mut self, boot: &str) -> Result<Vec<Value>, Error> {
        let tx = self.0.transaction()?;
        let mut q=tx.prepare("SELECT operation_id,continuation,digest FROM execution_segments WHERE boot=?1 AND state IN ('yielded','returned') ORDER BY operation_id")?;
        let mut rows = q.query([boot])?;
        let mut receipts = Vec::new();
        while let Some(row) = rows.next()? {
            let execution = text(row, 0)?;
            let raw = text(row, 1)?;
            let digest = text(row, 2)?;
            let saved: super::segment::Saved = serde_json::from_str(&raw)?;
            let (_, history, envelope) = super::segment::source_content(&tx, &saved.lease)?;
            Journal::replay_in(&tx, &execution)?;
            receipts.push(json!({"execution":execution,"session":saved.lease.work.session,"admission":saved.lease.work.operation,
                "revision":saved.lease.revision,"checkpoint_sha256":digest,"history_revision":history,"envelope_revision":envelope}));
        }
        Ok(receipts)
    }
}

