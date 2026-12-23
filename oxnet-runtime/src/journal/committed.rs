use super::{frontier::Kind, segment::{self, Lease, Saved}, Journal};
use crate::{execution_lease::ExecutionLease, host, Error};
use oxv1_kernel::{LoopPolicy, PolicySnapshot};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub(super) fn report(result: Result<(), Error>) {
    if let Err(error) = result {
        eprintln!("Resident recovery checkpoint could not be retained: {error}");
    }
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    lease: Lease,
    cursor: i64,
    history_revision: i64,
    response: Option<String>,
    recovery_used: bool,
    retry_attempt: u32,
}

impl Checkpoint {
    fn policy(&self) -> LoopPolicy {
        LoopPolicy::restore(PolicySnapshot {
            recovery_used: self.recovery_used,
            retry_attempt: self.retry_attempt,
        })
    }
}

fn local_resident_root(tx: &Transaction<'_>, lease: &Lease) -> Result<Option<String>, Error> {
    let local: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM admissions WHERE execution_id=?1 AND json_type(payload,'$.config.local_runtime')='object')",
        [&lease.execution], |row| row.get(0),
    )?;
    if local { resident_root(tx, lease) } else { Ok(None) }
}

fn resident_root(tx: &Transaction<'_>, lease: &Lease) -> Result<Option<String>, Error> {
    let Some(policy) = host::continuity::policy_digest(tx, &lease.work.session, &lease.work.operation)? else {
        return Ok(None);
    };
    let native: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM admissions a
         JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
         WHERE a.execution_id=?1 AND a.mode='prompt' AND f.depth=0
         AND NOT EXISTS(SELECT 1 FROM admission_families other
             WHERE other.family=f.family AND (other.session_id!=a.session_id OR other.admission_id!=a.id))
         AND NOT EXISTS(SELECT 1 FROM host_admission_batch b WHERE b.session=a.session_id AND b.leader=a.id)
         AND NOT EXISTS(SELECT 1 FROM host_admission_remote_context r WHERE r.session_id=a.session_id AND r.operation_id=a.id))",
        [&lease.execution], |row| row.get(0),
    )?;
    Ok(native.then_some(policy))
}

fn position(tx: &Transaction<'_>, lease: &Lease) -> Result<(i64, i64), Error> {
    Ok(tx.query_row(
        "SELECT (SELECT max(seq) FROM journal_events WHERE operation_id=?1),revision
         FROM session_documents WHERE session_id=?2",
        params![lease.execution, lease.work.session],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn retain(tx: &Transaction<'_>, lease: &Lease, policy: &LoopPolicy, response: Option<&str>) -> Result<(), Error> {
    let (cursor, history_revision) = position(tx, lease)?;
    let policy = policy.snapshot();
    let saved = Checkpoint {
        lease: lease.clone(),
        cursor,
        history_revision,
        response: response.map(str::to_owned),
        recovery_used: policy.recovery_used,
        retry_attempt: policy.retry_attempt,
    };
    let raw = serde_json::to_string(&saved)?;
    tx.execute(
        "INSERT INTO segment_events(operation_id,revision,kind,payload) VALUES(?1,?2,'committed_checkpoint',?3)
         ON CONFLICT(operation_id,revision,kind) DO UPDATE SET payload=excluded.payload",
        params![lease.execution, lease.revision, raw],
    )?;
    Ok(())
}

pub(super) fn asked(tx: &Transaction<'_>, execution: &str) -> Result<(), Error> {
    let Ok(lease) = host::worker::peer_segment() else {
        return Ok(());
    };
    if lease.execution != execution || crate::abort_requested() || resident_root(tx, &lease)?.is_none() {
        return Ok(());
    }
    retain(tx, &lease, &LoopPolicy::new(), None)
}

pub(super) fn response(tx: &Transaction<'_>, execution: &str, attempt: &str, policy: &LoopPolicy) -> Result<(), Error> {
    let Ok(lease) = host::worker::peer_segment() else {
        return Ok(());
    };
    if lease.execution != execution || crate::abort_requested() {
        return Ok(());
    }
    if local_resident_root(tx, &lease)?.is_none() {
        return Ok(());
    }
    retain(tx, &lease, policy, Some(attempt))
}

pub(super) fn tools(tx: &Transaction<'_>, execution: &str, planned_by: Option<&str>) -> Result<(), Error> {
    let Ok(lease) = host::worker::peer_segment() else {
        return Ok(());
    };
    if lease.execution != execution || crate::abort_requested() {
        return Ok(());
    }
    let raw: Option<String> = tx.prepare_cached(
        "SELECT payload FROM segment_events WHERE operation_id=?1 AND revision=?2 AND kind='committed_checkpoint'")?
        .query_row(params![execution, lease.revision], |row| row.get(0)).optional()?;
    let Some(raw) = raw else {
        return Ok(());
    };
    let saved: Checkpoint = serde_json::from_str(&raw)?;
    if saved.response.as_deref() != planned_by {
        return Ok(());
    }
    if local_resident_root(tx, &lease)?.is_none() {
        return Ok(());
    }
    let mut policy = saved.policy();
    if planned_by.is_some() {
        policy.response_received();
    }
    retain(tx, &lease, &policy, None)
}

pub(super) fn resumed(tx: &Transaction<'_>, lease: &Lease, saved: &Saved) -> Result<(), Error> {
    if saved.version != 3 || local_resident_root(tx, lease)?.is_none() {
        return Ok(());
    }
    retain(tx, lease, &saved.policy(), saved.response_attempt())
}

impl Journal {
    pub(crate) fn prepare_committed_recovery(&mut self, custody: &ExecutionLease, operation: &str) -> Result<bool, Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<String> = tx.query_row(
            "SELECT checkpoint.payload
             FROM admissions a
             JOIN execution_segments s ON s.operation_id=a.execution_id
             JOIN segment_events checkpoint ON checkpoint.operation_id=s.operation_id AND checkpoint.revision=s.revision
             JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
             JOIN execution_families e ON e.id=f.family
             JOIN host_incarnation host ON host.singleton=1
             WHERE a.session_id=?1 AND a.id=?2 AND a.state='running' AND s.state='running' AND s.boot!=host.boot
             AND s.cancel_revision=0 AND e.cancelled=0 AND checkpoint.kind='committed_checkpoint'",
            params![custody.session, operation], |row| row.get(0),
        ).optional()?;
        let Some(raw) = row else {
            return Ok(false);
        };
        let checkpoint: Checkpoint = serde_json::from_str(&raw)?;
        if position(&tx, &checkpoint.lease)? != (checkpoint.cursor, checkpoint.history_revision) {
            return Ok(false);
        }
        let Some(policy) = resident_root(&tx, &checkpoint.lease)? else {
            return Ok(false);
        };
        let waiting: Option<String> = tx.query_row(
            "SELECT id FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL",
            [&checkpoint.lease.execution], |row| row.get(0),
        ).optional()?;
        if let Some(attempt) = waiting {
            let abandoned = json!({"status":"abandoned","reason":"executor_lost","epoch":custody.epoch,"remote_outcome":"unknown"});
            tx.execute("UPDATE model_attempts SET outcome=?2 WHERE id=?1", params![attempt, abandoned.to_string()])?;
            Self::event(&tx, &checkpoint.lease.execution, "model_attempt_abandoned",
                &json!({"attempt_id":attempt,"outcome":abandoned}).to_string())?;
            Self::event(&tx, &checkpoint.lease.execution, "execution_recovered",
                &json!({"epoch":custody.epoch,"policy":"model_retry"}).to_string())?;
        }
        let source = match segment::source_content(&tx, &checkpoint.lease) {
            Ok(head) => head,
            Err(Error::Custody(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        let mut saved = Saved::capture_from(&tx, &checkpoint.lease, &checkpoint.policy(), Some(policy), source)?;
        if let (Some(response), Some(frontier)) = (checkpoint.response, saved.frontier.as_mut()) {
            frontier.kind = Kind::StoredResponse;
            frontier.attempt = Some(response);
        }
        segment::return_recorded(&tx, &saved)?;
        tx.commit()?;
        Ok(true)
    }
}
