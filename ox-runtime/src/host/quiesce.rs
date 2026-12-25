use crate::{journal::Journal, Error};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

pub(super) const MAX_GRACE_MS: u64 = 300_000;
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum CheckpointValidation {
    Waiting,
    Verified,
    Failed { reason: CheckpointFailure },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CheckpointFailure {
    StorageUnavailable,
    ProofBoundExceeded,
    ProofRejected,
}
impl CheckpointValidation {
    pub(super) fn failed(error: &Error) -> Self {
        let reason = match error {
            Error::Sqlite(_) | Error::Io(_) | Error::Transaction(_) => {
                CheckpointFailure::StorageUnavailable
            }
            Error::Budget(_) | Error::Limited => CheckpointFailure::ProofBoundExceeded,
            _ => CheckpointFailure::ProofRejected,
        };
        Self::Failed { reason }
    }
}
pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_quiesce_requests(
        boot TEXT NOT NULL,request_id TEXT NOT NULL,grace_ms INTEGER NOT NULL,started_ms INTEGER NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('requested','incomplete','quiescent')),
        receipt TEXT NOT NULL,PRIMARY KEY(boot,request_id));")?;
    Ok(())
}
pub(super) fn begin(
    db: &mut Connection,
    boot: &str,
    request: &str,
    grace_ms: u64,
    now: u64,
    live: impl Fn() -> bool,
) -> Result<Value, Error> {
    if !super::runtime::identity(request) || grace_ms > MAX_GRACE_MS {
        return Err(Error::Usage("invalid quiesce request or grace".into()));
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)",
        [boot],
        |r| r.get(0),
    )?;
    if !current {
        return Err(Error::Conflict(
            "quiesce belongs to another host boot".into(),
        ));
    }
    if !live() {
        return Err(Error::Custody(
            "quiesce operator disconnected or host cancelling".into(),
        ));
    }
    let prior: Option<(u64, Option<String>)> = tx
        .query_row(
            "SELECT grace_ms,CASE WHEN typeof(receipt)='text' THEN receipt END FROM host_quiesce_requests WHERE boot=?1 AND request_id=?2",
            params![boot, request],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((grace, raw)) = prior {
        if grace != grace_ms {
            return Err(Error::Conflict(
                "quiesce request replay changed grace".into(),
            ));
        }
        let receipt: Value =
            serde_json::from_str(&raw.ok_or_else(|| {
                Error::Custody("quiesce replay receipt type invalid".into())
            })?)?;
        return Ok(receipt);
    }
    if let Some(receipt) = self::current(&tx, boot)? {
        return Ok(receipt);
    }
    let receipt = json!({"schema":"oxv1.quiesce.v1","boot":boot,"request_id":request,"grace_ms":grace_ms,
        "state":"requested","durable":true,"completion_confirmed":false,"preserved":false,"cancelled":false,"checkpoint_receipts":[]});
    tx.execute(
        "INSERT INTO host_quiesce_requests VALUES(?1,?2,?3,?4,'requested',?5)",
        params![boot, request, grace_ms, now, receipt.to_string()],
    )?;
    if !live() {
        return Err(Error::Custody(
            "quiesce authority expired before commit".into(),
        ));
    }
    tx.commit()?;
    Ok(receipt)
}
pub(super) fn current(db: &Connection, boot: &str) -> Result<Option<Value>, Error> {
    let mut q = db.prepare("SELECT receipt FROM host_quiesce_requests WHERE boot=?1 LIMIT 1")?;
    let mut rows = q.query([boot])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_str(&row.get::<_, String>(0)?)?))
}
pub(super) fn checkpoints(journal: &mut Journal, boot: &str) -> Result<Vec<Value>, Error> {
    journal.quiesce_checkpoints(boot)
}
pub(super) fn progress(
    db: &mut Connection,
    boot: &str,
    now: u64,
    physically_stopped: bool,
    checkpoints: Option<Vec<Value>>,
    pending: Value,
) -> Result<Option<Value>, Error> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior:Option<(String,u64,u64,String)>=tx.query_row("SELECT request_id,grace_ms,started_ms,state FROM host_quiesce_requests WHERE boot=?1 LIMIT 1",[boot],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((request, grace, started, old_state)) = prior else {
        return Ok(None);
    };
    if old_state == "quiescent" {
        drop(tx);
        return current(db, boot);
    }
    let elapsed = now.saturating_sub(started);
    let complete = physically_stopped && checkpoints.is_some();
    let state = if complete {
        "quiescent"
    } else if elapsed >= grace {
        "incomplete"
    } else {
        "requested"
    };
    let receipt = json!({"schema":"oxv1.quiesce.v1","boot":boot,"request_id":request,"grace_ms":grace,"elapsed_ms":elapsed,
        "state":state,"durable":true,"completion_confirmed":complete,"preserved":complete,"cancelled":false,
        "deadline_exceeded":elapsed>=grace && !complete,"checkpoint_receipts":checkpoints.unwrap_or_default(),"pending":pending});
    if let Some(prior) = current(&tx, boot)? {
        if prior["state"] == receipt["state"]
            && prior["checkpoint_receipts"] == receipt["checkpoint_receipts"]
            && prior["pending"] == receipt["pending"]
        {
            return Ok(Some(prior));
        }
    }
    tx.execute(
        "UPDATE host_quiesce_requests SET state=?2,receipt=?3 WHERE boot=?1",
        params![boot, state, receipt.to_string()],
    )?;
    tx.commit()?;
    Ok(Some(receipt))
}

