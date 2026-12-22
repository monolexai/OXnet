use super::*;
use oxv1_kernel::{ExecutionEvent as Event, ExecutionReplay, TerminalKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    version: u32,
    operation: String,
    cursor: i64,
    admitted: bool,
    started: bool,
    attempt: Option<String>,
    effects: std::collections::BTreeSet<String>,
    planned: u64,
    terminal: Option<String>,
    coverage_digest: String,
    #[serde(default)]
    policy_version: Option<u32>,
}
fn digest(raw: &str) -> String { format!("{:x}", Sha256::digest(raw.as_bytes())) }

fn coverage_digest(tx: &Transaction<'_>, op: &str, cursor: i64) -> Result<String, Error> {
    let mut hash = Sha256::new();
    let mut statement = tx.prepare("SELECT seq,substr(kind,1,128),
        substr(CASE WHEN kind LIKE 'model_attempt_%' THEN json_extract(payload,'$.attempt_id')
             WHEN kind LIKE 'effect_%' THEN json_extract(payload,'$.call_id')
             WHEN kind='operation_terminal' THEN json_extract(payload,'$.kind') END,1,1025),
        CASE WHEN kind='tool_plan_committed' THEN json_extract(payload,'$.count') END
        FROM journal_events WHERE operation_id=?1 AND seq<=?2 ORDER BY seq")?;
    let mut rows = statement.query(params![op,cursor])?;
    while let Some(row) = rows.next()? {
        let value = (row.get::<_,i64>(0)?, row.get::<_,String>(1)?,
            row.get::<_,Option<String>>(2)?, row.get::<_,Option<i64>>(3)?);
        hash.update(serde_json::to_vec(&value)?);
        hash.update(b"\n");
    }
    Ok(format!("{:x}",hash.finalize()))
}

fn load_checkpoint(tx: &Transaction<'_>, op: &str) -> Result<ExecutionReplay, Error> {
    let row: Option<(i64, i64, Option<String>, Option<String>)> = tx.query_row(
        "SELECT cursor,event_count,
            CASE WHEN typeof(snapshot)='text' THEN snapshot END,
            CASE WHEN typeof(digest)='text' AND length(CAST(digest AS BLOB))=64 THEN digest END
            FROM execution_checkpoints WHERE operation_id=?1",
        [op], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))).optional()?;
    let Some((cursor, count, raw, checksum)) = row else { return Ok(ExecutionReplay::default()); };
    let (Some(raw),Some(checksum))=(raw,checksum) else {
        return Ok(ExecutionReplay::default());
    };
    if digest(&raw) != checksum {
        return Ok(ExecutionReplay::default());
    }
    let Ok(saved) = serde_json::from_str::<Checkpoint>(&raw) else {
        return Ok(ExecutionReplay::default());
    };
    let coverage: (i64, i64) = tx.query_row(
        "SELECT COUNT(*),COALESCE(MAX(seq),0) FROM journal_events WHERE operation_id=?1 AND seq<=?2",
        params![op,cursor], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if !matches!(saved.version,1|2) || saved.operation != op || saved.cursor != cursor || cursor <= 0
        || coverage != (count,cursor) || !saved.admitted
        || saved.coverage_digest != coverage_digest(tx, op, cursor)?
        || saved.attempt.as_ref().is_some_and(|id| id.is_empty() || id.len() > 1024)
        || saved.effects.iter().any(|id| id.is_empty() || id.len() > 1024) {
        return Ok(ExecutionReplay::default());
    }
    if saved.version==1 {return Ok(ExecutionReplay::default());}
    if saved.policy_version!=Some(oxv1_kernel::CONTINUATION_POLICY_VERSION) {
        return Ok(ExecutionReplay::default());
    }
    let Ok(terminal)=saved.terminal.as_deref().map(terminal).transpose() else {
        return Ok(ExecutionReplay::default());
    };
    let replay=ExecutionReplay { cursor, admitted:saved.admitted, started:saved.started,
        attempt:saved.attempt, effects:saved.effects, planned:saved.planned, terminal };
    if replay.validate().is_err() {return Ok(ExecutionReplay::default());}
    Ok(replay)
}

fn terminal(raw: &str) -> Result<TerminalKind, Error> {
    Ok(match raw {
        "completed" => TerminalKind::Completed, "failed" => TerminalKind::Failed,
        "cancelled" => TerminalKind::Cancelled, "limited" => TerminalKind::Limited,
        "panicked" => TerminalKind::Panicked, "uncertain" => TerminalKind::Uncertain,
        "interrupted" => TerminalKind::Interrupted,
        _ => return Err(Error::Custody("unknown replay terminal kind".into())),
    })
}

impl Journal {
    pub(crate) fn replay_execution(&self, op: &str) -> Result<ExecutionReplay, Error> {
        let tx = self.0.unchecked_transaction()?;
        let replay=Self::replay_in(&tx,op)?;
        tx.commit()?;Ok(replay)
    }
    pub(crate) fn replay_in(tx:&Transaction<'_>,op:&str)->Result<ExecutionReplay,Error> {
        let mut replay = load_checkpoint(tx, op)?;
        let mut statement = tx.prepare("SELECT seq,substr(kind,1,128),
            substr(CASE WHEN kind LIKE 'model_attempt_%' THEN json_extract(payload,'$.attempt_id')
                 WHEN kind LIKE 'effect_%' THEN json_extract(payload,'$.call_id')
                 WHEN kind='operation_terminal' THEN json_extract(payload,'$.kind') END,1,1025),
            CASE WHEN kind='tool_plan_committed' THEN json_extract(payload,'$.count') END
            FROM journal_events WHERE operation_id=?1 AND seq>?2 ORDER BY seq")?;
        let mut rows = statement.query(params![op,replay.cursor])?;
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            let kind: String = row.get(1)?;
            let id: Option<String> = row.get(2)?;
            let required = || id.clone().filter(|s| !s.is_empty() && s.len() <= 1024)
                .ok_or_else(|| Error::Custody("missing or oversized replay identity".into()));
            let event = match kind.as_str() {
                "input_admitted" => Event::Admitted,
                "execution_started" => Event::Started,
                "model_attempt_started" => Event::AttemptStarted(required()?),
                "model_attempt_settled" | "model_attempt_abandoned" => Event::AttemptSettled(required()?),
                "tool_plan_committed" => Event::Planned(row.get::<_, u64>(3)?),
                "effect_intent" => Event::EffectStarted { id: required()?, nonexecution: false },
                "effect_nonexecution" => Event::EffectStarted { id: required()?, nonexecution: true },
                "effect_result" => Event::EffectSettled(required()?),
                "effect_uncertain" => Event::EffectUncertain(required()?),
                "execution_recovered" => Event::Recovered,
                "operation_terminal" => Event::Terminal(terminal(&required()?)?),
                _ => continue,
            };
            replay.apply(seq, event).map_err(|e| Error::Custody(format!("execution {op} event {seq}: {e}")))?;
        }
        Ok(replay)
    }

    pub(crate) fn checkpoint_execution(&mut self, op: &str) -> Result<(), Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::checkpoint_in(&tx, op)?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn checkpoint_in(tx: &Transaction<'_>, op: &str) -> Result<(), Error> {
        let state = Self::replay_in(tx, op)?;
        let mut snapshot = Checkpoint { version:2, operation:op.into(), cursor:state.cursor,
            admitted:state.admitted, started:state.started, attempt:state.attempt,
            effects:state.effects, planned:state.planned,
            terminal:state.terminal.map(|k| k.as_str().into()), coverage_digest:String::new(),
            policy_version:Some(oxv1_kernel::CONTINUATION_POLICY_VERSION) };
        let (count,cursor): (i64,i64) = tx.query_row(
            "SELECT COUNT(*),COALESCE(MAX(seq),0) FROM journal_events WHERE operation_id=?1",
            [op], |r| Ok((r.get(0)?,r.get(1)?)))?;
        if cursor != snapshot.cursor { return Ok(()); }
        snapshot.coverage_digest = coverage_digest(tx, op, cursor)?;
        let raw = serde_json::to_string(&snapshot)?;
        if raw.len() > 1024 * 1024 { return Ok(()); }
        tx.execute("INSERT INTO execution_checkpoints(operation_id,cursor,event_count,snapshot,digest) VALUES(?1,?2,?3,?4,?5)
            ON CONFLICT(operation_id) DO UPDATE SET cursor=excluded.cursor,event_count=excluded.event_count,snapshot=excluded.snapshot,digest=excluded.digest",
            params![op,cursor,count,raw,digest(&raw)])?;
        Ok(())
    }
}

