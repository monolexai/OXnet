use super::{segment, Journal};
use crate::{execution_lease::ExecutionLease, host, Error};
use oxv1_kernel::LoopPolicy;
use oxv1_wire::host::Work;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, Serialize)]
pub(super) struct Checkpoint {
    attempt: String,
    saved: segment::Saved,
}

impl Checkpoint {
    pub(super) fn capture(
        tx: &Transaction<'_>,
        execution: &str,
        attempt: &str,
        policy: &LoopPolicy,
    ) -> Result<Option<Self>, Error> {
        let Ok(lease) = host::worker::peer_segment() else {
            return Ok(None);
        };
        if lease.revision != 1 || crate::abort_requested() {
            return Ok(None);
        }
        let Some(resident) = host::continuity::policy_digest(tx, &lease.work.session, &lease.work.operation)? else {
            return Ok(None);
        };
        let eligible: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM admissions a
             JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
             WHERE a.execution_id=?1 AND a.mode='prompt' AND f.depth=0
             AND NOT EXISTS(SELECT 1 FROM admission_families other
                 WHERE other.family=f.family AND (other.session_id!=a.session_id OR other.admission_id!=a.id))
             AND NOT EXISTS(SELECT 1 FROM host_admission_batch b WHERE b.session=a.session_id AND b.leader=a.id)
             AND NOT EXISTS(SELECT 1 FROM host_admission_remote_context r WHERE r.session_id=a.session_id AND r.operation_id=a.id))
             AND NOT EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1)",
            [execution], |row| row.get(0),
        )?;
        if !eligible {
            return Ok(None);
        }
        let saved = segment::Saved::capture(tx, &lease, policy, Some(resident))?;
        Ok(Some(Self { attempt: attempt.into(), saved }))
    }

    pub(super) fn record(&self, tx: &Transaction<'_>) -> Result<(), Error> {
        let raw = crate::bounded_json::encode(self, 16384, false)?;
        segment::event(tx, &self.saved.lease, "local_model_checkpoint", &raw)
    }
}

impl Journal {
    pub(crate) fn cancel_local_retry(&mut self, work: &Work) -> Result<bool, Error> {
        let changed = self.0.execute(
            "UPDATE execution_segments SET cancel_revision=1
             WHERE session_id=?1 AND boot=?3 AND generation=?4 AND dispatch=?5 AND state IN ('running','yielded','returned')
             AND operation_id=(SELECT execution_id FROM admissions WHERE session_id=?1 AND id=?2 AND state='running')
             AND EXISTS(SELECT 1 FROM segment_events e WHERE e.operation_id=execution_segments.operation_id
                 AND e.kind IN ('local_model_checkpoint','committed_checkpoint'))",
            params![work.session, work.operation, work.boot, work.generation, work.dispatch],
        )?;
        Ok(changed != 0)
    }

    pub(crate) fn prepare_local_retry(&mut self, custody: &ExecutionLease, operation: &str) -> Result<bool, Error> {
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
             AND s.cancel_revision=0 AND e.cancelled=0 AND checkpoint.kind='local_model_checkpoint'
             AND NOT EXISTS(SELECT 1 FROM effects WHERE operation_id=s.operation_id)
             AND NOT EXISTS(SELECT 1 FROM tool_plans WHERE operation_id=s.operation_id)
             AND NOT EXISTS(SELECT 1 FROM admission_families other
                 WHERE other.family=f.family AND (other.session_id!=a.session_id OR other.admission_id!=a.id))",
            params![custody.session, operation],
            |row| row.get(0),
        ).optional()?;
        let Some(raw) = row else {
            return Ok(false);
        };
        let Checkpoint { attempt, mut saved } = serde_json::from_str(&raw)?;
        let lease = &saved.lease;
        let local_dispatch: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM model_attempts a
             JOIN local_model_dispatch_receipts d ON d.attempt_id=a.id
             WHERE a.id=?1 AND a.operation_id=?2 AND a.outcome IS NULL
             AND d.session_id=?3 AND d.owner_id=?4 AND d.boot=?5 AND d.generation=?6 AND d.dispatch=?7)",
            params![attempt, lease.execution, lease.work.session, lease.work.operation, lease.work.boot,
                lease.work.generation, lease.work.dispatch],
            |row| row.get(0),
        )?;
        if !local_dispatch {
            return Ok(false);
        }
        let abandoned = json!({"status":"abandoned","reason":"executor_lost","epoch":custody.epoch,"remote_outcome":"unknown"});
        tx.execute("UPDATE model_attempts SET outcome=?2 WHERE id=?1", params![attempt, abandoned.to_string()])?;
        Self::event(&tx, &lease.execution, "model_attempt_abandoned",
            &json!({"attempt_id":attempt,"outcome":abandoned}).to_string())?;
        Self::event(&tx, &lease.execution, "execution_recovered",
            &json!({"epoch":custody.epoch,"policy":"local_model_retry"}).to_string())?;
        let (source, history, envelope) = segment::source_content(&tx, lease)?;
        if (history, envelope) != (saved.history_revision, saved.envelope_revision) {
            return Ok(false);
        }
        saved.source_digest = source;
        segment::return_recorded(&tx, &saved)?;
        tx.commit()?;
        Ok(true)
    }
}
