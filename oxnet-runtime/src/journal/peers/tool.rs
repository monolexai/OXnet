use super::*;
use storage::*;
use crate::journal::{Journal, segment::Lease, transaction::{self, Outcome}};
use sha2::{Digest, Sha256};

fn checksum(lease: &Lease, call: &str, arguments: &str, result: &str) -> Result<String, Error> {
    let lease = crate::bounded_json::encode(lease, 4096, false)?;
    let mut hash = Sha256::new();
    hash.update(b"oxv1-peer-tool-result-v1");
    for value in [lease.as_str(), call, arguments, result] {
        hash.update((value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn authority(tx: &Transaction<'_>, lease: &Lease) -> Result<(), Error> {
    let work = &lease.work;
    let actor = PeerRef { session: work.session.clone(), operation: work.operation.clone() };
    let admission = admitted(tx, &actor)?;
    active(tx, &actor, &admission)?;
    Ok(())
}

impl Journal {
    pub(crate) fn peer_tool(&mut self, lease: &Lease,
        call: &monolex_ai::ToolCall) -> Result<Value, Error> {
        if call.id.is_empty() || call.id.len() > oxv1_kernel::MAX_REPLAY_ID_BYTES {
            return Err(Error::Usage("Peer tool call id exceeds native replay bound".into()));
        }
        if call.arguments.len() > RESULT_LIMIT { return Err(Error::Budget("Peer tool arguments exceed frame bound".into())); }
        let request: PeerRequest = serde_json::from_str(&call.arguments)
            .map_err(|_| Error::Usage("invalid Peer request".into()))?;
        let arguments: Value = serde_json::from_str(&call.arguments)
            .map_err(|_| Error::Usage("invalid Peer arguments".into()))?;
        let canonical = crate::bounded_json::encode(&arguments, RESULT_LIMIT, false)?;
        transaction::run(&mut self.0, |tx| {
            authority(tx, lease)?;
            let prior = {
                let mut query = tx.prepare("SELECT arguments,result
                    FROM peer_tool_results WHERE execution_id=?1 AND call_id=?2")?;
                let mut rows = query.query(params![lease.execution, call.id])?;
                if let Some(row) = rows.next()? {
                    let result = text(row, 1, RESULT_LIMIT)?;
                    if text(row, 0, RESULT_LIMIT)? != canonical {
                        return Err(corrupt("Peer call receipt identity or digest mismatch"));
                    }
                    Some(bounded(decode::<Value>(&result)?)?)
                } else { None }
            };
            if let Some(prior) = prior { return Ok(Outcome::Rollback(prior)); }
            let actor = PeerRef { session: lease.work.session.clone(), operation: lease.work.operation.clone() };
            let result = action(tx, &lease.work.boot, &actor, &request)?;
            let encoded = crate::bounded_json::encode(&result, RESULT_LIMIT, false)?;
            tx.execute("INSERT INTO peer_tool_results(execution_id,call_id,boot,session_id,admission_id,generation,dispatch,revision,lease_epoch,arguments,result,digest)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![lease.execution, call.id, lease.work.boot, lease.work.session, lease.work.operation,
                    lease.work.generation, lease.work.dispatch, lease.revision, lease.epoch, canonical, encoded,
                    checksum(lease, &call.id, &canonical, &encoded)?])?;
            Ok(Outcome::Commit(result))
        })
    }
}
