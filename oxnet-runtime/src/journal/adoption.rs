use super::segment::{Lease, Saved};
use super::*;
use crate::{execution_lease::ExecutionLease, host::worker::Config};
use oxv1_kernel::{AdoptionEvidence, AdoptionRefusal};
use oxv1_wire::host::{Work, Writer};
use sha2::{Digest, Sha256};
pub(crate) enum AdoptError {
    Rejected(Error),
    Uncertain(Error),
}
pub(crate) struct Candidate {
    pub prior: Lease,
    pub config: Config,
    saved: Saved,
    family: String,
    evidence: AdoptionEvidence,
    resident_family_safe: bool,
}
pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS execution_adoptions(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,execution_id TEXT NOT NULL,to_boot TEXT NOT NULL,
        generation INTEGER NOT NULL,dispatch INTEGER NOT NULL,from_revision INTEGER NOT NULL,
        from_lease TEXT NOT NULL,to_lease TEXT NOT NULL,source_digest TEXT NOT NULL,
        UNIQUE(execution_id,to_boot),UNIQUE(to_boot,dispatch));",
    )?;
    Ok(())
}
pub(crate) fn dispatch_matches(db: &Connection, work: &Work) -> Result<bool, Error> {
    Ok(db.prepare_cached("SELECT EXISTS(SELECT 1 FROM host_dispatches d WHERE session_id=?1 AND operation_id=?2 AND boot=?3 AND generation=?4 AND dispatch=?5
        AND NOT EXISTS(SELECT 1 FROM execution_adoptions x JOIN admissions a ON a.execution_id=x.execution_id WHERE a.session_id=d.session_id AND a.id=d.operation_id))
        OR EXISTS(SELECT 1 FROM execution_adoptions d JOIN admissions a ON a.execution_id=d.execution_id
            WHERE a.session_id=?1 AND a.id=?2 AND d.to_boot=?3 AND d.generation=?4 AND d.dispatch=?5
            AND NOT EXISTS(SELECT 1 FROM execution_adoptions newer WHERE newer.execution_id=d.execution_id AND newer.seq>d.seq))")?
        .query_row(params![work.session,work.operation,work.boot,work.generation,work.dispatch],|r|r.get(0))?)
}
pub(crate) fn latest_work(
    db: &Connection,
    session: &str,
    operation: &str,
) -> Result<Option<Work>, Error> {
    let row:Option<String>=db.query_row("SELECT d.to_lease
        FROM execution_adoptions d JOIN admissions a ON a.execution_id=d.execution_id WHERE a.session_id=?1 AND a.id=?2 ORDER BY d.seq DESC LIMIT 1",
        params![session,operation],|r|r.get(0)).optional()?;
    let Some(raw) = row else {
        return Ok(None);
    };
    let lease: Lease = serde_json::from_str(&raw)?;
    Ok(Some(lease.work))
}
pub(crate) fn current_work(db: &Connection, session: &str, operation: &str) -> Result<Work, Error> {
    if let Some(work) = latest_work(db, session, operation)? {
        return Ok(work);
    }
    let (boot,generation,dispatch):(String,u64,u64)=db.query_row("SELECT boot,generation,dispatch FROM host_dispatches WHERE session_id=?1 AND operation_id=?2 AND length(boot)<=128",
        params![session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    Ok(Work {
        boot,
        session: session.into(),
        operation: operation.into(),
        generation,
        dispatch,
    })
}

fn external_effects(
    tx: &Transaction<'_>,
    family: &str,
    retained_v3: bool,
) -> Result<bool, Error> {
    let mut query = tx.prepare("SELECT json_extract(e.intent,'$.name'),json_extract(e.intent,'$.effect_kind') FROM effects e
        JOIN admissions a ON a.execution_id=e.operation_id JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
        WHERE f.family=?1 AND COALESCE(json_extract(e.intent,'$.dispatch'),'')!='not_started'
        AND NOT (json_extract(e.intent,'$.effect_kind') IS 'internal_child'
            AND EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=e.operation_id AND c.call_id=e.call_id
                AND c.child_session=json_extract(e.intent,'$.child_session') AND json_extract(e.intent,'$.name') IN ('Task','Service')))")?;
    let mut rows = query.query([family])?;
    while let Some(row) = rows.next()? {
        if row.get_ref(1)?.as_str().ok()==Some("remote_child") {
            continue;
        }
        if row.get_ref(0)?.as_str().ok() != Some("Peer") {
            if !retained_v3 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

struct VerificationScope {
    own_pending: bool,
    blocked: bool,
}
fn verification_scope(
    tx: &Transaction<'_>,
    session: &str,
    admission: &str,
) -> Result<VerificationScope, Error> {
    let (own_pending, blocked): (bool, bool) = tx.query_row(
        "SELECT
        EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2),
        EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1 AND operation_id!=?2)
        OR EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1)",
        params![session, admission],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(VerificationScope {
        own_pending,
        blocked,
    })
}
fn resident_family_safe(tx: &Transaction<'_>, family: &str) -> Result<bool, Error> {
    let mut q=tx.prepare("SELECT f.session_id,f.admission_id,a.state,
        CASE WHEN a.execution_id IS NULL THEN NULL WHEN typeof(a.execution_id)='text' THEN a.execution_id ELSE '' END,
        s.boot,s.generation,s.dispatch,s.state,s.cancel_revision,
        CASE WHEN typeof(s.continuation)='text' THEN s.continuation END,x.kind
        FROM admission_families f LEFT JOIN admissions a ON a.session_id=f.session_id AND a.id=f.admission_id
        LEFT JOIN execution_segments s ON s.operation_id=a.execution_id LEFT JOIN execution_outcomes x ON x.operation_id=a.execution_id
        WHERE f.family=?1")?;
    let mut rows = q.query([family])?;
    while let Some(row) = rows.next()? {
        let read_id = |index| -> Result<String, Error> {
            let value = row
                .get_ref(index)?
                .as_str()
                .map_err(|_| Error::Custody("resident family identity missing".into()))?;
            if value.is_empty() {
                return Err(Error::Custody("resident family identity invalid".into()));
            }
            Ok(value.into())
        };
        let session = read_id(0)?;
        let admission = read_id(1)?;
        let state: Option<String> = row.get(2)?;
        let execution: Option<String> = row.get(3)?;
        if execution
            .as_ref()
            .is_some_and(|id| id.is_empty())
        {
            return Ok(false);
        }
        let verification = verification_scope(tx, &session, &admission)?;
        if verification.blocked {
            return Ok(false);
        }
        let Some(state) = state else {
            return Ok(false);
        };
        if matches!(state.as_str(), "completed" | "stopped" | "cancelled") {
            if verification.own_pending {
                return Ok(false);
            }
            if state == "completed" && execution.is_none() {
                return Ok(false);
            }
            let kind: Option<String> = row.get(10)?;
            if execution.is_some()
                && kind
                    .as_deref()
                    .is_none_or(|k| k == "uncertain")
            {
                return Ok(false);
            }
            continue;
        }
        let Some(_) = crate::host::continuity::policy_for(tx, &session, &admission)? else {
            return Ok(false);
        };
        crate::host::continuity::compatible(tx, &session, &admission)?;
        if state == "queued" && execution.is_none() {
            if verification.own_pending {
                return Ok(false);
            }
            continue;
        }
        if state != "running" || !verification.own_pending {
            return Ok(false);
        }
        let boot = read_id(4)?;
        let generation: u64 = row.get(5)?;
        let dispatch: u64 = row.get(6)?;
        let segment_state: Option<String> = row.get(7)?;
        let cancel: u64 = row.get(8)?;
        if !matches!(segment_state.as_deref(), Some("yielded" | "returned")) || cancel != 0 {
            return Ok(false);
        }
        let raw: Option<String> = row.get(9)?;
        let Some(raw) = raw else {
            return Ok(false);
        };
        let saved: Saved = serde_json::from_str(&raw)?;
        let work = Work {
            boot,
            session: session.clone(),
            operation: admission.clone(),
            generation,
            dispatch,
        };
        if saved.cancel_revision != 0
            || current_work(tx, &session, &admission)? != work
            || !dispatch_matches(tx, &work)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn inspect(
    tx: &Transaction<'_>,
    session: &str,
    operation: &str,
    execution: &str,
    current_boot: &str,
) -> Result<Candidate, Error> {
    inspect_native(
        tx,
        session,
        operation,
        execution,
        current_boot,
        false,
    )
}
fn inspect_native(
    tx: &Transaction<'_>,
    session: &str,
    operation: &str,
    execution: &str,
    current_boot: &str,
    resident_authority: bool,
) -> Result<Candidate, Error> {
    crate::host::portable::require_execution(tx)?;
    let row:Option<(Option<String>,String,u64,u64,i64,u64,String,u64)>=tx.query_row("SELECT
        s.continuation,s.boot,s.generation,s.dispatch,s.lease_epoch,s.cancel_revision,s.state,s.revision
        FROM execution_segments s JOIN admissions a ON a.execution_id=s.operation_id AND a.session_id=s.session_id
        WHERE s.operation_id=?1 AND s.session_id=?2 AND a.id=?3 AND a.state='running'",
        params![execution,session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional()?;
    let (raw, boot, generation, dispatch, epoch, cancel, state, revision) =
        row.ok_or_else(|| Error::Conflict("adoption selector is stale".into()))?;
    let raw =
        raw.ok_or_else(|| Error::Custody("adoption continuation missing".into()))?;
    let saved: Saved = serde_json::from_str(&raw)?;
    let prior = Lease {
        execution: execution.into(),
        revision,
        epoch,
        work: Work {
            session: session.into(),
            operation: operation.into(),
            boot,
            generation,
            dispatch,
        },
    };
    if !dispatch_matches(tx, &prior.work)? || current_work(tx, session, operation)? != prior.work {
        return Err(Error::Custody(
            "adoption prior dispatch is not canonical".into(),
        ));
    }
    let raw:Option<String>=tx.query_row("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",
        params![session,operation],|r|r.get(0))?;
    let config: Config = serde_json::from_str(
        &raw.ok_or_else(|| Error::Custody("adoption configuration unavailable".into()))?,
    )?;
    config.validate()?;
    let (family,depth,cancelled):(String,u32,bool)=tx.query_row("SELECT f.family,f.depth,e.cancelled
        FROM admission_families f JOIN execution_families e ON e.id=f.family
        WHERE f.session_id=?1 AND f.admission_id=?2",
        params![session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let mut children=tx.prepare("SELECT a.execution_id FROM admission_families f JOIN admissions a ON a.session_id=f.session_id AND a.id=f.admission_id
        WHERE f.family=?1 AND a.execution_id IS NOT NULL AND a.execution_id!=?2")?;
    let mut child_rows = children.query(params![family, execution])?;
    while let Some(row) = child_rows.next()? {
        let id: String = row.get(0)?;
        Journal::replay_in(tx, &id)?;
    }
    Journal::replay_in(tx, execution)?;
    let family_closed:bool=tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM admission_families f LEFT JOIN admissions a ON a.session_id=f.session_id AND a.id=f.admission_id
        LEFT JOIN execution_outcomes e ON e.operation_id=a.execution_id WHERE f.family=?1
        AND NOT(f.session_id=?2 AND f.admission_id=?3) AND (
        a.session_id IS NULL
        OR a.state NOT IN ('completed','stopped','cancelled')
        OR (a.execution_id IS NOT NULL AND (e.kind IS NULL OR e.kind='uncertain'))
        OR EXISTS(SELECT 1 FROM host_verification_pending v WHERE v.session_id=f.session_id)
        OR EXISTS(SELECT 1 FROM host_verification_quarantine q WHERE q.session_id=f.session_id)))",
        params![family,session,operation],|r|r.get(0))?;
    let recoverable = if resident_authority {
        resident_family_safe(tx, &family)?
    } else {
        depth == 0 && family_closed
    };
    let external = if recoverable {
        external_effects(tx, &family, saved.version == 3)?
    } else {
        true
    };
    let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans p WHERE p.operation_id=?1 AND (p.state='dispatched' OR (?4=2 AND p.state='planned'))
        AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.call_id=p.call_id AND c.parent_revision=?2)
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_relations r WHERE r.parent_execution=p.operation_id AND r.call_id=p.call_id
            AND r.parent_revision=?2 AND r.state='waiting'))
        OR EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?3)",params![execution,revision,session,saved.version],|r|r.get(0))?;
    let evidence = AdoptionEvidence {
        different_host: prior.work.boot != current_boot,
        exclusive_executor: false,
        safe_boundary: matches!(state.as_str(), "yielded" | "returned") && !pending,
        family_closed: depth == 0 && family_closed,
        no_external_effects: !external,
        no_cancel: cancel == 0 && saved.cancel_revision == 0 && !cancelled,
    };
    match if resident_authority {
        evidence.decide_resident(recoverable)
    } else {
        evidence.decide()
    } {
        Err(AdoptionRefusal::Executor) => {}
        Err(reason) => return Err(Error::Deny(reason.as_str().into())),
        Ok(()) => unreachable!(),
    }
    Ok(Candidate {
        prior,
        config,
        saved,
        family,
        evidence,
        resident_family_safe: resident_authority && recoverable,
    })
}
pub(crate) fn resident_candidate_in(
    tx: &Transaction<'_>,
    authority: &crate::host::continuity::RecoveryAuthority,
) -> Result<Candidate, Error> {
    authority.validate(tx)?;
    inspect_native(
        tx,
        authority.session(),
        authority.admission(),
        authority.execution(),
        authority.boot(),
        true,
    )
}
pub(crate) fn observation(db: &Connection, session: &str) -> Result<serde_json::Value, Error> {
    let tx = db.unchecked_transaction()?;
    let row:Option<(String,String,u64,String,String,String)>=tx.query_row("SELECT a.id,a.execution_id,e.revision,e.boot,e.state,h.boot FROM admissions a JOIN execution_segments e ON e.operation_id=a.execution_id JOIN host_incarnation h ON h.singleton=1 WHERE a.session_id=?1 AND a.state='running' ORDER BY a.seq LIMIT 1",[session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let Some((operation, execution, revision, boot, state, current)) = row else {
        return Ok(serde_json::Value::Null);
    };
    let (eligible, reason) = if boot == current {
        (false, Some("already_current_host".to_owned()))
    } else {
        match inspect(&tx, session, &operation, &execution, &current) {
            Ok(_) => (true, None),
            Err(error) => (
                false,
                Some(
                    error
                        .to_string()
                        .chars()
                        .filter(|c| !c.is_control())
                        .take(512)
                        .collect(),
                ),
            ),
        }
    };
    Ok(
        serde_json::json!({"operation_id":operation,"execution_id":execution,"revision":revision,"boot":boot,"state":state,"eligible":eligible,"reason":reason,"exclusive_custody":"checked_at_action"}),
    )
}

impl Journal {
    pub(crate) fn continuation_refused(&mut self,session:&str,operation:&str,execution:&str,boot:&str)->Result<bool,Error> {
        let tx=self.0.unchecked_transaction()?;
        let refused=match inspect(&tx,session,operation,execution,boot) {
            Ok(_)=>false,
            Err(error) if crate::host::runtime::recovery_retryable(&error)=>return Err(error),
            Err(_)=>true,
        };
        tx.rollback()?;Ok(refused)
    }
    pub(crate) fn resident_continuation_refused(&mut self,session:&str,operation:&str,execution:&str,revision:u64,boot:&str)->Result<bool,Error> {
        let tx=self.0.unchecked_transaction()?;
        let refused=match crate::host::continuity::recover_authority(&tx,session,operation,execution,revision,boot)
            .and_then(|authority|resident_candidate_in(&tx,&authority)) {
            Ok(_)=>false,
            Err(error) if crate::host::runtime::recovery_retryable(&error)=>return Err(error),
            Err(_)=>true,
        };
        tx.rollback()?;Ok(refused)
    }
    pub(crate) fn adoption_candidate(
        &mut self,
        writer: &Writer,
        operation: &str,
        execution: &str,
        clock: impl Fn() -> u64,
    ) -> Result<Candidate, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::host::store::check_writer(&tx, writer, clock())?;
        let candidate = inspect(
            &tx,
            &writer.session,
            operation,
            execution,
            &writer.boot,
        )?;
        tx.rollback()?;
        Ok(candidate)
    }
    pub(crate) fn resident_adoption_candidate(
        &mut self,
        authority: &crate::host::continuity::RecoveryAuthority,
    ) -> Result<Candidate, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        authority.validate(&tx)?;
        let candidate = inspect_native(
            &tx,
            authority.session(),
            authority.admission(),
            authority.execution(),
            authority.boot(),
            true,
        )?;
        tx.rollback()?;
        Ok(candidate)
    }
    pub(crate) fn resident_adopt_segment(
        &mut self,
        authority: &crate::host::continuity::RecoveryAuthority,
        work: &Work,
        custody: &ExecutionLease,
        stopping: impl Fn() -> bool,
    ) -> Result<Lease, AdoptError> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| AdoptError::Rejected(e.into()))?;
        let prepared = (|| -> Result<Lease, Error> {
            authority.validate(&tx)?;
            if stopping() {
                return Err(Error::Cancelled("host stopping during resident adoption"));
            }
            if work.dispatch > i64::MAX as u64
            {
                return Err(Error::Custody("resident adoption target mismatch".into()));
            }
            let current = inspect_native(
                &tx,
                authority.session(),
                authority.admission(),
                authority.execution(),
                authority.boot(),
                true,
            )?;
            let mut proof = current.evidence;
            proof.exclusive_executor = true;
            proof
                .decide_resident(current.resident_family_safe)
                .map_err(|r| Error::Deny(r.as_str().into()))?;
            let next = Lease {
                work: work.clone(),
                epoch: custody.epoch,
                ..current.prior.clone()
            };
            let mut saved = current.saved;
            saved.lease = next.clone();
            let raw = crate::bounded_json::encode(&saved, 16384, false)?;
            let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
            tx.execute("INSERT INTO execution_adoptions(execution_id,to_boot,generation,dispatch,from_revision,from_lease,to_lease,source_digest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![next.execution,next.work.boot,next.work.generation,next.work.dispatch,next.revision,crate::bounded_json::encode(&current.prior,4096,false)?,crate::bounded_json::encode(&next,4096,false)?,saved.source_digest])?;
            tx.execute("UPDATE execution_segments SET boot=?2,generation=?3,dispatch=?4,lease_epoch=?5,state='returned',continuation=?6,digest=?7 WHERE operation_id=?1",
                params![next.execution,next.work.boot,next.work.generation,next.work.dispatch,next.epoch,raw,digest])?;
            tx.execute(
                "UPDATE execution_families SET boot=?2 WHERE id=?1",
                params![current.family, next.work.boot],
            )?;
            crate::host::continuity::validate_adopted(&tx, authority, &next)?;
            if stopping() {
                return Err(Error::Cancelled(
                    "host stopped before resident adoption commit",
                ));
            }
            Ok(next)
        })();
        match prepared {
            Ok(lease) => {
                tx.commit().map_err(|e| AdoptError::Uncertain(e.into()))?;
                Ok(lease)
            }
            Err(e) => match tx.rollback() {
                Ok(()) => Err(AdoptError::Rejected(e)),
                Err(storage) => Err(AdoptError::Uncertain(storage.into())),
            },
        }
    }
    pub(crate) fn adoption_receipt(
        &self,
        boot: &str,
        session: &str,
        operation: &str,
        execution: &str,
        revision: u64,
    ) -> Result<Option<Lease>, Error> {
        let raw:Option<String>=self.0.query_row("SELECT d.to_lease FROM execution_adoptions d JOIN admissions a ON a.execution_id=d.execution_id
            WHERE d.to_boot=?1 AND a.session_id=?2 AND a.id=?3 AND d.execution_id=?4 AND d.from_revision=?5",
            params![boot,session,operation,execution,revision],|r|r.get(0)).optional()?;
        let lease: Option<Lease> = raw
            .map(|v| serde_json::from_str(&v).map_err(Error::from))
            .transpose()?;
        Ok(lease)
    }
    pub(crate) fn adopt_segment(
        &mut self,
        writer: &Writer,
        candidate: &Candidate,
        new_work: &Work,
        custody: &ExecutionLease,
        clock: impl Fn() -> u64,
        stopping: impl Fn() -> bool,
    ) -> Result<Lease, AdoptError> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| AdoptError::Rejected(e.into()))?;
        let prepared = (|| -> Result<Lease, Error> {
            crate::host::store::check_writer(&tx, writer, clock())?;
            if stopping() {
                return Err(Error::Cancelled("host stopping during adoption"));
            }
            if new_work.dispatch > i64::MAX as u64 {
                return Err(Error::Custody("adoption target identity mismatch".into()));
            }
            let current = inspect(
                &tx,
                &writer.session,
                &new_work.operation,
                &candidate.prior.execution,
                &writer.boot,
            )?;
            let mut evidence = current.evidence;
            evidence.exclusive_executor = true;
            evidence
                .decide()
                .map_err(|r| Error::Deny(r.as_str().into()))?;
            let next = Lease {
                work: new_work.clone(),
                epoch: custody.epoch,
                ..current.prior.clone()
            };
            let mut saved = current.saved;
            saved.lease = next.clone();
            let raw = crate::bounded_json::encode(&saved, 16384, false)?;
            let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
            tx.execute("INSERT INTO execution_adoptions(execution_id,to_boot,generation,dispatch,from_revision,from_lease,to_lease,source_digest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![next.execution,next.work.boot,next.work.generation,next.work.dispatch,next.revision,crate::bounded_json::encode(&current.prior,4096,false)?,crate::bounded_json::encode(&next,4096,false)?,saved.source_digest])?;
            tx.execute("UPDATE execution_segments SET boot=?2,generation=?3,dispatch=?4,lease_epoch=?5,state='returned',continuation=?6,digest=?7 WHERE operation_id=?1",
                params![next.execution,next.work.boot,next.work.generation,next.work.dispatch,next.epoch,raw,digest])?;
            tx.execute(
                "UPDATE execution_families SET boot=?2 WHERE id=?1",
                params![current.family, next.work.boot],
            )?;
            if stopping() {
                return Err(Error::Cancelled("host stopped before adoption commit"));
            }
            Ok(next)
        })();
        match prepared {
            Ok(next) => {
                tx.commit().map_err(|e| AdoptError::Uncertain(e.into()))?;
                Ok(next)
            }
            Err(error) => match tx.rollback() {
                Ok(()) => Err(AdoptError::Rejected(error)),
                Err(storage) => Err(AdoptError::Uncertain(storage.into())),
            },
        }
    }
}

