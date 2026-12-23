use super::worker::Config;
use crate::Error;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const ABI: &str = "oxv1.resident-continuity.v3";
const MAX_DECISIONS: usize = 256;
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS resident_admission_policies(
        session_id TEXT NOT NULL,admission_id TEXT NOT NULL,version INTEGER NOT NULL,
        agent_id TEXT NOT NULL,resident_revision INTEGER NOT NULL,accepted_boot TEXT NOT NULL,
        policy TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(session_id,admission_id));
        CREATE TABLE IF NOT EXISTS resident_admission_acceptance(
        session_id TEXT NOT NULL,admission_id TEXT NOT NULL,agent_id TEXT NOT NULL,
        resident_revision INTEGER NOT NULL,accepted_boot TEXT NOT NULL,policy_digest TEXT NOT NULL,
        PRIMARY KEY(session_id,admission_id));
        CREATE TABLE IF NOT EXISTS resident_recovery_decisions(
        session_id TEXT NOT NULL,admission_id TEXT NOT NULL,boot TEXT NOT NULL,
        execution_id TEXT,revision INTEGER,state TEXT NOT NULL,reason TEXT NOT NULL,
        PRIMARY KEY(session_id,admission_id,boot));",
    )?;
    Ok(())
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Policy {
    version: u32,
    abi: String,
    session: String,
    admission: String,
    root_session: String,
    root_admission: String,
    agent_id: String,
    resident_revision: u64,
    accepted_boot: String,
    config_digest: String,
    context_digest: String,
    resources_digest: String,
    model_key: String,
}
fn model_key(config: &Config) -> Result<String, Error> {
    Ok(digest(&serde_json::to_vec(&(
        ABI,
        env!("CARGO_PKG_VERSION"),
        &config.provider,
        &config.model,
        &config.thinking,
        &config.request_settings,
        config.executor,
        crate::model_runtime::compatibility(config)?,
    ))?))
}
fn input_digest(
    db: &Connection,
    table: &str,
    column: &str,
    session: &str,
    admission: &str,
) -> Result<String, Error> {
    use std::io::Read;
    let row: i64 = db.query_row(
        &format!("SELECT rowid FROM {table} WHERE session_id=?1 AND operation_id=?2"),
        params![session, admission],
        |r| r.get(0),
    )?;
    let mut blob = db.blob_open(rusqlite::DatabaseName::Main, table, column, row, true)?;
    let mut hash = Sha256::new();
    let mut scratch = [0u8; 8192];
    loop {
        let n = blob.read(&mut scratch)?;
        if n == 0 {
            break;
        }
        hash.update(&scratch[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub(crate) fn capture_admission(
    tx: &Connection,
    session: &str,
    admission: &str,
    config: &Config,
) -> Result<(), Error> {
    capture_accepted(tx, session, admission, config, None, false)
}

pub(crate) fn capture_composed_admission(tx:&Connection,session:&str,admission:&str,config:&Config)->Result<(),Error> {
    let fresh:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2
        AND state='queued' AND execution_id IS NULL) AND EXISTS(SELECT 1 FROM host_admission_remote_context
        WHERE session_id=?1 AND operation_id=?2) AND NOT EXISTS(SELECT 1 FROM resident_admission_policies
        WHERE session_id=?1 AND admission_id=?2) AND NOT EXISTS(SELECT 1 FROM resident_admission_acceptance
        WHERE session_id=?1 AND admission_id=?2)",params![session,admission],|r|r.get(0))?;
    if !fresh {return Ok(());}
    capture_accepted(tx,session,admission,config,None,true)
}
fn capture_accepted(
    tx: &Connection,
    session: &str,
    admission: &str,
    config: &Config,
    parent: Option<&Policy>,
    composed: bool,
) -> Result<(), Error> {
    let Some((agent, revision, _mode, boot)) = super::residency::validated_profile(tx)? else {
        return Ok(());
    };
    let prior: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2)",
        params![session, admission],
        |r| r.get(0),
    )?;
    if prior && !composed {
        return Ok(());
    }
    let policy = Policy {
        version: 3,
        abi: ABI.into(),
        session: session.into(),
        admission: admission.into(),
        root_session: parent.map_or_else(|| session.to_owned(), |p| p.root_session.clone()),
        root_admission: parent.map_or_else(|| admission.to_owned(), |p| p.root_admission.clone()),
        agent_id: agent.clone(),
        resident_revision: revision,
        accepted_boot: boot.clone(),
        config_digest: digest(&serde_json::to_vec(config)?),
        context_digest: input_digest(tx, "host_admission_context", "stamp", session, admission)?,
        resources_digest: input_digest(
            tx,
            "host_admission_resources",
            "snapshot",
            session,
            admission,
        )?,
        model_key: model_key(config)?,
    };
    let raw = serde_json::to_string(&policy)?;
    tx.execute(
        "INSERT INTO resident_admission_policies VALUES(?1,?2,3,?3,?4,?5,?6,?7)",
        params![
            session,
            admission,
            agent,
            revision,
            boot,
            raw,
            digest(raw.as_bytes())
        ],
    )?;
    tx.execute(
        "INSERT INTO resident_admission_acceptance VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            session,
            admission,
            agent,
            revision,
            boot,
            digest(raw.as_bytes())
        ],
    )?;
    Ok(())
}
pub(crate) fn capture_child_admission(
    tx: &Connection,
    parent: &crate::journal::segment::Lease,
    child: &str,
    config: &Config,
) -> Result<(), Error> {
    let Some(policy) = policy_for(tx, &parent.work.session, &parent.work.operation)? else {
        return Ok(());
    };
    let profile = super::residency::validated_profile(tx)?
        .ok_or_else(|| Error::Custody("resident child lost enrollment".into()))?;
    if profile.0 != policy.agent_id || profile.3 != parent.work.boot {
        return Err(Error::Custody(
            "resident child requires current native parent".into(),
        ));
    }
    capture_accepted(tx, child, "child", config, Some(&policy), false)
}
pub(crate) fn policy_for(
    db: &Connection,
    session: &str,
    admission: &str,
) -> Result<Option<Policy>, Error> {
    let (has_policies,direct):(bool,bool)=db.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM resident_admission_acceptance) AND EXISTS(SELECT 1 FROM resident_admission_policies),
            EXISTS(SELECT 1 FROM resident_admission_acceptance WHERE session_id=?1 AND admission_id=?2)
            OR EXISTS(SELECT 1 FROM resident_admission_policies WHERE session_id=?1 AND admission_id=?2)"
    )?.query_row(params![session,admission],|r| Ok((r.get(0)?,r.get(1)?)))?;
    if !has_policies {return Ok(None);}
    let (root_session, root_admission) = if direct {
        (session.to_owned(), admission.to_owned())
    } else {
        let family:Option<String>=db.query_row("SELECT CASE WHEN typeof(family)='text' THEN family END FROM admission_families WHERE session_id=?1 AND admission_id=?2",
            params![session,admission],|r|r.get::<_,Option<String>>(0)).optional()?.flatten();
        let Some(family) = family else {
            return Ok(None);
        };
        let root:Option<(String,String)>=db.query_row("SELECT root_session,root_admission FROM family_graph_policies WHERE family=?1",
            [&family],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let Some((root_session, root_admission)) = root else {
            return Ok(None);
        };
        let accepted:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM resident_admission_acceptance WHERE session_id=?1 AND admission_id=?2)
            OR EXISTS(SELECT 1 FROM resident_admission_policies WHERE session_id=?1 AND admission_id=?2)",params![root_session,root_admission],|r|r.get(0))?;
        if !accepted {
            return Ok(None);
        }
        (root_session, root_admission)
    };
    let raw:Option<Option<String>>=db.query_row("SELECT
        CASE WHEN typeof(p.policy)='text' THEN p.policy END
        FROM resident_admission_acceptance a JOIN resident_admission_policies p
        ON p.session_id=a.session_id AND p.admission_id=a.admission_id
        WHERE a.session_id=?1 AND a.admission_id=?2",
        params![root_session,root_admission],|r|r.get(0)).optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let raw = raw.ok_or_else(|| Error::Custody("resident policy missing".into()))?;
    let policy: Policy = serde_json::from_str(&raw)?;
    Ok(Some(policy))
}
pub(crate) fn policy_digest(
    db: &Connection,
    session: &str,
    admission: &str,
) -> Result<Option<String>, Error> {
    policy_for(db, session, admission)?
        .map(|p| {
            serde_json::to_vec(&p)
                .map(|v| digest(&v))
                .map_err(Error::from)
        })
        .transpose()
}
pub(crate) fn compatible(
    db: &Connection,
    session: &str,
    admission: &str,
) -> Result<Config, Error> {
    let raw: String = db.query_row(
        "SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",
        params![session, admission],
        |r| r.get(0),
    )?;
    let config: Config = serde_json::from_str(&raw)?;
    config.validate()?;
    let stamp = super::context::load(db, session, admission)?;
    if crate::execution_context::Identity::capture(&stamp.cwd)
        .map_err(|_| Error::Conflict("resident admitted workspace unavailable".into()))?
        != stamp.root_identity
    {
        return Err(Error::Conflict(
            "resident admitted workspace identity changed".into(),
        ));
    }
    Ok(config)
}
#[derive(Clone, Debug)]
pub(crate) struct RecoveryAuthority {
    agent: String,
    session: String,
    admission: String,
    execution: String,
    revision: u64,
    boot: String,
}
impl RecoveryAuthority {
    pub(crate) fn session(&self) -> &str {
        &self.session
    }
    pub(crate) fn admission(&self) -> &str {
        &self.admission
    }
    pub(crate) fn execution(&self) -> &str {
        &self.execution
    }
    pub(crate) fn boot(&self) -> &str {
        &self.boot
    }
    pub(crate) fn validate(&self, tx: &Connection) -> Result<(), Error> {
        let Some((agent, _, mode, boot)) = super::residency::validated_profile(tx)? else {
            return Err(Error::Deny(
                "resident recovery requires explicit enrollment".into(),
            ));
        };
        if agent != self.agent
            || mode != oxv1_kernel::ResidentMode::Enabled
            || boot != self.boot
        {
            return Err(Error::Conflict(
                "resident recovery authority changed".into(),
            ));
        }
        let current: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)",
            [&self.boot],
            |r| r.get(0),
        )?;
        let selector:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions a JOIN execution_segments s ON s.operation_id=a.execution_id
            WHERE a.session_id=?1 AND a.id=?2 AND a.execution_id=?3 AND a.state='running' AND s.revision=?4
            AND s.boot!=?5 AND s.state IN ('yielded','returned') AND s.cancel_revision=0)",
            params![self.session,self.admission,self.execution,self.revision,self.boot],|r|r.get(0))?;
        let policy = policy_for(tx, &self.session, &self.admission)?.ok_or_else(|| {
            Error::Deny("historical admission has no resident recovery policy".into())
        })?;
        if !current
            || !selector
            || policy.agent_id != agent
        {
            return Err(Error::Custody(
                "resident recovery exact selector unavailable".into(),
            ));
        }
        compatible(tx, &self.session, &self.admission)?;
        Ok(())
    }
}
pub(crate) fn recover_authority(
    db: &Connection,
    session: &str,
    admission: &str,
    execution: &str,
    revision: u64,
    boot: &str,
) -> Result<RecoveryAuthority, Error> {
    if ![session, admission, execution, boot]
        .iter()
        .all(|id| super::runtime::identity(id))
        || revision == 0
        || revision > i64::MAX as u64
    {
        return Err(Error::Usage("resident recovery selector invalid".into()));
    }
    let Some((agent, _, _, _)) = super::residency::validated_profile(db)? else {
        return Err(Error::Deny("resident is not enrolled".into()));
    };
    policy_for(db, session, admission)?
        .ok_or_else(|| Error::Deny("legacy admission is not resident recovery eligible".into()))?;
    let authority = RecoveryAuthority {
        agent,
        session: session.into(),
        admission: admission.into(),
        execution: execution.into(),
        revision,
        boot: boot.into(),
    };
    authority.validate(db)?;
    Ok(authority)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoveryState {
    Terminal,
    Paused,
    Incompatible,
    NeedsReview,
    Eligible,
}
impl RecoveryState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Terminal => "terminal",
            Self::Paused => "paused",
            Self::Incompatible => "incompatible",
            Self::NeedsReview => "needs_review",
            Self::Eligible => "eligible",
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct RecoveryDecision {
    pub session: String,
    pub admission: String,
    pub execution: Option<String>,
    pub revision: Option<u64>,
    pub state: RecoveryState,
    pub reason: String,
}
#[derive(Debug)]
pub(crate) struct RecoveryPage {
    pub decisions: Vec<RecoveryDecision>,
    pub next_offset: usize,
}
pub(crate) fn classify(
    db: &Connection,
    boot: &str,
    limit: usize,
) -> Result<Vec<RecoveryDecision>, Error> {
    Ok(classify_page(db, boot, limit, 0)?.decisions)
}
pub(crate) fn classify_page(
    db: &Connection,
    boot: &str,
    limit: usize,
    offset: usize,
) -> Result<RecoveryPage, Error> {
    let limit = limit.min(MAX_DECISIONS);
    let sql_offset = i64::try_from(offset)
        .ok()
        .filter(|value| value.checked_add(MAX_DECISIONS as i64).is_some())
        .ok_or_else(|| Error::Usage("resident recovery page offset exceeds SQLite range".into()))?;
    if limit == 0 {
        return Ok(RecoveryPage {
            decisions: Vec::new(),
            next_offset: 0,
        });
    }
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    let profile = super::residency::validated_profile(&tx)?;
    let mut q=tx.prepare("SELECT a.session_id,a.id,
        CASE WHEN typeof(a.state)='text' AND a.state IN ('queued','running','completed','stopped','cancelled') THEN a.state ELSE '' END,
        CASE WHEN a.execution_id IS NULL THEN NULL WHEN typeof(a.execution_id)='text' THEN a.execution_id ELSE '' END,
        CASE WHEN typeof(s.revision)='integer' AND s.revision>0 THEN s.revision END FROM admissions a
        LEFT JOIN execution_segments s ON s.operation_id=a.execution_id
        WHERE (EXISTS(SELECT 1 FROM resident_admission_acceptance p WHERE p.session_id=a.session_id AND p.admission_id=a.id)
        OR EXISTS(SELECT 1 FROM resident_admission_policies p WHERE p.session_id=a.session_id AND p.admission_id=a.id))
        AND (s.boot IS NULL OR s.boot!=?1)
        ORDER BY CASE a.state WHEN 'running' THEN 0 WHEN 'queued' THEN 1 ELSE 2 END,
        COALESCE((SELECT depth FROM admission_families f WHERE f.session_id=a.session_id AND f.admission_id=a.id),0) DESC,a.seq LIMIT ?2 OFFSET ?3")?;
    let rows = q
        .query_map(params![boot, limit, sql_offset], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<u64>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(q);
    let selected = rows.len();
    let next_offset = if selected < limit {
        0
    } else {
        offset
            .checked_add(selected)
            .filter(|next| {
                i64::try_from(*next)
                    .ok()
                    .is_some_and(|value| value.checked_add(MAX_DECISIONS as i64).is_some())
            })
            .unwrap_or(0)
    };
    let mut result = Vec::with_capacity(selected);
    for (session, admission, state, execution, revision) in rows {
        let batch_error =
            match super::queue_batch::membership(&tx, &session, &admission, execution.as_deref()) {
                Ok(Some((leader, _))) if leader != admission => continue,
                Ok(_) => None,
                Err(error) => Some(error.to_string()),
            };
        let (state, reason) = if let Some(reason) = batch_error {
            (RecoveryState::NeedsReview, reason)
        } else if matches!(state.as_str(), "completed" | "stopped" | "cancelled") {
            (RecoveryState::Terminal, "admission_terminal".into())
        } else if profile
            .as_ref()
            .is_none_or(|p| p.2 != oxv1_kernel::ResidentMode::Enabled)
        {
            (RecoveryState::Paused, "resident_not_enabled".into())
        } else if execution.is_none() {
            match policy_for(&tx, &session, &admission)
                .and_then(|policy| {
                    policy.ok_or_else(|| Error::Custody("resident acceptance disappeared".into()))
                })
                .and_then(|_| compatible(&tx, &session, &admission))
            {
                Ok(_) => (RecoveryState::Eligible, "queued_unstarted".into()),
                Err(error) => (RecoveryState::Incompatible, error.to_string()),
            }
        } else if let (Some(execution), Some(revision)) = (&execution, revision) {
            match recover_authority(&tx, &session, &admission, execution, revision, boot) {
                Ok(authority) => {
                    match crate::journal::adoption::resident_candidate_in(&tx, &authority) {
                        Ok(_) => (RecoveryState::Eligible, "native_policy_candidate".into()),
                        Err(error) => (RecoveryState::NeedsReview, error.to_string()),
                    }
                }
                Err(Error::Conflict(reason)) => (RecoveryState::Incompatible, reason),
                Err(error) => (RecoveryState::NeedsReview, error.to_string()),
            }
        } else {
            (
                RecoveryState::NeedsReview,
                "no_safe_execution_frontier".into(),
            )
        };
        let reason: String = reason
            .chars()
            .filter(|c| !c.is_control())
            .take(512)
            .collect();
        tx.execute("INSERT INTO resident_recovery_decisions VALUES(?1,?2,?3,?4,?5,?6,?7)
            ON CONFLICT(session_id,admission_id,boot) DO UPDATE SET execution_id=excluded.execution_id,revision=excluded.revision,state=excluded.state,reason=excluded.reason
            WHERE resident_recovery_decisions.execution_id IS NOT excluded.execution_id
            OR resident_recovery_decisions.revision IS NOT excluded.revision
            OR resident_recovery_decisions.state!=excluded.state OR resident_recovery_decisions.reason!=excluded.reason",
            params![session,admission,boot,execution,revision,state.as_str(),reason])?;
        result.push(RecoveryDecision {
            session,
            admission,
            execution,
            revision,
            state,
            reason,
        });
    }
    tx.commit()?;
    Ok(RecoveryPage {
        decisions: result,
        next_offset,
    })
}

pub(crate) fn validate_adopted(
    db: &Connection,
    authority: &RecoveryAuthority,
    lease: &crate::journal::segment::Lease,
) -> Result<(), Error> {
    let Some((agent, _, mode, boot)) = super::residency::validated_profile(db)? else {
        return Err(Error::Custody("resident identity disappeared".into()));
    };
    let current: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)",
        [authority.boot()],
        |r| r.get(0),
    )?;
    let exact:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments WHERE operation_id=?1 AND session_id=?2 AND boot=?3
        AND generation=?4 AND dispatch=?5 AND revision=?6 AND lease_epoch=?7 AND state='returned' AND cancel_revision=0)",
        params![lease.execution,lease.work.session,lease.work.boot,lease.work.generation,lease.work.dispatch,lease.revision,lease.epoch],|r|r.get(0))?;
    if !current
        || !exact
        || agent != authority.agent
        || mode != oxv1_kernel::ResidentMode::Enabled
        || boot != authority.boot
    {
        return Err(Error::Conflict(
            "resident recovery ownership changed before commit".into(),
        ));
    }
    Ok(())
}

pub(crate) fn observe_decisions(db: &Connection, boot: &str) -> Result<serde_json::Value, Error> {
    let mut q=db.prepare("SELECT
        CASE WHEN typeof(session_id)='text' AND length(CAST(session_id AS BLOB))>0 AND instr(session_id,char(0))=0 THEN session_id END,
        CASE WHEN typeof(admission_id)='text' AND length(CAST(admission_id AS BLOB))>0 AND instr(admission_id,char(0))=0 THEN admission_id END,
        CASE WHEN execution_id IS NULL THEN NULL WHEN typeof(execution_id)='text' AND length(CAST(execution_id AS BLOB))>0 AND instr(execution_id,char(0))=0 THEN execution_id ELSE '' END,
        revision,
        CASE WHEN typeof(state)='text' AND state IN ('terminal','paused','incompatible','needs_review','eligible') THEN state END,
        CASE WHEN typeof(reason)='text' AND instr(reason,char(0))=0 THEN reason END
        FROM resident_recovery_decisions WHERE boot=?1 ORDER BY session_id,admission_id LIMIT 65")?;
    let mut rows = q.query([boot])?;
    let mut decisions = Vec::new();
    let mut truncated = false;
    let mut unreadable = 0usize;
    while let Some(row) = rows.next()? {
        if decisions.len() + unreadable == 64 {
            truncated = true;
            break;
        }
        let decision = (|| -> Option<serde_json::Value> {
            let session: String = row.get::<_, Option<String>>(0).ok()??;
            let admission: String = row.get::<_, Option<String>>(1).ok()??;
            let execution: Option<String> = row.get(2).ok()?;
            let revision: Option<u64> = row.get(3).ok()?;
            let state: String = row.get::<_, Option<String>>(4).ok()??;
            let reason: String = row.get::<_, Option<String>>(5).ok()??;
            if !super::runtime::identity(&session)
                || !super::runtime::identity(&admission)
                || execution.as_ref().is_some_and(|e| !super::runtime::identity(e))
                || revision.is_some_and(|v| v == 0 || v > i64::MAX as u64)
                || reason.chars().any(char::is_control)
            {
                return None;
            }
            Some(serde_json::json!({"session":session,"admission":admission,"execution":execution,"revision":revision,"state":state,"reason":reason}))
        })();
        match decision { Some(decision) => decisions.push(decision), None => unreadable += 1 }
    }
    let mut observation = serde_json::json!({"schema":"oxv1.resident-recovery-observation.v1","decisions":decisions,"truncated":truncated});
    if unreadable > 0 { observation["unreadable"] = serde_json::json!(unreadable); }
    Ok(observation)
}

pub(crate) fn family_recovered(
    db: &Connection,
    session: &str,
    admission: &str,
    boot: &str,
) -> Result<bool, Error> {
    if policy_for(db, session, admission)?.is_none() {
        return Ok(true);
    }
    let family:Option<String>=db.query_row("SELECT CASE WHEN typeof(family)='text' THEN family END
        FROM admission_families WHERE session_id=?1 AND admission_id=?2",params![session,admission],|r|r.get::<_,Option<String>>(0)).optional()?.flatten();
    let Some(family) = family else {
        return Ok(true);
    };
    let stale:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admission_families f JOIN admissions a ON a.session_id=f.session_id AND a.id=f.admission_id
        LEFT JOIN execution_segments s ON s.operation_id=a.execution_id WHERE f.family=?1 AND a.state='running'
        AND (s.operation_id IS NULL OR s.boot!=?2))",params![family,boot],|r|r.get(0))?;
    Ok(!stale)
}

