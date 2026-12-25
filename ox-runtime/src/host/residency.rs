use super::store::{self, Store};
use crate::Error;
use ox_core::ResidentMode;
use rusqlite::{params, Connection, TransactionBehavior};
use serde_json::{json, Value};

const VERSION: i64 = 1;
const SCHEMA: &str = "oxv1.resident-observation.v1";

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS host_resident_enrollment(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,
            agent_id TEXT NOT NULL,lineage_root TEXT NOT NULL,enrolled_boot TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS host_resident_profile(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,
            agent_id TEXT NOT NULL,lineage_root TEXT NOT NULL,enrolled_boot TEXT NOT NULL,
            revision INTEGER NOT NULL,desired_mode TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS host_resident_events(
            revision INTEGER PRIMARY KEY,agent_id TEXT NOT NULL,mode TEXT NOT NULL,boot TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS host_resident_epochs(
            epoch INTEGER PRIMARY KEY,agent_id TEXT NOT NULL,boot TEXT NOT NULL UNIQUE,
            previous INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS host_resident_fork_origin(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,
            receipt TEXT NOT NULL,digest TEXT NOT NULL);",
    )?;
    let tx = db.unchecked_transaction()?;
    load(&tx)?;
    tx.commit()?;
    Ok(())
}

fn corrupt(message: &str) -> Error {
    Error::Custody(format!("resident identity unavailable: {message}"))
}

#[derive(Debug)]
struct Profile {
    version: i64,
    agent_id: String,
    lineage_root: String,
    enrolled_boot: String,
    revision: i64,
    mode: ResidentMode,
    epoch: i64,
    epoch_boot: String,
}

fn load(db: &Connection) -> Result<Option<Profile>, Error> {
    let counts: (i64, i64, i64, i64) = db.query_row(
        "SELECT (SELECT COUNT(*) FROM host_resident_profile),
                (SELECT COUNT(*) FROM host_resident_enrollment),
                (SELECT COUNT(*) FROM host_resident_events),
                (SELECT COUNT(*) FROM host_resident_epochs)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    if counts == (0, 0, 0, 0) {
        return Ok(None);
    }
    let (version, agent_id, lineage_root, enrolled_boot, revision, mode): (
        i64,
        String,
        String,
        String,
        i64,
        String,
    ) = db.query_row(
        "SELECT version,substr(agent_id,1,37),substr(lineage_root,1,37),
                substr(enrolled_boot,1,37),revision,substr(desired_mode,1,16)
         FROM host_resident_profile WHERE singleton=1",
        [],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    let mode: ResidentMode = mode.parse().map_err(|_| corrupt("unknown desired mode"))?;
    let (epoch, epoch_boot): (i64, String) = db.query_row(
        "SELECT epoch,substr(boot,1,37)
         FROM host_resident_epochs ORDER BY epoch DESC LIMIT 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(Some(Profile {
        version,
        agent_id,
        lineage_root,
        enrolled_boot,
        revision,
        mode,
        epoch,
        epoch_boot,
    }))
}

pub(super) fn record_boot(db: &Connection, boot: &str) -> Result<(), Error> {
    let Some(profile) = load(db)? else {
        return Ok(());
    };
    if profile.epoch_boot == boot {
        return Ok(());
    }
    let next = profile
        .epoch
        .checked_add(1)
        .ok_or_else(|| corrupt("host epoch exhausted"))?;
    db.execute(
        "INSERT INTO host_resident_epochs(epoch,agent_id,boot,previous) VALUES(?1,?2,?3,?4)",
        params![next, profile.agent_id, boot, profile.epoch],
    )?;
    Ok(())
}

pub(crate) fn validated_profile(db: &Connection) -> Result<Option<(String, u64, ResidentMode, String)>, Error> {
    Ok(load(db)?.map(|p| (p.agent_id, p.revision as u64, p.mode, p.epoch_boot)))
}

pub(super) fn enroll_fork_in(tx:&rusqlite::Transaction<'_>,receipt:&ox_host_wire::remote_snapshot::ForkReceipt)->Result<(),Error> {
    if load(tx)?.is_some() {return Err(corrupt("fork target is already enrolled"));}
    store::require_boot(tx,&receipt.initial_boot)?;
    let raw=serde_json::to_string(receipt)?;
    tx.execute("INSERT INTO host_resident_fork_origin VALUES(1,1,?1,?2)",params![raw,receipt.digest])?;
    tx.execute("INSERT INTO host_resident_enrollment VALUES(1,2,?1,?1,?2)",params![receipt.agent_id,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_profile VALUES(1,2,?1,?1,?2,1,'paused')",params![receipt.agent_id,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_events VALUES(1,?1,'paused',?2)",params![receipt.agent_id,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_epochs VALUES(1,?1,?2,0)",params![receipt.agent_id,receipt.initial_boot])?;
    Ok(())
}

pub(super) fn observe_in(db: &Connection) -> Result<Value, Error> {
    let boot: String = db.query_row(
        "SELECT boot FROM host_incarnation WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    let profile = load(db)?;
    let (resident, frontier, policy, schema) = match profile {
        None => (Value::Null, Value::Null, "legacy", SCHEMA),
        Some(p) => (
            json!({"version":p.version,"agent_id":p.agent_id,"lineage_root":p.lineage_root,
            "revision":p.revision,"desired_mode":p.mode.as_str(),"enrolled_boot":p.enrolled_boot}),
            json!({"event_revision":p.revision,"host_epoch":p.epoch}),
            p.mode.as_str(),
            if p.version == 3 { "oxv1.resident-observation.v3" } else if p.version == 2 { "oxv1.resident-observation.v2" } else { SCHEMA },
        ),
    };
    let work: (i64, i64, i64, i64, i64) = db.query_row(
        "SELECT
        (SELECT COUNT(*) FROM admissions WHERE state='queued'),
        (SELECT COUNT(*) FROM admissions WHERE state='running'),
        (SELECT COUNT(*) FROM host_verification_pending),
        (SELECT COUNT(*) FROM host_verification_quarantine),
        (SELECT COUNT(*) FROM execution_outcomes WHERE kind='uncertain')",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    let mut outcomes=serde_json::Map::new();
    let mut counts=db.prepare("SELECT kind,COUNT(*) FROM execution_outcomes GROUP BY kind ORDER BY kind")?;
    let mut rows=counts.query([])?;
    while let Some(row)=rows.next()? {
        let kind:String=row.get(0)?;let count:i64=row.get(1)?;
        outcomes.insert(kind,json!(count));
    }
    let recovery=super::continuity::observe_decisions(db,&boot)?;
    Ok(
        json!({"schema":schema,"boot":boot,"resident":resident,"frontier":frontier,
        "readiness":"not_assessed","model_readiness":crate::model_runtime::cached_readiness(db)?,
        "quiesce":super::quiesce::current(db,&boot)?,"recovery":recovery,"work_outcomes":outcomes,"dispatch_policy":policy,"durable_work":{
            "queued":work.0,"running":work.1,"verification_pending":work.2,
            "verification_quarantined":work.3,"uncertain_outcomes":work.4,
            "dependency_waits":crate::journal::frontier::observe_dependency_waits(db)?}}),
    )
}

pub(super) fn enroll_move_in(tx:&rusqlite::Transaction<'_>,receipt:&super::remote_fork::MoveReceipt,origin:&str)->Result<(),Error>{
    if load(tx)?.is_some(){return Err(corrupt("move target already enrolled"));}
    store::require_boot(tx,&receipt.initial_boot)?;
    tx.execute("INSERT INTO host_resident_move_origin VALUES(1,1,?1,?2)",params![origin,ox_host_wire::remote_snapshot::digest(origin.as_bytes())])?;
    tx.execute("INSERT INTO host_resident_enrollment VALUES(1,3,?1,?2,?3)",params![receipt.agent_id,receipt.lineage_root,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_profile VALUES(1,3,?1,?2,?3,1,'paused')",params![receipt.agent_id,receipt.lineage_root,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_events VALUES(1,?1,'paused',?2)",params![receipt.agent_id,receipt.initial_boot])?;
    tx.execute("INSERT INTO host_resident_epochs VALUES(1,?1,?2,0)",params![receipt.agent_id,receipt.initial_boot])?;Ok(())
}

pub(super) fn observation(db: &Connection) -> Result<Value, Error> {
    let tx = db.unchecked_transaction()?;
    let result = observe_in(&tx)?;
    tx.commit()?;
    Ok(result)
}

pub(super) fn dispatch_allowed(db: &Connection) -> Result<bool, Error> {
    let tx = db.unchecked_transaction()?;
    let result = load(&tx)?.is_none_or(|p| p.mode.permits_dispatch());
    tx.commit()?;
    Ok(result)
}

fn operator(db: &Connection, current: &str, requested: &str) -> Result<(), Error> {
    if current != requested {
        return Err(Error::Conflict(
            "resident command targets a stale host".into(),
        ));
    }
    store::require_boot(db, current)?;
    Ok(())
}

pub(super) fn retirement_idle(db: &Connection) -> Result<bool, Error> {
    let pending: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM admissions WHERE state IN ('queued','running'))
          OR EXISTS(SELECT 1 FROM operations WHERE state='admitted')
          OR EXISTS(SELECT 1 FROM tool_plans WHERE state IN ('planned','dispatched'))
          OR EXISTS(SELECT 1 FROM effects WHERE outcome IS NULL)
          OR EXISTS(SELECT 1 FROM model_attempts WHERE outcome IS NULL)
          OR EXISTS(SELECT 1 FROM execution_outcomes WHERE kind='uncertain')
          OR EXISTS(SELECT 1 FROM host_unfinished_verification)
          OR EXISTS(SELECT 1 FROM host_verification_quarantine)
          OR EXISTS(SELECT 1 FROM host_compactions WHERE finished=0)",
        [],
        |r| r.get(0),
    )?;
    Ok(!pending)
}

impl Store {
    pub(super) fn resident_enroll(
        &self,
        boot: &str,
    ) -> Result<Value, Error> {
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        operator(&tx, self.boot(), boot)?;
        let changed = load(&tx)?.is_none();
        if changed {
            let agent = uuid::Uuid::new_v4().to_string();
            tx.execute(
                "INSERT INTO host_resident_enrollment VALUES(1,?1,?2,?2,?3)",
                params![VERSION, agent, boot],
            )?;
            tx.execute(
                "INSERT INTO host_resident_profile VALUES(1,?1,?2,?2,?3,1,'enabled')",
                params![VERSION, agent, boot],
            )?;
            tx.execute(
                "INSERT INTO host_resident_events VALUES(1,?1,'enabled',?2)",
                params![agent, boot],
            )?;
            tx.execute(
                "INSERT INTO host_resident_epochs VALUES(1,?1,?2,0)",
                params![agent, boot],
            )?;
        }
        let mut result = observe_in(&tx)?;
        tx.commit()?;
        result["changed"] = json!(changed);
        Ok(result)
    }

    pub(super) fn resident_mode(
        &self,
        boot: &str,
        next: ox_host_wire::host::ResidentMode,
    ) -> Result<Value, Error> {
        let next: ResidentMode = next.as_str().parse().map_err(|_| corrupt("unknown mode"))?;
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        operator(&tx, self.boot(), boot)?;
        if next==ResidentMode::Enabled {super::portable::require_enable(&tx)?;}
        let current =
            load(&tx)?.ok_or_else(|| Error::Conflict("resident is not enrolled".into()))?;
        let changed = current
            .mode
            .transition(next)
            .unwrap_or(false);
        if changed {
            if next == ResidentMode::Retired && !retirement_idle(&tx)? {
                return Err(Error::Budget(
                    "resident retirement requires settled work".into(),
                ));
            }
            let revision = current
                .revision
                .checked_add(1)
                .ok_or_else(|| corrupt("revision exhausted"))?;
            tx.execute(
                "INSERT INTO host_resident_events VALUES(?1,?2,?3,?4)",
                params![revision, current.agent_id, next.as_str(), boot],
            )?;
            let changed = tx.execute("UPDATE host_resident_profile SET revision=?1,desired_mode=?2 WHERE singleton=1 AND revision=?3",
                params![revision,next.as_str(),current.revision])?;
            if changed != 1 {
                return Err(Error::Conflict("resident CAS failed".into()));
            }
        }
        let mut result = observe_in(&tx)?;
        tx.commit()?;
        result["changed"] = json!(changed);
        Ok(result)
    }
}

