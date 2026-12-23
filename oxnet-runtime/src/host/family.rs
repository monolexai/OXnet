use super::worker::{Config, Job};
use crate::execution_lease::{ExecutionLease, ExecutionLock};
use crate::{continuous_clock, Error};
use oxv1_wire::host::Work;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::sync::Arc;
use sha2::{Digest,Sha256};

const GRAPH_POLICIES: &str = "CREATE TABLE IF NOT EXISTS family_graph_policies(family TEXT PRIMARY KEY,
    root_session TEXT NOT NULL,root_admission TEXT NOT NULL,policy TEXT NOT NULL,digest TEXT NOT NULL) WITHOUT ROWID;";

pub(crate) fn index_roots(db: &Connection) -> Result<(), Error> {
    db.execute_batch(GRAPH_POLICIES)?;
    db.execute_batch("CREATE INDEX IF NOT EXISTS family_graph_root_lookup ON family_graph_policies(root_session,root_admission)")?;
    Ok(())
}

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    super::remote_credit::init(db)?;
    super::continuity::init(db)?;
    db.execute_batch(GRAPH_POLICIES)?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS execution_families(
        id TEXT PRIMARY KEY,boot TEXT NOT NULL,requests_limit INTEGER NOT NULL,used INTEGER NOT NULL,
        elapsed_limit_ms INTEGER NOT NULL,clock TEXT NOT NULL,cancelled INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS admission_families(session_id TEXT NOT NULL,admission_id TEXT NOT NULL,
        family TEXT NOT NULL,depth INTEGER NOT NULL,PRIMARY KEY(session_id,admission_id)) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS admission_family_members ON admission_families(family,session_id,admission_id,depth);
        CREATE TABLE IF NOT EXISTS family_resource_policies(family TEXT PRIMARY KEY,policy TEXT NOT NULL);")?;
    Ok(())
}
pub(crate) fn bind(work: &Work, c: &Config) -> Result<(), Error> {
    bind_with_lock(work, c, None, false).map(|_| ())
}

pub(super) fn bind_with_lock(
    work: &Work,
    c: &Config,
    lock: Option<ExecutionLock>,
    dispatch_on_worker: bool,
) -> Result<Option<ExecutionLease>, Error> {
    let mut db = crate::tape::kept(&crate::tape::path(&c.root))?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    if lock.is_some() {
        db.pragma_update(None, "synchronous", "FULL")?;
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if dispatch_on_worker {
        super::store::Store::dispatch_in(&tx, work)?;
    }
    let existing: Option<String> = tx
        .query_row(
            "SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
            params![work.session, work.operation],
            |r| r.get(0),
        )
        .optional()?;
    let family = if let Some(id) = existing {
        id
    } else {
        let root = RootFamily::new()?;
        root.write(&tx, work, c)?;
        root.id
    };
    let (policy,_,_)=graph_policy(&tx,&family)?;
    if policy!=c.graph {return Err(Error::Custody("execution graph policy differs from its root family".into()));}
    let lease = lock.map(|lock| lock.register(&tx)).transpose()?;
    tx.commit()?;
    Ok(lease)
}

pub(super) struct RootFamily {
    id: String,
    clock: continuous_clock::Stamp,
}

impl RootFamily {
    pub(super) fn new() -> Result<Self, Error> {
        Ok(Self {
            id: uuid::Uuid::new_v4().to_string(),
            clock: continuous_clock::capture()?,
        })
    }

    pub(super) fn id(&self)->&str { &self.id }

    pub(super) fn write(&self, tx: &Transaction<'_>, work: &Work, c: &Config) -> Result<(), Error> {
        let lost:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM execution_children WHERE child_session=?1 AND ?2='child')
            OR EXISTS(SELECT 1 FROM family_graph_policies WHERE root_session=?1 AND root_admission=?2)
            OR EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2 AND execution_id IS NOT NULL)")?
            .query_row(params![work.session,work.operation],|r|r.get(0))?;
        if lost {return Err(Error::Custody("missing canonical family binding cannot receive a new root budget".into()));}
        let id = &self.id;
        tx.execute("INSERT INTO execution_families(id,boot,requests_limit,used,elapsed_limit_ms,clock) VALUES(?1,?2,?3,0,?4,?5)",
            params![id,work.boot,u32::MAX,i64::MAX,serde_json::to_string(&self.clock)?])?;
        tx.execute("INSERT INTO family_resource_policies VALUES(?1,?2)",params![id,super::domains::POLICY])?;
        let policy=serde_json::to_string(&c.graph)?;
        tx.execute("INSERT INTO family_graph_policies VALUES(?1,?2,?3,?4,?5)",
            params![id,work.session,work.operation,policy,format!("{:x}",Sha256::digest(policy.as_bytes()))])?;
        tx.execute(
            "INSERT INTO admission_families VALUES(?1,?2,?3,0)",
            params![work.session, work.operation, id],
        )?;
        Ok(())
    }
}

pub(crate) struct RootStart<'a> {
    job: &'a Job,
    root: RootFamily,
    lock: ExecutionLock,
}

impl<'a> RootStart<'a> {
    pub(super) fn reserved(job:&'a Job,root:RootFamily,lock:ExecutionLock)->Self {Self {job,root,lock}}
    pub(super) fn prepare(job: &'a Job, lock: ExecutionLock) -> Result<Self, Error> {
        Ok(Self { job, root: RootFamily::new()?, lock })
    }

    pub(super) fn family(&self) -> &str { &self.root.id }

    pub(crate) fn register(self, tx: &Transaction<'_>) -> Result<Arc<ExecutionLease>, Error> {
        super::store::Store::dispatch_in(tx, &self.job.work)?;
        self.root.write(tx, &self.job.work, &self.job.config)?;
        Ok(Arc::new(self.lock.register(tx)?))
    }
}
pub(crate) fn graph_policy(db:&Connection,family:&str)->Result<(oxv1_wire::host::GraphPolicy,String,String),Error> {
    let row:Option<(String,String,String)>=db.query_row(
        "SELECT root_session,root_admission,policy FROM family_graph_policies WHERE family=?1",[family],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (session,admission,raw)=row.ok_or_else(||Error::Custody("family graph policy missing".into()))?;
    let policy:oxv1_wire::host::GraphPolicy=serde_json::from_str(&raw).map_err(|_|Error::Custody("family graph policy malformed".into()))?;
    Ok((policy,session,admission))
}

