use crate::Error;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::os::unix::fs::MetadataExt;
use serde::{Serialize,Deserialize};

pub(crate) struct ExecutionLease {
    _file: LockedFile,
    root: PathBuf,
    pub session: String,
    pub epoch: i64,
    owner: String,
}

struct LockedFile(File,bool);
pub(crate) struct ExecutionLock {
    file: LockedFile,
    root: PathBuf,
    session: String,
}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub(crate) struct Delegation {
    root:PathBuf,session:String,epoch:i64,owner:String,device:u64,inode:u64,
}
fn open_lock_file(path:&Path)->std::io::Result<File> {
    OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .mode(0o600).custom_flags(libc::O_NONBLOCK).open(path)
}
impl Drop for LockedFile {
    fn drop(&mut self) {
        if self.1 {let _=self.0.unlock();}
    }
}

pub(crate) fn check_admin_state(tx:&rusqlite::Transaction<'_>,session:&str)->Result<(),Error> {
        let has_events:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_events')",[],|r|r.get(0))?;
        let settled=if has_events {"AND NOT EXISTS(SELECT 1 FROM admissions m JOIN host_events t ON t.session_id=m.session_id
            AND t.kind='turn_ended_with_host' AND json_extract(t.reference,'$.operation')=m.id WHERE m.execution_id=o.id)"} else {""};
        let unresolved:bool=tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM operations o
            LEFT JOIN execution_outcomes e ON e.operation_id=o.id WHERE o.session_id=?1 AND
            (o.state='admitted' OR (e.kind='uncertain' {settled})
            OR EXISTS(SELECT 1 FROM effects f WHERE f.operation_id=o.id AND f.outcome IS NULL)
            OR EXISTS(SELECT 1 FROM model_attempts a WHERE a.operation_id=o.id AND a.outcome IS NULL)
            OR EXISTS(SELECT 1 FROM tool_plans p WHERE p.operation_id=o.id AND p.state IN ('planned','dispatched'))))"),
            [session],|r|r.get(0))?;
        if unresolved {return Err(Error::Custody("administrative mutation blocked by unresolved execution; reconcile explicitly".into()));}
        let running:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state='running')",[session],|r|r.get(0))?;
        let has_dispatch:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_dispatches')",[],|r|r.get(0))?;
        let dispatched=if has_dispatch {tx.query_row("SELECT EXISTS(SELECT 1 FROM host_dispatches d JOIN admissions a
            ON a.session_id=d.session_id AND a.id=d.operation_id WHERE a.session_id=?1 AND a.state='queued')",[session],|r|r.get::<_,bool>(0))?}else{false};
        if running || dispatched {return Err(Error::Custody("administrative mutation blocked by unresolved dispatch; reconcile explicitly".into()));}
        Ok(())
}

impl ExecutionLease {
    pub fn acquire_admin(root:&Path,session:&str)->Result<Self,Error> {
        let lease=Self::acquire(root,session)?;
        drop(crate::journal::Journal::open(root)?);
        let db=rusqlite::Connection::open_with_flags(crate::tape::path(root),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx=db.unchecked_transaction()?;
        check_admin_state(&tx,session)?;
        tx.commit()?;
        Ok(lease)
    }
    pub fn acquire(root: &Path, session: &str) -> Result<Self, Error> {
        let lock = ExecutionLock::acquire(root, session)?;
        let mut db = crate::tape::kept(&crate::tape::path(root))?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        init(&tx)?;
        let lease = lock.register(&tx)?;
        tx.commit()?;
        Ok(lease)
    }

    pub(crate) fn delegation(&self)->Result<(File,Delegation),Error> {
        let metadata=self._file.0.metadata()?;
        Ok((self._file.0.try_clone()?,Delegation {root:self.root.clone(),session:self.session.clone(),
            epoch:self.epoch,owner:self.owner.clone(),device:metadata.dev(),inode:metadata.ino()}))
    }

    pub(crate) fn from_delegated(file:File,grant:Delegation,root:&Path,session:&str)->Result<Self,Error> {
        if grant.root!=fs::canonicalize(root)? || grant.session!=session {
            return Err(Error::Custody("delegated lease identity mismatch".into()));
        }
        let metadata=file.metadata()?;
        let expected=fs::symlink_metadata(grant.root.join("execution-locks").join(format!("{session}.lock")))?;
        if (metadata.dev(),metadata.ino())!=(expected.dev(),expected.ino()) {
            return Err(Error::Custody("delegated lock descriptor mismatch".into()));
        }
        crate::file_lock::try_lock(&file).map_err(|_|Error::Custody("delegated descriptor is not the held lease".into()))?;
        Ok(Self {_file:LockedFile(file,false),root:grant.root,session:grant.session,epoch:grant.epoch,owner:grant.owner})
    }
}

impl ExecutionLock {
    pub(crate) fn prepare_directory(root:&Path)->std::io::Result<()> {
        let locks=root.join("execution-locks");
        fs::create_dir_all(&locks)?;
        fs::set_permissions(locks,fs::Permissions::from_mode(0o700))
    }
    pub(crate) fn acquire(root: &Path, session: &str) -> Result<Self, Error> {
        Self::prepare_directory(root)?;
        Self::acquire_prepared(root,session)
    }
    pub(crate) fn acquire_prepared(root:&Path,session:&str)->Result<Self,Error> {
        if session.is_empty() {
            return Err(Error::Custody("invalid execution session ID".into()));
        }
        let path=root.join("execution-locks").join(format!("{session}.lock"));
        let file=match open_lock_file(&path) {
            Err(error) if error.kind()==std::io::ErrorKind::NotFound=>{
                Self::prepare_directory(root)?;
                open_lock_file(&path)?
            }
            result=>result?,
        };
        crate::file_lock::try_lock(&file).map_err(|e| {
            Error::Custody(format!(
                "session {session} already has an executor or cannot be locked: {e}"
            ))
        })?;
        Ok(Self {file: LockedFile(file, true), root: fs::canonicalize(root)?, session: session.into()})
    }

    pub(crate) fn register(self, tx: &rusqlite::Transaction<'_>) -> Result<ExecutionLease, Error> {
        let owner = uuid::Uuid::new_v4().to_string();
        let epoch=tx.prepare_cached("INSERT INTO execution_epochs(session_id,epoch,owner) VALUES(?1,1,?2)
            ON CONFLICT(session_id) DO UPDATE SET epoch=execution_epochs.epoch+1,owner=excluded.owner
                WHERE typeof(execution_epochs.epoch)='integer' AND execution_epochs.epoch<?3 RETURNING epoch")?
            .query_row(params![self.session,owner,i64::MAX],|r|r.get::<_,i64>(0)).optional()?
            .ok_or_else(||Error::Custody("execution epoch exhausted".into()))?;
        Ok(ExecutionLease {
            _file: self.file,
            root: self.root,
            session: self.session,
            epoch,
            owner,
        })
    }

}

pub(crate) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS execution_epochs(session_id TEXT PRIMARY KEY,epoch INTEGER NOT NULL,owner TEXT NOT NULL);")?;
    Ok(())
}
