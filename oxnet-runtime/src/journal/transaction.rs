use crate::Error;
use rusqlite::{Connection, Transaction, TransactionBehavior};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase { Begin, BodyRolledBack, Commit, Rollback }

#[derive(Debug)]
pub(crate) struct Failure {
    pub phase: Phase,
    pub cause: Box<Error>,
    pub rollback_error: Option<rusqlite::Error>,
}
impl Failure {
    pub fn definite(&self) -> bool {
        matches!(self.phase, Phase::Begin | Phase::BodyRolledBack)
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "storage {:?}: {}", self.phase, self.cause)?;
        if let Some(error) = &self.rollback_error { write!(f, "; rollback: {error}")?; }
        Ok(())
    }
}
fn failed(phase: Phase, cause: Error) -> Error {
    Error::Transaction(Box::new(Failure { phase, cause: Box::new(cause), rollback_error: None }))
}
fn body_failed(cause: Error, rollback: rusqlite::Result<()>) -> Error {
    if let Err(error) = rollback {
        return Error::Transaction(Box::new(Failure {
            phase: Phase::Rollback, cause: Box::new(cause), rollback_error: Some(error),
        }));
    }
    match cause {
        Error::Sqlite(_) | Error::Io(_) => failed(Phase::BodyRolledBack, cause),
        other => other,
    }
}
pub(crate) enum Outcome<T> { Commit(T), Rollback(T) }

pub(crate) fn run<T>(conn: &mut Connection,
    body: impl FnOnce(&Transaction<'_>) -> Result<Outcome<T>, Error>,
) -> Result<T, Error> {
    run_guarded(conn, body, |_| Ok(()))
}

pub(crate) fn run_guarded<T, G>(conn: &mut Connection,
    body: impl FnOnce(&Transaction<'_>) -> Result<Outcome<T>, Error>,
    before_commit: impl FnOnce(&Transaction<'_>) -> Result<G, Error>,
) -> Result<T, Error> {
    run_with_commit(conn,body,before_commit,|tx|tx.commit())
}

pub(crate) fn run_start<T>(conn:&mut Connection,page_size:usize,quota:Option<std::sync::Arc<oxv1_memory::Quota>>,
    body:impl FnOnce(&Transaction<'_>)->Result<Outcome<T>,Error>)->Result<T,Error> {
    run_with_commit(conn,body,|_|Ok(()),|tx|super::wal_io::commit(&tx,page_size,quota))
}

fn run_with_commit<T,G>(conn:&mut Connection,
    body:impl FnOnce(&Transaction<'_>)->Result<Outcome<T>,Error>,
    before_commit:impl FnOnce(&Transaction<'_>)->Result<G,Error>,
    commit:impl FnOnce(Transaction<'_>)->rusqlite::Result<()>) -> Result<T,Error> {
    if !conn.is_autocommit() {
        return Err(failed(Phase::Rollback, Error::Custody("transaction owner already active".into())));
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| failed(Phase::Begin, error.into()))?;
    match body(&tx) {
        Err(error) => {
            let rollback = if tx.is_autocommit() { Ok(()) } else { tx.rollback() };
            Err(body_failed(error, rollback))
        }
        Ok(Outcome::Rollback(value)) => {
            if !tx.is_autocommit() {
                tx.rollback().map_err(|error| failed(Phase::Rollback, error.into()))?;
            }
            Ok(value)
        }
        Ok(Outcome::Commit(value)) => {
            let guard = match before_commit(&tx) {
                Ok(guard) => guard,
                Err(error) => {
                    let rollback = if tx.is_autocommit() { Ok(()) } else { tx.rollback() };
                    return Err(body_failed(error, rollback));
                }
            };
            let result = commit(tx).map_err(|error| failed(Phase::Commit, error.into()));
            drop(guard);
            result?;
            Ok(value)
        }
    }
}

