use super::*;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

pub use oxv1_kernel::TerminalKind as Kind;
pub(crate) enum SegmentExit<T,Y> {Terminal(T),Yielded(Y)}

fn failure_kind(error: &Error) -> Kind {
    match error {
        Error::Cancelled(_) => Kind::Cancelled,
        Error::Limited | Error::Budget(_) => Kind::Limited,
        _ => Kind::Failed,
    }
}

impl Journal {
    pub fn execute_finalized<T>(
        &mut self,
        op: &str,
        work: impl FnOnce(&mut Self) -> Result<T, Error>,
        finalize: impl FnOnce(&Transaction<'_>, &mut T) -> Result<(), Error>,
    ) -> Result<T, Error> {
        self.begin_execution(op)?;
        match self.execute_segment(op,|journal|work(journal).map(SegmentExit::Terminal),
            |_,never:&mut std::convert::Infallible|match *never {},finalize)? {
            SegmentExit::Terminal(value)=>Ok(value),SegmentExit::Yielded(never)=>match never {},
        }
    }
    pub(crate) fn begin_execution(&mut self,op:&str)->Result<(),Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::write_execution_start(&tx, op)?;
        let checkpoint = Self::checkpoint_in(&tx, op);
        tx.commit()?;
        checkpoint
    }

    pub(super) fn write_execution_start(tx: &Transaction<'_>, op: &str) -> Result<(), Error> {
        let admitted: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE id=?1 AND state='admitted')",
            [op],
            |r| r.get(0),
        )?;
        if !admitted {
            return Err(Error::Custody(
                "execution requires an active operation claim".into(),
            ));
        }
        Self::record_execution_start(tx,op)
    }

    pub(super) fn record_execution_start(tx:&Transaction<'_>,op:&str)->Result<(),Error> {
        tx.prepare_cached("INSERT INTO execution_starts(operation_id) VALUES(?1)")?.execute([op])?;
        Self::event(tx, op, "execution_started", "{}")
    }

    pub(crate) fn finish_failed_start(&mut self, op: &str, error: &Error) -> Result<(), Error> {
        self.finish_with(op, failure_kind(error), |_| Ok(()))
            .map(|_| ())
            .map_err(|storage| Error::Custody(format!(
                "execution {op} setup failed ({error}); outcome persistence failed: {storage}"
            )))
    }

    pub(crate) fn execute_segment<T,Y>(&mut self,op:&str,
        work:impl FnOnce(&mut Self)->Result<SegmentExit<T,Y>,Error>,
        persist_yield:impl FnOnce(&mut Self,&mut Y)->Result<(),Error>,
        finalize:impl FnOnce(&Transaction<'_>,&mut T)->Result<(),Error>)->Result<SegmentExit<T,Y>,Error> {
        let started:bool=self.0.prepare_cached("SELECT EXISTS(SELECT 1 FROM operations o JOIN execution_starts s ON s.operation_id=o.id
            WHERE o.id=?1 AND o.state='admitted' AND NOT EXISTS(SELECT 1 FROM execution_outcomes x WHERE x.operation_id=o.id))")?
            .query_row([op],|r|r.get(0))?;
        if !started {return Err(Error::Custody("segment requires an existing active execution start".into()));}
        let mut result = catch_unwind(AssertUnwindSafe(|| work(self)));
        if let Ok(Ok(SegmentExit::Yielded(value)))=&mut result {
            match persist_yield(self,value) {
                Ok(())=>return match result {Ok(value)=>value,Err(_)=>unreachable!()},
                Err(error @ (Error::Budget(_)|Error::Deny(_)))=>result=Ok(Err(error)),
                Err(error)=>return Err(error),
            }
        }
        let cause = match &result {
            Ok(Ok(_)) => Kind::Completed,
            Ok(Err(error)) => failure_kind(error),
            Err(_) => Kind::Panicked,
        };
        let cleanup = if cause != Kind::Completed { self.cancel_pending_plans(op) } else { Ok(()) };
        let stored = self
            .finish_with(op, cause, |tx| {
                if let Ok(Ok(SegmentExit::Terminal(value))) = &mut result {
                    finalize(tx, value)?;
                }
                Ok(())
            })
            .map_err(|storage| {
                let original = match &result {
                    Ok(Err(e)) => e.to_string(),
                    _ => cause.as_str().to_string(),
                };
                Error::Custody(format!(
                    "execution {op} ended ({original}); outcome persistence failed: {storage}"
                ))
            })?;
        match result {
            Ok(_) if cleanup.is_err() => Err(Error::Custody(format!(
                "execution {op} ended ({}); pending-plan cleanup failed: {}",
                cause.as_str(),cleanup.unwrap_err()))),
            Ok(Ok(_)) if stored == Kind::Uncertain => Err(Error::Custody(format!(
                "execution {op} has unresolved tool effects or model attempts; reconciliation required"
            ))),
            Ok(result) => result,
            Err(payload) => resume_unwind(payload),
        }
    }
}

