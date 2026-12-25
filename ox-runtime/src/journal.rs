use crate::Error;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use std::path::Path;

pub mod execution;
pub(crate) mod segment;
pub(crate) mod remote_children;
pub(crate) mod account_machines;
pub(crate) mod children;
pub(crate) mod peers;
pub(crate) mod remote;
pub(crate) mod adoption;
pub(crate) mod frontier;
mod attempt;
pub(crate) mod request_store;
pub(crate) mod auth_dispatch;
mod attempt_outcome;
mod committed;
mod effect_json;
mod artifacts;
pub(crate) mod approval;
pub(crate) mod questions;
pub(crate) use artifacts::state as artifact_manifest_state;
mod plan;
pub(crate) mod roles;
mod recovery;
mod local_retry;
mod replay;
pub mod intake;
pub(crate) mod transaction;
pub(crate) mod wal_io;
pub use intake::AdmissionRef;
pub(crate) use attempt::{CommittedReply, PendingAttempt};

pub struct Journal(Connection, Option<attempt::FinalReply>, usize);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryReceipt {
    pub revision: i64,
    pub entry_id: String,
    pub replayed: bool,
}

impl Journal {
    pub(crate) fn queue_file(tx:&rusqlite::Transaction<'_>,session:&str,token:&str,envelope:bool)->Result<(),Error> {
        tx.prepare_cached("INSERT INTO session_file_outbox(session_id,token,envelope) VALUES(?1,?2,?3)
            ON CONFLICT(session_id) DO UPDATE SET token=excluded.token,envelope=max(envelope,excluded.envelope)")?
            .execute(rusqlite::params![session,token,envelope])?;
        Ok(())
    }
    pub(crate) fn connection(&self) -> &Connection {
        &self.0
    }

    pub(crate) fn history_snapshot(&mut self) -> Result<Transaction<'_>, Error> {
        Ok(self.0.transaction()?)
    }

    pub(crate) fn fork_cache(&self, session: &str) -> (Option<monolex_ai::prompt_cache::InheritedCacheRoute>,Option<crate::session::side::Basis>) {
        let raw: Option<String> = self.0.query_row(
            "SELECT json_extract(document,'$.header') FROM session_documents
             WHERE session_id=?1 AND json_type(document,'$.header.inheritedCacheRoutes')='object'",
            [session], |row| row.get(0),
        ).ok();
        let Some(header) = raw.and_then(|value|serde_json::from_str(&value).ok()) else {return (None,None)};
        let basis = crate::session::side::Basis::stored(&self.0,&header).filter(|basis| {
            basis.delegated || !self.0.query_row(
                "SELECT EXISTS(SELECT 1 FROM completion_links WHERE session_id=?1)", [session], |row|row.get::<_,bool>(0)
            ).unwrap_or(false)
        });
        (monolex_ai::prompt_cache::InheritedCacheRoute::from_header(&header),basis)
    }

    pub(crate) fn configured(conn: Connection) -> Result<Self, Error> {
        conn.busy_timeout(crate::tape::PATIENCE)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        conn.set_prepared_statement_cache_capacity(64);
        let page_size=conn.pragma_query_value(None,"page_size",|row|row.get::<_,usize>(0)).unwrap_or_default();
        Ok(Self(conn, None, page_size))
    }

    pub fn open(root: &Path) -> Result<Self, Error> {
        std::fs::create_dir_all(root)?;
        let Self(conn, _, page_size) = Self::configured(wal_io::open(&crate::tape::path(root))?)?;
        request_store::init(&conn)?;
        let schema=conn.unchecked_transaction()?;
        crate::execution_lease::init(&conn)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS operations (
            id TEXT PRIMARY KEY, session_id TEXT NOT NULL, payload TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('admitted','completed','stopped')));
          CREATE TABLE IF NOT EXISTS effects (
            operation_id TEXT NOT NULL, call_id TEXT NOT NULL, intent TEXT NOT NULL,
            outcome TEXT, PRIMARY KEY(operation_id,call_id));
          CREATE INDEX IF NOT EXISTS operations_by_session ON operations(session_id);
          CREATE INDEX IF NOT EXISTS operations_admitted_session ON operations(session_id) WHERE state='admitted';
          CREATE TABLE IF NOT EXISTS journal_events (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL,
            kind TEXT NOT NULL, payload TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS admissions (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL, id TEXT NOT NULL, mode TEXT NOT NULL,
            payload TEXT NOT NULL, state TEXT NOT NULL
              CHECK(state IN ('queued','running','completed','stopped','cancelled')),
            execution_id TEXT, UNIQUE(session_id,id));
          CREATE INDEX IF NOT EXISTS admissions_bound_execution ON admissions(execution_id) WHERE execution_id IS NOT NULL;
          DROP INDEX IF EXISTS admissions_execution;
          CREATE INDEX IF NOT EXISTS admissions_inflight_session ON admissions(session_id,state,seq) WHERE state IN ('queued','running');
          CREATE TABLE IF NOT EXISTS admission_events (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
            admission_id TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL);
          CREATE INDEX IF NOT EXISTS admission_events_input ON admission_events(session_id,admission_id,seq);
          CREATE TABLE IF NOT EXISTS execution_outcomes (
            operation_id TEXT PRIMARY KEY, kind TEXT NOT NULL, cause TEXT NOT NULL);
          CREATE INDEX IF NOT EXISTS execution_outcomes_uncertain ON execution_outcomes(operation_id) WHERE kind='uncertain';
          CREATE TABLE IF NOT EXISTS execution_starts (operation_id TEXT PRIMARY KEY);
          CREATE TABLE IF NOT EXISTS execution_checkpoints (
            operation_id TEXT PRIMARY KEY, cursor INTEGER NOT NULL,
            event_count INTEGER NOT NULL, snapshot TEXT NOT NULL, digest TEXT NOT NULL);
          CREATE INDEX IF NOT EXISTS journal_events_operation_seq ON journal_events(operation_id,seq);
          CREATE TABLE IF NOT EXISTS effect_history_links (
            operation_id TEXT NOT NULL, call_id TEXT NOT NULL, session_id TEXT NOT NULL,
            history_revision INTEGER NOT NULL, entry_id TEXT NOT NULL,
            PRIMARY KEY(operation_id,call_id), UNIQUE(session_id,entry_id));
          CREATE TABLE IF NOT EXISTS operation_history_links (
            operation_id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
            history_revision INTEGER NOT NULL, entry_id TEXT NOT NULL,
            UNIQUE(session_id,entry_id));
          CREATE TABLE IF NOT EXISTS session_file_outbox (
            session_id TEXT PRIMARY KEY, token TEXT NOT NULL, envelope INTEGER NOT NULL) WITHOUT ROWID;
          CREATE TABLE IF NOT EXISTS completion_links (
            operation_id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
            envelope_revision INTEGER NOT NULL, history_revision INTEGER, entry_id TEXT);",
        )?;
        attempt::init(&conn)?;
        auth_dispatch::init(&conn)?;
        plan::init(&conn)?;
        frontier::init(&conn)?;
        artifacts::init(&conn)?;
        approval::init(&conn)?;
        questions::init(&conn)?;
        segment::init(&conn)?;
        adoption::init(&conn)?;
        schema.commit()?;
        crate::host::family::init(&conn)?;
        crate::host::steering::init(&conn)?;
        children::init(&conn)?;
        remote_children::init(&conn)?;
        peers::init(&conn)?;
        remote::init(&conn)?;
        crate::host::remote_target::init(&conn)?;
        crate::host::portable::init(&conn)?;
        Ok(Self(conn, None, page_size))
    }

    fn event(tx: &Transaction<'_>, op: &str, kind: &str, payload: &str) -> Result<(), Error> {
        tx.prepare_cached("INSERT INTO journal_events(operation_id,kind,payload) VALUES(?1,?2,?3)")?
            .execute(params![op,kind,payload])?;
        Ok(())
    }

    pub(crate) fn remote_checked<T>(&mut self,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
        body: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        transaction::run(&mut self.0, |tx| {
            authorize(tx)?;
            Ok(transaction::Outcome::Commit(body(tx)?))
        })
    }

    pub(crate) fn remote_checked_guarded<T, G>(&mut self,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
        body: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
        before_commit: impl FnOnce(&Transaction<'_>) -> Result<G, Error>,
    ) -> Result<T, Error> {
        transaction::run_guarded(&mut self.0, |tx| {
            authorize(tx)?;
            Ok(transaction::Outcome::Commit(body(tx)?))
        }, before_commit)
    }

    pub(crate) fn database_path(&self) -> Result<&Path, Error> {
        self.0
            .path()
            .map(Path::new)
            .ok_or_else(|| Error::Custody("journal has no database path".into()))
    }

    pub(crate) fn link_peers_checked(
        &mut self, boot: &str, left: &ox_host_wire::host::PeerRef,
        right: &ox_host_wire::host::PeerRef, linked: bool, expected_revision: u64,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        transaction::run(&mut self.0, |tx| {
            authorize(tx)?;
            let value = peers::link(tx, boot, left, right, linked, expected_revision)?;
            Ok(transaction::Outcome::Commit(value))
        })
    }

    pub(crate) fn peer_operator_checked(
        &mut self, boot: &str, actor: &ox_host_wire::host::PeerRef,
        request: &ox_host_wire::host::PeerRequest,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        transaction::run(&mut self.0, |tx| {
            authorize(tx)?;
            let value = peers::action(tx, boot, actor, request)?;
            Ok(transaction::Outcome::Commit(value))
        })
    }

    pub(crate) fn prior_terminal_notice(&self,session:&str,current_op:&str)->Result<Option<String>,Error> {
        let prior:Option<(String,String)>=self.0.prepare_cached(
            "SELECT o.id,x.kind FROM operations o JOIN execution_outcomes x ON x.operation_id=o.id
            WHERE o.session_id=?1 AND o.id!=?2 ORDER BY o.rowid DESC LIMIT 1")?
            .query_row(params![session,current_op],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        Ok(prior.and_then(|(op,kind)|if kind=="completed" {None} else {Some(format!(
            "Runtime execution metadata (not an assistant reply): the previous execution {op} ended with status {kind}. Its unanswered request is no longer active. Follow the latest user input. Do not also answer or resume that stopped request unless the latest user explicitly asks to continue it."))}))
    }

    pub(crate) fn settle_with_history(
        &mut self,
        op: &str,
        call_id: &str,
        outcome: &Value,
        session: &str,
        write_history: impl FnOnce(&Transaction<'_>) -> Result<(i64, String), Error>,
    ) -> Result<HistoryReceipt, Error> {
        self.settle_with_history_checkpoint(op,call_id,outcome,session,None,write_history)
    }
    pub(crate) fn settle_with_history_checkpoint(
        &mut self,op:&str,call_id:&str,outcome:&Value,session:&str,
        checkpoint:Option<std::sync::Arc<ox_memory::Quota>>,
        write_history:impl FnOnce(&Transaction<'_>)->Result<(i64,String),Error>,
    )->Result<HistoryReceipt,Error> {
        self.settle_with_history_view(op,call_id,crate::tools::OutcomeView::Legacy(outcome),session,checkpoint,write_history)
    }
    pub(crate) fn settle_with_history_view(
        &mut self,op:&str,call_id:&str,outcome:crate::tools::OutcomeView<'_>,session:&str,
        checkpoint:Option<std::sync::Arc<ox_memory::Quota>>,
        write_history:impl FnOnce(&Transaction<'_>)->Result<(i64,String),Error>,
    )->Result<HistoryReceipt,Error> {
        let encoded = effect_json::EncodedEffect::new(call_id, &outcome, false)?;
        let payload = encoded.payload();
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        plan::prepare_nonexecution(&tx, op, call_id, outcome)?;
        approval::record_nonexecution(&tx,op,call_id,outcome)?;
        let settled = tx.prepare_cached(
            "UPDATE effects SET outcome=?3 WHERE operation_id=?1 AND call_id=?2 AND outcome IS NULL
             AND EXISTS(SELECT 1 FROM operations WHERE id=?1)")?
            .execute(params![op,call_id,payload])?;
        if settled == 0 {
            let previous = tx.query_row(
                "SELECT 1 FROM operations o JOIN effects e ON e.operation_id=o.id
                 WHERE o.id=?1 AND e.call_id=?2",params![op,call_id],
                |_| Ok(()),
            ).optional()?;
            if previous.is_none() {
                return Err(Error::Custody("effect intent not found".into()));
            }
            let linked: Option<(i64, String)> = tx.query_row(
                "SELECT history_revision,entry_id FROM effect_history_links WHERE operation_id=?1 AND call_id=?2 AND session_id=?3",
                params![op,call_id,session], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            return match linked {
                Some((revision, entry_id)) => Ok(HistoryReceipt {
                    revision,
                    entry_id,
                    replayed: true,
                }),
                None => {
                    let found: Option<(i64, String)> = tx.query_row(
                        "SELECT d.revision,n.id FROM history_nodes n JOIN session_documents d ON d.session_id=n.session_id
                         WHERE n.session_id=?1 AND n.kind='message' AND json_valid(CAST(n.payload AS TEXT))
                         AND json_extract(CAST(n.payload AS TEXT),'$.message.toolCallId')=?2 ORDER BY n.seq DESC LIMIT 1",
                        params![session, call_id], |r| Ok((r.get(0)?, r.get(1)?)),
                    ).optional()?;
                    match found {
                        Some((revision, entry_id)) => Ok(HistoryReceipt {
                            revision,
                            entry_id,
                            replayed: true,
                        }),
                        None => Err(Error::Custody(
                            "legacy settlement has no atomic history receipt; reconciliation required"
                                .into(),
                        )),
                    }
                }
            };
        }
        Self::event(
            &tx,
            op,
            "effect_result",
            encoded.event.as_str(),
        )?;
        let (revision, entry_id) = write_history(&tx)?;
        artifacts::record(&tx,op,call_id,outcome)?;
        tx.prepare_cached("INSERT INTO effect_history_links(operation_id,call_id,session_id,history_revision,entry_id) VALUES(?1,?2,?3,?4,?5)")?
            .execute(params![op,call_id,session,revision,entry_id])?;
        tx.prepare_cached("UPDATE tool_plans SET state='settled' WHERE operation_id=?1 AND call_id=?2 AND state='dispatched'")?.execute(params![op,call_id])?;
        let _checkpoint=children::record_join(&tx,op,call_id,payload,checkpoint)?;
        committed::report(committed::tools(&tx, op, None));
        wal_io::commit(&tx, self.2, crate::host::worker::context_memory())?;
        Ok(HistoryReceipt {
            revision,
            entry_id,
            replayed: false,
        })
    }

    pub(crate) fn claim_with_history<T>(
        &mut self,
        session: &str,
        op: &str,
        mut payload: Value,
        inputs: &[AdmissionRef],
        custody: crate::session::InputCustody<'_>,
        write_history: impl FnOnce(&Transaction<'_>) -> Result<(i64, String), Error>,
        after_claim: impl FnOnce(&Transaction<'_>, std::sync::Arc<crate::execution_lease::ExecutionLease>) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let start = match custody {
            crate::session::InputCustody::Owned(lease) => {
                payload["execution_epoch"] = serde_json::json!(lease.epoch);
                return self.claim_transaction(session, op, &payload, inputs,
                    |tx| write_history(tx).map(Some), |tx| after_claim(tx, lease));
            }
            crate::session::InputCustody::Root(start) => start,
        };
        transaction::run_start(&mut self.0,self.2,crate::host::worker::context_memory(), |tx| {
            let lease = start.register(tx)?;
            payload["execution_epoch"] = serde_json::json!(lease.epoch);
            let encoded = serde_json::to_string(&payload)?;
            let claimed = Self::claim_in(tx, session, op, &encoded, inputs,
                |tx| write_history(tx).map(Some), |tx| after_claim(tx, lease))?;
            Ok(match claimed {
                Some(result) => transaction::Outcome::Commit(Some(result)),
                None => transaction::Outcome::Rollback(None),
            })
        })
    }

    pub(crate) fn pending_steers(
        &self,
        session: &str,
        operation: &str,
    ) -> Result<Vec<(i64, String)>, Error> {
        crate::host::steering::pending(&self.0, session, operation)
    }

    pub(crate) fn pending_steer_images(&self,session:&str,operation:&str)
        ->Result<Vec<(i64,String,Vec<ox_host_wire::host::PromptImage>)>,Error> {
        crate::host::steering::pending_images(&self.0,session,operation)
    }

    pub(crate) fn steer_was_cleared(&self,session:&str,seq:i64)->Result<bool,Error> {
        Ok(self.0.query_row("SELECT EXISTS(SELECT 1 FROM host_steers WHERE session_id=?1 AND seq=?2 AND cancelled=1 AND delivered=0)",params![session,seq],|r|r.get(0))?)
    }
    pub(crate) fn refuse_steer(&self,session:&str,seq:i64)->Result<(),Error> {
        self.0.execute("UPDATE host_steers SET cancelled=1 WHERE session_id=?1 AND seq=?2 AND delivered=0",params![session,seq])?;Ok(())
    }
    pub(crate) fn batch_inputs(&self,session:&str,leader:&str)->Result<Vec<AdmissionRef>,Error> {
        crate::host::queue_batch::inputs(&self.0,session,leader)
    }

    pub(crate) fn deliver_steer(
        &mut self,
        session: &str,
        seq: i64,
        write_history: impl FnOnce(&Transaction<'_>) -> Result<i64, Error>,
    ) -> Result<i64, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::host::steering::deliver(&tx, session, seq)?;
        let revision = write_history(&tx)?;
        tx.commit()?;
        Ok(revision)
    }

    pub(crate) fn claim_native_service(&mut self,work:&ox_host_wire::host::Work,op:&str,payload:&Value)->Result<bool,Error> {
        self.claim_transaction(&work.session,op,payload,&[AdmissionRef {session_id:work.session.clone(),id:work.operation.clone()}],|tx| {
            let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM service_requests r JOIN host_dispatches d ON d.session_id=r.child_session
                JOIN host_incarnation h ON h.boot=d.boot WHERE r.child_session=?1 AND d.operation_id=?2 AND d.boot=?3 AND d.generation=?4 AND d.dispatch=?5)",
                params![work.session,work.operation,work.boot,work.generation,work.dispatch],|r|r.get(0))?;
            if !exact {return Err(Error::Custody("native service claim authority mismatch".into()));}
            Ok(None)
        }, |_| Ok(())).map(|claimed| claimed.is_some())
    }
    fn claim_transaction<T>(
        &mut self,
        session: &str,
        op: &str,
        payload: &Value,
        inputs: &[AdmissionRef],
        write_history: impl FnOnce(&Transaction<'_>) -> Result<Option<(i64, String)>, Error>,
        after_claim: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let payload = serde_json::to_string(payload)?;
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let claimed = Self::claim_in(&tx, session, op, &payload, inputs, write_history, after_claim)?;
        if claimed.is_some() { tx.commit()?; }
        Ok(claimed)
    }

    fn claim_in<T>(
        tx: &Transaction<'_>, session: &str, op: &str, payload: &str,
        inputs: &[AdmissionRef],
        write_history: impl FnOnce(&Transaction<'_>) -> Result<Option<(i64, String)>, Error>,
        after_claim: impl FnOnce(&Transaction<'_>) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let previous: Option<(String, String)> = tx
            .prepare_cached("SELECT session_id,payload FROM operations WHERE id=?1")?
            .query_row([op],|r| Ok((r.get(0)?,r.get(1)?)))
            .optional()?;
        if let Some((old_session, old_payload)) = previous {
            if old_session != session || old_payload != payload {
                return Err(Error::Custody(
                    "operation ID conflicts with existing input".into(),
                ));
            }
            return Ok(None);
        }
        Self::record_claim(tx,session,op,payload,inputs,write_history)?;
        after_claim(tx).map(Some)
    }

    pub(crate) fn record_claim(tx:&Transaction<'_>,session:&str,op:&str,payload:&str,inputs:&[AdmissionRef],
        write_history:impl FnOnce(&Transaction<'_>)->Result<Option<(i64,String)>,Error>)->Result<(),Error> {
        intake::claim(tx, session, op, inputs)?;
        tx.prepare_cached("INSERT INTO operations(id,session_id,payload,state) VALUES(?1,?2,?3,'admitted')")?
            .execute(params![op, session, payload])?;
        Self::event(tx, op, "input_admitted", "{}")?;
        if let Some((revision, entry_id)) = write_history(tx)? {
            tx.prepare_cached("INSERT INTO operation_history_links(operation_id,session_id,history_revision,entry_id) VALUES(?1,?2,?3,?4)")?
                .execute(params![op,session,revision,entry_id])?;
        }
        Ok(())
    }

    pub fn settle(&mut self, op: &str, call_id: &str, outcome: &Value) -> Result<(), Error> {
        self.settle_view(op,call_id,crate::tools::OutcomeView::Legacy(outcome))
    }
    pub(crate) fn settle_view(&mut self,op:&str,call_id:&str,outcome:crate::tools::OutcomeView<'_>)->Result<(),Error> {
        let encoded = effect_json::EncodedEffect::new(call_id, &outcome, outcome.status() == Some("uncertain"))?;
        let payload = encoded.payload();
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<bool> = tx
            .query_row(
                "SELECT outcome IS NOT NULL FROM effects WHERE operation_id=?1 AND call_id=?2",
                params![op, call_id],
                |r| r.get(0),
            )
            .optional()?;
        match existing {
            Some(true) => return Ok(()),
            Some(false) => {}
            _ => {
                return Err(Error::Custody(
                    "effect settlement missing intent or conflicts with recorded result".into(),
                ))
            }
        }
        if outcome.status() == Some("uncertain") {
            Self::event(
                &tx,
                op,
                "effect_uncertain",
                encoded.event.as_str(),
            )?;
            tx.commit()?;
            return Ok(());
        }
        tx.execute(
            "UPDATE effects SET outcome=?3 WHERE operation_id=?1 AND call_id=?2",
            params![op, call_id, payload],
        )?;
        artifacts::record(&tx,op,call_id,outcome)?;
        Self::event(
            &tx,
            op,
            "effect_result",
            encoded.event.as_str(),
        )?;
        tx.commit()?;
        Ok(())
    }

    fn finish_with(
        &mut self,
        op: &str,
        cause: execution::Kind,
        on_complete: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
    ) -> Result<execution::Kind, Error> {
        let Some(reply) = self.1.take() else {
            return self.finish_operation(op, cause, None, on_complete);
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.finish_operation(op, cause, Some(&reply), on_complete)
        }));
        match result {
            Ok(Ok(kind)) => Ok(kind),
            Ok(Err(error)) => {
                reply.store(self)?;
                Err(error)
            }
            Err(panic) => {
                if let Err(error) = reply.store(self) {
                    eprintln!("Could not retain received model reply after terminal failure: {error}");
                }
                std::panic::resume_unwind(panic)
            }
        }
    }

    fn finish_operation(
        &mut self,
        op: &str,
        cause: execution::Kind,
        reply: Option<&attempt::FinalReply>,
        on_complete: impl FnOnce(&Transaction<'_>) -> Result<(), Error>,
    ) -> Result<execution::Kind, Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(reply) = reply {
            reply.write_in(&tx)?;
        }
        let unresolved: bool = tx.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM effects WHERE operation_id=?1 AND outcome IS NULL)
              OR EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL)
              OR EXISTS(SELECT 1 FROM tool_plans WHERE operation_id=?1 AND state IN ('planned','dispatched'))")?
            .query_row([op], |r|r.get(0))?;
        let terminal = ox_core::TerminalCycle::prepare(
            op.into(), cause, unresolved,
        ).map_err(|e| Error::Custody(e.to_string()))?;
        let decision = terminal.decision();
        let kind = decision.kind;
        let state = decision.operation_state();
        let changed = tx.prepare_cached("UPDATE operations SET state=?2 WHERE id=?1 AND state='admitted'")?
            .execute(params![op, state])?;
        if changed != 1 {
            let decided:Option<String>=tx.query_row("SELECT kind FROM execution_outcomes WHERE operation_id=?1",[op],|r|r.get(0)).optional()?;
            if let Some(kind)=decided.and_then(|kind|[execution::Kind::Completed,execution::Kind::Failed,execution::Kind::Cancelled,
                execution::Kind::Limited,execution::Kind::Panicked,execution::Kind::Uncertain,execution::Kind::Interrupted]
                .into_iter().find(|k|k.as_str()==kind)) {
                return Ok(kind);
            }
            return Err(Error::Custody(
                "operation is missing or already terminal".into(),
            ));
        }
        tx.execute(
            "INSERT INTO execution_outcomes(operation_id,kind,cause) VALUES(?1,?2,?3)",
            params![op, kind.as_str(), cause.as_str()],
        )?;
        Self::event(
            &tx,
            op,
            "operation_terminal",
            &serde_json::json!({"state":state,"kind":kind.as_str(),"cause":cause.as_str()})
                .to_string(),
        )?;
        intake::finish(&tx, op, state)?;
        tx.execute("UPDATE execution_segments SET state='terminal' WHERE operation_id=?1",[op])?;
        if decision.commit_completion() {
            on_complete(&tx)?;
        }
        let checkpoint =crate::host::worker::terminal_root_work(reply.is_some()).filter(|_| kind != execution::Kind::Uncertain)
            .map(|work| {
                let result = Self::checkpoint_in(&tx, op);
                if result.is_ok() {
                    crate::host::store::clear_terminal_verification(&tx, &work, op);
                }
                result
            });
        if let Err(error) = tx.commit() {
            return Err(error.into());
        }
        let outcome = terminal.outcome();
        checkpoint.unwrap_or_else(|| self.checkpoint_execution(op)).map_err(|e| Error::Custody(format!(
            "execution {op} terminal committed; checkpoint verification failed: {e}")))?;
        Ok(outcome)
    }
}

