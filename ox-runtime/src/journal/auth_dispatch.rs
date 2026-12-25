use crate::Error;
use rusqlite::{params,Connection,TransactionBehavior};
use ox_host_wire::host::Work;

#[derive(Clone)]
struct Maintenance {session:String,compaction:String,boot:String,auxiliary:bool}
thread_local! {static MAINTENANCE:std::cell::RefCell<Option<Maintenance>>=const {std::cell::RefCell::new(None)};}
pub(crate) struct MaintenanceGuard(Option<Maintenance>,std::marker::PhantomData<std::rc::Rc<()>>);
impl Drop for MaintenanceGuard {fn drop(&mut self){MAINTENANCE.with(|slot|*slot.borrow_mut()=self.0.take());}}
pub(crate) fn maintenance(session:&str,compaction:&str,boot:&str)->MaintenanceGuard {
    MaintenanceGuard(MAINTENANCE.with(|slot|slot.replace(Some(Maintenance{session:session.into(),compaction:compaction.into(),boot:boot.into(),auxiliary:false}))),std::marker::PhantomData)
}

pub(crate) fn auxiliary(session:&str,attempt:&str,boot:&str)->MaintenanceGuard {
    MaintenanceGuard(MAINTENANCE.with(|slot|slot.replace(Some(Maintenance{session:session.into(),compaction:attempt.into(),boot:boot.into(),auxiliary:true}))),std::marker::PhantomData)
}

pub(crate) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS auth_dispatch_receipts(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,
        admission_id TEXT NOT NULL,boot TEXT NOT NULL,generation INTEGER NOT NULL,
        dispatch INTEGER NOT NULL,request_id TEXT NOT NULL,attempt_id TEXT,receipt TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS compaction_auth_dispatch_receipts(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,
        compaction_id TEXT NOT NULL,boot TEXT NOT NULL,request_id TEXT NOT NULL,receipt TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS local_model_dispatch_receipts(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,
        owner_kind TEXT NOT NULL,owner_id TEXT NOT NULL,boot TEXT NOT NULL,
        generation INTEGER,dispatch INTEGER,request_id TEXT NOT NULL,
        attempt_id TEXT,descriptor_digest TEXT NOT NULL,receipt TEXT NOT NULL)")?;
    Ok(())
}

fn record_maintenance(db:&mut Connection,owner:&Maintenance,request:&str,receipt:&monolex_auth::AuthDispatchReceipt)->Result<(),Error> {
    let raw=serde_json::to_string(receipt)?;
    if owner.auxiliary {
        db.execute("INSERT INTO auxiliary_auth_receipts(attempt_id,request_id,receipt) VALUES(?1,?2,?3)",
            params![owner.compaction,request,raw])?;
        return Ok(());
    }
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_compactions c
        JOIN host_incarnation h ON h.singleton=1 WHERE c.session_id=?1 AND c.compaction_id=?2
        AND c.finished=0 AND h.boot=?3)",params![owner.session,owner.compaction,owner.boot],|r|r.get(0))?;
    if !active || crate::abort_requested() {return Err(Error::Custody("auth dispatch compaction owner is no longer active".into()));}
    tx.execute("INSERT INTO compaction_auth_dispatch_receipts(session_id,compaction_id,boot,request_id,receipt)
        VALUES(?1,?2,?3,?4,?5)",params![owner.session,owner.compaction,owner.boot,request,raw])?;
    tx.commit()?;Ok(())
}
fn record(db:&mut Connection,work:&Work,request:&str,attempt:Option<&str>,receipt:&monolex_auth::AuthDispatchReceipt,
    pending:Option<&super::PendingAttempt>)->Result<(),Error> {
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    record_in(&tx,work,request,attempt,receipt,pending)?;
    tx.commit()?;
    if let Some(attempt)=pending {attempt.committed();}
    crate::host::worker::release_file_write(&work.session);
    Ok(())
}

fn record_in(tx:&rusqlite::Transaction<'_>,work:&Work,request:&str,attempt:Option<&str>,receipt:&monolex_auth::AuthDispatchReceipt,
    pending:Option<&super::PendingAttempt>)->Result<(),Error> {
    let raw=serde_json::to_string(receipt)?;
    if !super::adoption::dispatch_matches(tx,work)? {return Err(Error::Custody("auth dispatch lost native work identity".into()));}
    if let Some(attempt)=pending {attempt.persist_for_send(tx)?;}
    let active:bool=if let Some(attempt)=attempt {
        tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM model_attempts m JOIN operations o ON o.id=m.operation_id
            JOIN admissions a ON a.execution_id=o.id WHERE m.id=?1 AND m.outcome IS NULL
            AND o.state='admitted' AND a.session_id=?2 AND a.id=?3 AND a.state='running')")?
            .query_row(params![attempt,work.session,work.operation],|r|r.get(0))?
    } else {
        tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2 AND state='running')
            OR EXISTS(SELECT 1 FROM host_compactions WHERE session_id=?1 AND compaction_id=?2 AND finished=0)",
            params![work.session,work.operation],|r|r.get(0))?
    };
    if !active || crate::abort_requested() {return Err(Error::Custody("auth dispatch owner is no longer active".into()));}
    tx.prepare_cached("INSERT INTO auth_dispatch_receipts(session_id,admission_id,boot,generation,dispatch,request_id,attempt_id,receipt)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")?
        .execute(params![work.session,work.operation,work.boot,work.generation,work.dispatch,request,attempt,raw])?;
    Ok(())
}

struct HttpAttempt {
    root: std::path::PathBuf,
    work: Work,
    request: String,
    attempt: String,
    pending: std::sync::Arc<super::PendingAttempt>,
}

fn receipt_error(error: impl std::fmt::Display) -> monolex_auth::Error {
    monolex_auth::Error::Custody(format!("auth dispatch receipt was not committed: {error}"))
}

impl HttpAttempt {
    fn prepare_in(&self, tx:&rusqlite::Transaction<'_>, prepared:&monolex_auth::AuthDispatchReceipt) -> Result<(),Error> {
        record_in(tx,&self.work,&self.request,Some(&self.attempt),prepared,Some(&self.pending))
    }

    fn retain_prefix(&self, db:&mut Connection, prepared:&monolex_auth::AuthDispatchReceipt) -> Result<(),Error> {
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        self.prepare_in(&tx,prepared)?;
        tx.commit()?;
        self.pending.committed();
        Ok(())
    }

    fn write_separately(&self, db:&mut Connection, prepared:&monolex_auth::AuthDispatchReceipt,
        decide:&dyn Fn()->Result<monolex_auth::AuthDispatchReceipt,monolex_ai::Error>)
        -> Result<Result<monolex_auth::AuthDispatchReceipt,monolex_ai::Error>,monolex_auth::Error> {
        self.retain_prefix(db,prepared).map_err(receipt_error)?;
        Ok(decide().and_then(|receipt| {
            record(db,&self.work,&self.request,Some(&self.attempt),&receipt,None).map_err(receipt_error)?;
            Ok(receipt)
        }))
    }

    fn reserve(&self, prepared:&monolex_auth::AuthDispatchReceipt,
        decide:&dyn Fn()->Result<monolex_auth::AuthDispatchReceipt,monolex_ai::Error>) -> Result<monolex_auth::AuthDispatchReceipt,monolex_ai::Error> {
        let mut db=crate::tape::kept_for_receipt(&crate::tape::path(&self.root)).map_err(receipt_error)?;
        db.pragma_update(None,"synchronous","FULL").map_err(receipt_error)?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(receipt_error)?;
        self.prepare_in(&tx,prepared).map_err(receipt_error)?;
        tx.execute_batch("SAVEPOINT dispatch_stage").map_err(receipt_error)?;
        let admission=decide().and_then(|receipt| {
            record_in(&tx,&self.work,&self.request,Some(&self.attempt),&receipt,None).map_err(receipt_error)?;
            Ok(receipt)
        });
        if admission.is_err() && tx.is_autocommit() {
            drop(tx);
            self.retain_prefix(&mut db,prepared).map_err(receipt_error)?;
        } else {
            if admission.is_err() { tx.execute_batch("ROLLBACK TO dispatch_stage").map_err(receipt_error)?; }
            if let Err(error) = super::wal_io::commit(
                &tx, self.pending.journal_page_size, crate::host::worker::context_memory(),
            ) {
                if tx.is_autocommit() {return Err(receipt_error(error).into());}
                tx.rollback().map_err(receipt_error)?;
                return self.write_separately(&mut db,prepared,decide)?;
            }
            self.pending.committed();
            crate::host::worker::release_file_write(&self.work.session);
        }
        admission
    }
}

pub(crate) fn combines_http(provider:&str,policy:monolex_auth::AuthDispatchPolicy)->bool {
    provider=="azure-openai-responses" && policy==monolex_auth::AuthDispatchPolicy::CaptureTime
}

pub(crate) fn bind(provider:&str,attempt:Option<&str>,pending:Option<std::sync::Arc<super::PendingAttempt>>)->Result<Option<monolex_ai::sync_auth::Guard>,Error> {
    let Some(config)=crate::host::worker::current() else {return Ok(None);};
    let maintenance=MAINTENANCE.with(|slot|slot.borrow().clone());
    if let (Some(_),Some(attempt))=(&maintenance,&pending) {attempt.release_request_memory(&config.root)?;}
    let work=if maintenance.is_none() {Some(crate::host::worker::current_work()?)} else {None};
    let captured=config.auth_policy.capture(provider)?;
    let request=uuid::Uuid::new_v4().to_string();
    let attempt=attempt.map(str::to_owned);
    let http=match (&work,&attempt,&pending) {
        (Some(work),Some(attempt),Some(pending)) if combines_http(provider,config.auth_policy.dispatch)
            && crate::host::worker::terminal_root_work(true).is_some() => {
                let send=HttpAttempt {root:config.root.clone(),work:work.clone(),request:request.clone(),
                    attempt:attempt.clone(),pending:pending.clone()};
                Some(std::rc::Rc::new(move |prepared:&monolex_auth::AuthDispatchReceipt,
                    decide:&dyn Fn()->Result<monolex_auth::AuthDispatchReceipt,monolex_ai::Error>| send.reserve(prepared,decide)) as monolex_ai::sync_auth::HttpDispatch)
            }
        _ => None,
    };
    let guard=monolex_ai::sync_auth::bind_with_http(captured,config.auth_policy.dispatch,std::rc::Rc::new(move |receipt| {
        let result=(|| {
            if receipt.ticket.observation.provider_id == "amazon-bedrock"
                && receipt.policy == monolex_auth::AuthDispatchPolicy::SendTime
                && receipt.status == monolex_auth::AuthDispatchStatus::DispatchAdmitted
            {
                config.auth_policy.check(&receipt.ticket)?;
            }
            let mut db=crate::tape::kept_for_receipt(&crate::tape::path(&config.root))?;
            db.pragma_update(None, "synchronous", "FULL")?;
            match (&work,&maintenance) {
                (Some(work),None)=>record(&mut db,work,&request,attempt.as_deref(),receipt,pending.as_deref()),
                (None,Some(owner))=>record_maintenance(&mut db,owner,&request,receipt),
                _=>Err(Error::Custody("authentication has no exact dispatch owner".into())),
            }
        })();
        result.map_err(|e:Error|monolex_ai::Error::Custody(format!("auth dispatch receipt was not committed: {e}")))
    }),std::rc::Rc::new(crate::abort_requested),http).map_err(Error::from)?;
    Ok(Some(guard))
}

pub(crate) fn bind_local(local:&crate::model_runtime::LocalDescriptor,attempt:Option<&str>,
    pending:Option<&super::PendingAttempt>)->Result<(),Error> {
    let Some(config)=crate::host::worker::current() else {return Ok(());};
    let maintenance=MAINTENANCE.with(|slot|slot.borrow().clone());
    let work=if maintenance.is_none(){Some(crate::host::worker::current_work()?)}else{None};
    let mut db=Connection::open_with_flags(crate::tape::path(&config.root),rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.busy_timeout(crate::tape::PATIENCE)?;
    db.execute_batch("PRAGMA synchronous=FULL")?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(pending) = pending {
        pending.persist_for_send(&tx)?;
    }
    record_local_in(&tx, local, attempt, work.as_ref(), maintenance.as_ref())?;
    tx.commit()?;
    if let Some(pending) = pending {
        pending.committed();
    }
    Ok(())
}

fn record_local_in(
    tx: &rusqlite::Transaction<'_>,
    local: &crate::model_runtime::LocalDescriptor,
    attempt: Option<&str>,
    work: Option<&Work>,
    maintenance: Option<&Maintenance>,
) -> Result<(), Error> {
    let (session,kind,owner,boot,generation,dispatch)=match (work,maintenance) {
        (Some(work),None)=>{
            if !super::adoption::dispatch_matches(tx,work)? {return Err(Error::Custody("local dispatch lost native work identity".into()));}
            let active:bool=if let Some(attempt)=attempt {tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM model_attempts m JOIN operations o ON o.id=m.operation_id
                JOIN admissions a ON a.execution_id=o.id WHERE m.id=?1 AND m.outcome IS NULL AND o.state='admitted'
                AND a.session_id=?2 AND a.id=?3 AND a.state='running')")?.query_row(params![attempt,work.session,work.operation],|r|r.get(0))?}
                else {tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2 AND state='running')",params![work.session,work.operation],|r|r.get(0))?};
            if !active{return Err(Error::Custody("local dispatch attempt is no longer active".into()));}
            (work.session.as_str(),"admission",work.operation.as_str(),work.boot.as_str(),Some(work.generation),Some(work.dispatch))
        },
        (None,Some(owner)) if owner.auxiliary => {
            (owner.session.as_str(),"side_question",owner.compaction.as_str(),owner.boot.as_str(),None,None)
        },
        (None,Some(owner))=>{
            let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_compactions c JOIN host_incarnation h ON h.singleton=1
                WHERE c.session_id=?1 AND c.compaction_id=?2 AND c.finished=0 AND h.boot=?3)",params![owner.session,owner.compaction,owner.boot],|r|r.get(0))?;
            if !active{return Err(Error::Custody("local compaction owner is no longer active".into()));}
            (owner.session.as_str(),"compaction",owner.compaction.as_str(),owner.boot.as_str(),None,None)
        },
        _=>return Err(Error::Custody("local dispatch has no exact owner".into())),
    };
    if crate::abort_requested(){return Err(Error::Custody("local dispatch was cancelled before receipt commit".into()));}
    let request=uuid::Uuid::new_v4().to_string();let digest=local.digest()?;
    let receipt=serde_json::json!({"schema":"oxv1.local-model-dispatch.v1","state":"dispatch_prepared",
        "descriptor_digest":digest,"provider":local.provider,"model":local.model,"endpoint":local.endpoint,
        "authentication":"not_required","credential_source":null});
    tx.execute("INSERT INTO local_model_dispatch_receipts(session_id,owner_kind,owner_id,boot,generation,dispatch,request_id,attempt_id,descriptor_digest,receipt)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![session,kind,owner,boot,generation,dispatch,request,attempt,digest,receipt.to_string()])?;
    Ok(())
}

