use crate::{Error,journal::{Journal,AdmissionRef}};
use ox_host_wire::host::{Writer,Work};
use rusqlite::{Connection,params,OptionalExtension,TransactionBehavior};
use std::{fs::{self,File,OpenOptions},path::Path};
use ox_native::OpenOptionsExt;

pub(super) struct HostLock {file:File}
impl Drop for HostLock { fn drop(&mut self) { let _=self.file.unlock(); } }
impl HostLock {
    pub(super) fn acquire(root:&Path)->Result<std::sync::Arc<Self>,Error> {
        super::remote_fork::require_bootable_root(root)?;
        fs::create_dir_all(root)?;
        let file=OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .mode(0o600).open(root.join("host.lock"))?;
        crate::file_lock::try_lock(&file).map_err(|e|Error::Custody(format!("host already owns this root: {e}")))?;
        let lock=HostLock {file};
        ox_native::set_mode(root.join("host.lock"),0o600)?;
        Ok(std::sync::Arc::new(lock))
    }
}
pub(super) struct Unfinished {pub(super) seq:i64,pub(super) session:String,pub(super) operation:String,pub(super) started:bool,
    pub(super) continuation:Option<(String,u64)>,pub(super) recovery_checkpoint:bool,pub(super) definite:bool}
pub struct Store { pub(crate) journal:Journal, connections:std::sync::Arc<super::connection::Cache>, _lock:std::sync::Arc<HostLock>, boot:String,
    approval_publication:serde_json::Value }
fn integer(n:u64)->Result<i64,Error> {i64::try_from(n).map_err(|_|Error::Usage("host clock/identity exceeds storage range".into()))}
fn token_valid(t:&Writer)->bool {
    [&t.boot,&t.session].iter().all(|s|!s.is_empty() && s.len()<=128 && !s.chars().any(char::is_control))
        && t.connection>0 && t.generation>0 && t.epoch>0
}
pub(super) fn require_boot(db:&Connection,boot:&str)->Result<(),Error> {
    let current:String=db.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
    if current!=boot { return Err(Error::Custody("stale host boot".into())); } Ok(())
}
pub(crate) fn clear_terminal_verification(tx: &rusqlite::Transaction<'_>, work: &Work, execution: &str) {
    if let Err(error) = tx.execute(
        "DELETE FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2
         AND EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2 AND execution_id=?3)
         AND NOT EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2)",
        params![work.session, work.operation, execution],
    ) {
        lib_diagnostic_output::line(format_args!("Terminal verification marker could not be cleared: {error}"));
    }
}
pub(crate) fn check_writer(db:&Connection,token:&Writer,now:u64)->Result<(),Error> {
    if !token_valid(token) { return Err(Error::Usage("invalid host writer identity".into())); }
    require_boot(db,&token.boot)?;
    let yes:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_writers WHERE session_id=?1 AND boot=?2
        AND generation=?3 AND connection=?4 AND epoch=?5 AND expires>?6)",
        params![token.session,token.boot,integer(token.generation)?,integer(token.connection)?,integer(token.epoch)?,integer(now)?],|r|r.get(0))?;
    if !yes {return Err(Error::Custody("writer authority expired or replaced".into()));}Ok(())
}
impl Store {
    pub fn open(root:&Path)->Result<Self,Error> {
        let lock=HostLock::acquire(root)?;
        let journal=Journal::open(root)?;
        let _=crate::execution_lease::ExecutionLock::prepare_directory(root);
        crate::session::init_canonical(root)?;
        let mut db=Connection::open(crate::tape::path(root))?;
        db.busy_timeout(crate::tape::PATIENCE)?;
        db.execute_batch("PRAGMA synchronous=FULL;")?;
        let _=crate::journal::request_store::share_parts(&mut db);
        let schema=db.unchecked_transaction()?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_incarnation(singleton INTEGER PRIMARY KEY CHECK(singleton=1),boot TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS host_writers(session_id TEXT PRIMARY KEY,boot TEXT NOT NULL,
                generation INTEGER NOT NULL,connection INTEGER NOT NULL,epoch INTEGER NOT NULL,expires INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS host_dispatches(session_id TEXT NOT NULL,operation_id TEXT NOT NULL,
                boot TEXT NOT NULL,generation INTEGER NOT NULL,dispatch INTEGER NOT NULL,
                PRIMARY KEY(session_id,operation_id)) WITHOUT ROWID;")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_admission_context(session_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,stamp TEXT NOT NULL,PRIMARY KEY(session_id,operation_id));")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_verification_quarantine(session_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,PRIMARY KEY(session_id,operation_id));")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_verification_pending(session_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,PRIMARY KEY(session_id,operation_id)) WITHOUT ROWID;
            CREATE VIEW IF NOT EXISTS host_unfinished_verification AS
            SELECT v.session_id,v.operation_id FROM host_verification_pending v
            LEFT JOIN admissions a ON a.session_id=v.session_id AND a.id=v.operation_id
            LEFT JOIN execution_outcomes e ON e.operation_id=a.execution_id
            WHERE NOT COALESCE(CASE WHEN a.id!='child'
                AND ((a.state='completed' AND e.kind='completed')
                    OR (a.state='stopped' AND e.kind IN ('failed','cancelled','limited','panicked','interrupted'))
                    OR (a.state IN ('stopped','cancelled') AND a.execution_id IS NULL))
                AND json_valid(a.payload) THEN
                    json_type(a.payload,'$.config.local_runtime')='object'
                    AND COALESCE(json_extract(a.payload,'$.config.executor'),'in_process')='in_process'
                    AND json_extract(a.payload,'$.config.graph.remote_leaf') IS NULL
                ELSE 0 END, 0);")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_admission_resources(session_id TEXT NOT NULL,
            operation_id TEXT NOT NULL,snapshot TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(session_id,operation_id));")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS host_compactions(
            seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,compaction_id TEXT NOT NULL,
            reason TEXT NOT NULL,finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1)),
            revision INTEGER,compacted INTEGER,kept INTEGER,error TEXT,
            UNIQUE(session_id,compaction_id));")?;
        schema.commit()?;
        let boot=uuid::Uuid::new_v4().to_string();
        super::lifecycle::init(&db)?;
        super::residency::init(&db)?;
        super::continuity::init(&db)?;
        crate::model_runtime::init(&db)?;
        super::quiesce::init(&db)?;
        super::ui_children::init(&db)?;
        super::ui_child_mail::init(&db)?;
        super::delegation_settings::init(&db)?;
        super::search_path::init(&db)?;
        super::limits::init(&db)?;
        super::fresh::init(&db)?;
        super::remote_context::init(&db)?;
        super::events::init(&db)?;
        let _=db.execute("UPDATE host_admission_resources SET snapshot=json_remove(snapshot,'$.system.rendered','$.system.native')
            WHERE operation_id<>'child' AND json_type(snapshot,'$.system.rendered') IS NOT NULL AND EXISTS(SELECT 1 FROM admissions a
            WHERE a.session_id=host_admission_resources.session_id AND a.id=host_admission_resources.operation_id AND a.state IN ('completed','cancelled'))",[]);
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        super::portable::record_boot_in(&tx,&boot)?;
        let approval_publication=super::events::backfill_approvals(&tx);
        if tx.is_autocommit() {return Err(Error::Custody("host boot transaction ended during approval index repair".into()));}
        tx.execute("INSERT INTO host_incarnation(singleton,boot) VALUES(1,?1) ON CONFLICT(singleton) DO UPDATE SET boot=excluded.boot",[&boot])?;
        tx.execute_batch("DELETE FROM host_remote_child_prompts WHERE at<unixepoch()-86400;
            DELETE FROM family_remote_child_prompts WHERE child_id NOT IN (SELECT child_id FROM family_remote_child_relations WHERE state='waiting')")?;
        tx.execute("DELETE FROM resident_recovery_decisions WHERE boot<>?1",[&boot])?;
        super::residency::record_boot(&tx,&boot)?;
        tx.commit()?;
        let connections:std::sync::Arc<super::connection::Cache>=Default::default();
        drop(super::connection::Lease::new(db,connections.clone()));
        Ok(Self {journal,connections,_lock:lock,boot,approval_publication})
    }
    pub fn boot(&self)->&str {&self.boot}
    pub(crate) fn approval_publication(&self)->&serde_json::Value {&self.approval_publication}
    pub(super) fn pin(&self)->std::sync::Arc<HostLock> {self._lock.clone()}
    pub(super) fn db(&self)->Result<super::connection::Lease,Error> {
        let db=match self.connections.take() {
            Some(db)=>db,
            None=>{
                let db=Connection::open(self.journal.database_path()?)?;
                db.busy_timeout(crate::tape::PATIENCE)?;
                db.execute_batch("PRAGMA synchronous=FULL;")?;
                db
            },
        };
        Ok(super::connection::Lease::new(db,self.connections.clone()))
    }
    pub fn grant_at(&self,token:&Writer,expires:u64,clock:impl FnOnce()->u64)->Result<(),Error> {
        if !token_valid(token) || token.boot!=self.boot {return Err(Error::Custody("invalid writer grant".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now=clock();
        if expires<=now {return Err(Error::Custody("writer grant expired before admission".into()));}
        require_boot(&tx,&self.boot)?;
        let prior:Option<(String,i64)>=tx.query_row("SELECT boot,epoch FROM host_writers WHERE session_id=?1",[&token.session],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((boot,epoch))=prior {
            if boot==self.boot && epoch>=integer(token.epoch)? {return Err(Error::Custody("writer epoch reused".into()));}
        }
        tx.execute("INSERT INTO host_writers(session_id,boot,generation,connection,epoch,expires) VALUES(?1,?2,?3,?4,?5,?6)
            ON CONFLICT(session_id) DO UPDATE SET boot=excluded.boot,generation=excluded.generation,connection=excluded.connection,epoch=excluded.epoch,expires=excluded.expires",
            params![token.session,token.boot,integer(token.generation)?,integer(token.connection)?,integer(token.epoch)?,integer(expires)?])?;
        tx.commit()?;Ok(())
    }
    pub fn renew_at(&self,token:&Writer,expires:u64,clock:impl FnOnce()->u64)->Result<(),Error> {
        if token.boot!=self.boot {return Err(Error::Custody("invalid renewal".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now=clock();
        if expires<=now {return Err(Error::Custody("renewal expired before admission".into()));}
        check_writer(&tx,token,now)?;
        tx.execute("UPDATE host_writers SET expires=?2 WHERE session_id=?1",params![token.session,integer(expires)?])?;
        tx.commit()?;Ok(())
    }
    pub fn revoke_connection(&self,connection:u64)->Result<(),Error> {
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        tx.execute("UPDATE host_writers SET expires=0 WHERE boot=?1 AND connection=?2",params![self.boot,integer(connection)?])?;
        tx.commit()?;Ok(())
    }
    pub fn release_at(&self,token:&Writer,clock:impl FnOnce()->u64)->Result<(),Error> {
        if token.boot!=self.boot {return Err(Error::Custody("stale host writer".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_writer(&tx,token,clock())?;
        tx.execute("UPDATE host_writers SET expires=0 WHERE session_id=?1",[&token.session])?;
        tx.commit()?;Ok(())
    }
    pub fn revoke_attachment(&self,connection:u64,session:&str)->Result<(),Error> {
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        tx.execute("UPDATE host_writers SET expires=0 WHERE boot=?1 AND connection=?2 AND session_id=?3",
            params![self.boot,integer(connection)?,session])?;
        tx.commit()?;Ok(())
    }
    pub fn admit_at(&mut self,token:&Writer,op:&str,payload:&serde_json::Value,encoded:&str,
        mode:ox_host_wire::host::SubmitMode,clock:impl FnMut()->u64)->Result<(serde_json::Value,bool),Error> {
        Self::accept_prompt(&mut self.journal,&self.boot,token,op,payload,encoded,mode,clock,None).map(|(receipt,new,_)|(receipt,new))
    }

    pub(super) fn accept_prompt(journal:&mut Journal,boot:&str,token:&Writer,op:&str,payload:&serde_json::Value,encoded:&str,
        mode:ox_host_wire::host::SubmitMode,mut clock:impl FnMut()->u64,candidate:Option<super::idle_start::Candidate<'_>>)
        ->Result<(serde_json::Value,bool,Option<super::idle_start::Started>),Error> {
        if token.boot!=boot {return Err(Error::Custody("stale host writer".into()));}
        let input=AdmissionRef {session_id:token.session.clone(),id:op.into()};
        let frozen_config=candidate.as_ref().map(|start|start.config);
        let workspace=candidate.as_ref().map(|start|&start.ready.workspace);
        let preparing=candidate.as_ref().map(|start|&start.ready.inputs);
        let quota=candidate.as_ref().map(|start|start.control.context_memory());
        let (receipt,new,start)=journal.enqueue_captured(&input,mode.as_str(),encoded,quota,
            |tx|{
                check_writer(tx,token,clock())?;
                super::lifecycle::ensure_open(tx,&token.session)?;
                let captured=if let Some(raw)=payload.get("config") {
                    let stored;
                    let config=match frozen_config {
                        Some(config)=>config,
                        None=>{stored=serde::Deserialize::deserialize(raw)?;&stored},
                    };
                    let frozen=super::context::record_for_worker(tx,&token.session,op,payload,config,|directory|{
                        if let Some(worker)=workspace {let _=worker.try_send(directory);}
                    })?;
                    let frozen=frozen.map(|(stamp,resources)|{
                        let resources=std::sync::Arc::new(resources);
                        if let Some(worker)=preparing {let _=worker.try_send((stamp.clone(),resources.clone()));}
                        (stamp,resources)
                    });
                    super::continuity::capture_admission(tx,&token.session,op,config)?;
                    frozen
                } else {None};
                check_writer(tx,token,clock())?;
                Ok(captured)
            },|tx,captured| {
                let Some((candidate,(stamp,resources)))=candidate.zip(captured) else {return Ok(None)};
                candidate.claim(tx,&input,stamp,resources)
            })?;
        Ok((receipt,new,start.flatten()))
    }
    pub(crate) fn admit_remote_at(&mut self,token:&Writer,op:&str,payload:&serde_json::Value,
        selection:&ox_host_wire::remote_context::InboxSelection,clock:impl FnMut()->u64,
        mut wall_clock:impl FnMut()->Result<u64,Error>,authorized:impl FnMut()->bool)->Result<(serde_json::Value,bool),Error> {
        if token.boot!=self.boot {return Err(Error::Custody("stale host writer".into()));}
        let clock=std::cell::RefCell::new(clock);let authorized=std::cell::RefCell::new(authorized);
        let boot=self.boot.clone();
        let encoded=payload.to_string();
        self.journal.enqueue_after_new_checked(&AdmissionRef {session_id:token.session.clone(),id:op.into()},
            "prompt",&encoded,|tx|{
                require_boot(tx,&boot)?;
                if !(authorized.borrow_mut())() {return Err(Error::Deny("remote input operator disconnected".into()));}
                check_writer(tx,token,(clock.borrow_mut())())?;
                super::lifecycle::ensure_open(tx,&token.session)?;
                if super::residency::validated_profile(tx)?.is_some_and(|profile|profile.2==ox_core::ResidentMode::Retired) {
                    return Err(Error::Deny("retired resident cannot accept remote context".into()));
                }
                let prior:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2)",
                    params![token.session,op],|r|r.get(0))?;
                if !prior {
                    let config=serde::Deserialize::deserialize(&payload["config"])?;
                    super::context::record(tx,&token.session,op,payload,&config)?;
                }
                check_writer(tx,token,(clock.borrow_mut())())?;Ok(())
            },|tx|{
                let effective_expiry=super::remote_context::record_new(tx,&token.session,op,payload,selection,wall_clock()?)?;
                let config=serde_json::from_value(payload["config"].clone())?;
                super::continuity::capture_composed_admission(tx,&token.session,op,&config)?;
                if !(authorized.borrow_mut())() {return Err(Error::Deny("remote input operator disconnected during capture".into()));}
                check_writer(tx,token,(clock.borrow_mut())())?;
                if wall_clock()?>=effective_expiry {return Err(Error::Deny("selected remote context expired before native admission commit".into()));}
                Ok(())
            })
    }
    pub fn cancel_at(&mut self,token:&Writer,op:&str,clock:impl FnOnce()->u64)->Result<(),Error> {
        if token.boot!=self.boot {return Err(Error::Custody("stale host writer".into()));}
        self.journal.cancel_inputs_checked(&[AdmissionRef {session_id:token.session.clone(),id:op.into()}],
            |tx|check_writer(tx,token,clock()))
    }
    pub(crate) fn agent_gate_at(&self,writer:&Writer,open:bool,expected:u64,clock:impl FnOnce()->u64)->Result<serde_json::Value,Error> {
        if writer.boot!=self.boot {return Err(Error::Custody("stale agent gate writer".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result=super::lifecycle::set(&tx,writer,open,expected,clock())?;
        tx.commit()?;Ok(result)
    }
    pub(crate) fn agent_operations_at(&self,writer:&Writer,clock:impl FnOnce()->u64)->Result<Vec<String>,Error> {
        if writer.boot!=self.boot {return Err(Error::Custody("stale stop-agent writer".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Deferred)?;
        check_writer(&tx,writer,clock())?;
        let operations=super::lifecycle::operations(&tx,&writer.session)?;
        tx.commit()?;Ok(operations)
    }
    pub fn steer_at(&self,token:&Writer,operation:&str,steer:&str,text:&str,clock:impl FnOnce()->u64)
        ->Result<(i64,i64,bool),Error> {
        self.steer_origin_at(token,operation,steer,text,None,clock)
    }
    pub fn steer_origin_at(&self,token:&Writer,operation:&str,steer:&str,text:&str,origin:Option<&ox_host_wire::host::PromptOrigin>,clock:impl FnOnce()->u64)
        ->Result<(i64,i64,bool),Error> {
        self.steer_images_at(token,operation,steer,text,origin,&[],clock)
    }
    pub fn steer_images_at(&self,token:&Writer,operation:&str,steer:&str,text:&str,origin:Option<&ox_host_wire::host::PromptOrigin>,images:&[ox_host_wire::host::PromptImage],clock:impl FnOnce()->u64)
        ->Result<(i64,i64,bool),Error> {
        if token.boot!=self.boot {return Err(Error::Custody("stale host writer".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        check_writer(&tx,token,clock())?;
        super::lifecycle::ensure_open(&tx,&token.session)?;
        let queued=super::steering::queue_with_images(&tx,&token.session,operation,steer,text,origin,images)?;
        tx.commit()?;Ok(queued)
    }
    pub fn carry_steers(&self,session:&str,operation:&str)->Result<usize,Error> {
        super::steering::carry_undelivered(&*self.db()?,session,operation)
    }
    pub fn steer_depth(&self,session:&str,operation:&str)->Result<i64,Error> {
        super::steering::depth(&*self.db()?,session,operation)
    }
    pub(crate) fn link_peers_at(
        &mut self, left: &Writer, left_operation: &str, right: &Writer,
        right_operation: &str, linked: bool, expected_revision: u64,
        clock: impl FnOnce() -> u64,
    ) -> Result<serde_json::Value, Error> {
        let boot = self.boot.clone();
        let a = ox_host_wire::host::PeerRef { session: left.session.clone(), operation: left_operation.into() };
        let b = ox_host_wire::host::PeerRef { session: right.session.clone(), operation: right_operation.into() };
        self.journal.link_peers_checked(&boot, &a, &b, linked, expected_revision, |tx| {
            require_boot(tx, &boot)?;
            let now = clock();
            check_writer(tx, left, now)?;
            check_writer(tx, right, now)
        })
    }
    pub(crate) fn peer_at(
        &mut self, writer: &Writer, operation: &str,
        request: &ox_host_wire::host::PeerRequest, clock: impl FnOnce() -> u64,
    ) -> Result<serde_json::Value, Error> {
        let boot = self.boot.clone();
        let actor = ox_host_wire::host::PeerRef { session: writer.session.clone(), operation: operation.into() };
        self.journal.peer_operator_checked(&boot, &actor, request, |tx| {
            require_boot(tx, &boot)?;
            check_writer(tx, writer, clock())
        })
    }
    pub fn compaction_started(&self,session:&str,compaction:&str,reason:&str)->Result<(),Error> {
        let db=self.db()?;
        db.execute("INSERT INTO host_compactions(session_id,compaction_id,reason) VALUES(?1,?2,?3)",
            params![session,compaction,reason])?;
        Ok(())
    }
    pub fn compaction_finished(&self,session:&str,compaction:&str,revision:Option<i64>,
        compacted:usize,kept:usize,error:Option<&str>)->Result<(),Error> {
        let db=self.db()?;
        let closed=db.execute("UPDATE host_compactions SET finished=1,revision=?3,compacted=?4,kept=?5,error=?6
            WHERE session_id=?1 AND compaction_id=?2 AND finished=0",
            params![session,compaction,revision,integer(compacted as u64)?,integer(kept as u64)?,error])?;
        if closed!=1 {return Err(Error::Conflict("compaction was already closed or is not this session's".into()));}
        Ok(())
    }
    pub fn dispatch(&self,work:&Work)->Result<(),Error> {
        if work.boot!=self.boot {return Err(Error::Custody("invalid dispatch identity".into()));}
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::dispatch_in(&tx, work)?;
        tx.commit()?;
        Ok(())
    }
    pub(super) fn dispatch_in(tx: &rusqlite::Transaction<'_>, work: &Work) -> Result<(), Error> {
        require_boot(tx,&work.boot)?;
        let queued=tx.prepare_cached("SELECT seq,mode FROM admissions WHERE session_id=?1 AND id=?2 AND state='queued' AND execution_id IS NULL")?
            .query_row(params![work.session,work.operation],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?))).optional()?;
        let Some((seq,mode))=queued else {return Err(Error::Custody("dispatch admission is not queued".into()));};
        let unresolved:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM admissions a
            WHERE a.session_id=?1 AND a.id!=?2 AND a.state IN ('queued','running')
                AND (a.state='running' OR EXISTS(SELECT 1 FROM host_dispatches d WHERE d.session_id=a.session_id AND d.operation_id=a.id)))
            OR EXISTS(SELECT 1 FROM execution_outcomes e CROSS JOIN admissions a
                WHERE e.kind='uncertain' AND a.execution_id=e.operation_id AND a.session_id=?1 AND a.id!=?2
                    AND NOT EXISTS(SELECT 1 FROM host_events t WHERE t.session_id=a.session_id AND t.kind='turn_ended_with_host'
                        AND json_extract(t.reference,'$.operation')=a.id))")?
            .query_row(params![work.session,work.operation],|r|r.get(0))?;
        if unresolved {return Err(Error::Custody("session has unresolved prior dispatch custody".into()));}
        let batch=super::queue_batch::select(tx,&work.session,&work.operation,seq,&mode)?;
        let from_queue:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM admissions a
            JOIN host_dispatches d ON d.session_id=a.session_id AND d.operation_id=a.id
            WHERE a.session_id=?1 AND a.seq<?2)")?
            .query_row(params![work.session,seq],|r|r.get(0))?;
        tx.execute("INSERT INTO host_dispatches(session_id,operation_id,boot,generation,dispatch) VALUES(?1,?2,?3,?4,?5)",
            params![work.session,work.operation,work.boot,integer(work.generation)?,integer(work.dispatch)?])?;
        tx.prepare_cached("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,'admitted',?3)")?
            .execute(params![work.session,work.operation,serde_json::json!({"mode":mode,"from_queue":from_queue}).to_string()])?;
        tx.execute("INSERT INTO host_verification_pending(session_id,operation_id) VALUES(?1,?2)",params![work.session,work.operation])?;
        if batch.len()>1 {
            for (ordinal,member) in batch.iter().enumerate() {
                tx.execute("INSERT INTO host_admission_batch(session,leader,member,ordinal) VALUES(?1,?2,?3,?4)",params![work.session,work.operation,member,ordinal])?;
                if member!=&work.operation {
                    tx.execute("INSERT INTO host_dispatches(session_id,operation_id,boot,generation,dispatch) VALUES(?1,?2,?3,?4,?5)",params![work.session,member,work.boot,integer(work.generation)?,integer(work.dispatch)?])?;
                    tx.execute("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,'admitted',?3)",params![work.session,member,serde_json::json!({"mode":"follow_up","from_queue":true,"batchLeader":work.operation}).to_string()])?;
                }
            }
        }
        Ok(())
    }
    pub fn confirm_verification(&self,work:&Work)->Result<(),Error> {
        self.confirm_checked(work).map(|_|())
    }
    pub fn confirm_return(&self,work:&Work)->Result<serde_json::Value,Error> {
        self.confirm_checked(work)
    }
    fn confirm_checked(&self,work:&Work)->Result<serde_json::Value,Error> {
        let db=self.db()?;let tx=db.unchecked_transaction()?;
        require_boot(&tx,&self.boot)?;
        let valid:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM admissions a LEFT JOIN execution_outcomes e ON e.operation_id=a.execution_id
            WHERE a.session_id=?1 AND a.id=?2
            AND ((a.execution_id IS NULL AND a.state IN ('stopped','cancelled'))
                OR (EXISTS(SELECT 1 FROM operations o WHERE o.id=a.execution_id AND o.session_id=a.session_id)
                    AND ((a.state='completed' AND e.kind='completed')
                        OR (a.state='stopped' AND e.kind IN ('failed','cancelled','limited','panicked','interrupted'))))))")?
            .query_row(params![work.session,work.operation],|r|r.get(0))?;
        let quarantined:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2)")?
            .query_row(params![work.session,work.operation],|r|r.get(0))?;
        if work.boot!=self.boot || !valid || quarantined {return Err(Error::Custody("verified dispatch confirmation refused".into()));}
        let input=AdmissionRef {session_id:work.session.clone(),id:work.operation.clone()};
        let receipt=crate::journal::intake::receipt(&tx,&input)?;
        let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2)",
            params![work.session,work.operation],|r|r.get(0))?;
        if let (true, Some(execution)) = (pending, receipt["executionId"].as_str()) {
            let replay=Journal::replay_in(&tx,execution)?;
            if replay.unresolved() || replay.terminal.is_none()
                || replay.terminal==Some(ox_core::TerminalKind::Uncertain) {
                return Err(Error::Custody("host return requires verified definite terminal replay".into()));
            }
        }
        tx.commit()?;
        if pending {
            if let Err(error) = db.execute("DELETE FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2",
                params![work.session,work.operation]) {
                lib_diagnostic_output::line(format_args!("Host return verification marker could not be cleared: {error}"));
            }
        }
        Ok(receipt)
    }
    pub fn quarantine_verification(&self,work:&Work)->Result<(),Error> {
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        if work.boot!=self.boot {return Err(Error::Custody("verification quarantine Work mismatch".into()));}
        tx.execute("INSERT OR IGNORE INTO host_verification_quarantine(session_id,operation_id) VALUES(?1,?2)",
            params![work.session,work.operation])?;
        tx.commit()?;Ok(())
    }
    pub(super) fn unfinished_after_worker(&self,root:&std::path::Path,after:i64,limit:i64)->Result<Vec<Unfinished>,Error> {
        let db=self.db()?;
        let mut stmt=db.prepare_cached("SELECT a.seq,a.session_id,a.id,a.execution_id IS NOT NULL,
            CASE WHEN s.state IN ('yielded','returned') THEN a.execution_id END,s.revision,
            EXISTS(SELECT 1 FROM segment_events c WHERE c.operation_id=a.execution_id
                AND c.kind IN ('local_model_checkpoint','committed_checkpoint')),
            COALESCE(e.kind IN ('completed','failed','cancelled','limited','panicked','interrupted'),
                a.execution_id IS NULL AND a.state IN ('stopped','cancelled'))
            FROM admissions a JOIN host_dispatches d ON d.session_id=a.session_id AND d.operation_id=a.id
            JOIN host_incarnation h ON h.singleton=1
            LEFT JOIN execution_segments s ON s.operation_id=a.execution_id
            LEFT JOIN execution_outcomes e ON e.operation_id=a.execution_id
            LEFT JOIN host_unfinished_verification v ON v.session_id=a.session_id AND v.operation_id=a.id
            LEFT JOIN host_verification_quarantine q ON q.session_id=a.session_id AND q.operation_id=a.id
            WHERE a.seq>?1
            AND COALESCE((SELECT x.to_boot FROM execution_adoptions x WHERE x.execution_id=a.execution_id ORDER BY x.seq DESC LIMIT 1),d.boot)!=h.boot
            AND (a.state='running' OR (a.state='queued' AND a.execution_id IS NULL)
                OR v.operation_id IS NOT NULL OR q.operation_id IS NOT NULL OR e.kind='uncertain')
            AND NOT EXISTS(SELECT 1 FROM host_events t WHERE t.session_id=a.session_id AND t.kind='turn_ended_with_host'
                AND json_extract(t.reference,'$.operation')=a.id)
            AND NOT EXISTS(SELECT 1 FROM host_admission_batch b WHERE b.session=a.session_id AND b.member=a.id AND b.member!=b.leader)
            AND json_valid(a.payload) AND json_extract(a.payload,'$.config.root')=?2
            ORDER BY a.seq LIMIT ?3")?;
        let rows=stmt.query_map(params![after,root.to_string_lossy(),limit],|r|{
            let execution:Option<String>=r.get(4)?;let revision:Option<i64>=r.get(5)?;
            Ok(Unfinished {seq:r.get(0)?,session:r.get(1)?,operation:r.get(2)?,started:r.get(3)?,
                continuation:execution.zip(revision).map(|(id,revision)|(id,revision.max(0) as u64)),recovery_checkpoint:r.get(6)?,definite:r.get(7)?})
        })?.collect::<Result<Vec<_>,_>>()?;
        Ok(rows)
    }
    pub(super) fn settle_after_worker(&mut self,root:&std::path::Path,custody:&crate::execution_lease::ExecutionLease,row:&Unfinished)->Result<Vec<AdmissionRef>,Error> {
        let (session,operation)=(row.session.as_str(),row.operation.as_str());
        let members=super::queue_batch::inputs(&*self.db()?,session,operation)?;
        let mut children=Vec::new();
        if row.started {
            crate::session::Session::close_unknown_effects(root,session,&mut self.journal)?;
            self.journal.recover_session(custody)?;
            children=self.unstarted_children(session,operation)?;
            self.journal.reject_unclaimed(&children,"parent_turn_ended")?;
        } else {
            self.journal.reject_unclaimed(&members,"host_stopped_before_start")?;
        }
        self.record_turn_ended(session,operation,&members,row.started)?;
        Ok(children)
    }
    fn unstarted_children(&self,session:&str,operation:&str)->Result<Vec<AdmissionRef>,Error> {
        let db=self.db()?;
        let mut stmt=db.prepare("SELECT a.session_id,a.id FROM admissions p
            JOIN execution_children c ON c.parent_execution=p.execution_id JOIN admissions a ON a.session_id=c.child_session
            WHERE p.session_id=?1 AND p.id=?2 AND a.state='queued' AND a.execution_id IS NULL")?;
        let rows=stmt.query_map(params![session,operation],|r|Ok(AdmissionRef {session_id:r.get(0)?,id:r.get(1)?}))?
            .collect::<Result<Vec<_>,_>>()?;
        Ok(rows)
    }
    pub(super) fn children_unfinished(&self,session:&str,operation:&str)->Result<bool,Error> {
        Ok(self.db()?.query_row("SELECT EXISTS(SELECT 1 FROM admissions p
            JOIN execution_children c ON c.parent_execution=p.execution_id JOIN admissions a ON a.session_id=c.child_session
            WHERE p.session_id=?1 AND p.id=?2 AND (a.state IN ('queued','running')
                OR EXISTS(SELECT 1 FROM host_verification_pending v WHERE v.session_id=a.session_id AND v.operation_id=a.id)))",
            params![session,operation],|r|r.get(0))?)
    }
    pub(super) fn settle_returned_unknown(&mut self,root:&std::path::Path,work:&Work)->Result<(),Error> {
        if self.children_unfinished(&work.session,&work.operation)? {return Err(Error::Custody("a child of this turn is still under way".into()));}
        let members=super::queue_batch::inputs(&*self.db()?,&work.session,&work.operation)?;
        crate::session::Session::close_unknown_effects(root,&work.session,&mut self.journal)?;
        self.record_turn_ended(&work.session,&work.operation,&members,true)
    }
    fn record_turn_ended(&self,session:&str,operation:&str,members:&[AdmissionRef],started:bool)->Result<(),Error> {
        self.carry_steers(session,operation)?;
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        tx.execute("DELETE FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2",params![session,operation])?;
        let quarantine=tx.execute("DELETE FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2",params![session,operation])?;
        for member in members {
            tx.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'turn_ended_with_host',?2)",
                params![session,serde_json::json!({"operation":member.id,"started":started,"quarantine_lifted":quarantine>0}).to_string()])?;
        }
        tx.commit()?;Ok(())
    }
    pub fn prior_work(&self,session:&str,operation:&str)->Result<Work,Error> {
        let db=self.db()?;
        if let Some(work)=crate::journal::adoption::latest_work(&db,session,operation)? {return Ok(work);}
        let (boot,generation,dispatch):(String,u64,u64)=db.query_row("SELECT boot,generation,dispatch FROM host_dispatches
            WHERE session_id=?1 AND operation_id=?2 AND length(boot)<=128",params![session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        Ok(Work {boot,session:session.into(),operation:operation.into(),generation,dispatch})
    }
    pub fn reconcile_at(&self,work:&Work,writer:&Writer,mut clock:impl FnMut()->u64)->Result<serde_json::Value,Error> {
        if writer.session!=work.session {return Err(Error::Custody("reconciliation writer session mismatch".into()));}
        self.reconcile_checked(work,|tx|check_writer(tx,writer,clock()))
    }
    fn reconcile_checked(&self,work:&Work,mut authorize:impl FnMut(&Connection)->Result<(),Error>)->Result<serde_json::Value,Error> {
        if work.boot==self.boot || !super::runtime::identity(&work.session) || !super::runtime::identity(&work.operation) {
            return Err(Error::Custody("reconciliation requires exact prior-boot Work".into()));
        }
        let path=self.journal.database_path()?;
        let root=path.parent().ok_or_else(||Error::Custody("missing runtime root".into()))?;
        let _lease=crate::execution_lease::ExecutionLease::acquire(root,&work.session)?;
        let mut db=self.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_boot(&tx,&self.boot)?;
        authorize(&tx)?;
        if !crate::journal::adoption::dispatch_matches(&tx,work)? {return Err(Error::Custody("reconciliation dispatch lineage mismatch".into()));}
        let execution:Option<String>=tx.query_row("SELECT execution_id FROM admissions WHERE session_id=?1 AND id=?2",
            params![work.session,work.operation],|r|r.get(0))?;
        let execution=execution.ok_or_else(||Error::Custody("no execution exists to verify; nonexecution repair requires separate proof".into()))?;
        let replay=Journal::replay_in(&tx,&execution)?;
        if replay.unresolved() || replay.terminal.is_none() || replay.terminal==Some(ox_core::TerminalKind::Uncertain) {
            return Err(Error::Custody("reconciliation requires verified definite terminal".into()));
        }
        let input=AdmissionRef {session_id:work.session.clone(),id:work.operation.clone()};
        let receipt=crate::journal::intake::receipt(&tx,&input)?;
        authorize(&tx)?;
        let pending=tx.execute("DELETE FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2",params![work.session,work.operation])?;
        let quarantined=tx.execute("DELETE FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2",params![work.session,work.operation])?;
        if pending+quarantined>0 {
            tx.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'verification_reconciled',?2)",
                params![work.session,serde_json::json!({"operation":work.operation,"execution":execution,"reason":"verified_terminal"}).to_string()])?;
        }
        tx.commit()?;Ok(receipt)
    }
}

