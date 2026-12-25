use super::{owner::{Owner,Stored,Pin,PinKind},store::Store,worker::{Pool,Config,Job,Finished}};
use crate::{Error,journal::AdmissionRef};
use ox_host_wire::host::{Command,Failure,SubmitMode,Writer};
use serde_json::{Value,json};
use rusqlite::{params,OptionalExtension};
use std::collections::BTreeMap;
use std::time::Instant;

pub(super) fn failure(e:Error)->Failure {match e {
    Error::Transaction(error) if error.definite()=>Failure::Storage,
    Error::Custody(_)|Error::Deny(_)=>Failure::Unauthorized,
    Error::Conflict(_)=>Failure::Stale,
    Error::Budget(_)|Error::Limited=>Failure::Busy,
    Error::Usage(_)|Error::Model(_)=>Failure::Invalid,
    _=>Failure::Uncertain,
}}
pub(crate) fn identity(id:&str)->bool {!id.is_empty() && id.len()<=128 && !id.contains('/') && !id.chars().any(char::is_control) && id!="." && id!=".."}
fn hold(held:&mut BTreeMap<String,Held>,pass:u64,session:String,error:&str) {
    let entry=held.entry(session.clone()).or_insert(Held {error:String::new(),failures:0,pass});
    if entry.failures==0 || entry.pass!=pass {
        entry.failures=entry.failures.saturating_add(1);
        if entry.failures==1 {lib_diagnostic_output::line(format_args!("{}",json!({"type":"host_recovery_held","session":session,"error":error})));}
    }
    entry.error=error.to_owned();entry.pass=pass;
}
struct Held {error:String,failures:u32,pass:u64}
pub(crate) fn recovery_retryable(error:&Error)->bool {matches!(error,
    Error::Sqlite(rusqlite::Error::SqliteFailure(code,_)) if matches!(code.code,rusqlite::ErrorCode::DatabaseBusy|rusqlite::ErrorCode::DatabaseLocked)) || matches!(error,Error::Io(_))}

#[path="model_delegation.rs"]
mod model_delegation;

pub struct Runtime {
    model_delegation:model_delegation::Delegations,
    pool:Pool, ui_compactions:super::ui_compaction::Jobs,
    side_questions:super::side_questions::Jobs,
    warming:super::cache_warming::Roots,
    _checkpoint:std::sync::Arc<super::wal_maintenance::Checkpointer>,
    pub(super) store:Store, owner:Owner, config:Config, clock:Instant,
    remote_catalog_revision:u64,
    models:crate::models::Store,
    resident_mode:Option<ox_core::ResidentMode>,
    idle_exit:bool, idle_since:Option<Instant>,
    scan_after:i64,scan_at:Instant,stirred:Instant,recovery_offset:usize,
    recovery_issue:Option<(String,u32)>,
    recovery_held:BTreeMap<String,Held>,scan_pass:u64,work_held:BTreeMap<String,(String,u32)>,
    custody_held:BTreeMap<String,String>,
    progress:super::progress::Progress,
    control:super::control::Control,
    worker_pins:std::collections::BTreeMap<u64,(Pin,Option<Pin>)>,
    suspended:std::collections::VecDeque<(crate::journal::segment::Lease,std::sync::Arc<std::sync::atomic::AtomicBool>)>,
    adoption_escrow:Vec<std::sync::Arc<crate::execution_lease::ExecutionLease>>,
    quiesce_idle_since:Option<std::time::Instant>,
    settle_after:i64,
    settle_at:Instant,
    continuation_at:Instant,
}
impl Runtime {
    pub(super) fn remote_child_config(&self)->Config {self.config.clone()}
    pub(super) fn remote_child_committed(&mut self,admitted:Option<&crate::journal::AdmissionRef>,abort:Option<&crate::journal::AdmissionRef>)->Result<(),Error> {
        if admitted.is_some() || abort.is_some() {self.scan_at=Instant::now();}
        if let Some(input)=abort {
            let mut active=false;
            for (work,signal) in self.pool.controls().into_iter()
                .chain(self.suspended.iter().map(|(lease,signal)|(lease.work.clone(),signal.clone())))
                .chain(self.control.retained_controls()) {
                if work.session==input.session_id && work.operation==input.id {
                    signal.store(true,std::sync::atomic::Ordering::SeqCst);active=true;
                }
            }
            if !active && self.owner.tracks(&input.session_id,&input.id) {
                self.owner.cancel_queued(&input.session_id,&input.id)
                    .map_err(|error|Error::Custody(format!("committed remote cancellation owner mismatch: {error:?}")))?;
            }
        }
        Ok(())
    }
    pub(super) fn validate_open(config:&Config)->Result<(),Error> {
        if !config.root.is_absolute() {return Err(Error::Usage("host root must be absolute".into()));}
        config.validate()?;
        Ok(())
    }
    pub(super) fn open_store(root:&std::path::Path)->Result<Store,Error> {
        let store=Store::open(root)?;
        let db=store.db()?;
        let schema=db.unchecked_transaction()?;
        super::ui_settings::init(&schema)?;
        schema.execute_batch("CREATE TABLE IF NOT EXISTS host_model_delegation_operations(grant_key TEXT NOT NULL,operation TEXT NOT NULL,intent TEXT NOT NULL,receipt TEXT NOT NULL,PRIMARY KEY(grant_key,operation));
            CREATE TABLE IF NOT EXISTS host_model_delegation_grants(grant_key TEXT PRIMARY KEY,session_id TEXT NOT NULL)")?;
        super::ui_auth_policy::init(&schema)?;
        super::ui_transport::init(&schema)?;
        schema.commit()?;
        drop(db);
        crate::tape::load_snapshot_metadata(root,"__host_schema_init")?;
        crate::session::Session::canonical_cwd(root,"__host_schema_init")?;
        super::events::init_history(&*store.db()?)?;
        Ok(store)
    }
    pub(super) fn open(config:Config,workers:usize,store:Store)->Result<Self,Error> {
        Self::validate_open(&config)?;
        let model_delegation=model_delegation::Delegations::capture(&config.root)?;
        let models=crate::models::Store::current()?;
        let owner=Owner::new(store.boot().into()).map_err(|_|Error::Usage("invalid host boot".into()))?;
        let mut pool=Pool::new(workers)?;
        let history=crate::history_range::Store::open(store.journal.connection());
        let clock=Instant::now();let control=super::control::Control::with_history(store.boot().into(),clock,history);
        pool.bind_control(control.clone());
        let checkpoint=std::sync::Arc::new(super::wal_maintenance::Checkpointer::new(&config.root));
        let progress=super::progress::Progress::new(control.request_memory().quota(),std::sync::Arc::downgrade(&checkpoint))?;
        let resident_mode=super::residency::validated_profile(&*store.db()?)?.map(|(_,_,mode,_)|mode);
        let mut runtime=Self {_checkpoint:checkpoint,settle_after:0,settle_at:Instant::now(),continuation_at:Instant::now(),quiesce_idle_since:None,model_delegation,pool,store,owner,config,clock,remote_catalog_revision:0,models,resident_mode,idle_exit:false,idle_since:None,scan_after:0,scan_at:Instant::now(),stirred:Instant::now(),recovery_offset:0,recovery_issue:None,recovery_held:BTreeMap::new(),scan_pass:0,work_held:BTreeMap::new(),custody_held:BTreeMap::new(),progress,control,worker_pins:Default::default(),suspended:Default::default(),adoption_escrow:Vec::new(),ui_compactions:Default::default(),side_questions:Default::default(),warming:Default::default()};
        runtime.ui_compactions.bind_control(runtime.control.clone());
        if let Err(error)=crate::completion::FilePublisher::recover(&runtime.control,&runtime.config.root,runtime.store.journal.connection()) {
            runtime.control.retry_files();
            eprintln!("Public conversation recovery: {error}");
        }
        runtime.discover();
        runtime.publish_control();
        Ok(runtime)
    }
    pub fn boot(&self)->&str {self.store.boot()}
    fn defaults(&self)->serde_json::Value {json!({"provider":self.config.provider,"model":self.config.model,"thinking":self.config.thinking})}
    fn holds(&self,session:&str)->Result<bool,Failure> {
        let cwd=crate::session::Session::canonical_cwd_in(&mut *self.store.db().map_err(failure)?,session).map_err(failure)?;
        Ok(cwd.is_some())
    }
    fn taken_over(&mut self,session:String)->Result<String,Failure> {
        if self.holds(&session)? {return Ok(session);}
        let found=crate::session::Session::opened(&self.config.root,&session,&self.defaults()).map_err(failure)?.ok_or(Failure::Stale)?;
        if !self.holds(&found)? {return Err(Failure::Stale);}
        Ok(found)
    }
    fn now(&self)->u64 {self.clock.elapsed().as_millis().min(i64::MAX as u128) as u64}
    pub fn connect(&mut self)->Result<u64,Failure> {let result=self.owner.connect();if result.is_ok(){self.idle_since=None;}self.publish_control();result}
    pub fn disconnect(&mut self,c:u64)->Result<(),Failure> {
        self.warming.disconnect(c);
        self.model_delegation.forget_peer(c);
        self.control.disconnect(c);
        let result=self.owner.disconnect_persisted(c,|c|self.store.revoke_connection(c).map_err(failure));
        self.publish_control();result
    }
    fn writer(&mut self,c:u64,w:&Writer,now:u64)->Result<(),Failure> {
        if w.connection!=c {return Err(Failure::Unauthorized);}
        self.owner.authorize_at(w,now)
    }
    pub fn command(&mut self,c:u64,command:Command)->Result<Value,Failure> {
        self.control.prepare(c,&command);
        let result=self.command_inner(c,command);
        self.publish_control();result
    }
    fn fresh_readback(&self,mut receipt:Value)->Result<Value,Failure> {
        receipt["host_boot"]=json!(self.boot());receipt["host_pid"]=json!(std::process::id());
        receipt["host_start_identity"]=json!(super::process_identity::current().map_err(|_|Failure::Uncertain)?);
        receipt["session_generation"]=json!(receipt["session"].as_str().and_then(|s|self.owner.generation(s)).unwrap_or(0));
        Ok(receipt)
    }
    fn admit_input(&mut self,writer:&Writer,operation:&str,payload:&Value,mode:SubmitMode,now:u64,clock:impl FnMut()->u64)->Result<Value,Failure> {
        let encoded=payload.to_string();
        let mut receipt=None;
        self.owner.admit(writer,operation,encoded.len(),now,|w|{
            let (value,new)=self.store.admit_at(w,operation,payload,&encoded,mode,clock).map_err(failure)?;
            receipt=Some(value);Ok(if new {Stored::New}else{Stored::Replay})
        })?;
        receipt.ok_or(Failure::Uncertain)
    }
    fn accepted_submit_payload(&self,session:&str,operation:&str)->Result<Option<Value>,Error> {
        let prior:Option<String>=self.store.db()?.query_row(
            "SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],
            |row|row.get(0)).optional()?;
        Ok(prior.map(|raw|serde_json::from_str(&raw)).transpose()?)
    }
    fn admit_idle(&mut self,writer:&Writer,operation:&str,payload:&Value,config:&Config,mode:SubmitMode,
        now:u64,clock:impl FnMut()->u64)->Option<Result<Value,Failure>> {
        if mode!=SubmitMode::Prompt || !config.executor.is_in_process() || config.local_runtime.is_some()
            || config.graph.remote_leaf.is_some() || operation=="child" || payload.get("prompt_images").is_some()
            || self.recovery_held(&writer.session) || self.control.stopping() || self.control.quiescing()
            || !self.owner.has_pin_capacity() {return None;}
        let encoded=payload.to_string();
        let work=self.owner.reserve_idle(writer,operation)?;
        let mut reservation=self.pool.reserve(&work,config,self.store.journal.connection())?;
        let task=self.owner.pin(&work.session,work.generation,PinKind::Task).ok()?;
        let approval=if config.approval.is_some() {
            match self.owner.pin(&work.session,work.generation,PinKind::Approval) {
                Ok(pin)=>Some(pin),
                Err(_)=>{let _=self.owner.release_pin(&task);return None;}
            }
        }else{None};
        let control=self.control.clone();
        let mut result=None;
        let allowed=self.owner.admit(writer,operation,encoded.len(),now,|token| {
            let (journal,ready)=reservation.writer();
            let candidate=super::idle_start::Candidate {work:&work,config,control:&control,ready};
            let (receipt,new,started)=Store::accept_prompt(journal,self.store.boot(),token,operation,payload,&encoded,mode,clock,Some(candidate)).map_err(failure)?;
            result=Some((receipt,started));
            Ok(if new {Stored::New}else{Stored::Replay})
        });
        match (allowed,result) {
            (Ok(_),Some((receipt,Some(started))))=>{
                self.owner.assign_idle(&work);
                let execution=started.input().map(|input|input.operation.clone());
                let job=Job {work:work.clone(),config:config.clone(),text:payload["text"].as_str().unwrap().to_owned(),
                    emit:self.progress.emit(work.clone(),control.publication(&work.session)),dispatch_on_worker:false};
                self.worker_pins.insert(work.dispatch,(task,approval));
                if let Err(error)=reservation.start(job,started,control.clone()) {
                    if let Some(execution)=execution {
                        let confirmed=self.store.journal.finish_failed_start(&execution,&error)
                            .and_then(|_|self.store.confirm_verification(&work)).is_ok();
                        let _=self.owner.settle(&work,confirmed);
                    } else {self.owner.return_undelivered(&work);}
                    if let Some((task,approval))=self.worker_pins.remove(&work.dispatch) {let _=self.owner.release_work_pins(&task,approval.as_ref());}
                    let _=control.release_custody(&work);
                    return Some(self.store.journal.get_admission(&AdmissionRef {session_id:work.session,id:work.operation}).map_err(failure));
                }
                Some(Ok(receipt))
            }
            (outcome,receipt)=>{
                let _=self.owner.release_work_pins(&task,approval.as_ref());
                let _=control.release_custody(&work);
                Some(outcome.and_then(|_|receipt.map(|(value,_)|value).ok_or(Failure::Uncertain)))
            }
        }
    }
    fn command_inner(&mut self,c:u64,command:Command)->Result<Value,Failure> {
        if !self.owner.connected(c) {return Err(Failure::Unauthorized);}
        let (command,prompt_origin,prompt_images)=match command {
            Command::SubmitPromptImages{writer,prompt,images,mode}=>{
                super::ui_input::validate_prompt(&prompt,&writer.session,&images).map_err(failure)?;
                (Command::Submit{writer,operation:prompt.origin.message_id.clone(),text:prompt.text,mode},Some(prompt.origin),images)
            }
            Command::SubmitPrompt{writer,prompt,mode}=>{
                prompt.validate(&writer.session).map_err(|_|Failure::Invalid)?;
                (Command::Submit{writer,operation:prompt.origin.message_id.clone(),text:prompt.text,mode},Some(prompt.origin),Vec::new())
            }
            command=>(command,None,Vec::new()),
        };
        let now=self.now();
        let origin=self.clock;
        let clock=||origin.elapsed().as_millis().min(i64::MAX as u128) as u64;
        let held=match &command {
            Command::ResumeOperation {writer,..}=>self.recovery_held(&writer.session),
            Command::Compact {writer,session,..}|Command::StartCompaction {writer,session,..}|Command::NavigateSummary {writer,session,..}
                =>self.recovery_held(&writer.session) || self.recovery_held(session),
            _=>false,
        };
        if held {return Err(Failure::Busy);}
        if (self.control.quiescing() || self.recovery_issue.is_some()) && matches!(&command,
            Command::Submit {..}|Command::SubmitRemoteInbox {..}|Command::SubmitQueued {..}|Command::SubmitRole {..}|Command::SubmitBash {..}
            |Command::UserChildSpawn {..}|Command::UserChildSend {..}|Command::Compact {..}|Command::StartCompaction {..}|Command::NavigateSummary {..}|Command::ResumeOperation {..}) {
            return Err(Failure::Busy);
        }
        if matches!(&command,Command::Compact {..}|Command::StartCompaction {..}|Command::NavigateSummary {..}|Command::ResumeOperation {..})
            && !super::residency::dispatch_allowed(&*self.store.db().map_err(failure)?).map_err(failure)? {
            return Err(Failure::Busy);
        }
        if matches!(&command,Command::Submit {..}|Command::SubmitRemoteInbox {..}|Command::SubmitQueued {..}|Command::SubmitRole {..}|Command::UserChildSpawn {..}|Command::UserChildSend {..})
            && self.resident_mode==Some(ox_core::ResidentMode::Retired) {
            return Err(Failure::Unauthorized);
        }
        match command {
            Command::DelegateModels{writer}=>self.delegate_models(c,writer),
            Command::DelegatedModelSnapshot{token}=>self.delegated_model_snapshot(&token.0),
            Command::DelegatedModelSet{token,operation,expected,provider,model}=>self.delegated_model_set(&token.0,&operation,&expected,&provider,&model),
            Command::DelegatedModelOperation{token,operation}=>self.delegated_model_operation(&token.0,&operation),
            Command::PlacementManage{boot,request}=>{
                if boot!=self.boot() || self.control.stopping() {return Err(Failure::Stale);}
                match request {
                    ox_host_wire::remote_management::PlacementManagement::BootRequest{operation_id}=>
                        serde_json::to_value(super::portable::boot_request(&self.store,&self.config.root,&operation_id).map_err(failure)?).map_err(|_|Failure::Invalid),
                    ox_host_wire::remote_management::PlacementManagement::AcceptBoot{command,receipt}=>{
                        super::portable::accept_boot_claim(&self.store,&self.config.root,&command,receipt).map_err(failure)?;
                        self.scan_at=Instant::now();Ok(json!({"operation_id":command.operation_id,"state":"recorded"}))
                    },
                }
            },
            Command::RemoteChildManage{boot,request}=>{
                if boot!=self.boot() || self.control.stopping() || self.control.quiescing() {return Err(Failure::Stale);}
                use ox_host_wire::remote_management::ChildManagement;
                if matches!(&request,ChildManagement::Describe{}) {
                    let mut value=super::remote_target::describe(&self.config,&boot).map_err(failure)?;
                    value["catalog_revision"]=json!(ox_host_wire::remote::DecimalU64(self.remote_catalog_revision));
                    return Ok(value);
                }
                if let ChildManagement::SetCatalog{policy,..}=&request {
                    let next=self.remote_catalog_revision.saturating_add(1).min(i64::MAX as u64);
                    let mut config=self.config.clone();config.graph.remote=policy.clone();config.validate().map_err(failure)?;
                    self.config.graph.remote=policy.clone();self.remote_catalog_revision=next;
                    return Ok(json!({"schema":"ox.remote.child-catalog.v1","host_boot":boot,"revision":ox_host_wire::remote::DecimalU64(next),"scope":"next_admission_only"}));
                }
                let mut db=self.store.db().map_err(failure)?;
                match request {
                    ChildManagement::Describe{}=>unreachable!("observation returns before journal access"),
                    ChildManagement::SetCatalog{..}=>unreachable!("catalog preparation returns before journal access"),
                    ChildManagement::Workspace{path}=>serde_json::to_value(super::remote_target::workspace_info(&self.config,std::path::Path::new(&path)).map_err(failure)?).map_err(|_|Failure::Invalid),
                    ChildManagement::Grants{}=>serde_json::to_value(super::remote_target::grant_list(&db).map_err(failure)?).map_err(|_|Failure::Invalid),
                    ChildManagement::PutGrant{grant,workspace,thinking,system_prompt,proof_hash}=>{
                        let target=if matches!(&grant.schema,ox_host_wire::remote_child_execution::GrantSchema::V3(_)) {
                            crate::journal::remote::endpoint(&db).map_err(failure)?.ok_or(Failure::Stale)?
                        }else{crate::journal::remote::registered_endpoint(&db,&grant.placement.target).map_err(failure)?};
                        if target.host_boot!=boot {return Err(Failure::Stale);}
                        let spec=super::remote_target::GrantSpec{grant,workspace:workspace.into(),thinking,system_prompt};
                        super::remote_target::grant_put(&mut db,&self.config,&target,&spec,&proof_hash,super::remote::wall_time_ms().map_err(failure)?).map_err(failure)?;
                        Ok(json!({"grant_id":spec.grant.binding.grant_id,"revision":spec.grant.binding.revision,"state":"recorded"}))
                    },
                    ChildManagement::RevokeGrant{grant_id,revision}=>{
                        super::remote_target::grant_revoke(&mut db,&grant_id,revision.0).map_err(failure)?;
                        Ok(json!({"grant_id":grant_id,"revision":revision,"state":"revoked"}))
                    },
                }
            },
            Command::QuiesceHost {boot,request_id,grace_ms}=>{
                if boot!=self.boot() {return Err(Failure::Stale);}
                let permit=self.control.read_permit(c,None)?;
                let control=self.control.clone();
                let receipt=super::quiesce::begin(&mut *self.store.db().map_err(failure)?,&boot,&request_id,grace_ms,now,||permit.valid() && !control.stopping()).map_err(failure)?;
                self.control.request_quiesce(grace_ms);self.owner.begin_shutdown();Ok(receipt)
            },
            Command::GetResident {}=>super::residency::observation(&*self.store.db().map_err(failure)?).map_err(failure),
            Command::GetResidentExport {}=>super::resident_export::observation(&*self.store.db().map_err(failure)?).map_err(failure),
            Command::RemoteManage {boot,request}=>{
                if let ox_host_wire::remote_management::Management::QueueMessage {writer,..}=&request {
                    if !self.owner.accepting() {return Err(Failure::Busy);}
                    self.writer(c,writer,now)?;
                }
                let permit=self.control.read_permit(c,None)?;
                self.store.remote_manage(&boot,request,clock,super::remote::wall_time_ms,
                    ||permit.valid() && !self.control.stopping()).map_err(failure)
            },
            Command::RemoteTransport {..}=>Err(Failure::Busy),
            Command::EnrollResident {boot}=>{
                let result=self.store.resident_enroll(&boot);
                self.refresh_resident_mode().map_err(failure)?;
                result.map_err(failure)
            },
            Command::SetResidentMode {boot,mode,..}=>{
                if boot!=self.boot() {return Err(Failure::Stale);}
                if mode==ox_host_wire::host::ResidentMode::Retired
                    && (!self.pool.controls().is_empty() || !self.suspended.is_empty() || !self.adoption_escrow.is_empty()) {
                    return Err(Failure::Busy);
                }
                let result=self.store.resident_mode(&boot,mode);
                self.refresh_resident_mode().map_err(failure)?;
                result.map_err(failure)
            },
            Command::SessionCreateKeyed{key,request_digest,flavor,cwd,settings}=>{
                if !self.owner.accepting() {return Err(Failure::Busy);}
                let receipt=super::fresh::create(&mut *self.store.db().map_err(failure)?,self.boot(),&key,&request_digest,&flavor,&cwd,&settings).map_err(failure)?;
                self.fresh_readback(receipt)
            },
            Command::SessionCreateQuery{key,request_digest}=>{
                let receipt=super::fresh::query(&*self.store.db().map_err(failure)?,&key,&request_digest).map_err(failure)?;
                self.fresh_readback(receipt)
            },
            Command::RoleCatalog {writer}=>{
                self.writer(c,&writer,now)?;
                serde_json::to_value(super::roles::catalog(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)?).map_err(|_|Failure::Invalid)
            },
            Command::ChildRolePreview {writer,operation,role_id,task}=>{
                self.writer(c,&writer,now)?;
                crate::journal::children::preview_role(&*self.store.db().map_err(failure)?,&writer.session,&operation,&role_id,task).map_err(failure)
            },
            Command::RolePreview {writer,operation,text,role_id,overrides}=>{
                self.writer(c,&writer,now)?;
                if !identity(&operation) || text.is_empty() {return Err(Failure::Invalid);}
                let config=self.admitted_config(&writer.session).map_err(failure)?;
                let (config,role)=super::roles::preview(&*self.store.db().map_err(failure)?,&writer.session,&operation,&text,&config,&role_id,overrides).map_err(failure)?;
                Ok(json!({"placement":"new_root_only","operation":operation,"text":text,"selection":role.requested,"accepted":role.accepted,"settings":role.settings,"config":config}))
            },
            Command::SubmitRole {writer,operation,text,role,overrides}=>{
                self.writer(c,&writer,now)?;
                if text.is_empty() || !identity(&operation) {return Err(Failure::Invalid);}
                let config=self.admitted_config(&writer.session).map_err(failure)?;
                let payload=super::roles::payload(&*self.store.db().map_err(failure)?,&writer.session,&operation,&text,&config,role,overrides).map_err(failure)?;
                self.admit_input(&writer,&operation,&payload,SubmitMode::Prompt,now,clock)
            },
            Command::SubmitPrompt{..}|Command::SubmitPromptImages{..}=>Err(Failure::Invalid),
            Command::Manage {writer,expected_operation,action,..}=>{
                self.writer(c,&writer,now)?;
                use ox_host_wire::host::ManagementAction;
                let nested=match action {
                    ManagementAction::Input {prompt,mode}=>Command::SubmitPrompt {writer,prompt,mode},
                    ManagementAction::Cancel {}=>{
                        let operation=expected_operation.ok_or(Failure::Invalid)?;
                        Command::Cancel {writer,operation}
                    },
                    ManagementAction::CancelQueued {operation}=>Command::Cancel {writer,operation},
                    ManagementAction::Resume {execution,revision}=>Command::ResumeOperation {writer,operation:expected_operation.ok_or(Failure::Invalid)?,execution,revision},
                    ManagementAction::Close {gate_revision}=>Command::SetAgentOpen {writer,open:false,expected_revision:gate_revision},
                    ManagementAction::Approval {execution,call,approval,approve}=>Command::ReplyApproval {writer,execution,call,approval,approve},
                };
                self.command_inner(c,nested)
            },
            Command::StopHost {boot}=>self.control.stop_host(c,&boot),
            Command::GetHostInfo {refresh_models,auto_thinking}=>{
                let refreshed=refresh_models.then(||self.models.refresh_within(super::transport::MODEL_REFRESH));
                let (models,warnings)=self.models();
                let mut info=json!({"boot":self.boot(),"model":self.config.model,"provider":self.config.provider,"thinking":self.config.thinking,
                "models":models,"recentModels":self.models.recent(),"catalogWarnings":warnings,"model_refresh_v1":true,
                "approval_ui_v1":true,"ui_children_v1":true,"ui_child_mail_v1":true,"queue_restore_receipts_v1":true,
                "session_usage_v1":true,
                "common_ui":{"model_delegation":true,"version":1,"settings":true,"history":true,"archive":true,"sessions":true,"admissions":true,"approval":true,"queue":true,
                    "children":true,"resources":true,"auth_policy":true,"transport":true,"bash":true,"btw":true,"cache_warming":true,"language_servers":true,"rewind":true,"model_defaults":true,"human_input":true,"session_manage":true},
                "auth_context":crate::auth_context::host_value(),
                "supportedWorkerExecutors":if cfg!(target_os="macos"){vec!["in_process","subprocess"]}else{vec!["in_process"]},
                "autoRetryEnabled":self.config.auto_retry,"autoCompactionEnabled":self.config.auto_compact,"approval":self.config.approval,"worker_executor":self.config.executor.placed(),
                "approval_publication":self.store.approval_publication(),
                "recovery_issue":self.recovery_issue.as_ref().map(|(error,failures)|json!({"error":error,"failures":failures})),
                "recovery_held":self.recovery_held.iter().map(|(session,held)|json!({"session":session,"error":held.error,"failures":held.failures,"source":"pending_row"}))
                    .chain(self.work_held.iter().map(|(session,(error,failures))|json!({"session":session,"error":error,"failures":failures,"source":"returned_work"})))
                    .chain(self.custody_held.iter().map(|(session,reason)|json!({"session":session,"error":reason,"failures":1,"source":"custody"}))).take(32).collect::<Vec<_>>(),
                "recovery_held_total":self.recovery_held.len()+self.work_held.len()+self.custody_held.len(),
                "recovery_held_truncated":self.recovery_held.len()+self.work_held.len()+self.custody_held.len()>32,
                "observation_only":true});
                if let Some(report)=refreshed {info["catalogRefresh"]=report;}
                if auto_thinking {info["autoThinking"]=json!(crate::auto_thinking::available());}
                Ok(info)
            },
            Command::ResumeOperation {writer,operation,execution,revision}=>{
                self.writer(c,&writer,now)?;
                let operation=super::queue_batch::leader(&*self.store.db().map_err(failure)?,&writer.session,&operation).map_err(failure)?;
                super::lifecycle::ensure_open(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)?;
                self.resume_old(writer,operation,execution,revision)
            },
            Command::StopAgent {writer}=>{
                self.writer(c,&writer,now)?;
                self.warming.close(&writer.session);
                let operations=self.store.agent_operations_at(&writer,clock).map_err(failure)?;
                Ok(super::lifecycle::stop(&writer.session,operations,|operation|
                    self.command(c,Command::Cancel{writer:writer.clone(),operation})))
            },
            Command::SetAgentOpen {writer,open,expected_revision}=>{
                self.writer(c,&writer,now)?;
                let mut result=self.store.agent_gate_at(&writer,open,expected_revision,clock).map_err(failure)?;
                result["cancellation"]=if open {Value::Null}else {
                    match self.store.agent_operations_at(&writer,clock) {
                        Ok(operations)=>super::lifecycle::stop(&writer.session,operations,|operation|
                            self.command(c,Command::Cancel{writer:writer.clone(),operation})),
                        Err(error)=>json!({"ok":false,"failure":failure(error),"completion_confirmed":false}),
                    }
                };Ok(result)
            },
            Command::Hello {}=>{
                let [resident,active,pending,bytes,uncertain]=self.owner.counts();
                let pins=self.owner.pin_counts();
                Ok(json!({"boot":self.boot(),"connection":c,"version":1,
                    "request_buffer_reservations":self.control.request_memory().snapshot(),
                    "progress_buffer_reservations":self.progress.snapshot(),
                    "context_reservations":super::memory::context_snapshot(&self.control.context_memory()),
                    "resource_domains":self.control.resource_snapshot(),
                    "capabilities":ox_host_wire::host::CAPABILITIES,
                    "residency_pins":{"pending_write":pins[0],"task":pins[1],"approval":pins[2],"checkpoint":pins[3]},
                    "tool_containment":crate::tools::containment_capabilities(),
                    "residency":{"resident":resident,"active":active,"pending":pending,"pending_bytes":bytes,"uncertain":uncertain}}))
            },
            Command::Attach {session,search_path,environment}=>{
                if session.is_empty() || session.chars().any(char::is_control) {return Err(Failure::Invalid);}
                let session=self.taken_over(session)?;
                self.trim_idle();
                let generation=self.owner.activate(&session)?;
                self.owner.attach(c,&session,generation)?;
                if let Some(path)=search_path {
                    if let Err(error)=self.store.db().and_then(|db|super::search_path::keep(&db,&session,&path)) {
                        eprintln!("Search path of a terminal: {error}");
                    }
                }
                let limits=super::limits::keep(&*self.store.db().map_err(failure)?,&session,environment.as_ref()).map_err(failure)?;
                if let Some(environment)=environment {super::environment::keep(&session,environment);}
                Ok(json!({"session":session,"generation":generation,"limits":limits}))
            },
            Command::Detach {session}=>{
                self.owner.detach_persisted(c,&session,|c,s|self.store.revoke_attachment(c,s).map_err(failure))?;Ok(json!({}))
            },
            Command::AcquireWriter {session,ttl_ms}=>{
                let token=self.owner.acquire_persisted(c,&session,now,ttl_ms,|w,e|self.store.grant_at(w,e,clock).map_err(failure))?;
                Ok(json!({"writer":token,"ttl_ms":ttl_ms}))
            },
            Command::RenewWriter {writer,ttl_ms}=>{
                self.writer(c,&writer,now)?;
                self.owner.renew_persisted(&writer,now,ttl_ms,|w,e|self.store.renew_at(w,e,clock).map_err(failure))?;Ok(json!({"ttl_ms":ttl_ms}))
            },
            Command::ReleaseWriter {writer}=>{
                self.writer(c,&writer,now)?;
                self.owner.release_persisted(&writer,now,|w|self.store.release_at(w,clock).map_err(failure))?;
                self.warming.close(&writer.session);
                Ok(json!({}))
            },
            Command::SubmitBash {writer,operation,command,exclude_from_context}=>{
                self.writer(c,&writer,now)?;
                if !identity(&operation) {return Err(Failure::Invalid);}
                let db=self.store.db().map_err(failure)?;
                super::lifecycle::ensure_open(&db,&writer.session).map_err(failure)?;
                let request=super::human_bash::Request {command,exclude_from_context};
                super::human_bash::validate(&request).map_err(failure)?;
                let mut payload=json!({"text":request.command,"human_bash":request});
                drop(db);
                if let Some((receipt,_))=super::ui_children::input(&mut self.store.journal,&writer,&operation,&request.command,&payload,clock).map_err(failure)? {return Ok(receipt);}
                if let Some(accepted)=self.accepted_submit_payload(&writer.session,&operation).map_err(failure)? {
                    payload=accepted;
                } else {payload["config"]=json!(self.admitted_config(&writer.session).map_err(failure)?);}
                self.admit_input(&writer,&operation,&payload,SubmitMode::Prompt,now,clock)
            },
            Command::CancelHumanBash {writer,operation}=>{
                self.writer(c,&writer,now)?;
                super::human_bash::require_admission(&*self.store.db().map_err(failure)?,&writer.session,&operation).map_err(failure)?;
                self.command_inner(c,Command::Cancel {writer,operation})
            },
            Command::SubmitRemoteInbox {writer,operation,text,selection}=>{
                self.writer(c,&writer,now)?;
                if !self.owner.accepting() {return Err(Failure::Busy);}
                if !identity(&operation) || text.trim().is_empty() {
                    return Err(Failure::Invalid);
                }
                selection.validate().map_err(|_|Failure::Invalid)?;
                let mut payload=json!({"text":text,"remote_inbox_selection":selection});
                let accepted=self.accepted_submit_payload(&writer.session,&operation).map_err(failure)?;
                if let Some(accepted)=accepted {
                    payload=accepted;
                } else {payload["config"]=json!(self.admitted_config(&writer.session).map_err(failure)?);}
                let bytes=crate::bounded_json::measure(&payload,ox_host_wire::remote::MAX_REQUEST_BYTES).map_err(failure)?;
                let permit=self.control.read_permit(c,Some(&writer.session))?;
                let control=self.control.clone();let mut receipt=None;
                self.owner.admit(&writer,&operation,bytes,now,|w|{
                    let (r,new)=self.store.admit_remote_at(w,&operation,&payload,&selection,clock,super::remote::wall_time_ms,
                        ||permit.valid() && !control.stopping()).map_err(failure)?;
                    receipt=Some(r);Ok(if new {Stored::New}else{Stored::Replay})
                })?;
                receipt.ok_or(Failure::Uncertain)
            },
            Command::Submit {writer,operation,text,mode}=>{
                self.writer(c,&writer,now)?;
                self.warming.changed(&writer.session);
                super::lifecycle::ensure_open(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)?;
                if (text.is_empty() && prompt_images.is_empty()) || !identity(&operation) {return Err(Failure::Invalid);}
                let mut payload=json!({"text":text});
                if let Some(origin)=&prompt_origin {payload["prompt_origin"]=json!(origin);}
                if !prompt_images.is_empty() {payload["prompt_images"]=json!(prompt_images);}
                if mode==SubmitMode::Steer {
                    let target=self.owner.running_work(&writer.session).map(|w|w.operation.clone()).unwrap_or_default();
                    let (seq,queued,fresh)=self.store.steer_images_at(&writer,&target,&operation,&text,prompt_origin.as_ref(),&prompt_images,clock).map_err(failure)?;
                    return Ok(json!({"accepted":true,"mode":"steer","session":writer.session,"steer":operation,
                        "operation":if target.is_empty() {Value::Null} else {json!(target)},
                        "steer_seq":seq,"queued":queued,"durable":true,"replayed":!fresh}));
                }
                if let Some((receipt,_))=super::ui_children::input(&mut self.store.journal,&writer,&operation,&text,&payload,clock).map_err(failure)? {return Ok(receipt);}
                let accepted=self.accepted_submit_payload(&writer.session,&operation).map_err(failure)?;
                if let Some(accepted)=accepted {payload=accepted;}
                else {
                    let config=self.admitted_config(&writer.session).map_err(failure)?;
                    payload["config"]=json!(&config);
                    if let Some(receipt)=self.admit_idle(&writer,&operation,&payload,&config,mode,now,clock) {return receipt;}
                }
                self.admit_input(&writer,&operation,&payload,mode,now,clock)
            },
            Command::LinkPeers {left,left_operation,right,right_operation,linked,expected_revision}=>{
                if !self.owner.accepting() {return Err(Failure::Busy);}
                self.writer(c,&left,now)?;
                self.writer(c,&right,now)?;
                if !identity(&left_operation) || !identity(&right_operation) {
                    return Err(Failure::Invalid);
                }
                self.store.link_peers_at(&left,&left_operation,&right,&right_operation,
                    linked,expected_revision,clock).map_err(failure)
            },
            Command::Peer {writer,operation,request}=>{
                if !self.owner.accepting() {return Err(Failure::Busy);}
                self.writer(c,&writer,now)?;
                if !identity(&operation) {return Err(Failure::Invalid);}
                self.store.peer_at(&writer,&operation,&request,clock).map_err(failure)
            },
            Command::GetSessionSettings {session}=>{
                if !identity(&session) {return Err(Failure::Invalid);}
                let db=self.store.db().map_err(failure)?;
                let mut result=super::ui_settings::read(&db,&session,self.config.auto_retry,self.config.auto_compact).map_err(failure)?;
                let (provider,model,_)=self.session_model(&session).map_err(failure)?.unwrap_or_else(||(self.config.provider.clone(),self.config.model.clone(),self.config.thinking.clone()));
                let transport=super::ui_transport::read(&db,&session,&provider,&model).map_err(failure)?;
                if let (Some(result),Some(transport))=(result.as_object_mut(),transport.as_object()) {result.extend(transport.clone());}
                let queue=super::ui_queue::snapshot(&db,&session).map_err(failure)?;
                result["steeringMode"]=queue["steeringMode"].clone();
                result["followUpMode"]=queue["followUpMode"].clone();
                result["cacheWarming"]=self.warming.observation(&session);
                Ok(result)
            },
            Command::StartSideQuestion {writer,operation,question}=>{
                self.writer(c,&writer,now)?;
                let config = self.session_config(&writer.session).map_err(failure)?;
                self.side_questions.start(config,self.store.boot().to_owned(),writer.session,operation,question,
                    self.control.clone()).map_err(failure)
            },
            Command::SetCacheWarming {writer,mode,until_ms}=>{
                self.writer(c,&writer,now)?;
                Ok(self.warming.set(&writer.session,c,monolex_ai::prompt_cache::Warming::requested(&mode,until_ms)))
            },
            Command::LanguageServers {writer,action,server}=>{
                self.writer(c,&writer,now)?;
                let config=self.session_config(&writer.session).map_err(failure)?;
                let cwd=super::context::Stamp::capture(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)?.cwd;
                Ok(super::worker::with_config(&config,||crate::lsp::control(&action,server.as_deref(),&cwd)))
            },
            Command::GetSideQuestion {session,operation}=>{
                self.side_questions.status(&self.config,&session,&operation).map_err(failure)
            },
            Command::StartCompaction {writer,session,instructions}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if self.session_busy(&session).map_err(failure)? {return Err(Failure::Busy);}
                let config=self.admitted_config(&session).map_err(failure)?;
                self.ui_compactions.start(&self.store,config,session,instructions).map_err(failure)
            },
            Command::NavigateSummary {writer,session,at}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if self.session_busy(&session).map_err(failure)? {return Err(Failure::Busy);}
                let config=self.admitted_config(&session).map_err(failure)?;
                self.ui_compactions.start_navigation(&self.store,config,session,at).map_err(failure)
            },
            Command::GetCompaction {session,compaction}=>{
                self.ui_compactions.status(&self.store,&session,&compaction).map_err(failure)
            },
            Command::AbortCompaction {writer,session,compaction}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                self.ui_compactions.abort(&self.store,&session,&compaction).map_err(failure)
            },
            Command::UserChildSpawn {writer,parent_operation,key,task}=>{
                self.writer(c,&writer,now)?;
                if !self.owner.accepting() {return Err(Failure::Busy);}
                let current=self.session_config(&writer.session);
                super::ui_children::spawn(&mut self.store.journal,&writer,&parent_operation,&key,task,current,clock).map(|(receipt,_)|receipt).map_err(failure)
            },
            Command::UserChildSend {writer,child,operation,text}=>{
                self.writer(c,&writer,now)?;
                if !self.owner.accepting() {return Err(Failure::Busy);}
                super::ui_children::send(&mut self.store.journal,&writer,&child,&operation,&text,clock).map(|(receipt,_)|receipt).map_err(failure)
            },
            Command::UserChildList {writer,cursor}=>{
                self.writer(c,&writer,now)?;
                super::ui_children::list(&*self.store.db().map_err(failure)?,&writer,now,cursor.as_deref()).map_err(failure)
            },
            Command::ChildMailPost {writer,kind,message_id,text}=>{
                self.writer(c,&writer,now)?;
                super::ui_child_mail::post(&mut *self.store.db().map_err(failure)?,&writer,kind,&message_id,&text,clock).map_err(failure)
            },
            Command::ChildMailRead {writer,after,limit}=>{
                self.writer(c,&writer,now)?;
                super::ui_child_mail::read(&*self.store.db().map_err(failure)?,&writer,after,limit,now).map_err(failure)
            },
            Command::UserChildRead {writer,child,cursor}=>{
                self.writer(c,&writer,now)?;
                super::ui_children::read(&*self.store.db().map_err(failure)?,&writer,&child,now,cursor.as_deref(),super::ui_children::PAGE).map_err(failure)
            },
            Command::UserChildRoleEvidence {writer,child}=>{
                self.writer(c,&writer,now)?;
                super::ui_children::role_evidence(&*self.store.db().map_err(failure)?,&writer,&child,now).map_err(failure)
            },
            Command::UserChildGate {writer,child,open,..}=>{
                self.writer(c,&writer,now)?;
                let mut result=super::ui_children::gate(&mut *self.store.db().map_err(failure)?,&writer,&child,open,clock).map_err(failure)?;
                result["cancellation"]=if open {Value::Null}else {
                    match self.store.db().and_then(|db|super::lifecycle::operations(&db,&child)) {
                        Ok(operations)=>super::lifecycle::stop(&child,operations,|operation|
                            self.command_inner(c,Command::UserChildCancel{writer:writer.clone(),child:child.clone(),operation})),
                        Err(error)=>json!({"error":error.to_string(),"terminal_confirmation_requires_readback":true}),
                    }
                };
                Ok(result)
            },
            Command::UserChildCancel {writer,child,operation}=>{
                self.writer(c,&writer,now)?;
                super::ui_children::authorize(&*self.store.db().map_err(failure)?,&writer,&child,now).map_err(failure)?;
                let operation=super::queue_batch::leader(&*self.store.db().map_err(failure)?,&child,&operation).map_err(failure)?;
                if let Some(work)=self.owner.work(&child,&operation) {
                    let abort=self.control.abort_handle(work).ok_or(Failure::Uncertain)?;
                    abort.store(true,std::sync::atomic::Ordering::SeqCst);
                    return Ok(json!({"signal_sent":true,"durable":false}));
                }
                if !self.owner.queued_cancellable(&child,&operation) {
                    return self.store.journal.get_admission(&AdmissionRef{session_id:child,id:operation}).map_err(failure);
                }
                if let Err(error)=super::ui_children::cancel_queued(&mut self.store.journal,&writer,&child,&operation,clock) {
                    let error=failure(error);
                    if error==Failure::Uncertain {let _=self.owner.quarantine_queued(&child,&operation);}
                    return Err(error);
                }
                if self.owner.tracks(&child,&operation) {self.owner.cancel_queued(&child,&operation)?;}
                self.store.journal.get_admission(&AdmissionRef{session_id:child,id:operation}).map_err(failure)
            },
            Command::SetSessionTransport {writer,transport,http_idle_timeout_ms}=>{
                self.writer(c,&writer,now)?;
                let db=self.store.db().map_err(failure)?;
                let (provider,model,_)=self.session_model(&writer.session).map_err(failure)?.unwrap_or_else(||(self.config.provider.clone(),self.config.model.clone(),self.config.thinking.clone()));
                super::ui_transport::set(&db,&writer.session,transport,http_idle_timeout_ms,&provider,&model).map_err(failure)?;
                super::ui_transport::read(&db,&writer.session,&provider,&model).map_err(failure)
            },
            Command::GetAuthPolicy {session}=>{
                Ok(json!(super::ui_auth_policy::read(&*self.store.db().map_err(failure)?,&session).map_err(failure)?))
            },
            Command::GetDelegationPolicy {session}=>{
                if !identity(&session) {return Err(Failure::Invalid);}
                super::delegation_settings::observation(&*self.store.db().map_err(failure)?,&session,&self.config.delegation).map_err(failure)
            },
            Command::SetDelegationPolicy {writer,session,policy}=>{
                if !identity(&session) {return Err(Failure::Invalid);}
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                policy.validate().map_err(|_|Failure::Invalid)?;
                let mut db=self.store.db().map_err(failure)?;
                let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|error|failure(error.into()))?;
                super::store::check_writer(&tx,&writer,clock()).map_err(failure)?;
                super::delegation_settings::write(&tx,&session,&policy).map_err(failure)?;
                tx.commit().map_err(|error|failure(error.into()))?;
                let mut receipt=super::delegation_settings::observation(&db,&session,&self.config.delegation).map_err(failure)?;
                receipt["updated"]=json!(true);receipt["observation_only"]=json!(false);
                Ok(receipt)
            },
            Command::GetToolCapabilities {session,operation}=>{
                if !identity(&session) || operation.as_ref().is_some_and(|id|!identity(id)) {return Err(Failure::Invalid);}
                super::delegation_settings::capabilities(&*self.store.db().map_err(failure)?,&session,operation.as_deref(),&self.config).map_err(failure)
            },
            Command::GetModelDefaults {..}=>{
                Ok(json!({"savedDefaults":super::ui_defaults::read(&self.models)}))
            },
            Command::SetModelDefaults {writer,change}=>{
                self.writer(c,&writer,now)?;
                let change=super::ui_defaults::parse(&change).map_err(failure)?;
                let mut db=self.store.db().map_err(failure)?;
                let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e|failure(e.into()))?;
                super::store::check_writer(&tx,&writer,clock()).map_err(failure)?;
                let result=match super::ui_defaults::save(&self.models,&change) {
                    Ok(result)=>result,
                    Err(error)=>return Ok(json!({"accepted":false,"refusal":error.to_string()})),
                };
                tx.commit().map_err(|e|failure(e.into()))?;
                Ok(result)
            },
            Command::SelectSessionModel {writer,session,provider,model}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                let current=self.session_model(&session).map_err(failure)?.map_or_else(||self.config.thinking.clone(),|(_,_,thinking)|thinking);
                let mut thinking=super::ui_defaults::select_thinking(&self.models,&provider,&model,&current).map_err(failure)?;
                if self.session_config(&session).map_err(failure)?.auto_thinking && self.automatic_level(&session,&provider,&model).map_err(failure)?.is_ok() {
                    thinking="auto".into();
                }
                self.command_inner(c,Command::SetSessionModel {writer,session,provider:Some(provider),model,thinking})
            },
            Command::SetAuthPolicy {writer,account_policy,dispatch_policy,pin_current}=>{
                self.writer(c,&writer,now)?;
                let provider=self.session_model(&writer.session).map_err(failure)?.map_or_else(||self.config.provider.clone(),|(provider,_,_)|provider);
                let mut db=self.store.db().map_err(failure)?;
                let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e|failure(e.into()))?;
                super::store::check_writer(&tx,&writer,clock()).map_err(failure)?;
                let result=super::ui_auth_policy::update(&tx,&writer.session,&provider,account_policy,dispatch_policy,pin_current).map_err(failure)?;
                tx.commit().map_err(|e|failure(e.into()))?;
                Ok(result)
            },
            Command::GetQueue {session}=>{
                super::ui_queue::snapshot(&*self.store.db().map_err(failure)?,&session).map_err(failure)
            },
            Command::SetProjectTrust {writer,choice}=>{
                self.writer(c,&writer,now)?;
                super::ui_resources::set_trust(&*self.store.db().map_err(failure)?,&writer.session,&choice).map_err(failure)
            },
            Command::GetResources {session}=>{
                super::ui_resources::catalog(&*self.store.db().map_err(failure)?,&session).map_err(failure)
            },
            Command::RenameInactiveSession {writer,session,name}=>{
                self.writer(c,&writer,now)?;
                let session=self.taken_over(session)?;
                self.change_session(&session,"name",json!(name))?;
                Ok(json!({"sessionId":session,"name":name.trim(),"renamed":true,"currentSession":writer.session==session}))
            },
            Command::ArchiveInactiveSession {writer,session}=>{
                self.writer(c,&writer,now)?;
                let session=self.taken_over(session)?;
                self.change_session(&session,"archive",json!({"at":crate::session::iso_now(),"bySession":writer.session,"boot":writer.boot}))?;
                Ok(json!({"sessionId":session,"archived":true,"deleted":false,"message":"Session archived; history and effects retained for audit"}))
            },
            Command::SetQueueMode {writer,queue,mode}=>{
                self.writer(c,&writer,now)?;
                let db=self.store.db().map_err(failure)?;
                super::ui_queue::set_mode(&db,&writer.session,&queue,&mode).map_err(failure)?;
                super::ui_queue::snapshot(&db,&writer.session).map_err(failure)
            },
            Command::SubmitQueued {writer}=>{
                self.writer(c,&writer,now)?;
                super::ui_queue::snapshot(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)
            },
            Command::ClearQueue {writer}=>{
                self.writer(c,&writer,now)?;
                let candidates=super::ui_queue::restore_candidates(&*self.store.db().map_err(failure)?,&writer.session).map_err(failure)?;
                let queued=candidates["followUp"].as_array().expect("typed candidates");
                let mut cancellations=Vec::new();
                let mut cleared_follow=Vec::new();
                for candidate in queued {
                    let operation=candidate["id"].as_str().expect("native identity").to_owned();
                    let result=self.command_inner(c,Command::Cancel {writer:writer.clone(),operation:operation.clone()});
                    cancellations.push(match result {
                        Ok(receipt)=>{
                            if receipt["state"]=="cancelled" && receipt["executionId"].is_null(){cleared_follow.push(candidate.clone());}
                            json!({"operation":operation,"success":true,"receipt":receipt})
                        },
                        Err(error)=>json!({"operation":operation,"success":false,"error":format!("{error:?}")}),
                    });
                }
                let steers=candidates["steering"].as_array().expect("typed candidates");
                let cleared_steer=match self.writer(c,&writer,self.now()) {
                    Ok(())=>self.store.db().map_err(failure).and_then(|mut db|
                        super::ui_queue::clear_selected_steers(&mut db,&writer.session,steers).map_err(failure)),
                    Err(error)=>Err(error),
                };
                let (cleared_steer,steer_error)=match cleared_steer {Ok(rows)=>(rows,None),Err(error)=>(Vec::new(),Some(format!("{error:?}")))};
                let mut result=self.store.db().map_err(failure).and_then(|db|super::ui_queue::snapshot(&db,&writer.session).map_err(failure))
                    .unwrap_or_else(|error|json!({"snapshotError":format!("{error:?}")}));
                result["cancellations"]=json!(cancellations);result["steersDropped"]=json!(cleared_steer.len());
                if let Some(error)=steer_error {result["steeringRetained"]=json!(error);}
                result["clearedEntries"]=json!({"steering":cleared_steer,"followUp":cleared_follow});
                result["more"]=candidates["more"].clone();
                Ok(result)
            },
            Command::ListOperations {session,after,limit}=>{
                super::reader::operations(&mut *self.store.db().map_err(failure)?,&session,after.as_deref(),limit).map_err(failure)
            },
            Command::CloneSession {writer,session,target,at,before,share_cache}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session)||!identity(&target) {return Err(Failure::Invalid);}
                if at.as_deref().is_some_and(|at| at.is_empty() || at.len()>256 || at.chars().any(char::is_control))
                    || (before && at.is_none()) {
                    return Err(Failure::Invalid);
                }
                let head=at.as_deref().map(|at|(at,before));
                let share_cache=share_cache.unwrap_or(at.is_some());
                let Some(shared) = crate::session::Session::clone_history(&self.config.root,&session,&target,head,share_cache).map_err(failure)? else {
                    return Ok(json!({"accepted":false,"session":session,"refusal":"unknown_node"}));
                };
                Ok(json!({"session":target,"accepted":true,"cacheShared":shared}))
            },
            Command::ImportSession {writer,target,input_path,cwd}=>{
                self.writer(c,&writer,now)?;
                if !self.owner.accepting() {return Err(Failure::Busy);}
                if !identity(&target) {return Err(Failure::Invalid);}
                crate::session::Session::import_history(&self.config.root,&target,std::path::Path::new(&input_path),cwd.as_deref(),&self.defaults()).map_err(failure)
            },
            Command::SetEntryLabel {writer,session,entry,label}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) {return Err(Failure::Invalid);}
                self.change_session(&session,&format!("label {entry}"),json!(label))?;
                Ok(json!({"entryId":entry,"label":label}))
            },
            Command::RewindSession {writer,session,turn}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) {return Err(Failure::Invalid);}
                if self.session_busy(&session).map_err(failure)? {return Err(Failure::Busy);}
                crate::session::Session::rewind_history(&self.config.root,&session,turn).map_err(failure)
            },
            Command::SetSessionName {writer,session,name}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) {return Err(Failure::Invalid);}
                self.change_session(&session,"name",json!(name))?;
                Ok(json!({"accepted":true,"name":name.trim()}))
            },
            Command::SetSessionSettings {writer,session,auto_retry,auto_compact}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) || (auto_retry.is_none() && auto_compact.is_none()) {return Err(Failure::Invalid);}
                let db=self.store.db().map_err(failure)?;
                super::ui_settings::write(&db,&session,auto_retry,auto_compact).map_err(failure)?;
                super::ui_settings::read(&db,&session,self.config.auto_retry,self.config.auto_compact).map_err(failure)
            },
            Command::SetSessionModel {writer,session,model,thinking,provider}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) || model.is_empty() {return Err(Failure::Invalid);}
                let provider=match provider {
                    Some(named)=>named,
                    None=>self.session_model(&session).map_err(failure)?
                        .map_or_else(||self.config.provider.clone(),|(provider,_,_)|provider),
                };
                let auto=thinking=="auto";
                let thinking=if auto {
                    match self.automatic_level(&session,&provider,&model).map_err(failure)? {
                        Ok(level)=>level,Err(why)=>return Ok(json!({"accepted":false,"session":session,"refusal":why})),
                    }
                } else {crate::rpc::parse_thinking_level(&thinking).map_err(|_|Failure::Invalid)?};
                super::ui_auth_policy::read(&*self.store.db().map_err(failure)?,&session).map_err(failure)?
                    .validate_provider(&provider).map_err(failure)?;
                if self.config.local_runtime.is_some() && provider==self.config.provider && model==self.config.model && thinking!="off" {
                    return Ok(json!({"accepted":false,"session":session,"refusal":"unsupported_thinking"}));
                }
                self.models.chose(&provider,&model);
                self.warming.close(&session);
                if self.session_busy(&session).map_err(failure)? || self.control.stopping() || self.control.quiescing() {
                    return self.hold_session_model(&session,&provider,&model,&thinking,auto);
                }
                let revision=self.write_session_model(&session,&provider,&model,&thinking,auto).map_err(failure)?;
                Ok(json!({"provider":provider,"model":model,"thinking":thinking,"auto":auto,"revision":revision}))
            },
            Command::Compact {writer,session,instructions}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) {return Err(Failure::Invalid);}
                if instructions.as_ref().is_some_and(|focus|focus.is_empty()) {
                    return Err(Failure::Invalid);
                }
                if self.session_busy(&session).map_err(failure)? {
                    return Ok(json!({"accepted":false,"session":session,"refusal":"busy"}));
                }
                self.compact(&session,instructions.as_deref())
            },
            Command::Fork {writer,session,at,before}=>{
                self.writer(c,&writer,now)?;
                if writer.session!=session {return Err(Failure::Unauthorized);}
                if !identity(&session) || at.is_empty() || at.len()>256 || at.chars().any(char::is_control) {
                    return Err(Failure::Invalid);
                }
                if self.session_busy(&session).map_err(failure)? {
                    return Ok(json!({"accepted":false,"session":session,"refusal":"busy"}));
                }
                match crate::session::Session::fork_at(&self.config.root,&session,&at,before).map_err(failure)? {
                    Some((revision,leaf))=>Ok(json!({"accepted":true,"session":session,"revision":revision,"leaf":leaf})),
                    None=>Ok(json!({"accepted":false,"session":session,"refusal":"unknown_node"})),
                }
            },
            Command::GetOperation {session,operation,include_completion_message}=>{
                self.store.operation(&AdmissionRef {session_id:session,id:operation},include_completion_message).map_err(failure)
            },
            Command::GetArtifacts {session,operation,call}=>{
                super::reader::artifacts(&*self.store.db().map_err(failure)?,&session,&operation,&call).map_err(failure)
            },
            Command::GetApproval {session,execution,call}=>{
                let mut result=crate::journal::approval::observation(&*self.store.db().map_err(failure)?,&session,&execution,&call).map_err(failure)?;
                result["observed_ms"]=json!(now);
                result["boot"]=json!(self.boot());
                Ok(result)
            },
            Command::GetQuestion {session,execution,call}=>{
                let mut result=crate::journal::questions::observation(&*self.store.db().map_err(failure)?,&session,&execution,&call,now).map_err(failure)?;
                result["boot"]=json!(self.boot());
                Ok(result)
            },
            Command::ReplyQuestion {writer,execution,call,request,response}=>{
                self.writer(c,&writer,now)?;
                let control=self.control.clone();
                self.store.journal.reply_question_checked(c,&writer,&execution,&call,&request,&response,clock,|work,operator,generation| {
                    match control.question_writer(work,operator,generation) {
                        Ok(current) if current==writer=>Ok(()),
                        _=>Err(Error::Deny("human question control authority unavailable or revoked".into())),
                    }
                }).map_err(failure)
            },
            Command::ReplyApproval {writer,execution,call,approval,approve}=>{
                self.writer(c,&writer,now)?;
                let control=self.control.clone();
                let verdict=self.store.journal.reply_approval_checked(c,&writer,&execution,&call,&approval,approve,clock,|work| {
                    match control.approval_writer(work) {
                        Ok(current) if current==writer=>Ok(()),
                        _=>Err(Error::Deny("approval control authority unavailable or revoked".into())),
                    }
                }).map_err(failure)?;
                let decision=match verdict {
                    ox_core::ApprovalVerdict::Approved=>"approved",
                    ox_core::ApprovalVerdict::Denied=>"denied",
                    ox_core::ApprovalVerdict::Expired=>"expired",
                    _=>return Err(Failure::Uncertain),
                };
                Ok(json!({"approval":approval,"recorded_decision":decision,"durable":true,"consumed":false}))
            },
            Command::ReconcileTerminal {writer,operation}=>{
                self.writer(c,&writer,now)?;
                let operation=super::queue_batch::leader(&*self.store.db().map_err(failure)?,&writer.session,&operation).map_err(failure)?;
                if !identity(&operation) {return Err(Failure::Invalid);}
                self.owner.reconciliation_ready(&writer.session,&operation)?;
                let work=self.store.prior_work(&writer.session,&operation).map_err(failure)?;
                let receipt=self.store.reconcile_at(&work,&writer,clock).map_err(failure)?;
                if let Err(error)=self.owner.reconciled_terminal(&writer.session,&operation) {
                    self.hold_custody(&writer.session,"reconciled operation still owned");return Err(error);
                }
                Ok(receipt)
            },
            Command::Cancel {writer,operation}=>{
                self.writer(c,&writer,now)?;
                let operation=super::queue_batch::leader(&*self.store.db().map_err(failure)?,&writer.session,&operation).map_err(failure)?;
                if let Some(work)=self.owner.work(&writer.session,&operation) {
                    let abort=self.control.abort_handle(work).ok_or(Failure::Uncertain)?;
                    abort.store(true,std::sync::atomic::Ordering::SeqCst);
                    let durable=self.resident_mode.is_some() && self.store.journal.cancel_local_retry(work).map_err(failure)?;
                    let carried=self.store.carry_steers(&writer.session,&operation).unwrap_or(0);
                    return Ok(json!({"signal_sent":true,"durable":durable,"steers_carried":carried}));
                }
                let input=AdmissionRef {session_id:writer.session.clone(),id:operation.clone()};
                if !self.owner.queued_cancellable(&writer.session,&operation) {
                    return self.store.journal.get_admission(&input).map_err(failure);
                }
                if let Err(error)=self.store.cancel_at(&writer,&operation,clock) {
                    let error=failure(error);
                    if error==Failure::Uncertain {
                        let _=self.owner.quarantine_queued(&writer.session,&operation);
                    }
                    return Err(error);
                }
                if self.owner.tracks(&writer.session,&operation) {self.owner.cancel_queued(&writer.session,&operation)?;}
                self.store.journal.get_admission(&input).map_err(failure)
            },
            Command::GetManagement {session,cursor,approvals_only}=>super::management::detail(&*self.store.db().map_err(failure)?,&session,cursor.as_deref(),approvals_only==Some(true)).map_err(failure),
            Command::SessionList {after,limit}=>{
                let db=self.store.db().map_err(failure)?;
                super::reader::catalog(&db,after,limit).map_err(failure)
            },
            Command::OlderSessions {after,limit}=>{
                super::management::older(&*self.store.db().map_err(failure)?,after,limit).map_err(failure)
            },
            Command::SessionCreate {cwd}=>{
                if !self.owner.accepting() {return Err(Failure::Busy);}
                let cwd=ox_native::canonicalize(&cwd).map_err(|_|Failure::Invalid)?;
                if !cwd.is_dir() {return Err(Failure::Invalid);}
                let id=uuid::Uuid::new_v4().to_string();let timestamp=crate::session::iso_now();
                let (provider,model,thinking)=super::ui_defaults::fresh_model(&self.models,&self.config).map_err(failure)?;
                let metadata=json!({"schema":crate::SCHEMA,"id":id,"created_at":timestamp,"updated_at":timestamp,
                    "title":"","provider":provider,"model":model,"thinking":thinking,"messages":[]});
                crate::session::Session::create_empty(&mut *self.store.db().map_err(failure)?,&id,&metadata.to_string(),&cwd.to_string_lossy())
                    .map_err(failure)?;
                if super::ui_defaults::starts_automatically(&self.models,&provider,&model,&thinking) {
                    super::ui_settings::think_automatically(&*self.store.db().map_err(failure)?,&id,true).map_err(failure)?;
                }
                Ok(json!({"session":id,"cwd":cwd}))
            },
            Command::GetGraph {session,operation,after,limit}=>{
                super::graph::page(&*self.store.db().map_err(failure)?,&session,&operation,after,limit).map_err(failure)
            },
            Command::GetSnapshot {session,counts}=>{
                self.store.snapshot(&session,counts).map_err(failure)
            },
            Command::GetHistory {session,after,limit,offset,lz4,..}=>{
                crate::session::Session::history_page_in(&mut *self.store.db().map_err(failure)?,&session,after,usize::from(limit.min(32)),offset,lz4).map_err(failure)
            },
            Command::GetSessionUsage {session,after}=>{
                crate::journal::Journal::session_usage(&*self.store.db().map_err(failure)?,&session,after).map_err(failure)
            },
            Command::GetEvents {session,after}|Command::Subscribe {session,after}=>{
                self.store.events(&session,after).map_err(failure)
            },
        }
    }
    fn models(&self)->(Value,Vec<String>) {
        let (available,warnings)=self.models.listed();
        let mut companies=std::collections::BTreeMap::new();
        let mut rows:Vec<Value>=available.into_iter().map(|model| {
            let (company,server,billing)=companies.entry(model.provider.clone()).or_insert_with(||(monolex_auth::stored_label(&model.provider),
                monolex_auth::server(&model.provider),monolex_auth::probe_for_request(&model.provider).ok().flatten().map(|auth|auth.presentation().billing)));
            let mut row=json!({"id":model.id,"provider":model.provider,"name":model.name,"company":company,
                "thinking":model.thinking_levels,"defaultThinking":model.default_thinking});
            if let Some(window)=model.context_window.filter(|window|*window>0) {row["contextWindow"]=json!(window);}
            if model.catalog_unverified {row["catalogUnverified"]=json!(true);}
            if model.public_catalog {row["publicCatalog"]=json!(true);}
            if let Some(source)=&model.window_source {row["windowSource"]=json!(source);}
            let known=monolex_ai::providers::catalog::catalog_model(&model.provider,&model.id).ok().flatten();
            if let Some(known)=&known {
                row["input"]=json!(known.input);
                if let Some(tools)=known.tools {row["tools"]=json!(tools);}
            }
            let price=match (server,billing,known) {
                (Some(server),_,_)=>monolex_ai::model_store::server::price(server,&model.id),
                (None,Some(monolex_auth::BillingKind::AccountIncluded),_)=>Some(json!({"state":"included"})),
                (None,Some(monolex_auth::BillingKind::Metered),Some(known))=>monolex_ai::model_store::server::cost(&known),
                _=>None,
            };
            if let Some(price)=price {row["price"]=price;}
            row
        }).collect();
        if !rows.iter().any(|row|row["provider"]==self.config.provider.as_str() && row["id"]==self.config.model.as_str()) {
            let (thinking,default)=if self.config.local_runtime.is_some() {(vec!["off".to_owned()],"off".to_owned())}else{match crate::catalog_thinking(&self.config.provider,&self.config.model) {
                Ok(Some(catalog))=>(catalog.supported_thinking_levels,catalog.default_thinking),
                _=>(crate::rpc::THINKING_LEVELS.iter().map(|level|(*level).to_owned()).collect(),"off".into()),
            }};
            let mut row=json!({"id":self.config.model,"provider":self.config.provider,"name":self.config.model,
                "thinking":thinking,"defaultThinking":default});
            if let Some(local)=&self.config.local_runtime {
                row["contextWindow"]=json!(local.context_window);
                row["windowSource"]=json!("Configured limit");
            }
            else if !self.models.signed_in(&self.config.provider) {row["signedIn"]=json!(false);}
            rows.insert(0,row);
        }
        (Value::from(rows),warnings)
    }
    fn session_model(&self,session:&str)->Result<Option<(String,String,String)>,Error> {
        let row:Option<(Option<String>,Option<String>,Option<String>)>=self.store.db()?.query_row(
            "SELECT json_extract(metadata,'$.provider'),json_extract(metadata,'$.model'),json_extract(metadata,'$.thinking') FROM session_heads
            WHERE thread_id=?1 AND typeof(metadata)='text' AND json_valid(metadata)",
            params![session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        Ok(match row {
            Some((provider,Some(model),Some(thinking)))=>
                Some((provider.unwrap_or_else(||self.config.provider.clone()),model,thinking)),
            _=>None,
        })
    }
    fn admitted_config(&self,session:&str)->Result<Config,Error> {
        if self.ui_compactions.active(session) {return Err(Error::Budget("session compaction active".into()));}
        super::environment::ask_without_a_terminal(session);
        self.session_config(session)
    }
    fn session_config(&self,session:&str)->Result<Config,Error> {
        let mut config=self.config.clone();
        let settings=super::ui_settings::read(&*self.store.db()?,session,config.auto_retry,config.auto_compact)?;
        config.auto_retry=settings["autoRetryEnabled"].as_bool().expect("typed settings boolean");
        config.auto_compact=settings["autoCompactionEnabled"].as_bool().expect("typed settings boolean");
        config.auto_thinking=settings["autoThinking"]==true;
        config.delegation=super::delegation_settings::read(&*self.store.db()?,session,&config.delegation)?;
        config.file_scope=crate::access::file_scope(&config.root);
        config.limits=super::limits::of(&*self.store.db()?,session)?;
        if config.limits.sandbox!=super::limits::Sandbox::Off {config.graph.remote=None;}
        config.search_path=super::search_path::of(&*self.store.db()?,session)?;
        config.conversation=Some(session.to_owned());
        if let Some((provider,model,thinking))=self.session_model(session)? {
            if crate::rpc::parse_thinking_level(&thinking).is_ok() {
                config.provider=provider;config.model=model;config.thinking=thinking;
                if config.provider!=self.config.provider || config.model!=self.config.model {config.local_runtime=None;}
            }
        }
        config.auth_policy=super::ui_auth_policy::read(&*self.store.db()?,session)?;
        config.auth_policy.validate_provider(&config.provider)?;
        super::ui_transport::apply(&*self.store.db()?,session,&mut config)?;
        Ok(config)
    }
    fn compact(&mut self,session:&str,instructions:Option<&str>)->Result<Value,Failure> {
        let config=self.admitted_config(session).map_err(failure)?;
        let compaction=uuid::Uuid::new_v4().to_string();
        self.store.compaction_started(session,&compaction,"manual").map_err(failure)?;
        let _auth_owner=crate::journal::auth_dispatch::maintenance(session,&compaction,self.boot());
        let folded=super::worker::in_execution_context(&config,||
            crate::compact_session(session,&config.model,&config.thinking,instructions));
        match folded {
            Ok(folded)=>{
                let revision=self.history_revision(session).map_err(failure)?;
                self.store.compaction_finished(session,&compaction,Some(revision),folded.compacted,folded.kept,None)
                    .map_err(failure)?;
                Ok(json!({"accepted":true,"session":session,"revision":revision,
                    "compacted":folded.compacted,"kept":folded.kept,"summary":folded.summary,
                    "firstKeptEntryId":folded.first_kept,"tokensBefore":folded.tokens_before}))
            },
            Err(error)=>{
                let _=self.store.compaction_finished(session,&compaction,None,0,0,Some(&error.to_string()));
                Err(failure(error))
            },
        }
    }
    fn history_revision(&self,session:&str)->Result<i64,Error> {
        Ok(self.store.db()?.query_row("SELECT revision FROM session_documents WHERE session_id=?1",
            params![session],|r|r.get(0))?)
    }
    fn session_busy(&self,session:&str)->Result<bool,Error> {
        if self.ui_compactions.active(session) {return Ok(true);}
        if self.pool.controls().iter().any(|(work,_)|work.session==session)
            || self.suspended.iter().any(|(lease,_)|lease.work.session==session)
            || self.control.retained_controls().iter().any(|(work,_)|work.session==session) {
            return Ok(true);
        }
        Ok(self.store.db()?.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",
            params![session],|r|r.get(0))?)
    }
    fn automatic_level(&self,session:&str,provider:&str,model:&str)->Result<Result<String,&'static str>,Error> {
        let levels=self.models.thinking(provider,model)?.map(|(levels,_)|levels).unwrap_or_default();
        let current=self.session_model(session)?.map_or_else(||self.config.thinking.clone(),|(_,_,thinking)|thinking);
        Ok(crate::auto_thinking::chosen(&levels,&current))
    }
    fn write_session_model(&self,session:&str,provider:&str,model:&str,thinking:&str,auto:bool)->Result<i64,Error> {
        super::ui_settings::think_automatically(&*self.store.db()?,session,auto)?;
        let snapshot=crate::tape::load_snapshot_metadata(&self.config.root,session)?
            .ok_or_else(||Error::Custody("session header missing".into()))?;
        let mut metadata:Value=serde_json::from_str(&snapshot.metadata)?;
        if !metadata.is_object() {return Err(Error::Custody("session header is not a record".into()));}
        metadata["provider"]=json!(provider);metadata["model"]=json!(model);metadata["thinking"]=json!(thinking);
        metadata["updated_at"]=json!(crate::session::iso_now());
        crate::tape::update_snapshot_metadata(&self.config.root,session,&metadata.to_string())
    }
    fn resume_old(&mut self,writer:Writer,operation:String,execution:String,revision:u64)->Result<Value,Failure> {
        use crate::journal::adoption::AdoptError;
        use std::sync::{Arc,atomic::AtomicBool};
        if self.control.stopping(){return Err(Failure::Busy);}
        if !identity(&operation) || !identity(&execution) || revision==0 || revision>i64::MAX as u64 {return Err(Failure::Invalid);}
        let origin=self.clock;let clock=||origin.elapsed().as_millis().min(i64::MAX as u128) as u64;
        super::store::check_writer(&*self.store.db().map_err(failure)?,&writer,clock()).map_err(failure)?;
        if let Some(prior)=self.store.journal.adoption_receipt(self.boot(),&writer.session,&operation,&execution,revision).map_err(failure)? {
            return Ok(json!({"accepted":true,"replayed":true,"execution":prior.execution,"revision":prior.revision,"boot":prior.work.boot}));
        }
        let candidate=match self.store.journal.adoption_candidate(&writer,&operation,&execution,clock) {
            Ok(c)=>c,Err(error)=>return Ok(json!({"accepted":false,"reason":error.to_string()})),
        };
        if candidate.config.root!=self.config.root {return Err(Failure::Stale);}
        self.adoption_escrow.try_reserve(1).map_err(|_|Failure::Busy)?;
        let bytes:usize=self.store.db().map_err(failure)?.query_row("SELECT length(CAST(payload AS BLOB)) FROM admissions WHERE session_id=?1 AND id=?2",params![writer.session,operation],|r|r.get(0)).map_err(|_|Failure::Storage)?;
        self.owner.restore(&writer.session,&operation,bytes,true)?;
        let work=self.owner.recovery_work(&writer,&operation,clock())?;
        let task=self.owner.pin(&work.session,work.generation,PinKind::Task)?;
        let approval=if candidate.config.approval.is_some() {match self.owner.pin(&work.session,work.generation,PinKind::Approval) {
            Ok(pin)=>Some(pin),Err(e)=>{self.owner.release_pin(&task)?;return Err(e);}
        }}else{None};
        let custody=match crate::execution_lease::ExecutionLease::acquire(&self.config.root,&work.session) {
            Ok(lease)=>Arc::new(lease),Err(error)=>{self.owner.release_work_pins(&task,approval.as_ref())?;return Ok(json!({"accepted":false,"reason":error.to_string()}));}
        };
        let control=self.control.clone();
        let lease=match self.store.journal.adopt_segment(&writer,&candidate,&work,&custody,clock,||control.stopping()) {
            Ok(lease)=>lease,
            Err(AdoptError::Rejected(error))=>{self.owner.release_work_pins(&task,approval.as_ref())?;return Ok(json!({"accepted":false,"reason":error.to_string()}));},
            Err(AdoptError::Uncertain(_error))=>{self.adoption_escrow.push(custody);self.hold_custody(&work.session,"adoption outcome uncertain");return Err(Failure::Uncertain);},
        };
        if self.owner.adopted(&work).is_err() {self.adoption_escrow.push(custody);self.hold_custody(&work.session,"adopted work has no logical owner");return Err(Failure::Uncertain);}
        let abort=Arc::new(AtomicBool::new(false));self.control.register(work.clone(),abort.clone());
        if self.control.retain_custody(&work,custody.clone()).is_err() {self.adoption_escrow.push(custody);self.hold_custody(&work.session,"adopted work custody not retained");return Err(Failure::Uncertain);}
        if self.store.db().and_then(|db|self.control.bind_domain(&db,&work)).is_err() {
            self.adoption_escrow.push(custody);self.hold_custody(&work.session,"adopted work domain not bound");return Err(Failure::Uncertain);
        }
        self.worker_pins.insert(work.dispatch,(task,approval));
        self.suspended.push_back((lease.clone(),abort));self.publish_control();
        Ok(json!({"accepted":true,"replayed":false,"execution":lease.execution,"revision":lease.revision,"boot":work.boot}))
    }
    pub(super) fn next_wake(&self)->std::time::Duration {
        if !self.owner.accepting() || self.control.quiescing() {return std::time::Duration::from_millis(100);}
        self.control.set_resting(self.stirred.elapsed()>=std::time::Duration::from_secs(5) && self.owner.counts()[2]==0
            && self.pool.controls().is_empty() && self.control.retained_controls().is_empty() && self.suspended.is_empty()
            && !self.ui_compactions.has_active() && !self.side_questions.active());
        self.scan_at.saturating_duration_since(Instant::now()).min(self.control.pause())
    }
    pub(super) fn stir(&mut self) {
        self.stirred=Instant::now();self.control.set_resting(false);
        if self.recovery_issue.is_none() {self.scan_at=self.scan_at.min(self.stirred+self.control.pause());}
    }
    pub fn tick(&mut self)->Vec<Finished> {
        let _=self.ui_compactions.reap(&self.store);
        let mut done=Vec::new();
        while let Some(f)=self.pool.poll() {
            if let Some(finished)=self.accept_return(f) {done.push(finished);}
        }
        if !done.is_empty() {self.publish_control();}
        for work in &done {
            self.warming.changed(&work.work.session);
            self.progress.published(&work.work.session);
        }
        if !self.control.stopping() && !self.control.quiescing() {
            for session in self.warming.due() {
                if let (Ok(config),Ok(busy))=(self.session_config(&session),self.session_busy(&session)) {
                    self.warming.drive(config,self.store.boot().into(),&session,busy,self.control.clone());
                }
            }
        }
        if let Err(error)=self.recover_returned() {self.recovery_failed(error);}
        self.propagate_child_cancellation();
        self.apply_pending_models();
        if self.control.stopping() {self.stop();self.cancel_suspended();self.publish_control();return done;}
        if self.control.quiescing() {
            self.owner.begin_shutdown();
            let _=self.preserve_progress();self.publish_control();return done;
        }
        self.trim_idle();
        self.stop_if_idle(Instant::now());
        if self.control.stopping() {return done;}
        if self.owner.accepting() && Instant::now()>=self.scan_at {self.discover();}
        if self.recovery_issue.is_some() {self.publish_control();return done;}
        if !self.resident_mode.is_none_or(|mode|mode.permits_dispatch()) {self.publish_control();return done;}
        if self.suspended.is_empty() && !self.owner.has_ready() {
            self.pool.release_idle_workers();
            self.control.set_waiting(false);
            self.publish_control();
            return done;
        }
        match self.store.db().and_then(|db|super::portable::execution_allowed(&db)) {
            Ok(true)=>{},Ok(false)=>return done,
            Err(_)=>{self.publish_control();return done;},
        }
        let resume_candidates=self.suspended.len();
        for _ in 0..resume_candidates {
            if !self.pool.available() || self.suspended.is_empty() {break;}
            if self.owner.ready_precedes_resume(&self.suspended.front().unwrap().0.work) {break;}
            let (lease,abort)=self.suspended.pop_front().unwrap();
            if self.recovery_held(&lease.work.session) {self.suspended.push_back((lease,abort));continue;}
            {
                match self.join_child(&lease) {
                    Ok(true)=>{},Ok(false)=>{self.suspended.push_back((lease,abort));continue;},
                    Err(Error::Sqlite(_)|Error::Io(_))=>{self.suspended.push_back((lease,abort));continue;},
                    Err(_)=>{
                        let session=lease.work.session.clone();self.suspended.push_back((lease,abort));
                        self.hold_custody(&session,"child join before resume failed");continue;
                    },
                }
            }
            let job=(||->Result<Job,Error> {
                let db=self.store.db()?;
                let raw:String=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2 AND state='running'",
                    params![lease.work.session,lease.work.operation],|r|r.get(0))?;
                let payload:Value=serde_json::from_str(&raw)?;let mut config:Config=serde_json::from_value(payload["config"].clone())?;
                if config.root!=self.config.root {return Err(Error::Custody("resume root mismatch".into()));}config.validate()?;
                config.conversation.get_or_insert_with(||lease.work.session.clone());
                let text=payload["text"].as_str().ok_or_else(||Error::Custody("resume input missing".into()))?.to_owned();
                Ok(Job {work:lease.work.clone(),config,text,emit:self.progress.emit(lease.work.clone(),self.control.publication(&lease.work.session)),dispatch_on_worker:false})
            })();
            if !abort.load(std::sync::atomic::Ordering::SeqCst) && !self.scheduling_ready(&lease.work.session,&lease.work.operation) {
                self.suspended.push_back((lease,abort));continue;
            }
            if self.owner.resume(&lease.work).is_err() {self.suspended.push_front((lease,abort));break;}
            match job {
                Ok(job)=>if self.pool.resume_registered(job,lease.clone(),abort.clone()).is_err() {
                    let _=self.owner.suspend(&lease.work);self.suspended.push_front((lease,abort));break;
                },
                Err(_)=>{
                    let _=self.owner.suspend(&lease.work);let session=lease.work.session.clone();
                    self.suspended.push_back((lease,abort));self.hold_custody(&session,"resume input unreadable");continue;
                },
            }
        }
        self.tell_ended_ahead(&done);
        while self.pool.available() && self.owner.has_ready() && self.owner.has_pin_capacity() && !self.control.stopping() {
            let db=match self.store.db(){Ok(db)=>db,Err(_)=>break};
            let boot=self.store.boot();
            let work=match self.owner.dispatch_ready(|session,admission| {
                !self.recovery_held.contains_key(session) && !self.work_held.contains_key(session)
                    && !self.custody_held.contains_key(session)
                    && Self::queued_ready(&db,boot,session,admission).unwrap_or(false)
            }) {Ok(Some(w))=>w,_=>break};
            let job=(||->Result<Job,Error>{
                let user_child:bool=db.prepare_cached("SELECT EXISTS(SELECT 1 FROM host_user_children WHERE child=?1)")?
                    .query_row([&work.session],|r|r.get(0))?;
                if user_child {super::ui_children::ensure_open(&db,&work.session)?;}
                let raw:Option<(String,String)>=db.prepare_cached("SELECT payload,mode FROM admissions WHERE session_id=?1 AND id=?2")?
                    .query_row(params![work.session,work.operation],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                let (raw, mode)=raw.ok_or_else(||Error::Custody("missing admission".into()))?;
                let payload:Value=serde_json::from_str(&raw)?;
                let mut config:Config=serde_json::from_value(payload["config"].clone())?;
                if config.root!=self.config.root {return Err(Error::Custody("admission root mismatch".into()));}
                config.validate()?;
                config.conversation.get_or_insert_with(||work.session.clone());
                let text=payload["text"].as_str().ok_or_else(||Error::Usage("missing input text".into()))?.to_string();
                let dispatch_on_worker = mode == "prompt" && !user_child && work.operation != "child"
                    && config.executor == super::worker::Executor::InProcess
                    && config.graph.remote_leaf.is_none()
                    && payload.get("human_bash").is_none() && payload.get("remote_inbox_selection").is_none();
                if !dispatch_on_worker {
                    let pin=self.owner.pin(&work.session,work.generation,PinKind::PendingWrite)
                        .map_err(|_|Error::Custody("dispatch write could not reserve residency".into()))?;
                    self.publish_control();
                    self.store.dispatch(&work)?;
                    for member in super::queue_batch::inputs(&db,&work.session,&work.operation)?.iter().skip(1) {
                        if self.owner.tracks(&work.session,&member.id) {
                            self.owner.cancel_queued(&work.session,&member.id)
                                .map_err(|_|Error::Custody("batch member retained conflicting owner custody".into()))?;
                        }
                    }
                    self.owner.release_pin(&pin)
                        .map_err(|_|Error::Custody("dispatch write residency release mismatch".into()))?;
                    self.publish_control();
                }
                Ok(Job {work:work.clone(),config,text,emit:self.progress.emit(work.clone(),self.control.publication(&work.session)),dispatch_on_worker})
            })();
            if matches!(&job,Err(Error::Deny(_)|Error::Budget(_))) {
                let input=AdmissionRef {session_id:work.session.clone(),id:work.operation.clone()};
                let reason=if matches!(&job,Err(Error::Budget(_))){"host_capacity_denied"}else{"host_policy_denied"};
                let confirmed=self.store.journal.reject_unclaimed(&[input.clone()],reason)
                    .and_then(|_|self.store.journal.get_admission(&input))
                    .is_ok_and(|r|r["state"]=="stopped" && r["executionId"].is_null()
                        && r["rejectionReason"]==reason);
                let _=self.owner.settle(&work,confirmed);continue;
            }
            if self.control.stopping() {
                self.stop();
                if job.is_ok() {
                    let input=AdmissionRef {session_id:work.session.clone(),id:work.operation.clone()};
                    let batch=self.store.db().and_then(|db|super::queue_batch::inputs(&db,&work.session,&work.operation));
                    let confirmed=batch.and_then(|batch|self.store.journal.reject_unclaimed(&batch,"host_shutdown_before_delivery"))
                        .and_then(|_|self.store.journal.get_admission(&input))
                        .is_ok_and(|receipt|receipt["state"]=="stopped" && receipt["executionId"].is_null()
                            && receipt["rejectionReason"]=="host_shutdown_before_delivery");
                    let confirmed=confirmed && self.store.confirm_verification(&work).is_ok();
                    let _=self.owner.settle(&work,confirmed);
                } else {let _=self.owner.settle(&work,false);}
                break;
            }
            let control=self.control.clone();
            if let Ok(job)=&job {
                match self.owner.pin(&work.session,work.generation,PinKind::Task) {
                    Ok(task)=>{
                        let approval=if job.config.approval.is_some() {
                            match self.owner.pin(&work.session,work.generation,PinKind::Approval) {
                                Ok(pin)=>Some(pin),
                                Err(_)=>{let _=self.owner.release_pin(&task);let _=self.owner.settle(&work,false);self.publish_control();break;},
                            }
                        }else{None};
                        self.worker_pins.insert(work.dispatch,(task,approval));
                    },
                    Err(_)=>{let _=self.owner.settle(&work,false);self.publish_control();break;},
                }
            }
            let sent=match job {
                Ok(job)=>match self.pool.submit_registered(job,|w,abort|control.register(w.clone(),abort)) {
                    Ok(())=>true,
                    Err(job) if job.dispatch_on_worker=>{
                        if let Some((task,approval))=self.worker_pins.remove(&work.dispatch) {
                            let _=self.owner.release_work_pins(&task,approval.as_ref());
                        }
                        self.owner.return_undelivered(&work);
                        self.publish_control();
                        break;
                    },
                    Err(_)=>false,
                },
                Err(_)=>false,
            };
            if !sent {let _=self.owner.settle(&work,false);}
            self.publish_control();
        }
        self.control.set_waiting(!self.pool.available() && (self.owner.has_ready() || !self.suspended.is_empty()));
        self.publish_control();
        done
    }
    fn trim_idle(&mut self) {
        if let Ok(candidates)=self.owner.idle_candidates(self.now()) {
            for (id,generation) in candidates {let _=self.owner.evict_generation(&id,generation);}
        }
    }
    fn refresh_resident_mode(&mut self)->Result<(),Error> {
        match self.store.db().and_then(|db|super::residency::validated_profile(&db)) {
            Ok(profile)=>{self.resident_mode=profile.map(|(_,_,mode,_)|mode);Ok(())},
            Err(error)=>{self.resident_mode=Some(ox_core::ResidentMode::Paused);Err(error)},
        }
    }
    pub(super) fn enable_idle_exit(&mut self) {self.idle_exit=true;}
    fn stop_if_idle(&mut self,now:Instant) {
        if !self.idle_exit || self.resident_mode.is_some() || !self.owner.accepting()
            || !self.owner.connection_ids().is_empty() || self.owner.counts()!=[0;5]
            || self.owner.pin_counts()!=[0;4] || !self.pool.controls().is_empty()
            || !self.control.retained_controls().is_empty() || !self.suspended.is_empty()
            || !self.adoption_escrow.is_empty() || self.ui_compactions.has_active() || self.side_questions.active()
            || crate::tools::terminal::in_use() {
            self.idle_since=None;return;
        }
        let since=*self.idle_since.get_or_insert(now);
        if now.saturating_duration_since(since)<std::time::Duration::from_secs(300) {return;}
        self.idle_since=Some(now);
        if matches!(self.store.db().and_then(|db|super::residency::retirement_idle(&db)),Ok(true)) {
            self.stop();
        }
    }
    fn recovery_held(&self,session:&str)->bool {
        self.recovery_held.contains_key(session) || self.work_held.contains_key(session) || self.custody_held.contains_key(session)
    }
    fn hold_custody(&mut self,session:&str,reason:&str) {
        if !self.custody_held.contains_key(session) {
            lib_diagnostic_output::line(format_args!("{}",json!({"type":"host_custody_held","session":session,"reason":reason})));
            self.custody_held.insert(session.to_owned(),reason.to_owned());
        }
    }
    fn scheduling_ready(&self,session:&str,admission:&str)->bool {
        if self.recovery_held(session) {return false;}
        self.store.db().and_then(|db|Self::dependency_ready(&db,self.boot(),session,admission)).unwrap_or(false)
    }
    pub(super) fn queued_ready(db:&rusqlite::Connection,boot:&str,session:&str,admission:&str)->Result<bool,Error> {
        let row=db.prepare_cached("SELECT state='queued', execution_id IS NULL
            AND NOT EXISTS(SELECT 1 FROM admission_families WHERE session_id=?1 AND admission_id=?2)
            AND NOT EXISTS(SELECT 1 FROM resident_admission_acceptance WHERE session_id=?1 AND admission_id=?2)
            AND NOT EXISTS(SELECT 1 FROM resident_admission_policies WHERE session_id=?1 AND admission_id=?2)
            FROM admissions WHERE session_id=?1 AND id=?2")?
            .query_row(params![session,admission],|r| Ok((r.get::<_,bool>(0)?,r.get::<_,bool>(1)?))).optional()?;
        match row {
            Some((true,true))=>Ok(true),
            Some((true,false))=>Self::dependency_ready(db,boot,session,admission),
            _=>Ok(false),
        }
    }
    fn dependency_ready(db:&rusqlite::Connection,boot:&str,session:&str,admission:&str)->Result<bool,Error> {
        if !crate::journal::frontier::dependency_ready(db,session,admission)? {return Ok(false);}
        if super::continuity::policy_for(db,session,admission)?.is_none() {return Ok(true);}
        let config=super::continuity::compatible(db,session,admission)?;
        if !super::continuity::family_recovered(db,session,admission,boot)? {return Ok(false);}
        let _=crate::model_runtime::observe(db,&config);
        Ok(true)
    }
    fn recover_resident(&mut self)->Result<(),Error> {
        use super::continuity::RecoveryState;
        use crate::journal::adoption::AdoptError;
        use std::sync::{Arc,atomic::AtomicBool};
        if self.control.stopping() || self.control.quiescing() || self.resident_mode.is_none() {return Ok(());}
        let boot=self.boot().to_owned();let db=self.store.db()?;
        self.resident_mode=super::residency::validated_profile(&db)?.map(|(_,_,mode,_)|mode);
        if self.resident_mode.is_none() {return Ok(());}
        let page=super::continuity::classify_page(&db,&boot,32,self.recovery_offset)?;
        self.recovery_offset=page.next_offset;
        for decision in page.decisions {
            if decision.state!=RecoveryState::Eligible {continue;}
            let (Some(execution),Some(revision))=(decision.execution,decision.revision) else {continue;};
            if self.recovery_held(&decision.session)
                || self.pool.controls().iter().any(|(work,_)|work.session==decision.session && work.operation==decision.admission)
                || self.suspended.iter().any(|(lease,_)|lease.work.session==decision.session && lease.work.operation==decision.admission) {continue;}
            let authority=match super::continuity::recover_authority(&db,&decision.session,&decision.admission,&execution,revision,&boot) {Ok(a)=>a,Err(_)=>continue};
            let candidate=match self.store.journal.resident_adoption_candidate(&authority) {Ok(c)=>c,Err(_)=>continue};
            if candidate.config.root!=self.config.root {continue;}
            let bytes:usize=db.query_row("SELECT length(CAST(payload AS BLOB)) FROM admissions WHERE session_id=?1 AND id=?2",params![decision.session,decision.admission],|r|r.get(0))?;
            if self.owner.restore(&decision.session,&decision.admission,bytes,true).is_err() {continue;}
            let work=match self.owner.resident_recovery_work(&authority) {Ok(w)=>w,Err(_)=>continue};
            let task=match self.owner.pin(&work.session,work.generation,PinKind::Task) {Ok(p)=>p,Err(_)=>continue};
            let approval=if candidate.config.approval.is_some() {match self.owner.pin(&work.session,work.generation,PinKind::Approval) {
                Ok(pin)=>Some(pin),Err(_)=>{let _=self.owner.release_pin(&task);continue;}
            }}else{None};
            let custody=match crate::execution_lease::ExecutionLease::acquire(&self.config.root,&work.session) {
                Ok(lease)=>Arc::new(lease),Err(_)=>{let _=self.owner.release_work_pins(&task,approval.as_ref());continue;}
            };
            self.adoption_escrow.try_reserve(1).map_err(|_|Error::Budget("resident recovery escrow bound".into()))?;
            let control=self.control.clone();
            let lease=match self.store.journal.resident_adopt_segment(&authority,&work,&custody,||control.stopping() || control.quiescing()) {
                Ok(lease)=>lease,
                Err(AdoptError::Rejected(_))=>{let _=self.owner.release_work_pins(&task,approval.as_ref());continue;},
                Err(AdoptError::Uncertain(_))=>{self.adoption_escrow.push(custody);self.hold_custody(&work.session,"resident adoption outcome uncertain");continue;},
            };
            let abort=Arc::new(AtomicBool::new(false));self.control.register(work.clone(),abort.clone());
            if self.owner.adopted(&work).is_err() || self.control.retain_custody(&work,custody.clone()).is_err()
                || self.control.bind_domain(&db,&work).is_err() {
                self.adoption_escrow.push(custody);self.hold_custody(&work.session,"resident recovery custody handoff failed");continue;
            }
            self.worker_pins.insert(work.dispatch,(task,approval));self.suspended.push_back((lease,abort));
        }
        Ok(())
    }
    fn recover_returned(&mut self)->Result<(),Error> {
        let active=self.pool.controls();
        let missing:Vec<_>=self.control.retained_controls().into_iter().filter(|(work,_)|
            !active.iter().any(|(w,_)|w==work) && !self.suspended.iter().any(|(l,_)|&l.work==work)).take(32).collect();
        let previous=std::mem::take(&mut self.work_held);
        if missing.is_empty() {return Ok(());}
        let db=self.store.db()?;
        let mut held=BTreeMap::new();
        for (work,abort) in missing {
            let row:Option<(String,u64,i64)>=db.query_row("SELECT s.operation_id,s.revision,s.lease_epoch FROM execution_segments s JOIN admissions a ON a.execution_id=s.operation_id AND a.session_id=s.session_id
                WHERE s.boot=?1 AND s.generation=?2 AND s.dispatch=?3 AND s.session_id=?4 AND a.id=?5 AND s.state='returned'",
                params![work.boot,work.generation,work.dispatch,work.session,work.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let Some((execution,revision,epoch))=row else {continue;};
            if let Err(error)=self.control.custody(&work) {held.insert(work.session.clone(),error.to_string());continue;}
            if self.owner.suspend(&work).is_err() {held.insert(work.session.clone(),"returned segment logical owner missing".to_owned());continue;}
            self.suspended.push_back((crate::journal::segment::Lease {work,execution,revision,epoch},abort));
        }
        self.work_held=held.into_iter().map(|(session,error)| {
            let failures=previous.get(&session).map_or(0,|(_,n)|*n).saturating_add(1);
            if failures==1 {lib_diagnostic_output::line(format_args!("{}",json!({"type":"host_recovery_held","session":session,"error":error})));}
            (session,(error,failures))
        }).collect();
        Ok(())
    }
    fn discover(&mut self) {
        if self.control.file_retry_due() {
            if let Err(error)=crate::completion::FilePublisher::recover(&self.control,&self.config.root,self.store.journal.connection()) {
                self.control.retry_files();
                eprintln!("Public conversation recovery: {error}");
            }
        }
        let scanned=self.settle_after_worker().and_then(|_|self.scan());
        let recovered=self.recover_resident();
        match (scanned,recovered) {
            (Ok(()),Ok(()))=>{
                self.recovery_issue=None;
                self.scan_at=Instant::now()+self.control.pause();
            }
            (Ok(()),Err(error)) if recovery_retryable(&error)=>self.scan_at=Instant::now()+std::time::Duration::from_millis(100),
            (Err(error),_)|(_,Err(error))=>self.recovery_failed(error),
        }
    }
    fn settle_after_worker(&mut self)->Result<(),Error> {
        const PAGE:i64=8;
        if self.control.stopping() || self.control.quiescing() || Instant::now()<self.settle_at {return Ok(());}
        let root=self.config.root.clone();
        let rows=self.store.unfinished_after_worker(&root,self.settle_after,PAGE)?;
        if (rows.len() as i64)<PAGE {self.settle_after=0;}
        let active=self.pool.controls();
        for row in rows {
            if row.seq>self.settle_after {self.settle_after=row.seq;}
            let (session,operation)=(row.session.clone(),row.operation.clone());
            if self.recovery_held(&session) || active.iter().any(|(work,_)|work.session==session)
                || self.suspended.iter().any(|(lease,_)|lease.work.session==session)
                || self.owner.reconciliation_ready(&session,&operation).is_err() {continue;}
            match self.settleable(&row) {
                Ok(true)=>{},
                Ok(false)=>continue,
                Err(error)=>{hold(&mut self.recovery_held,self.scan_pass,session,&format!("prior turn cannot be read: {error}"));continue;},
            }
            let custody=match crate::execution_lease::ExecutionLease::acquire(&root,&session) {
                Ok(custody)=>custody,
                Err(error)=>{
                    hold(&mut self.recovery_held,self.scan_pass,session,&format!("prior turn is not free: {error}"));
                    self.settle_at=Instant::now()+std::time::Duration::from_secs(5);
                    continue;
                }
            };
            if self.recovery_checkpoint_pending(&row) {
                let restored = self.store.journal.prepare_committed_recovery(&custody, &operation)
                    .and_then(|restored| {
                        if restored { Ok(true) } else { self.store.journal.prepare_local_retry(&custody, &operation) }
                    });
                match restored {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => {
                        hold(&mut self.recovery_held,self.scan_pass,session,&format!("resident recovery could not be prepared: {error}"));
                        continue;
                    }
                }
            }
            match self.store.settle_after_worker(&root,&custody,&row) {
                Ok(children)=>{
                    lib_diagnostic_output::line(format_args!("{}",json!({"type":"turn_ended_with_host","session":session,"operation":operation})));
                    if self.owner.reconciled_terminal(&session,&operation).is_err() {
                        self.hold_custody(&session,"settled operation still owned");
                    }
                    for child in children {
                        if self.owner.forget_queued(&child.session_id,&child.id).is_err() {
                            self.hold_custody(&child.session_id,"refused child still owned");
                        }
                    }
                }
                Err(error)=>hold(&mut self.recovery_held,self.scan_pass,session,&format!("prior turn cannot be settled: {error}")),
            }
        }
        Ok(())
    }
    fn recovery_checkpoint_pending(&self,row:&super::store::Unfinished)->bool {
        self.resident_mode==Some(ox_core::ResidentMode::Enabled) && row.recovery_checkpoint && row.continuation.is_none()
    }
    fn settleable(&mut self,row:&super::store::Unfinished)->Result<bool,Error> {
        let mut resident=false;
        {
            let db=self.store.db()?;
            if !super::portable::execution_allowed(&db)? {return Ok(false);}
            if row.definite || self.recovery_checkpoint_pending(row) {return Ok(true);}
            if self.resident_mode.is_some() {
                let tx=db.unchecked_transaction()?;
                resident=super::continuity::policy_for(&tx,&row.session,&row.operation)?.is_some();
            }
        }
        if resident && (!row.started || self.resident_mode!=Some(ox_core::ResidentMode::Enabled)) {return Ok(false);}
        let Some((execution,revision))=&row.continuation else {return Ok(true);};
        if self.store.children_unfinished(&row.session,&row.operation)? {return Ok(false);}
        let boot=self.boot().to_owned();
        if resident {return self.store.journal.resident_continuation_refused(&row.session,&row.operation,execution,*revision,&boot);}
        if Instant::now()<self.continuation_at {return Ok(false);}
        self.continuation_at=Instant::now()+std::time::Duration::from_secs(5);
        self.store.journal.continuation_refused(&row.session,&row.operation,execution,&boot)
    }
    fn recovery_failed(&mut self,error:Error) {
        let failures=self.recovery_issue.as_ref().map_or(0,|(_,n)|*n).saturating_add(1);
        if failures==1 {lib_diagnostic_output::line(format_args!("{}",json!({"type":"host_recovery_paused","error":error.to_string()})));}
        self.recovery_issue=Some((error.to_string(),failures));
        let backoff=std::time::Duration::from_millis(100u64<<(failures-1).min(6)).min(std::time::Duration::from_secs(5));
        self.scan_at=Instant::now()+backoff;
    }
    fn scan(&mut self)->Result<(),Error> {
        self.recover_returned()?;
        let db=self.store.db()?;
        let mut stmt=db.prepare_cached("SELECT a.seq,a.session_id,a.id,length(CAST(a.payload AS BLOB)),
            (a.state!='queued' OR d.operation_id IS NOT NULL OR q.operation_id IS NOT NULL OR v.operation_id IS NOT NULL)
            FROM admissions a LEFT JOIN host_dispatches d ON d.session_id=a.session_id AND d.operation_id=a.id
            LEFT JOIN execution_outcomes e ON e.operation_id=a.execution_id
            LEFT JOIN host_verification_quarantine q ON q.session_id=a.session_id AND q.operation_id=a.id
            LEFT JOIN host_unfinished_verification v ON v.session_id=a.session_id AND v.operation_id=a.id
            WHERE a.seq>?1 AND (a.state IN ('queued','running') OR q.operation_id IS NOT NULL OR v.operation_id IS NOT NULL
                OR (e.kind='uncertain' AND NOT EXISTS(SELECT 1 FROM host_events t WHERE t.session_id=a.session_id
                    AND t.kind='turn_ended_with_host' AND json_extract(t.reference,'$.operation')=a.id)))
            AND NOT EXISTS(SELECT 1 FROM host_admission_batch b WHERE b.session=a.session_id AND b.member=a.id AND b.member!=b.leader)
            AND json_valid(a.payload) AND json_extract(a.payload,'$.config.root')=?2
            ORDER BY a.seq LIMIT 32")?;
        let rows=stmt.query_map(params![self.scan_after,self.config.root.to_string_lossy()],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,usize>(3)?,r.get::<_,bool>(4)?)))?
            .filter_map(Result::ok).collect::<Vec<_>>();
        if rows.is_empty() {
            self.scan_after=0;
            let pass=self.scan_pass;self.recovery_held.retain(|_,held|held.pass==pass);
            self.scan_pass=pass.wrapping_add(1);return Ok(());
        }
        for (seq,session,operation,bytes,uncertain) in rows {
            let key=if identity(&session) {session.clone()} else {format!("invalid-row-{seq}")};
            if self.recovery_held.get(&key).is_some_and(|held|held.pass==self.scan_pass) {self.scan_after=seq;continue;}
            if !identity(&session) || !identity(&operation) {
                hold(&mut self.recovery_held,self.scan_pass,key,"invalid pending host identity");self.scan_after=seq;continue;
            }
            match self.owner.restore(&session,&operation,bytes,uncertain) {
                Ok(())=>{},Err(Failure::Busy)=>break,
                Err(_)=>hold(&mut self.recovery_held,self.scan_pass,key,"pending admission cannot be restored"),
            }
            self.scan_after=seq;
        }
        Ok(())
    }
    fn publish_control(&self) {
        let mut controls=self.pool.controls();controls.extend(self.suspended.iter().map(|(l,a)|(l.work.clone(),a.clone())));
        for (work,abort) in self.control.retained_controls() {if !controls.iter().any(|(w,_)|w==&work) {controls.push((work,abort));}}
        self.control.publish_with_pins(self.owner.leases(),controls,self.owner.counts(),self.owner.accepting(),
            self.owner.pin_counts(),self.resident_mode.is_some(),
            !self.adoption_escrow.is_empty() || self.ui_compactions.has_active() || self.side_questions.active());
        self.control.publish_reads(self.owner.connection_ids(),self.owner.read_bindings());
    }
    pub(super) fn read_root(&self)->(std::path::PathBuf,std::sync::Arc<super::store::HostLock>) {(self.config.root.clone(),self.store.pin())}
    pub fn control(&self)->super::control::Control {self.control.clone()}
    pub fn progress_source(&self)->super::progress::Progress {self.progress.clone()}
    fn accept_return(&mut self,mut f:Finished)->Option<Finished> {
        if let Some(lease)=&f.yielded {
            let abort=self.control.abort_handle(&f.work);
            if lease.work==f.work && abort.is_some() && self.store.journal.return_segment(lease).is_ok()
                && self.owner.suspend(&f.work).is_ok() {
                self.suspended.push_back((lease.clone(),abort.unwrap()));
            }else{self.hold_custody(&f.work.session,"yielded segment return not recorded");}
            return None;
        }
        let claimed_terminal=f.confirmed();
        let unknown_end=!claimed_terminal && f.yielded.is_none() && f.receipt.as_ref().is_some_and(|r|r["sessionId"]==f.work.session
            && r["operationId"]==f.work.operation && r["state"]=="stopped" && r["executionOutcome"]["kind"]=="uncertain")
            && self.store.db().is_ok_and(|db|!db.query_row("SELECT EXISTS(SELECT 1 FROM execution_children WHERE child_session=?1)",[&f.work.session],|r|r.get::<_,bool>(0)).unwrap_or(true));
        let confirmed=if unknown_end {
            let root=self.config.root.clone();
            self.store.settle_returned_unknown(&root,&f.work).is_ok()
        }else if claimed_terminal {
            match self.store.confirm_return(&f.work) {
                Ok(receipt)=>{f.receipt=Some(receipt);true},
                Err(_)=>{
                    f.receipt=None;f.result=Err("host completion verification failed; custody retained".into());
                    self.hold_custody(&f.work.session,"completion verification failed");false
                }
            }
        }else{false};
        if !confirmed && self.store.quarantine_verification(&f.work).is_err() {
            self.hold_custody(&f.work.session,"verification quarantine not persisted");
        }
        if self.owner.settle(&f.work,confirmed).is_ok() {
            let _=self.store.carry_steers(&f.work.session,&f.work.operation);
            if self.control.release_custody(&f.work).is_err() {self.hold_custody(&f.work.session,"work custody not released");}
            if let Some((task,approval))=self.worker_pins.get(&f.work.dispatch) {
                if self.owner.release_work_pins(task,approval.as_ref()).is_ok() {self.worker_pins.remove(&f.work.dispatch);}
                else {self.hold_custody(&f.work.session,"work pins not released");}
            }
        }
        if confirmed {
            let input=crate::journal::AdmissionRef{session_id:f.work.session.clone(),id:f.work.operation.clone()};
            let _=self.store.db().and_then(|mut db|super::remote_target::finalize_admission(&mut db,&input));
        }
        Some(f)
    }
    pub fn stop(&mut self) {self.owner.begin_shutdown();self.pool.request_stop();self.control.request_stop();}
    fn preserved_pending(&self,db:&rusqlite::Connection,checkpoints:&[Value])->Result<u64,Error> {
        use std::sync::atomic::Ordering;
        if checkpoints.len()!=self.suspended.len() || self.control.retained_controls().len()!=self.suspended.len() {
            return Err(Error::Custody("preserved native owner/checkpoint coverage differs".into()));
        }
        let tx=db.unchecked_transaction()?;
        let mut proven=std::collections::BTreeSet::new();
        for checkpoint in checkpoints {
            let field=|key:&str|checkpoint[key].as_str().filter(|s|identity(s)).ok_or_else(||Error::Custody("preserved checkpoint identity invalid".into()));
            let execution=field("execution")?;let session=field("session")?;let admission=field("admission")?;
            let revision=checkpoint["revision"].as_u64().ok_or_else(||Error::Custody("preserved checkpoint revision invalid".into()))?;
            let mut owners=self.suspended.iter().filter(|(lease,_)|lease.execution==execution && lease.work.session==session && lease.work.operation==admission && lease.revision==revision);
            let (lease,abort)=owners.next().ok_or_else(||Error::Custody("preserved checkpoint has no exact suspended owner".into()))?;
            if owners.next().is_some() || lease.work.boot!=self.boot() || abort.load(Ordering::SeqCst) {
                return Err(Error::Custody("preserved native owner is duplicate, stale or cancelling".into()));
            }
            let registered_abort=self.control.abort_handle(&lease.work).ok_or_else(||Error::Custody("preserved native control missing".into()))?;
            if !std::sync::Arc::ptr_eq(abort,&registered_abort) {return Err(Error::Custody("preserved cancellation owner differs".into()));}
            let custody=self.control.custody(&lease.work)?;
            if custody.session!=session || custody.epoch!=lease.epoch {return Err(Error::Custody("preserved executor custody differs".into()));}
            let (task,approval)=self.worker_pins.get(&lease.work.dispatch).ok_or_else(||Error::Custody("preserved task pin missing".into()))?;
            if !self.owner.retains_work_pins(&lease.work,task,approval.as_ref()) {return Err(Error::Custody("preserved native residency pins differ".into()));}
            let exact:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments s JOIN admissions a ON a.execution_id=s.operation_id AND a.session_id=s.session_id
                JOIN operations o ON o.id=s.operation_id AND o.session_id=s.session_id
                WHERE s.operation_id=?1 AND s.session_id=?2 AND a.id=?3 AND s.boot=?4 AND s.generation=?5 AND s.dispatch=?6 AND s.revision=?7 AND s.lease_epoch=?8
                AND s.state='returned' AND s.cancel_revision=0 AND s.digest=?9 AND a.state='running' AND o.state='admitted'
                AND NOT EXISTS(SELECT 1 FROM execution_outcomes WHERE operation_id=s.operation_id))",
                params![execution,session,admission,lease.work.boot,lease.work.generation,lease.work.dispatch,revision,lease.epoch,checkpoint["checkpoint_sha256"].as_str()],|r|r.get(0))?;
            if !exact || !proven.insert((session.to_owned(),admission.to_owned())) {return Err(Error::Custody("preserved returned segment/source differs".into()));}
        }
        let mut q=tx.prepare("SELECT session_id,operation_id FROM host_unfinished_verification")?;
        let mut rows=q.query([])?;let mut retained=0u64;
        while let Some(row)=rows.next()? {
            let read=|index|->Result<&str,Error>{let value=row.get_ref(index)?.as_str().map_err(|_|Error::Custody("pending verification identity is not text".into()))?;if !identity(value){return Err(Error::Custody("pending verification identity invalid".into()));}Ok(value)};
            if !proven.contains(&(read(0)?.to_owned(),read(1)?.to_owned())) {return Err(Error::Custody("pending verification lacks preserved native checkpoint proof".into()));}
            retained+=1;
        }
        Ok(retained)
    }
    fn preserve_progress(&mut self)->Result<(),Error> {
        let boot=self.boot().to_owned();let mut db=self.store.db()?;
        if super::quiesce::current(&db,&boot)?.is_none() {
            super::quiesce::begin(&mut db,&boot,&uuid::Uuid::new_v4().to_string(),self.control.quiesce_grace_ms(),self.now(),||!self.control.stopping())?;
        }
        let physical=self.pool.controls().len();
        let (running,unconfirmed,compactions,verification_pending):(u64,u64,u64,u64)=db.query_row("SELECT
            (SELECT COUNT(*) FROM execution_segments WHERE boot=?1 AND state='running'),
            (SELECT COUNT(*) FROM host_verification_quarantine)
              +(SELECT COUNT(*) FROM execution_outcomes WHERE kind='uncertain')
              +(SELECT COUNT(*) FROM model_attempts WHERE outcome IS NULL)
              +(SELECT COUNT(*) FROM effects e WHERE outcome IS NULL AND NOT EXISTS(SELECT 1 FROM execution_children c
                  WHERE c.parent_execution=e.operation_id AND c.call_id=e.call_id AND c.state='waiting'
                  AND json_extract(e.intent,'$.effect_kind')='internal_child' AND json_extract(e.intent,'$.child_session')=c.child_session)),
            (SELECT COUNT(*) FROM host_compactions WHERE finished=0),(SELECT COUNT(*) FROM host_unfinished_verification)",[&boot],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        let remote_candidates:Vec<(String,String)>=db.prepare("SELECT e.operation_id,e.call_id FROM effects e
            WHERE e.outcome IS NULL AND json_extract(e.intent,'$.effect_kind')='remote_child'")?
            .query_map([],|row|Ok((row.get(0)?,row.get(1)?)))?.collect::<Result<_,_>>()?;
        let mut verified_remote=0u64;
        for (execution,call) in remote_candidates {
            if crate::journal::remote_children::verify_retained_wait(&db,&execution,&call)? {verified_remote+=1;}
        }
        let unconfirmed=unconfirmed.checked_sub(verified_remote)
            .ok_or_else(||Error::Custody("remote dependency accounting differs".into()))?;
        let ready=physical==0 && running==0 && compactions==0 && self.adoption_escrow.is_empty();
        let (checkpoints,checkpoint_validation,retained_pending)=if ready {match super::quiesce::checkpoints(&mut self.store.journal,&boot) {
            Ok(receipts)=>match self.preserved_pending(&db,&receipts) {
                Ok(retained)=>(Some(receipts),super::quiesce::CheckpointValidation::Verified,retained),
                Err(error)=>(None,super::quiesce::CheckpointValidation::failed(&error),0),
            },
            Err(error)=>(None,super::quiesce::CheckpointValidation::failed(&error),0),
        }}else{(None,super::quiesce::CheckpointValidation::Waiting,0)};
        if checkpoints.is_some() {self.pool.close_when_idle();}
        let stopped=ready && self.pool.stopped();
        let pending=json!({"physical_workers":physical,"running_segments":running,"suspended":self.suspended.len(),"unconfirmed":unconfirmed+verification_pending.saturating_sub(retained_pending),"verification_pending":verification_pending,"retained_verification_pending":retained_pending,"compactions":compactions,"adoption_escrow":self.adoption_escrow.len(),"checkpoint_validation":checkpoint_validation});
        let receipt=super::quiesce::progress(&mut db,&boot,self.now(),stopped,checkpoints,pending)?;
        if receipt.as_ref().is_some_and(|r|r["state"]=="quiescent") {self.control.confirm_quiesced();}
        let nothing_running=physical==0 && running==0 && compactions==0 && self.adoption_escrow.is_empty();
        if !nothing_running {self.quiesce_idle_since=None;}
        else if self.quiesce_idle_since.is_none() {self.quiesce_idle_since=Some(std::time::Instant::now());}
        if receipt.as_ref().is_some_and(|r|r["deadline_exceeded"]==true)
            && self.quiesce_idle_since.is_some_and(|since|since.elapsed()>=std::time::Duration::from_secs(5)) {
            self.pool.close_when_idle();
            if self.pool.stopped() {self.control.confirm_quiesced();}
        }
        Ok(())
    }
    pub fn stopped(&self)->bool {self.pool.stopped()}
    fn join_child(&mut self,lease:&crate::journal::segment::Lease)->Result<bool,Error> {
        let quota=self.control.checkpoint_owner(&lease.work)?;
        let mut ended=Vec::new();
        let joined=self.store.journal.join_child_with_checkpoint(lease,Some(quota),&mut ended);
        for ended in &ended {self.tell_ended(lease,ended);}
        joined
    }
    fn tell_ended(&self,lease:&crate::journal::segment::Lease,ended:&crate::journal::children::Ended) {
        let result=crate::tools::OutcomeView::Legacy(&ended.outcome);
        self.progress.emit(lease.work.clone(),self.control.publication(&lease.work.session)).send_view(crate::event_view::EventView::ToolEnd {
            call:&ended.call,name:&ended.tool,never_started:None,result,error:result.status()!=Some("succeeded"),receipt:ended.receipt.as_ref(),
        });
    }
    fn tell_ended_ahead(&self,done:&[Finished]) {
        for child in done {
            let Ok(Some((execution,ended)))=self.store.journal.ended_child(&child.work.session) else {continue;};
            if let Some((lease,_))=self.suspended.iter().find(|(lease,_)|lease.execution==execution) {self.tell_ended(lease,&ended);}
        }
    }
    fn cancel_suspended(&mut self) {
        let count=self.suspended.len();
        for _ in 0..count {
            let Some((lease,abort))=self.suspended.pop_front() else {break;};
            abort.store(true,std::sync::atomic::Ordering::SeqCst);
            match self.join_child(&lease) {
                Ok(true)=>{},Ok(false)=>{self.suspended.push_back((lease,abort));continue;},
                Err(_)=>{self.suspended.push_front((lease,abort));break;},
            }
            let result=(||->Result<(),Error> {
                self.store.journal.cancel_segment(&lease)?;
                let result=self.store.journal.execute_segment::<(),()>(&lease.execution,|_|Err(Error::Cancelled("host stopped while suspended")),|_,_|Ok(()),|_,_|Ok(()));
                if !matches!(result,Err(Error::Cancelled(_))) {return Err(Error::Custody("suspended cancel unconfirmed".into()));}
                self.store.confirm_verification(&lease.work)?;
                self.owner.settle(&lease.work,true).map_err(|_|Error::Custody("suspended cancellation owner mismatch".into()))?;
                if let Some((task,approval))=self.worker_pins.get(&lease.work.dispatch) {
                    self.owner.release_work_pins(task,approval.as_ref()).map_err(|_|Error::Custody("suspended pin release mismatch".into()))?;
                    self.worker_pins.remove(&lease.work.dispatch);
                }
                self.control.release_custody(&lease.work)?;Ok(())
            })();
            if result.is_err() {let _=self.owner.settle(&lease.work,false);self.suspended.push_front((lease,abort));break;}
        }
    }
    fn propagate_child_cancellation(&mut self) {
        let targets:Vec<_>=self.suspended.iter().filter(|(_,a)|self.control.stopping() || a.load(std::sync::atomic::Ordering::SeqCst)).map(|(l,_)|l.clone()).collect();
        for lease in targets {match self.store.journal.cancel_child_family(&lease) {
            Ok(children)=>for (session,queued) in children {
                if queued {let _=self.owner.cancel_queued(&session,"child");}
                for (w,abort) in self.pool.controls().into_iter().chain(self.suspended.iter().map(|(l,a)|(l.work.clone(),a.clone()))) {
                    if w.session==session {abort.store(true,std::sync::atomic::Ordering::SeqCst);}
                }
            },Err(_)=>self.hold_custody(&lease.work.session,"child family cancellation not recorded"),
        }}
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        if self.control.quiescing() && !self.control.stopping() {
            while !self.control.quiesced() {self.tick();std::thread::sleep(std::time::Duration::from_millis(5));}
            return;
        }
        self.stop();
        while !self.pool.stopped() {self.tick();std::thread::sleep(std::time::Duration::from_millis(5));}
        self.tick();
    }
}

