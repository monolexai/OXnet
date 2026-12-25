use crate::{journal::Journal,rpc,Error};
use ox_host_wire::host::Work;
use serde::{Serialize,Deserialize};
use std::{cell::RefCell,path::PathBuf,sync::{Arc,atomic::AtomicBool},thread};

#[derive(Clone,Copy,Debug,Default,Serialize,Deserialize,PartialEq,Eq,clap::ValueEnum)]
#[serde(rename_all="snake_case")]
#[value(rename_all="snake_case")]
pub enum Executor {#[default] InProcess,Subprocess}
impl Executor {
    pub fn is_in_process(&self)->bool {*self==Self::InProcess}
    pub fn placed(self)->Self {if cfg!(target_os="macos") {self} else {Self::InProcess}}
}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq)]
pub struct Config {
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub local_runtime:Option<crate::model_runtime::LocalDescriptor>,
    #[serde(default,skip_serializing_if="monolex_ai::request_settings::Settings::is_default")]
    pub request_settings:monolex_ai::request_settings::Settings,
    #[serde(default,skip_serializing_if="super::ui_auth_policy::AuthDispatchPolicyV1::is_default")]
    pub auth_policy:super::ui_auth_policy::AuthDispatchPolicyV1,
    #[serde(default,skip_serializing_if="ox_host_wire::delegation::Policy::is_default")]
    pub delegation:ox_host_wire::delegation::Policy,
    #[serde(default,skip_serializing_if="Executor::is_in_process")]
    pub executor:Executor,
    pub root:PathBuf, pub provider:String, pub model:String, pub thinking:String,
    #[serde(skip)]
    pub named:bool,
    pub event_bytes:usize, pub auto_retry:bool, pub auto_compact:bool,
    #[serde(default,skip_serializing_if="std::ops::Not::not")]
    pub auto_thinking:bool,
    pub peer:ox_host_wire::host::PeerPolicy,
    pub graph:ox_host_wire::host::GraphPolicy,
    #[serde(default,skip_serializing_if="std::ops::Not::not")]
    pub require_descendant_containment:bool,
    #[serde(default,skip_serializing_if="crate::access::FileScope::is_all")]
    pub file_scope:crate::access::FileScope,
    #[serde(default,skip_serializing_if="super::limits::Limits::none")]
    pub limits:super::limits::Limits,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub approval:Option<super::approval_wait::Policy>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub search_path:Option<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub conversation:Option<String>,
}
impl Config {
    pub fn validate(&self)->Result<(),Error> {
        crate::model_runtime::validate_config(self)?;
        self.request_settings.validate_for(&self.provider,&self.model)?;
        self.auth_policy.validate_provider(&self.provider)?;
        self.delegation.validate().map_err(Error::Usage)?;
        if !self.root.is_absolute() || self.provider.is_empty() || self.model.is_empty() {
            return Err(Error::Usage("invalid native host execution configuration".into()));
        }
        self.graph.validate().map_err(|_|Error::Usage("invalid native host graph policy".into()))?;
        crate::rpc::parse_thinking_level(&self.thinking).map_err(Error::Usage)?;Ok(())
    }
}
thread_local! {
    static CONFIG:RefCell<Option<Arc<Config>>>=const {RefCell::new(None)};
    static CONTEXT:RefCell<Option<super::context::Stamp>>=const {RefCell::new(None)};
    static RESOURCES:RefCell<Option<Arc<super::resources::Resources>>>=const {RefCell::new(None)};
    static APPROVAL_HOST:RefCell<Option<ApprovalHost>>=const {RefCell::new(None)};
    static REQUEST_MEMORY:RefCell<Option<Arc<super::memory::Budget>>>=const {RefCell::new(None)};
    static CONTEXT_MEMORY:RefCell<Option<Arc<ox_memory::Quota>>>=const {RefCell::new(None)};
    static DOMAIN:RefCell<Option<Arc<super::domains::Execution>>>=const {RefCell::new(None)};
    static PROCESS:RefCell<Option<ProcessContext>>=const {RefCell::new(None)};
    static PEER_SEGMENT:RefCell<Option<crate::journal::segment::Lease>>=const {RefCell::new(None)};
    static PRESERVE:RefCell<Option<Arc<AtomicBool>>>=const {RefCell::new(None)};
}

#[must_use]
pub(crate) struct PeerSegmentScope {
    previous:Option<crate::journal::segment::Lease>,
    _thread:std::marker::PhantomData<std::rc::Rc<()>>,
}
pub(crate) fn bind_peer_segment(lease:Option<crate::journal::segment::Lease>)->PeerSegmentScope {
    let previous=PEER_SEGMENT.with(|slot|slot.replace(lease));
    PeerSegmentScope {previous,_thread:std::marker::PhantomData}
}
impl Drop for PeerSegmentScope {
    fn drop(&mut self) {PEER_SEGMENT.with(|slot|*slot.borrow_mut()=self.previous.take());}
}
pub(crate) fn peer_segment()->Result<crate::journal::segment::Lease,Error> {
    PEER_SEGMENT.with(|slot|slot.borrow().clone())
        .ok_or_else(||Error::Custody("native peer segment is not bound".into()))
}
pub(crate) struct ProcessContext {
    pub work:Work,pub custody:Arc<crate::execution_lease::ExecutionLease>,
    pub request:Arc<super::memory::Budget>,pub context:Arc<ox_memory::Quota>,pub checkpoint:Arc<ox_memory::Quota>,
    pub approval:Arc<super::approval_bridge::Client>,
    pub preserve:Arc<AtomicBool>,
}
pub(crate) fn quiesce_requested()->bool {
    PRESERVE.with(|flag|flag.borrow().as_ref().is_some_and(|f|f.load(std::sync::atomic::Ordering::SeqCst)))
        || APPROVAL_HOST.with(|h|h.borrow().as_ref().is_some_and(|h|match &h.control {ApprovalControl::Local(c)=>c.quiescing(),ApprovalControl::Remote(_)=>false}))
        || PROCESS.with(|p|p.borrow().as_ref().is_some_and(|p|p.preserve.load(std::sync::atomic::Ordering::SeqCst)))
}
pub(crate) fn work_waiting()->bool {
    process_profile() || APPROVAL_HOST.with(|h|h.borrow().as_ref().is_none_or(|h|match &h.control {ApprovalControl::Local(c)=>c.waiting(),ApprovalControl::Remote(_)=>true}))
}
pub(crate) fn process_work()->Option<Work>{PROCESS.with(|p|p.borrow().as_ref().map(|p|p.work.clone()))}
pub(crate) fn process_profile()->bool {PROCESS.with(|p|p.borrow().is_some())}
pub(crate) fn with_process_context<T>(context:ProcessContext,run:impl FnOnce()->T)->T {
    struct Reset;impl Drop for Reset {fn drop(&mut self){PROCESS.with(|p|*p.borrow_mut()=None);}}
    PROCESS.with(|p|*p.borrow_mut()=Some(context));let _reset=Reset;run()
}
pub(crate) fn initial_custody(root:&std::path::Path,session:&str)->Result<Arc<crate::execution_lease::ExecutionLease>,Error> {
    if process_profile(){let lease=custody()?;if lease.session!=session{return Err(Error::Custody("process session differs from lease".into()));}return Ok(lease);}
    if let Ok(lease) = custody() {
        return Ok(lease);
    }
    Ok(Arc::new(crate::execution_lease::ExecutionLease::acquire(root,session)?))
}
#[derive(Clone)]
enum ApprovalControl { Local(super::control::Control), Remote(Arc<super::approval_bridge::Client>) }
impl From<super::control::Control> for ApprovalControl {fn from(c:super::control::Control)->Self{Self::Local(c)}}
impl ApprovalControl {fn local(&self)->Result<&super::control::Control,Error>{match self{
    Self::Local(c)=>Ok(c),Self::Remote(_)=>Err(Error::Custody("local host control required".into()))
}}}
#[derive(Clone)]
pub(crate) struct ApprovalHost {work:Work,control:ApprovalControl}
pub(crate) enum ApprovalPoll {
    Missing,
    Snapshot(crate::journal::approval::ApprovalSnapshot),
}
impl ApprovalHost {
    pub(crate) fn wait(&self,journal:&Journal,operation:&str,call:&str,ticket:&str,limit_ms:u64,stop:&dyn Fn()->bool)->Result<ox_core::ApprovalVerdict,Error> {
        super::approval_wait::wait(ticket,limit_ms,||self.clock_ms(),stop,
            ||self.poll(journal,operation,call),|ms|thread::sleep(std::time::Duration::from_millis(ms)))
    }
    pub(crate) fn work(&self)->&Work {&self.work}
    pub(crate) fn clock_ms(&self)->u64 {match &self.control{ApprovalControl::Local(c)=>c.clock_ms(),ApprovalControl::Remote(c)=>c.clock_ms()}}
    pub(crate) fn writer(&self)->Result<ox_host_wire::host::Writer,ox_host_wire::host::Failure> {
        match &self.control{ApprovalControl::Local(c)=>c.approval_writer(&self.work),ApprovalControl::Remote(c)=>c.writer()}
    }
    pub(crate) fn question_writer(&self,operator:&str,generation:u64)->Result<ox_host_wire::host::Writer,ox_host_wire::host::Failure> {
        match &self.control{ApprovalControl::Local(c)=>c.question_writer(&self.work,operator,generation),ApprovalControl::Remote(c)=>c.question_writer(operator,generation)}
    }
    pub(crate) fn attended(&self,session:&str)->bool {
        match &self.control{ApprovalControl::Local(c)=>c.attended(session),ApprovalControl::Remote(_)=>false}
    }
    pub(crate) fn poll(&self,journal:&Journal,operation:&str,call:&str)->Result<ApprovalPoll,Error> {
        let Some(mut snapshot)=journal.approval_snapshot(operation,call,&self.work,||self.clock_ms())? else {return Ok(ApprovalPoll::Missing);};
        if crate::abort_requested() && matches!(snapshot.verdict,ox_core::ApprovalVerdict::Waiting|ox_core::ApprovalVerdict::Approved) {
            snapshot.verdict=ox_core::ApprovalVerdict::Cancelled;
        }
        Ok(ApprovalPoll::Snapshot(snapshot))
    }
}
pub(crate) fn approval_host()->Option<ApprovalHost> {
    APPROVAL_HOST.with(|h|h.borrow().clone()).or_else(||PROCESS.with(|p|p.borrow().as_ref()
        .map(|p|ApprovalHost{work:p.work.clone(),control:ApprovalControl::Remote(p.approval.clone())})))
}
pub(crate) fn current_work()->Result<Work,Error> {approval_host().map(|h|h.work).or_else(process_work).ok_or_else(||Error::Custody("host Work missing".into()))}
pub(crate) fn delegated()->bool {
    current().is_some_and(|config|config.graph.remote_leaf.is_some()) || current_work().is_ok_and(|work|work.operation=="child")
}
pub(crate) fn terminal_root_work(combined_reply:bool) -> Option<Work> {
    let config = current()?;
    if process_profile() || (config.local_runtime.is_none() && !combined_reply) || config.graph.remote_leaf.is_some() {
        return None;
    }
    current_work().ok().filter(|work| work.operation != "child")
}
pub(crate) fn retain_custody(lease:Arc<crate::execution_lease::ExecutionLease>)->Result<(),Error> {
    if process_profile(){let inherited=custody()?;if Arc::ptr_eq(&inherited,&lease){return Ok(());}return Err(Error::Custody("process cannot replace inherited execution custody".into()));}
    let host=approval_host().ok_or_else(||Error::Custody("host custody control missing".into()))?;host.control.local()?.retain_custody(&host.work,lease)
}
pub(crate) fn custody()->Result<Arc<crate::execution_lease::ExecutionLease>,Error> {
    if let Some(lease)=PROCESS.with(|p|p.borrow().as_ref().map(|p|p.custody.clone())){return Ok(lease);}
    let host=approval_host().ok_or_else(||Error::Custody("host custody control missing".into()))?;host.control.local()?.custody(&host.work)
}
pub(crate) fn request_memory()->Option<Arc<super::memory::Budget>> {REQUEST_MEMORY.with(|m|m.borrow().clone())}
pub(crate) fn publication_control()->Option<super::control::Control> { approval_host()?.control.local().ok().cloned() }
pub(crate) fn release_file_write(session:&str) {
    if let Some(publication)=publication_control().and_then(|control|control.publication(session)) {
        if publication.interval.is_none() {publication.request();}
    }
}
pub(crate) fn context_memory()->Option<Arc<ox_memory::Quota>> {CONTEXT_MEMORY.with(|m|m.borrow().clone())}
pub(crate) fn history_range(session:&str)->Option<crate::history_range::Active> {
    let host=approval_host()?;
    host.control.local().ok()?.history_range(session)
}
pub(crate) fn checkpoint_memory()->Option<Arc<ox_memory::Quota>> {DOMAIN.with(|d|d.borrow().as_ref().map(|d|d.checkpoint.clone())).or_else(||PROCESS.with(|p|p.borrow().as_ref().map(|p|p.checkpoint.clone())))}
pub(crate) fn approval_policy()->Option<super::approval_wait::Policy> {CONFIG.with(|c|c.borrow().as_ref().and_then(|c|c.approval.clone()))}
pub fn resources()->Option<Arc<super::resources::Resources>> {RESOURCES.with(|r|r.borrow().clone())}
pub fn current()->Option<Arc<Config>> {CONFIG.with(|c|c.borrow().clone())}
pub(crate) fn enter_cwd(session:Option<&str>)->Result<crate::execution_context::CwdScope,Error> {
    CONTEXT.with(|slot|match slot.borrow().as_ref() {
        Some(stamp)=>crate::execution_context::CwdScope::enter_admitted(&stamp.cwd)
            .map_err(|_|Error::Conflict("accepted execution context changed before claim: directory replaced or unavailable".into())),
        None=>{
            let cwd=match session {
                Some(id)=>crate::session_execution_cwd(id)?,
                None=>crate::execution_context::current_dir()?,
            };
            crate::execution_context::CwdScope::enter(&cwd).map_err(Error::from)
        }
    })
}
pub fn context_stamp()->Option<super::context::Stamp> {CONTEXT.with(|c|c.borrow().clone())}

struct Scope { retain_tape: bool }
fn reset(retain_tape: bool) {
    if !retain_tape { crate::tape::keep(None); }
    PRESERVE.with(|slot|*slot.borrow_mut()=None);
    PEER_SEGMENT.with(|slot|*slot.borrow_mut()=None);
    DOMAIN.with(|m|*m.borrow_mut()=None);
    REQUEST_MEMORY.with(|m|*m.borrow_mut()=None);
    CONTEXT_MEMORY.with(|m|*m.borrow_mut()=None);
    APPROVAL_HOST.with(|h|*h.borrow_mut()=None);
    CONFIG.with(|c|*c.borrow_mut()=None);
    CONTEXT.with(|c|*c.borrow_mut()=None);
    RESOURCES.with(|r|*r.borrow_mut()=None);
    crate::TOOL_EMIT.with(|c|*c.borrow_mut()=None);
    crate::RPC_PROVIDER.with(|c|c.borrow_mut().clear());
    crate::RPC_ABORT.with(|c|*c.borrow_mut()=None);
    crate::COMPACTING.with(|c|*c.borrow_mut()=None);
    crate::COMPACT_ABORT.with(|c|*c.borrow_mut()=None);
    crate::RETRY_ABORT.with(|c|*c.borrow_mut()=None);
    crate::RPC_PROMPT_IMAGES.with(|c|c.borrow_mut().clear());
    crate::AUTO_COMPACT.with(|c|c.set(true));crate::AUTO_RETRY.with(|c|c.set(true));
    crate::RETRY_BASE_MS.with(|c|c.set(crate::RETRY_BASE_MS_DEFAULT));
    crate::RETRY_ATTEMPT.with(|c|c.set(0));
    crate::tools::set_abort(None);crate::tools::set_bash_abort(None);
}
impl Scope {
    fn enter(config:&Config,abort:Arc<AtomicBool>,emit:rpc::Emit,retain_tape:bool)->Self {
        reset(retain_tape);CONFIG.with(|c|*c.borrow_mut()=Some(Arc::new(config.clone())));
        crate::tape::keep(Some(config.root.as_path()));
        crate::RPC_PROVIDER.with(|c|*c.borrow_mut()=config.provider.clone());
        crate::TOOL_EMIT.with(|c|*c.borrow_mut()=Some(emit));
        crate::RPC_ABORT.with(|c|*c.borrow_mut()=Some(abort.clone()));
        crate::COMPACT_ABORT.with(|c|*c.borrow_mut()=Some(abort.clone()));
        crate::RETRY_ABORT.with(|c|*c.borrow_mut()=Some(abort.clone()));
        crate::AUTO_RETRY.with(|c|c.set(config.auto_retry));
        crate::AUTO_COMPACT.with(|c|c.set(config.auto_compact));
        crate::tools::set_abort(Some(abort));Self {retain_tape}
    }
}
impl Drop for Scope {fn drop(&mut self){reset(self.retain_tape);}}

pub(crate) fn with_config<T>(config:&Config,work:impl FnOnce()->T)->T {
    struct Restore(Option<Arc<Config>>);
    impl Drop for Restore {fn drop(&mut self){CONFIG.with(|c|*c.borrow_mut()=self.0.take());}}
    let _before=Restore(CONFIG.with(|c|c.replace(Some(Arc::new(config.clone())))));
    work()
}
pub(crate) fn in_execution_context<T>(config:&Config,work:impl FnOnce()->Result<T,Error>)->Result<T,Error> {
    let _scope=Maintenance::enter(config);
    let _request_settings=monolex_ai::request_settings::bind(config.request_settings.clone())?;
    work()
}
pub(crate) fn in_cancellable_maintenance<T>(config:&Config,abort:Arc<AtomicBool>,work:impl FnOnce()->Result<T,Error>)->Result<T,Error> {
    let _scope=Scope::enter(config,abort,rpc::Emit::new(|_|{}),false);
    let _request_settings=monolex_ai::request_settings::bind(config.request_settings.clone())?;
    work()
}
struct Maintenance;
impl Maintenance {
    fn enter(config:&Config)->Self {
        reset(false);CONFIG.with(|c|*c.borrow_mut()=Some(Arc::new(config.clone())));
        crate::RPC_PROVIDER.with(|c|*c.borrow_mut()=config.provider.clone());
        crate::AUTO_COMPACT.with(|c|c.set(config.auto_compact));Self
    }
}
impl Drop for Maintenance {fn drop(&mut self){reset(false);}}

pub struct Job {pub work:Work,pub config:Config,pub text:String,pub emit:rpc::Emit,pub(super) dispatch_on_worker:bool}
pub struct Finished {pub slot:usize,pub work:Work,pub result:Result<String,String>,pub receipt:Option<serde_json::Value>,pub yielded:Option<crate::journal::segment::Lease>}
impl Finished {
    pub fn confirmed(&self)->bool {
        let Some(receipt)=&self.receipt else {return false;};
        if receipt["sessionId"]!=self.work.session || receipt["operationId"]!=self.work.operation {return false;}
        match receipt["state"].as_str() {
            Some("completed")=>receipt["executionOutcome"]["kind"]=="completed",
            Some("stopped")=>match receipt["executionOutcome"]["kind"].as_str() {
                Some("failed"|"cancelled"|"limited"|"panicked"|"interrupted")=>true,
                None=>receipt["executionId"].is_null(),
                _=>false,
            },
            Some("cancelled")=>receipt["executionId"].is_null(),
            _=>false,
        }
    }
}
#[path="thread_pool.rs"]
mod thread_pool;
pub use thread_pool::Pool;

pub(super) fn validate_job(job:&Job,resume:bool)->Result<rusqlite::Connection,Error>{
    let db=crate::journal::wal_io::open(&crate::tape::path(&job.config.root))?;
    validate_admission(&db,job,resume)?;
    Ok(db)
}

fn validate_admission(db:&rusqlite::Connection,job:&Job,resume:bool)->Result<(),Error>{
    let (boot,state):(String,String)=db.prepare_cached("SELECT h.boot,a.state FROM host_incarnation h,admissions a
        WHERE h.singleton=1 AND a.session_id=?1 AND a.id=?2")?.query_row(rusqlite::params![job.work.session,job.work.operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if boot!=job.work.boot || state!=if resume{"running"}else{"queued"} {
        return Err(Error::Custody("host job differs from its committed admission".into()));
    }
    super::portable::require_execution(db)
}

fn worker_journal<'a>(idle: &'a mut Option<crate::journal::Journal>, job: &Job, resume: bool)
    -> Result<&'a mut crate::journal::Journal, Error> {
    let path = crate::tape::path(&job.config.root);
    if let Some(journal) = idle.take().filter(|journal| {
        journal.connection().path().is_some_and(|open| {
            let open = std::path::Path::new(open);
            open == path || ox_native::canonicalize(path).is_ok_and(|physical| open == physical)
        })
    }) {
        match validate_admission(journal.connection(), job, resume) {
            Ok(()) => return Ok(idle.insert(journal)),
            Err(Error::Sqlite(_)) => (),
            Err(error) => return Err(error),
        }
    }
    let journal = crate::journal::Journal::configured(validate_job(job, resume)?)?;
    Ok(idle.insert(journal))
}

pub(super) fn run_with_control(job:&Job,abort:Arc<AtomicBool>,validated:&std::cell::Cell<bool>,control:Option<super::control::Control>,resume:Option<&crate::journal::segment::Lease>,slot:Option<&mut Option<crate::journal::Journal>>,
    started:Option<(super::idle_start::Started,&std::cell::Cell<bool>,super::idle_start::Warm)>)->Result<crate::prompt_segment::Exit,Error> {
    let c=&job.config;
    let _scope=Scope::enter(c,abort,job.emit.clone(),slot.is_some());
    let _request_settings=monolex_ai::request_settings::bind(c.request_settings.clone())?;
    let _provider_reset=monolex_ai::budget::bind_memory(None);
    let running=resume.is_some() || started.as_ref().is_some_and(|(s,_,_)|s.input().is_some());
    let host_journal = slot.map(|idle| worker_journal(idle, job,running)).transpose()?;
    let mut fresh = None;
    let db = match host_journal.as_deref() {
        Some(journal) => journal.connection(),
        None => fresh.insert(validate_job(job,running)?),
    };
    let local_control=control.is_some();
    let segmented=local_control || process_profile();
    if let Some(control)=control {
        REQUEST_MEMORY.with(|m|*m.borrow_mut()=Some(control.request_memory()));
        CONTEXT_MEMORY.with(|m|*m.borrow_mut()=Some(control.context_memory()));
        APPROVAL_HOST.with(|h|*h.borrow_mut()=Some(ApprovalHost {work:job.work.clone(),control:control.into()}));
    }
    validated.set(true);
    if let Some((started,entered,mut warm))=started {
        warm.basis=Some(started.basis);
        let (root,prior)=match started.start {
            super::idle_start::Start::Claimed(input)=>(None,Some(input)),
            super::idle_start::Start::Queued(lock)=>(Some(super::family::RootStart::reserved(job,started.family,lock)),None),
        };
        REQUEST_MEMORY.with(|m|*m.borrow_mut()=Some(started.domain.request.clone()));
        CONTEXT_MEMORY.with(|m|*m.borrow_mut()=Some(started.domain.context.clone()));
        DOMAIN.with(|d|*d.borrow_mut()=Some(started.domain));
        let _provider_memory=monolex_ai::budget::bind_memory(request_memory().map(|memory|memory.quota()));
        RESOURCES.with(|r|*r.borrow_mut()=Some(started.resources));
        CONTEXT.with(|s|*s.borrow_mut()=Some(started.stamp));
        let _images=super::ui_input::Images::bind(Vec::new());
        let input=crate::journal::AdmissionRef {session_id:job.work.session.clone(),id:job.work.operation.clone()};
        return crate::run_admitted_segment(vec![job.text.clone()],false,Some(job.work.session.clone()),c.model.clone(),false,
            None,true,None,&[input],Some(c.event_bytes),true,host_journal,root,Some((prior,entered,warm)));
    }
    if let Some(prior)=resume {
        if crate::abort_requested() {return crate::prompt_segment::resume(prior,None);}
    }
    let initial_lock = if local_control && !process_profile() && resume.is_none()
        && (job.dispatch_on_worker || c.local_runtime.is_some()) && c.graph.remote_leaf.is_none() && job.work.operation != "child"
    {
        Some(crate::execution_lease::ExecutionLock::acquire_prepared(&c.root, &job.work.session)?)
    } else {
        None
    };
    let mut root_start = None;
    match initial_lock {
        Some(lock) if job.dispatch_on_worker
            && !db.query_row("SELECT EXISTS(SELECT 1 FROM admission_families WHERE session_id=?1 AND admission_id=?2)
                OR EXISTS(SELECT 1 FROM execution_children WHERE child_session=?1)
                OR EXISTS(SELECT 1 FROM service_requests WHERE child_session=?1)
                OR EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2
                    AND (json_extract(payload,'$.role') IS NOT NULL OR json_extract(payload,'$.child_context') IS NOT NULL))",
                rusqlite::params![job.work.session,job.work.operation], |row| row.get::<_,bool>(0))?
            && crate::journal::Journal::next_recovery(db, &job.work.session, 0)?.is_none() => {
                root_start = Some(super::family::RootStart::prepare(job, lock)?);
            }
        lock if segmented => match super::family::bind_with_lock(&job.work, c, lock, job.dispatch_on_worker) {
            Ok(lease) => {
                if let Some(lease) = lease {retain_custody(Arc::new(lease))?;}
            }
            Err(error @ Error::Budget(_)) if resume.is_some() => return crate::prompt_segment::refuse_before_scope(resume.unwrap(),error),
            Err(error) => return Err(error),
        },
        _ => {}
    }
    if process_profile(){
        PROCESS.with(|p|{let p=p.borrow();let p=p.as_ref().expect("process scope");
            REQUEST_MEMORY.with(|m|*m.borrow_mut()=Some(p.request.clone()));
            CONTEXT_MEMORY.with(|m|*m.borrow_mut()=Some(p.context.clone()));});
    }
    if segmented && local_control {
        let host=approval_host().ok_or_else(||Error::Custody("resource host missing".into()))?;
        let control = host.control.local()?;
        let domain = match &root_start {
            Some(start) => control.bind_root_domain(&job.work, start.family()),
            None => control.bind_domain(db, &job.work),
        };
        let domain=match domain {Ok(d)=>d,
            Err(error @ Error::Budget(_)) if resume.is_some()=>return crate::prompt_segment::refuse_before_scope(resume.unwrap(),error),Err(error)=>return Err(error)};
        REQUEST_MEMORY.with(|m|*m.borrow_mut()=Some(domain.request.clone()));
        CONTEXT_MEMORY.with(|m|*m.borrow_mut()=Some(domain.context.clone()));
        DOMAIN.with(|d|*d.borrow_mut()=Some(domain));
    }
    let _provider_memory=monolex_ai::budget::bind_memory(request_memory().map(|memory|memory.quota()));
    let (seed,human_bash,images):(Option<String>,Option<String>,Option<String>)=db.prepare_cached(
        "SELECT json_extract(payload,'$.child_context'),json_extract(payload,'$.human_bash'),json_extract(payload,'$.prompt_images')
         FROM admissions WHERE session_id=?1 AND id=?2")?.query_row(
        rusqlite::params![job.work.session,job.work.operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if let Some(seed)=seed {
        let seed=serde_json::from_str(&seed).map_err(|_|Error::Custody("invalid child seed".into()))?;
        let quota=context_memory().ok_or_else(||Error::Custody("child seed verification context owner missing".into()))?;
        match crate::session::child_context::verify_in(db,&job.work.session,&seed,quota) {
            Ok(())=>{},
            Err(error @ (Error::Budget(_)|Error::Cancelled(_))) if resume.is_some()=>
                return crate::prompt_segment::refuse_before_scope(resume.unwrap(),error),
            Err(error)=>return Err(error),
        }
    }
    let stamp=super::context::load(db,&job.work.session,&job.work.operation)?;
    let mut resources=super::resources::load(db,&job.work.session,&job.work.operation)?;
    let inputs=super::queue_batch::inputs(db,&job.work.session,&job.work.operation)?;
    let mut batch_images=Vec::new();
    for member in inputs.iter().skip(1) {
        let raw:String=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",rusqlite::params![member.session_id,member.id],|r|r.get(0))?;
        let payload:serde_json::Value=serde_json::from_str(&raw)?;
        let text=payload["text"].as_str().ok_or_else(||Error::Custody("batch input text missing".into()))?.to_owned();
        let member_job=Job{work:Work{operation:member.id.clone(),..job.work.clone()},config:c.clone(),text,emit:job.emit.clone(),dispatch_on_worker:false};
        validate_admission(db,&member_job,resume.is_some())?;
        let member_resources=super::resources::load(db,&member.session_id,&member.id)?;
        resources.expanded.push_str("\n\n");resources.expanded.push_str(&member_resources.expanded);
        if let Some(images)=payload.get("prompt_images") {batch_images.extend(serde_json::from_value::<Vec<ox_host_wire::host::PromptImage>>(images.clone())?);}
    }
    super::roles::applied(db,&job.work,c,&resources)?;
    RESOURCES.with(|r|*r.borrow_mut()=Some(Arc::new(resources)));
    CONTEXT.with(|c|*c.borrow_mut()=Some(stamp));
    let native=if segmented {super::services::load(db,&job.work.session)?}else{None};
    let mut images=images.map(|value|serde_json::from_str::<Vec<ox_host_wire::host::PromptImage>>(&value)).transpose()?.unwrap_or_default();
    images.extend(batch_images);
    super::ui_input::validate_images(&images)?;
    let _images=super::ui_input::Images::bind(if resume.is_none(){images}else{Vec::new()});
    drop(fresh);
    if let Some(request)=human_bash {
        if resume.is_some() {return Err(Error::Custody("human bash cannot enter model resume".into()));}
        return super::human_bash::run(&job.work,c,serde_json::from_str(&request)?,segmented);
    }
    if let Some(request)=native {
        if resume.is_some() {return Err(Error::Custody("native service cannot enter model resume".into()));}
        return super::services::run(&job.work,c,request);
    }
    if let Some(lease)=resume {
        return crate::prompt_segment::resume(lease,host_journal);
    }
    crate::run_admitted_segment(vec![job.text.clone()],false,Some(job.work.session.clone()),c.model.clone(),false,
        None,true,None,&inputs,Some(c.event_bytes),segmented,host_journal,root_start,None)
}
