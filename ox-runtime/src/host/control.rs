use ox_host_wire::host::{Writer,Work,Command,Failure};
use serde_json::{Value,json};
use std::sync::{Arc,Mutex,atomic::{AtomicBool,AtomicU64,Ordering}};
use std::time::Instant;
use std::collections::{BTreeMap,BTreeSet};

#[derive(Clone)]
pub struct ReadPermit {connection:Arc<AtomicBool>,attachment:Option<Arc<AtomicBool>>}
impl ReadPermit {
    pub fn valid(&self)->bool {self.connection.load(Ordering::SeqCst) && self.attachment.as_ref().is_none_or(|a|a.load(Ordering::SeqCst))}
}

#[derive(Default)]
struct View {leases:Vec<(Writer,u64)>,work:Vec<(Work,Arc<AtomicBool>)>,counts:[usize;5],pins:[usize;4],accepting:bool,enrolled:bool,maintaining:bool,
    custody:BTreeMap<u64,(Work,Arc<crate::execution_lease::ExecutionLease>,Arc<AtomicBool>)>,
    connections:BTreeMap<u64,Arc<AtomicBool>>,attachments:BTreeMap<(u64,String),Arc<AtomicBool>>}
pub(super) const SHUTDOWN_GRACE_MS: u64 = 10_000;
struct Shared {coordinator:super::wake::EventWake,stirs:AtomicU64,transport:std::sync::OnceLock<Arc<super::wake::PollWake>>,boot:String,clock:Instant,view:Mutex<View>,stop:AtomicBool,stop_at:AtomicU64,busy:AtomicBool,waiting:AtomicBool,resting:AtomicBool,quiesce:AtomicBool,quiesced:AtomicBool,quiesce_grace:AtomicU64,domains:super::domains::Domains,history:Option<Arc<crate::history_range::Store>>,
    publications:Mutex<BTreeMap<String,super::worker_io::SessionFiles>>,file_workers:super::worker_io::FileWorkers}
#[derive(Clone)]
pub struct Control(Arc<Shared>);
impl Control {
    pub(super) fn wake_epoch(&self)->u64 {self.0.coordinator.epoch()}
    pub(super) fn wait_coordinator(&self,epoch:u64,bound:std::time::Duration) {self.0.coordinator.wait(epoch,bound);}
    pub(super) fn stirs(&self)->u64 {self.0.stirs.load(Ordering::SeqCst)}
    pub(super) fn wake_coordinator(&self) {self.0.stirs.fetch_add(1,Ordering::SeqCst);self.nudge_coordinator();}
    pub(super) fn nudge_coordinator(&self) {self.0.coordinator.notify();}
    pub(super) fn wake_for(&self,regular:bool) {if regular {self.nudge_coordinator();} else {self.wake_coordinator();}}
    pub(super) fn bind_transport(&self,wake:Arc<super::wake::PollWake>) {
        let _=self.0.transport.set(wake);
    }
    pub(super) fn wake_transport(&self) {
        if let Some(wake)=self.0.transport.get() {wake.notify();}
    }

    pub(crate) fn retain_custody(&self,work:&Work,lease:Arc<crate::execution_lease::ExecutionLease>)->Result<(),crate::Error> {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        if work.boot!=self.boot() || !view.work.iter().any(|(w,_)|w==work) {return Err(crate::Error::Custody("host custody registration mismatch".into()));}
        let abort=view.work.iter().find(|(w,_)|w==work).unwrap().1.clone();
        view.custody.insert(work.dispatch,(work.clone(),lease,abort));Ok(())
    }
    pub(crate) fn custody(&self,work:&Work)->Result<Arc<crate::execution_lease::ExecutionLease>,crate::Error> {
        let view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.custody.get(&work.dispatch).filter(|(w,_,_)|w==work).map(|(_,l,_)|l.clone())
            .ok_or_else(||crate::Error::Custody("host execution custody missing".into()))
    }
    pub(crate) fn release_custody(&self,work:&Work)->Result<(),crate::Error> {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        if view.custody.get(&work.dispatch).is_some_and(|(w,_,_)|w!=work) {return Err(crate::Error::Custody("host custody release mismatch".into()));}
        self.0.domains.release(work)?;
        view.custody.remove(&work.dispatch);Ok(())
    }
    pub(crate) fn abort_handle(&self,work:&Work)->Option<Arc<AtomicBool>> {
        let view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.work.iter().find(|(w,_)|w==work).map(|(_,a)|a.clone()).or_else(||view.custody.get(&work.dispatch).filter(|(w,_,_)|w==work).map(|(_,_,a)|a.clone()))
    }
    pub(crate) fn retained_controls(&self)->Vec<(Work,Arc<AtomicBool>)> {self.0.view.lock().unwrap_or_else(|p|p.into_inner()).custody.values().map(|(w,_,a)|(w.clone(),a.clone())).collect()}
    pub fn new(boot:String,clock:Instant)->Self {Self::with_history(boot,clock,None)}
pub(crate) fn with_history(boot:String,clock:Instant,history:Option<Arc<crate::history_range::Store>>)->Self {Self(Arc::new(Shared {coordinator:Default::default(),stirs:AtomicU64::new(0),transport:Default::default(),boot,clock,view:Mutex::new(View::default()),stop:AtomicBool::new(false),stop_at:AtomicU64::new(0),busy:AtomicBool::new(false),waiting:AtomicBool::new(false),resting:AtomicBool::new(false),quiesce:AtomicBool::new(false),quiesced:AtomicBool::new(false),quiesce_grace:AtomicU64::new(0),domains:super::domains::Domains::new(),history,publications:Mutex::default(),file_workers:super::worker_io::FileWorkers::new()}))}
    pub(crate) fn publication(&self,session:&str)->Option<Arc<super::worker_io::Publication>> {
        self.0.publications.lock().unwrap_or_else(|e|e.into_inner()).get(session).map(|files|files.latest.clone())
    }
    pub(super) fn publishing(&self)->bool {
        !self.0.publications.lock().unwrap_or_else(|e|e.into_inner()).is_empty()
    }
    pub(crate) fn retry_files(&self) {self.0.file_workers.retry();}
    pub(super) fn file_retry_due(&self)->bool {self.0.file_workers.retry_due()}
    pub(crate) fn publish_file(&self,session:&str,mut cursor:Option<crate::session::FileCursor>,terminal:bool,
        interval:Option<std::time::Duration>,
        quota:&Arc<ox_memory::Quota>, retained:usize,
        notice:Option<super::worker_io::FileNotice>, render:impl Fn(&mut Option<crate::session::FileCursor>,bool)->bool+Send+'static)
        ->Option<Arc<super::worker_io::Publication>> {
        use super::worker_io::{FileBatch,Publication,SessionFiles};
        let mut files=self.0.publications.lock().unwrap_or_else(|e|e.into_inner());
        let start=!files.contains_key(session);
        if start {
            let bytes=std::mem::size_of::<SessionFiles>()+std::mem::size_of::<FileBatch>()+std::mem::size_of_val(&render)+retained;
            let Ok(memory)=quota.reserve(ox_memory::Resources::bytes(bytes)) else {
                drop(files);
                self.retry_files();
                if let Some(notice)=notice {notice(None);}
                return None;
            };
            files.insert(session.to_owned(),SessionFiles {latest:Arc::new(Publication::default()),next:None,_memory:memory});
        }
        let queued=files.get_mut(session).unwrap();
        let batch=queued.next.get_or_insert_with(||FileBatch {ready:Arc::new(Publication::new(interval)),terminal:false,notices:Vec::new()});
        batch.terminal|=terminal;
        if let Some(notice)=notice {batch.notices.push(notice);}
        let ready=batch.ready.clone();
        if terminal {ready.request();}
        queued.latest=ready.clone();
        let sessions=files.len();
        drop(files);
        if start {
            let key=session.to_owned();
            let host=self.clone();
            let submitted=self.0.file_workers.submit(sessions,move || {
                let wake=host.0.publications.lock().unwrap_or_else(|e|e.into_inner())[&key].latest.clone();
                wake.coalesce();
                let batch=host.0.publications.lock().unwrap_or_else(|e|e.into_inner()).get_mut(&key).unwrap().next.take().unwrap();
                let ok=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||render(&mut cursor,batch.terminal))).unwrap_or(false);
                if !ok {cursor=None;host.retry_files();}
                for notice in batch.notices {
                    let _=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||notice(cursor.as_ref())));
                }
                batch.ready.finish(cursor.clone());
                let mut files=host.0.publications.lock().unwrap_or_else(|e|e.into_inner());
                let idle=files[&key].next.is_none();
                if idle {files.remove(&key);}
                drop(files);
                host.wake_coordinator();
                host.wake_transport();
                !idle
            });
            if !submitted {
                let failed=self.0.publications.lock().unwrap_or_else(|e|e.into_inner()).remove(session);
                if let Some(batch)=failed.and_then(|q|q.next) {
                    for notice in batch.notices {notice(None);}
                    batch.ready.finish(None);
                }
                self.retry_files();
            }
        }
        Some(ready)
    }
    pub(crate) fn history_range(&self, session: &str) -> Option<crate::history_range::Active> {
        self.0.history.as_ref()?.take(session, self.context_memory())
    }
    pub(crate) fn request_memory(&self)->Arc<super::memory::Budget>{self.0.domains.request.clone()}
    pub(crate) fn context_memory(&self)->Arc<ox_memory::Quota>{self.0.domains.context.clone()}
    pub(crate) fn resource_snapshot(&self)->Value {self.0.domains.snapshot()}
    pub(crate) fn checkpoint_owner(&self,work:&Work)->Result<Arc<ox_memory::Quota>,crate::Error> {
        if work.boot!=self.boot(){return Err(crate::Error::Custody("checkpoint owner boot mismatch".into()));}
        self.0.domains.checkpoint_owner(work)
    }
    pub(crate) fn bind_domain(&self,db:&rusqlite::Connection,work:&Work)->Result<Arc<super::domains::Execution>,crate::Error> {
        if work.boot!=self.boot() {return Err(crate::Error::Custody("resource owner boot mismatch".into()));}
        self.0.domains.bind(db,work)
    }
    pub(super) fn bind_root_domain(&self, work: &Work, family: &str) -> Result<Arc<super::domains::Execution>, crate::Error> {
        if work.boot!=self.boot() {return Err(crate::Error::Custody("resource owner boot mismatch".into()));}
        self.0.domains.bind_identity(work, family)
    }
    pub fn boot(&self)->&str {&self.0.boot}
    pub(crate) fn clock_ms(&self)->u64 {self.now()}
    pub(crate) fn approval_writer(&self,work:&Work)->Result<Writer,Failure> {
        if self.stopping() || work.boot!=self.boot() {return Err(Failure::Unauthorized);}
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        if self.stopping() {return Err(Failure::Unauthorized);}
        if !view.work.iter().any(|(current,abort)|current==work && !abort.load(Ordering::SeqCst)) {return Err(Failure::Unauthorized);}
        let now=self.now();
        view.leases.iter().find(|(w,expires)|w.boot==work.boot && w.session==work.session
            && w.generation==work.generation && *expires>now).map(|(w,_)|w.clone()).ok_or(Failure::Unauthorized)
    }
    pub(crate) fn question_writer(&self,work:&Work,operator:&str,generation:u64)->Result<Writer,Failure> {
        if operator==work.session {
            if generation!=work.generation {return Err(Failure::Unauthorized);}
            return self.approval_writer(work);
        }
        if self.stopping() || work.boot!=self.boot() {return Err(Failure::Unauthorized);}
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        if self.stopping() {return Err(Failure::Unauthorized);}
        if !view.work.iter().any(|(current,abort)|current==work && !abort.load(Ordering::SeqCst)) {return Err(Failure::Unauthorized);}
        let now=self.now();
        view.leases.iter().find(|(w,expires)|w.boot==work.boot && w.session==operator && w.generation==generation && *expires>now)
            .map(|(w,_)|w.clone()).ok_or(Failure::Unauthorized)
    }
    pub(crate) fn attended(&self,session:&str)->bool {
        let view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.attachments.iter().any(|((_,attached),live)|attached==session && live.load(Ordering::SeqCst))
    }
    fn now(&self)->u64 {self.0.clock.elapsed().as_millis().min(i64::MAX as u128) as u64}
    pub fn publish(&self,leases:Vec<(Writer,u64)>,work:Vec<(Work,Arc<AtomicBool>)>,counts:[usize;5],accepting:bool) {
        self.publish_with_pins(leases,work,counts,accepting,[0;4],false,false);
    }
    pub fn publish_with_pins(&self,leases:Vec<(Writer,u64)>,work:Vec<(Work,Arc<AtomicBool>)>,counts:[usize;5],accepting:bool,pins:[usize;4],enrolled:bool,maintaining:bool) {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.leases=leases;view.work=work;view.counts=counts;view.accepting=accepting;view.pins=pins;view.enrolled=enrolled;view.maintaining=maintaining;
    }
    pub fn publish_reads(&self,connections:Vec<u64>,attachments:Vec<(u64,String)>) {
        let connections:BTreeSet<_>=connections.into_iter().collect();
        let attachments:BTreeSet<_>=attachments.into_iter().collect();
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.connections.retain(|id,live|{let keep=connections.contains(id);if !keep{live.store(false,Ordering::SeqCst);}keep});
        view.attachments.retain(|key,live|{let keep=attachments.contains(key);if !keep{live.store(false,Ordering::SeqCst);}keep});
        for id in connections {view.connections.entry(id).or_insert_with(||Arc::new(AtomicBool::new(true)));}
        for key in attachments {view.attachments.entry(key).or_insert_with(||Arc::new(AtomicBool::new(true)));}
    }
    pub fn read_permit(&self,connection:u64,session:Option<&str>)->Result<ReadPermit,Failure> {
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        let live=view.connections.get(&connection).ok_or(Failure::Unauthorized)?.clone();
        let attachment=session.and_then(|s|view.attachments.get(&(connection,s.into())).cloned());
        let permit=ReadPermit {connection:live,attachment};
        if !permit.valid(){return Err(Failure::Unauthorized);}Ok(permit)
    }
    pub fn register(&self,work:Work,abort:Arc<AtomicBool>) {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        if self.stopping() {abort.store(true,Ordering::SeqCst);}
        view.work.retain(|(w,_)|w!=&work);view.work.push((work,abort));
    }
    pub fn hello(&self,connection:u64)->Result<Value,Failure> {
        let view=match self.0.view.try_lock() {
            Ok(view)=>view,
            Err(std::sync::TryLockError::WouldBlock)=>return Err(Failure::Busy),
            Err(std::sync::TryLockError::Poisoned(error))=>error.into_inner(),
        };
        let [resident,active,pending,bytes,uncertain]=view.counts;
        let at_rest=[active,pending,uncertain]==[0;3] && view.pins==[0;4] && view.work.is_empty() && !view.maintaining && !crate::mcp::in_use() && !crate::tools::terminal::in_use();
        let stopping = self.stopping();
        let elapsed = if stopping { self.shutdown_elapsed_ms() } else { None };
        let overdue=elapsed.is_some_and(|ms|ms>=SHUTDOWN_GRACE_MS);
        let quarantine=overdue.then(||json!({"reason":"shutdown_deadline","durable":false,
            "source":"control_snapshot","resident_sessions":resident,"active_slots":active,
            "pending_operations":pending,"pending_bytes":bytes,"uncertain_operations":uncertain,
            "pins":{"pending_write":view.pins[0],"task":view.pins[1],"approval":view.pins[2],"checkpoint":view.pins[3]}}));
        Ok(json!({"boot":self.boot(),"pid":std::process::id(),"connections":view.connections.values().filter(|v|v.load(Ordering::SeqCst)).count(),"connection":connection,"version":1,"control_snapshot":true,
            "request_buffer_reservations":self.request_memory().snapshot(),
            "context_reservations":super::memory::context_snapshot(&self.context_memory()),
            "resource_domains":self.resource_snapshot(),
            "capabilities":ox_host_wire::host::CAPABILITIES,
            "tool_containment":crate::tools::containment_capabilities(),
            "residency_pins":{"pending_write":view.pins[0],"task":view.pins[1],"approval":view.pins[2],"checkpoint":view.pins[3]},
            "at_rest":at_rest,"stopping":stopping,"quiescing":self.quiescing(),"quiesced":self.quiesced(),"accepting":view.accepting && !stopping && !self.quiescing(),"coordinator_busy":self.0.busy.load(Ordering::SeqCst),
            "shutdown":{"requested":stopping,"elapsed_ms":elapsed,"grace_ms":SHUTDOWN_GRACE_MS,
                "deadline_exceeded":overdue,"quarantine":quarantine},
            "residency":{"resident":resident,"active":active,"pending":pending,"pending_bytes":bytes,"uncertain":uncertain}}))
    }
    fn authorize_writer(&self,view:&View,connection:u64,writer:&Writer)->Result<(),Failure> {
        if writer.connection!=connection || writer.boot!=self.boot() {return Err(Failure::Unauthorized);}
        if !view.leases.iter().any(|(w,expires)|w==writer && *expires>self.now()) {return Err(Failure::Unauthorized);}
        Ok(())
    }
    pub(super) fn check_writer(&self,connection:u64,writer:&Writer)->Result<(),Failure> {
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        self.authorize_writer(&view,connection,writer)
    }
    pub fn cancel(&self,connection:u64,writer:&Writer,operation:&str)->Result<Option<Value>,Failure> {
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        self.authorize_writer(&view,connection,writer)?;
        if view.enrolled {return Ok(None);}
        let Some((_,abort))=view.work.iter().find(|(w,_)|w.session==writer.session && w.operation==operation
            && w.boot==writer.boot && w.generation==writer.generation) else {return Ok(None);};
        abort.store(true,Ordering::SeqCst);
        Ok(Some(json!({"signal_sent":true,"durable":false})))
    }
    pub fn disconnect(&self,connection:u64) {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        view.leases.retain(|(w,_)|w.connection!=connection);
        if let Some(live)=view.connections.get(&connection){live.store(false,Ordering::SeqCst);}
        for ((c,_),live) in &view.attachments {if *c==connection{live.store(false,Ordering::SeqCst);}}
    }
    pub fn prepare(&self,connection:u64,command:&Command) {
        let mut view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        match command {
            Command::ReleaseWriter {writer} if writer.connection==connection=>view.leases.retain(|(w,_)|w!=writer),
            Command::Detach {session}=>{
                view.leases.retain(|(w,_)|w.connection!=connection || &w.session!=session);
                if let Some(live)=view.attachments.get(&(connection,session.clone())){live.store(false,Ordering::SeqCst);}
            },
            Command::RenewWriter {writer,ttl_ms} if writer.connection==connection && *ttl_ms>0 && *ttl_ms<=300_000=>{
                if let Some((_,expires))=view.leases.iter_mut().find(|(w,_)|w==writer) {*expires=(*expires).min(self.now().saturating_add(*ttl_ms));}
            },_=>{},
        }
    }
    pub fn request_stop(&self) {
        let _ = self.0.stop_at.compare_exchange(0,self.now().saturating_add(1),Ordering::SeqCst,Ordering::SeqCst);
        if !self.0.stop.swap(true,Ordering::SeqCst) {self.wake_coordinator();self.wake_transport();}
        let view=self.0.view.lock().unwrap_or_else(|p|p.into_inner());
        for (_,abort) in &view.work {abort.store(true,Ordering::SeqCst);}
    }
    pub fn stop_host(&self,connection:u64,boot:&str)->Result<Value,Failure> {
        let view=self.0.view.try_lock().map_err(|_|Failure::Busy)?;
        if boot!=self.boot() {return Err(Failure::Stale);}
        if !view.connections.get(&connection).is_some_and(|v|v.load(Ordering::SeqCst)) {return Err(Failure::Unauthorized);}
        let _=self.0.stop_at.compare_exchange(0,self.now().saturating_add(1),Ordering::SeqCst,Ordering::SeqCst);
        if !self.0.stop.swap(true,Ordering::SeqCst) {self.wake_coordinator();self.wake_transport();}
        for (_,abort) in &view.work {abort.store(true,Ordering::SeqCst);}
        Ok(json!({"boot":self.boot(),"stop_requested":true,"completion_confirmed":false}))
    }
    pub fn stopping(&self)->bool {self.0.stop.load(Ordering::SeqCst)}
    pub fn request_quiesce(&self,grace_ms:u64) {
        let _=self.0.quiesce_grace.compare_exchange(0,grace_ms.clamp(1,300_000)+1,Ordering::SeqCst,Ordering::SeqCst);
        if !self.0.quiesce.swap(true,Ordering::SeqCst) {self.wake_coordinator();self.wake_transport();}
    }
    pub fn quiescing(&self)->bool {self.0.quiesce.load(Ordering::SeqCst)}
    pub fn quiesced(&self)->bool {self.0.quiesced.load(Ordering::SeqCst)}
    pub(crate) fn quiesce_grace_ms(&self)->u64 {let raw=self.0.quiesce_grace.load(Ordering::SeqCst);if raw==0 {SHUTDOWN_GRACE_MS}else{raw-1}}
    pub(crate) fn confirm_quiesced(&self) {if !self.0.quiesced.swap(true,Ordering::SeqCst) {self.wake_transport();}}
    pub fn shutdown_elapsed_ms(&self)->Option<u64> {
        let at=self.0.stop_at.load(Ordering::SeqCst);
        (at!=0).then(||self.now().saturating_sub(at-1))
    }
    pub fn shutdown_overdue(&self)->bool {self.shutdown_elapsed_ms().is_some_and(|ms|ms>=SHUTDOWN_GRACE_MS)}
    pub fn set_busy(&self,busy:bool) {self.0.busy.store(busy,Ordering::SeqCst);}
    pub(crate) fn set_waiting(&self,waiting:bool) {self.0.waiting.store(waiting,Ordering::SeqCst);}
    pub(crate) fn waiting(&self)->bool {self.0.waiting.load(Ordering::SeqCst)}
    pub(super) fn set_resting(&self,resting:bool) {self.0.resting.store(resting,Ordering::SeqCst);}
    pub(super) fn pause(&self)->std::time::Duration {
        std::time::Duration::from_millis(if self.0.resting.load(Ordering::SeqCst) {1000} else {100})
    }
}

