use super::{run_with_control,Finished,Job};
use crate::{host::control::Control,journal::{AdmissionRef,Journal},Error};
use ox_host_wire::host::Work;
use std::{sync::{Arc,mpsc::{self,Receiver,SyncSender},atomic::{AtomicBool,Ordering}},thread::{self,JoinHandle}};

struct Dispatch {job:Job,abort:Arc<AtomicBool>,control:Option<Control>,resume:Option<crate::journal::segment::Lease>,
    started:Option<Box<crate::host::idle_start::Started>>,journal:Option<Journal>}
enum Assignment {
    Run(Dispatch),
    Reserved {config:Box<super::Config>,control:Control,session:String,ready:SyncSender<crate::execution_lease::ExecutionLock>,
        workspace:Receiver<crate::execution_context::Directory>,inputs:Receiver<(crate::host::context::Stamp,Arc<crate::host::resources::Resources>)>,
        prepared:Arc<AtomicBool>,dispatch:Receiver<Dispatch>},
}
pub(super) struct Slot {
    sender:Option<SyncSender<Assignment>>, thread:Option<JoinHandle<()>>, abort:Arc<AtomicBool>,
    pub(super) busy:bool, pub(super) work:Option<Work>, journal:Option<Journal>,
}
pub struct Pool {
    initial:usize,
    retiring:Vec<JoinHandle<()>>,
    pub(super) slots:Vec<Slot>, completions:Receiver<(Finished,Option<Journal>)>, finished:mpsc::Sender<(Finished,Option<Journal>)>,
    control:Option<Control>, closed:bool,
}

pub(in crate::host) struct Reserved<'a> {slot:&'a mut Slot,sender:SyncSender<Dispatch>,ready:crate::host::idle_start::Preparation}
impl Reserved<'_> {
    pub(in crate::host) fn writer(&mut self)->(&mut Journal,&crate::host::idle_start::Preparation) {
        (self.slot.journal.as_mut().expect("reserved worker journal"),&self.ready)
    }
    pub(in crate::host) fn start(self,job:Job,started:crate::host::idle_start::Started,control:Control)->Result<(),Error> {
        let abort=Arc::new(AtomicBool::new(false));
        let work=job.work.clone();
        control.register(work.clone(),abort.clone());
        if let Some(input)=started.input() {control.retain_custody(&work,input.claimed.custody.clone())?;}
        self.sender.send(Dispatch {job,abort:abort.clone(),control:Some(control),resume:None,started:Some(Box::new(started)),journal:self.slot.journal.take()})
            .map_err(|_|Error::Custody("reserved worker disconnected".into()))?;
        self.slot.busy=true;self.slot.work=Some(work);self.slot.abort=abort;
        Ok(())
    }
}

impl Pool {
    pub fn new(count:usize)->std::io::Result<Self> {
        let (finished,completions)=mpsc::channel();
        let mut pool=Self {initial:count,retiring:Vec::new(),slots:Vec::new(),completions,finished,control:None,closed:false};
        for _ in 0..count {pool.add_slot()?;}
        Ok(pool)
    }
    fn add_slot(&mut self)->std::io::Result<()> {
        let slot=self.slots.len();let tx=self.finished.clone();
        {
            let (sender,rx)=mpsc::sync_channel::<Assignment>(1);let tx=tx.clone();
            let abort=Arc::new(AtomicBool::new(false));
            let thread=thread::Builder::new().name(format!("ox-worker-{slot}")).spawn(move || {
                while let Ok(assignment)=rx.recv() {
                    let mut warm=crate::host::idle_start::Warm::default();
                    let Dispatch {job,abort,control,resume,started,mut journal}=match assignment {
                        Assignment::Run(dispatch)=>dispatch,
                        Assignment::Reserved {config,control,session,ready,workspace,inputs,prepared,dispatch}=>{
                            if let (Ok(lock),Ok(directory))=(crate::execution_lease::ExecutionLock::acquire_prepared(&config.root,&session),workspace.recv()) {
                                let cwd=crate::execution_context::CwdScope::enter_directory(directory);
                                if ready.send(lock).is_ok() {
                                    warm=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||
                                        crate::host::idle_start::Warm::prepare(&control,&config,&session,inputs))).unwrap_or_default();
                                    warm.directory=Some(cwd);
                                    prepared.store(warm.has_history(),Ordering::Release);
                                }
                            }
                            drop(ready);
                            match dispatch.recv(){Ok(task)=>task,Err(_)=>continue}
                        }
                    };
                    let active=started.as_ref().and_then(|s|s.input().map(|input|input.operation.clone()));
                    let entered=std::cell::Cell::new(false);
                    let predecessor=control.as_ref().and_then(|host|host.publication(&job.work.session));
                    if let Some(prior)=&predecessor {
                        if !job.config.executor.is_in_process() {let _=prior.wait();}
                    }
                    let keep_journal = control.is_some() && job.config.executor.is_in_process();
                    if !keep_journal { journal = None; crate::tape::keep(None); }
                    let wake=control.clone();
                    let validated=std::cell::Cell::new(false);
                    let rejection=std::cell::Cell::new("host_worker_failed_before_claim");
                    let result=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||{
                        #[cfg(unix)]
                        if job.config.executor.placed()==super::Executor::Subprocess {
                            let control=control.ok_or_else(||Error::Custody("subprocess requires native host custody".into()))?;
                            return crate::host::process_executor::run(&job,abort,&validated,control,resume.as_ref());
                        }
                        run_with_control(&job,abort,&validated,control,resume.as_ref(),keep_journal.then_some(&mut journal),started.map(|s|(*s,&entered,warm)))
                    }))
                        .map_err(|_|"native worker panicked".to_string()).and_then(|r|r.map_err(|e| {
                            rejection.set(match &e {Error::Conflict(_)=>"host_context_conflict",Error::Deny(_)=>"host_policy_denied",
                                Error::Budget(_)|Error::Limited=>"host_budget_exceeded",
                                Error::Usage(_)=>"host_invalid_request",_=>"host_worker_failed_before_claim"});
                            let text=e.to_string();let mut bounded:String=text.chars().take(1024).collect();
                            if bounded.len()<text.len(){bounded.push_str(" [truncated]");}bounded
                        }));
                    if let (Some(op),Err(error))=(active.as_deref(),&result) {
                        if !entered.get() {
                            if journal.is_none() {journal=Journal::open(&job.config.root).ok();}
                            if let Some(j)=journal.as_mut() {let _=j.finish_failed_start(op,&Error::Custody(error.clone()));}
                        }
                    }
                    let (result,yielded)=match result {Ok(crate::prompt_segment::Exit::Completed(id))=>(Ok(id),None),
                        Ok(crate::prompt_segment::Exit::Yielded(lease))=>(Ok(job.work.session.clone()),Some(lease)),Err(e)=>(Err(e),None)};
                    if result.is_err() || journal.as_ref().is_some_and(|j| !j.connection().is_autocommit()) {
                        journal = None;
                        crate::tape::keep(None);
                    }
                    let input=AdmissionRef {session_id:job.work.session.clone(),id:job.work.operation.clone()};
                    let mut receipt = None;
                    if yielded.is_none() {
                        if let Some(j) = journal.as_ref() {
                            receipt = j.get_admission(&input).ok();
                        }
                        if receipt.is_none() {
                            journal = None;
                            crate::tape::keep(None);
                            receipt = (|| {
                                let mut j = if wake.is_some() {
                                    Journal::configured(crate::journal::wal_io::open(&crate::tape::path(&job.config.root))?)?
                                } else { Journal::open(&job.config.root)? };
                                if result.is_err() && validated.get() {
                                    let inputs = j.batch_inputs(&input.session_id, &input.id)?;
                                    j.reject_unclaimed(&inputs, rejection.get())?;
                                }
                                j.get_admission(&input)
                            })().ok();
                        }
                    }
                    let work=job.work.clone();drop(job);
                    if tx.send((Finished {slot,work,result,receipt,yielded},journal)).is_err(){break;}
                    if let Some(control)=wake {control.wake_coordinator();control.wake_transport();}
                }
            })?;
            self.slots.push(Slot {sender:Some(sender),thread:Some(thread),abort,busy:false,work:None,journal:None});
        }
        Ok(())
    }
    pub(in crate::host) fn bind_control(&mut self,control:Control) {self.control=Some(control);}
    pub(in crate::host) fn reserve(&mut self,work:&Work,config:&super::Config,db:&rusqlite::Connection)->Option<Reserved<'_>> {
        let slot=self.slots.iter_mut().find(|s|!s.busy && s.sender.is_some()
            && s.journal.as_ref().is_some_and(|j|j.connection().path()==db.path()))?;
        let (sender,reservation)=mpsc::sync_channel(1);
        let (ready,readiness)=mpsc::sync_channel(1);
        let (inputs,frozen)=mpsc::sync_channel(1);
        let (workspace,admitted)=mpsc::sync_channel(1);
        let prepared=Arc::new(AtomicBool::new(false));
        slot.sender.as_ref()?.try_send(Assignment::Reserved {config:Box::new(config.clone()),control:self.control.clone()?,
            session:work.session.clone(),ready,workspace:admitted,inputs:frozen,prepared:prepared.clone(),dispatch:reservation}).ok()?;
        Some(Reserved {slot,sender,ready:crate::host::idle_start::Preparation {lock:readiness,workspace,inputs,prepared}})
    }
    pub fn submit_registered(&mut self,job:Job,register:impl FnOnce(&Work,Arc<AtomicBool>))->Result<(),Job> {
        self.deliver(job,None,Arc::new(AtomicBool::new(false)),register)
    }
    pub(crate) fn resume_registered(&mut self,job:Job,lease:crate::journal::segment::Lease,abort:Arc<AtomicBool>)->Result<(),Job> {
        self.deliver(job,Some(lease),abort,|_,_|{})
    }
    fn deliver(&mut self,job:Job,resume:Option<crate::journal::segment::Lease>,abort:Arc<AtomicBool>,register:impl FnOnce(&Work,Arc<AtomicBool>))->Result<(),Job> {
        if !self.closed && !self.slots.iter().any(|s|!s.busy && s.sender.is_some()) && self.add_slot().is_err() {return Err(job);}
        let Some(slot)=self.slots.iter_mut().find(|s|!s.busy && s.sender.is_some()) else {return Err(job);};
        let work=job.work.clone();
        register(&work,abort.clone());
        match slot.sender.as_ref().unwrap().try_send(Assignment::Run(Dispatch {job,abort:abort.clone(),control:self.control.clone(),resume,started:None,journal:slot.journal.take()})) {
            Ok(())=>{slot.busy=true;slot.work=Some(work);slot.abort=abort;Ok(())},
            Err(mpsc::TrySendError::Full(Assignment::Run(dispatch))|mpsc::TrySendError::Disconnected(Assignment::Run(dispatch)))=>{
                slot.journal=dispatch.journal;Err(dispatch.job)
            }
            Err(_)=>unreachable!(),
        }
    }
    pub fn poll(&mut self)->Option<Finished> {
        let (finished,journal)=self.completions.try_recv().ok()?;
        let valid=self.slots.get(finished.slot).is_some();
        if !valid {self.request_stop();return None;}
        self.slots[finished.slot].busy=false;self.slots[finished.slot].work=None;self.slots[finished.slot].journal=journal;Some(finished)
    }
    pub(in crate::host) fn release_idle_workers(&mut self) {
        self.retiring.retain(|thread| !thread.is_finished());
        if self.slots.len() > self.initial && self.slots.iter().all(|slot| !slot.busy) {
            self.retiring.extend(self.slots.drain(self.initial..).filter_map(|slot| slot.thread));
        }
    }
    pub fn available(&self)->bool {!self.closed}
    pub fn controls(&self)->Vec<(Work,Arc<AtomicBool>)> {
        self.slots.iter().filter_map(|s|s.work.as_ref().map(|w|(w.clone(),s.abort.clone()))).collect()
    }
    pub fn cancel(&self,work:&Work)->bool {
        let Some(slot)=self.slots.iter().find(|s|s.work.as_ref()==Some(work)) else {return false;};
        slot.abort.store(true,Ordering::SeqCst);true
    }
    pub fn request_stop(&mut self) {
        self.closed=true;
        for slot in &mut self.slots {if slot.sender.take().is_some() || slot.busy {slot.abort.store(true,Ordering::SeqCst);}}
    }
    pub fn close_when_idle(&mut self)->bool {
        if self.slots.iter().any(|slot|slot.busy) {return false;}
        self.closed=true;
        for slot in &mut self.slots {slot.sender.take();}true
    }
    pub fn stopped(&self)->bool {self.slots.iter().all(|s|s.thread.as_ref().is_none_or(|t|t.is_finished()))
        && self.retiring.iter().all(JoinHandle::is_finished)
        && !self.control.as_ref().is_some_and(|host|host.publishing())}
}
impl Drop for Pool {fn drop(&mut self){self.request_stop();}}
