use super::{store::Store,worker::Config};
use crate::Error;
use serde_json::{json,Value};
use std::{cell::RefCell,collections::BTreeMap,sync::{Arc,Mutex,MutexGuard,atomic::{AtomicBool,Ordering}},thread::JoinHandle};

#[derive(Default)]
struct Gate {committed:bool}
thread_local! {static GATE:RefCell<Option<Arc<Mutex<Gate>>>>=const {RefCell::new(None)};}

pub(crate) struct CommitGate(Arc<Mutex<Gate>>);
pub(crate) struct CommitGuard<'a>(MutexGuard<'a,Gate>);
impl CommitGate {
    pub(crate) fn lock(&self)->Result<CommitGuard<'_>,Error> {
        self.0.lock().map(CommitGuard).map_err(|_|Error::Custody("compaction commit gate poisoned".into()))
    }
}
impl CommitGuard<'_> {pub(crate) fn committed(&mut self){self.0.committed=true;}}
pub(crate) fn commit_gate()->Option<CommitGate> {GATE.with(|slot|slot.borrow().clone().map(CommitGate))}
struct Binding;
impl Drop for Binding {fn drop(&mut self){GATE.with(|slot|*slot.borrow_mut()=None);}}

struct Job {
    session:String,abort:Arc<AtomicBool>,gate:Arc<Mutex<Gate>>,
    thread:Option<JoinHandle<Result<Completed,Error>>>,
    outcome:Option<Result<Completed,Error>>,
}
struct Completed {value:Value,compacted:usize,kept:usize}
enum Task {Compact(Option<String>),Navigate(String)}
#[derive(Default)]
pub(crate) struct Jobs {active:BTreeMap<String,Job>,finished:BTreeMap<String,(String,Value)>,control:Option<super::control::Control>}
impl Jobs {
    pub(super) fn bind_control(&mut self,control:super::control::Control) {self.control=Some(control);}
    pub(super) fn has_active(&self)->bool {!self.active.is_empty()}
    pub(crate) fn active(&self,session:&str)->bool {self.active.values().any(|job|job.session==session)}
    pub(crate) fn start(&mut self,store:&Store,config:Config,session:String,instructions:Option<String>)->Result<Value,Error> {
        self.launch(store,config,session,Task::Compact(instructions))
    }
    pub(crate) fn start_navigation(&mut self,store:&Store,config:Config,session:String,at:String)->Result<Value,Error> {
        self.launch(store,config,session,Task::Navigate(at))
    }
    fn launch(&mut self,store:&Store,config:Config,session:String,task:Task)->Result<Value,Error> {
        if self.active(&session) {return Err(Error::Budget("compaction capacity occupied".into()));}
        let lease=crate::execution_lease::ExecutionLease::acquire_admin(&config.root,&session)?;
        let id=uuid::Uuid::new_v4().to_string();
        store.compaction_started(&session,&id,"manual")?;
        let abort=Arc::new(AtomicBool::new(false));let gate=Arc::new(Mutex::new(Gate::default()));
        let (thread_abort,thread_gate,thread_session,thread_id,boot)=(abort.clone(),gate.clone(),session.clone(),id.clone(),store.boot().to_owned());
        let wake=self.control.clone();
        let thread=std::thread::Builder::new().name("host-compaction".into()).spawn(move || {
            let _notify=super::wake::OnFinish(wake);
            let _lease=lease;
            let _auth=crate::journal::auth_dispatch::maintenance(&thread_session,&thread_id,&boot);
            GATE.with(|slot|*slot.borrow_mut()=Some(thread_gate));let _binding=Binding;
            super::worker::in_cancellable_maintenance(&config,thread_abort,||match task {
                Task::Compact(instructions)=>{
                    let folded=crate::compact_session(&thread_session,&config.model,&config.thinking,instructions.as_deref())?;
                    Ok(Completed{value:json!({"summary":folded.summary,"firstKeptEntryId":folded.first_kept,"tokensBefore":folded.tokens_before}),compacted:folded.compacted,kept:folded.kept})
                },
                Task::Navigate(at)=>{
                    let value=crate::session::Session::navigate_summary_leased(&config.root,&thread_session,&at,&config.provider,&config.model,&config.thinking)?;
                    Ok(Completed{value,compacted:0,kept:0})
                },
            })
        });
        match thread {
            Ok(thread)=>{self.active.insert(id.clone(),Job{session:session.clone(),abort,gate,thread:Some(thread),outcome:None});},
            Err(error)=>{store.compaction_finished(&session,&id,None,0,0,Some(&error.to_string()))?;return Err(error.into());},
        }
        Ok(json!({"accepted":true,"session":session,"compaction":id,"state":"running"}))
    }
    pub(crate) fn reap(&mut self,store:&Store)->Result<(),Error> {
        let ids:Vec<_>=self.active.iter().filter(|(_,job)|job.outcome.is_some() || job.thread.as_ref().is_some_and(|thread|thread.is_finished())).map(|(id,_)|id.clone()).collect();
        for id in ids {
            let job=self.active.get_mut(&id).expect("selected job");
            if job.outcome.is_none() {job.outcome=Some(job.thread.take().expect("owned worker").join()
                .unwrap_or_else(|_|Err(Error::Custody("compaction worker panicked".into()))));}
            let value=match job.outcome.as_ref().expect("joined result") {
                Ok(folded)=>{
                    let revision:i64=store.db()?.query_row("SELECT revision FROM session_documents WHERE session_id=?1",[&job.session],|row|row.get(0))?;
                    store.compaction_finished(&job.session,&id,Some(revision),folded.compacted,folded.kept,None)?;
                    let mut result=folded.value.clone();result["revision"]=json!(revision);
                    json!({"compaction":id,"state":"completed","result":result})
                },
                Err(error)=>{
                    store.compaction_finished(&job.session,&id,None,0,0,Some(&error.to_string()))?;
                    json!({"compaction":id,"state":if job.abort.load(Ordering::SeqCst){"cancelled"}else{"failed"},"error":error.to_string()})
                },
            };
            let session=job.session.clone();self.active.remove(&id);
            if self.finished.len()>=64 {if let Some(old)=self.finished.keys().next().cloned(){self.finished.remove(&old);}}
            self.finished.insert(id,(session,value));
        }
        Ok(())
    }
    pub(crate) fn status(&mut self,store:&Store,session:&str,id:&str)->Result<Value,Error> {
        self.reap(store)?;
        if let Some(job)=self.active.get(id).filter(|job|job.session==session) {
            return Ok(json!({"compaction":id,"state":"running","cancellationRequested":job.abort.load(Ordering::SeqCst)}));
        }
        self.finished.get(id).filter(|(owner,_)|owner==session).map(|(_,result)|result.clone())
            .ok_or_else(||Error::Usage("unknown compaction".into()))
    }
    pub(crate) fn abort(&mut self,store:&Store,session:&str,id:&str)->Result<Value,Error> {
        self.reap(store)?;
        let Some(job)=self.active.get(id).filter(|job|job.session==session) else {
            let status=self.status(store,session,id)?;
            return Ok(json!({"compaction":id,"cancelled":false,"state":status["state"]}));
        };
        let gate=job.gate.lock().map_err(|_|Error::Custody("compaction commit gate poisoned".into()))?;
        if gate.committed {return Ok(json!({"compaction":id,"cancelled":false,"state":"committed"}));}
        job.abort.store(true,Ordering::SeqCst);
        Ok(json!({"compaction":id,"cancelled":true,"state":"cancelling"}))
    }
}
impl Drop for Jobs {
    fn drop(&mut self) {
        for job in self.active.values(){job.abort.store(true,Ordering::SeqCst);}
        for job in self.active.values_mut(){if let Some(thread)=job.thread.take(){let _=thread.join();}}
    }
}

