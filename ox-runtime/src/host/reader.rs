use super::{control::{Control,ReadPermit},store::HostLock,runtime::{failure,identity}};
use super::events::CountCache;
use crate::{Error,journal::AdmissionRef};
use ox_host_wire::host::{Command,Failure,ManagementAction};
use rusqlite::{Connection,OpenFlags,OptionalExtension,params};
use serde_json::{Value,json};
use std::{path::PathBuf,sync::{Arc,mpsc::{self,Sender,Receiver},atomic::{AtomicBool,Ordering}},thread::{self,JoinHandle},time::Duration};

pub fn handles(command:&Command)->bool {matches!(command,Command::GetResident {}|Command::GetResidentExport {}|Command::Manage {action:ManagementAction::Cancel {},..}|Command::GetManagement {..}|Command::GetGraph {..}|Command::GetEvents {..}|Command::SessionList {..}|Command::OlderSessions {..}|Command::ListOperations {..}|Command::GetResources {..}|Command::GetOperation {..}|Command::GetArtifacts {..}|Command::GetApproval {..}|Command::GetSnapshot {..}|Command::GetHistory {..}|Command::GetSessionUsage {..}|Command::Subscribe {..})}
fn session(command:&Command)->Option<&str> {match command {
    Command::GetGraph {session,..}|Command::GetEvents {session,..}|Command::ListOperations {session,..}|Command::GetResources {session}|Command::GetOperation {session,..}|Command::GetArtifacts {session,..}|Command::GetApproval {session,..}|Command::GetSnapshot {session,..}|Command::GetHistory {session,..}|Command::GetSessionUsage {session,..}|Command::Subscribe {session,..}=>Some(session),_=>None,
}}
pub fn catalog(db:&Connection,after:Option<String>,limit:u16)->Result<Value,Error> {
    super::management::catalog(db,after,limit)
}

pub(super) fn operations(db:&mut Connection,session:&str,after:Option<&str>,limit:u16)->Result<Value,Error> {
    let tx=db.transaction()?;
    let ids=crate::journal::intake::admission_page_ids(&tx,session,after,limit)?;
    let mut rows=Vec::with_capacity(ids.len().min(usize::from(limit)));
    let mut bytes=0usize;
    let mut more=ids.len()>usize::from(limit);
    for id in ids.iter().take(usize::from(limit)) {
        let receipt=super::events::operation_summary_in(&tx,&AdmissionRef {session_id:session.into(),id:id.clone()})?;
        let size=serde_json::to_vec(&receipt)?.len();
        if !rows.is_empty() && size>(512*1024usize).saturating_sub(bytes) {more=true;break;}
        bytes+=size;rows.push(receipt);
    }
    let next=if more {rows.last().map(|row|row["operationId"].clone())}else{None};
    tx.commit()?;
    Ok(json!({"sessionId":session,"operations":rows,"next":next,"observation_only":true}))
}
fn read_checked(db:&mut Connection,cache:&mut CountCache,command:Command,cancelled:impl Fn()->bool)->Result<Value,Error> {
    match command {
        Command::GetResident {}=>super::residency::observation(db),
        Command::GetResidentExport {}=>super::resident_export::observation(db),
        Command::SessionList {after,limit}=>catalog(db,after,limit),
        Command::OlderSessions {after,limit}=>super::management::older(db,after,limit),
        Command::GetManagement {session,cursor,approvals_only}=>super::management::detail(db,&session,cursor.as_deref(),approvals_only==Some(true)),
        Command::GetGraph {session,operation,after,limit}=>super::graph::page(db,&session,&operation,after,limit),
        Command::GetSnapshot {session,counts}=>super::events::snapshot(db,&session,counts.then_some(cache)),
        Command::GetSessionUsage {session,after}=>crate::journal::Journal::session_usage(db,&session,after),
        Command::GetEvents {session,after}|Command::Subscribe {session,after}=>super::events::events(db,&session,after),
        Command::GetOperation {session,operation,include_completion_message}=>
            super::events::operation(db,&AdmissionRef {session_id:session,id:operation},include_completion_message),
        Command::ListOperations {session,after,limit}=>operations(db,&session,after.as_deref(),limit),
        Command::GetResources {session}=>super::ui_resources::catalog(db,&session),
        Command::GetArtifacts {session,operation,call}=>artifacts_with(db,&session,&operation,&call,|refs|crate::tools::artifact_report_checked(refs,&cancelled)),
        Command::GetApproval {session,execution,call}=>crate::journal::approval::observation(db,&session,&execution,&call),
        Command::GetHistory {session,after,limit,offset,lz4,..}=>{
            crate::session::Session::history_page_in(db,&session,after,usize::from(limit.min(32)),offset,lz4)
        },_=>Err(Error::Usage("reader does not accept mutations".into())),
    }
}

fn read_or_interrupt(db:&mut Connection,cache:&mut CountCache,control:&Control,connection:u64,command:Command,cancelled:impl Fn()->bool)->Result<Value,Failure> {
    if matches!(&command,Command::GetApproval {..}) {
        let mut observation=read_checked(db,cache,command,&cancelled).map_err(failure)?;
        if cancelled() {return Err(Failure::Unauthorized);}
        observation["observed_ms"]=json!(control.clock_ms());
        observation["boot"]=json!(control.boot());
        return Ok(observation);
    }
    let Command::Manage {writer,expected_operation,action:ManagementAction::Cancel {},..}=command else {
        return read_checked(db,cache,command,cancelled).map_err(failure);
    };
    control.check_writer(connection,&writer)?;
    let operation=expected_operation.ok_or(Failure::Invalid)?;
    let observed:Option<Option<String>>=db.query_row(
        "SELECT (SELECT id FROM admissions WHERE session_id=?1 AND state='running' ORDER BY seq LIMIT 1)
         FROM session_heads WHERE thread_id=?1",[&writer.session],|r|r.get(0))
        .optional().map_err(|e|failure(Error::from(e)))?;
    if observed==Some(Some(operation.clone())) {
        if cancelled(){return Err(Failure::Unauthorized);}
        if let Some(result)=control.cancel(connection,&writer,&operation)? {return Ok(result);}
    }
    crate::journal::intake::receipt(db,&AdmissionRef {session_id:writer.session,id:operation}).map_err(failure)
}

pub(super) fn artifacts(db:&Connection,session:&str,operation:&str,call:&str)->Result<Value,Error> {
    artifacts_with(db,session,operation,call,crate::tools::artifact_report)
}
fn artifacts_with(db:&Connection,session:&str,operation:&str,call:&str,
    observe:impl FnOnce(Vec<crate::tools::OutputArtifact>)->Value)->Result<Value,Error> {
    if !identity(session) || !identity(operation) || call.is_empty() {
        return Err(Error::Usage("invalid artifact identity".into()));
    }
    let tx=db.unchecked_transaction()?;
    let raw:Option<String>=tx.query_row("SELECT COALESCE(json_extract(f.outcome,'$.artifacts'),'[]')
        FROM effects f JOIN operations o ON o.id=f.operation_id
        WHERE o.session_id=?1 AND o.id=?2 AND f.call_id=?3 AND f.outcome IS NOT NULL",
        params![session,operation,call],|r|r.get(0)).optional()?;
    let raw=raw.ok_or_else(||Error::Conflict("settled artifact result not found".into()))?;
    let references:Vec<crate::tools::OutputArtifact>=serde_json::from_str(&raw)
        .map_err(|_|Error::Custody("invalid committed artifact reference".into()))?;
    let state=crate::journal::artifact_manifest_state(&tx,operation,call,&references)?;
    tx.commit()?;
    if state=="corrupt" {
        return Ok(json!({"available":false,"artifacts":references,"errors":["manifest_mismatch"],
            "manifest":{"state":state},"file_observation":"skipped_manifest_corrupt","observation_only":true}));
    }
    let mut report=observe(references);report["manifest"]=json!({"state":state});
    Ok(report)
}
struct Job {client:u64,connection:u64,command:Command,permit:ReadPermit}
pub struct Reply {pub client:u64,pub result:Result<Value,Failure>,pub permit:ReadPermit}
pub struct Reader {
    tx:Sender<Option<Job>>,rx:Receiver<Reply>,thread:Option<JoinHandle<Result<(),String>>>,stop:Arc<AtomicBool>,
    pending:std::cell::Cell<usize>,
    control:Control,_pin:Arc<HostLock>,
}
fn open(root:&std::path::Path)->Result<Connection,Error> {
    let db=Connection::open_with_flags(crate::tape::path(root),OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA busy_timeout=100; PRAGMA cache_size=-2048;")?;
    Ok(db)
}
impl Reader {
    pub fn start(root:PathBuf,pin:Arc<HostLock>,control:Control,name:&str)->Result<Self,Error> {
        let mut db=open(&root)?;
        let (tx,input)=mpsc::channel::<Option<Job>>();let (output,rx)=mpsc::sync_channel(32);
        let stop=Arc::new(AtomicBool::new(false));let stopping=stop.clone();
        let signals=control.clone();
        let thread=thread::Builder::new().name(name.into()).spawn(move || {
            let _notify=super::wake::OnFinish(Some(signals.clone()));
            let mut cache=CountCache::default();
            while !stopping.load(Ordering::SeqCst) {
                match input.recv() {
                    Ok(Some(Job {client,connection,command,permit}))=>{
                        let deadline=std::time::Instant::now()+Duration::from_secs(1);
                        let result=if permit.valid(){read_or_interrupt(&mut db,&mut cache,&signals,connection,command,||!permit.valid() || stopping.load(Ordering::SeqCst) || std::time::Instant::now()>=deadline)}else{Err(Failure::Unauthorized)};
                        let result=if permit.valid(){result}else{Err(Failure::Unauthorized)};
                        let mut reply=Reply {client,result,permit};
                        loop {
                            match output.try_send(reply) {
                                Ok(())=>{signals.wake_transport();break;},
                                Err(mpsc::TrySendError::Full(value))=>{
                                    if stopping.load(Ordering::SeqCst){return Ok(());}
                                    reply=value;thread::park();
                                },
                                Err(mpsc::TrySendError::Disconnected(_))=>return Err("reader reply channel unavailable".into()),
                            }
                        }
                    },
                    Ok(None)|Err(_)=>break,
                }
            }
            signals.wake_transport();
            Ok(())
        })?;
        Ok(Self {tx,rx,thread:Some(thread),stop,control,_pin:pin,pending:Default::default()})
    }
    pub fn pending(&self)->usize {self.pending.get()}
    pub fn send(&self,client:u64,connection:u64,command:Command)->Result<(),(Command,Failure)> {
        if !handles(&command){return Err((command,Failure::Invalid));}
        if self.stop.load(Ordering::SeqCst) || self.stopped(){return Err((command,Failure::Busy));}
        let permit=match self.control.read_permit(connection,session(&command)) {Ok(p)=>p,Err(e)=>return Err((command,e))};
        self.tx.send(Some(Job {client,connection,command,permit})).map_err(|e|(e.0.expect("submitted read job").command,Failure::Busy))?;
        self.pending.set(self.pending.get()+1);
        Ok(())
    }
    pub fn poll(&self)->Option<Reply>{
        let reply=self.rx.try_recv().ok()?;
        self.pending.set(self.pending.get()-1);
        if let Some(thread)=&self.thread {thread.thread().unpark();}
        Some(reply)
    }
    pub fn stopped(&self)->bool{self.thread.as_ref().is_none_or(|t|t.is_finished())}
    pub fn request_stop(&self){self.stop.store(true,Ordering::SeqCst);let _=self.tx.send(None);if let Some(thread)=&self.thread {thread.thread().unpark();}}
    pub fn finish(&mut self)->Result<(),Error> {
        self.request_stop();
        match self.thread.take().map(|t|t.join()) {
            Some(Ok(Err(e)))=>Err(Error::Custody(e)),Some(Err(_))=>Err(Error::Custody("reader panicked".into())),_=>Ok(()),
        }
    }
}
impl Drop for Reader {fn drop(&mut self){let _=self.finish();}}

