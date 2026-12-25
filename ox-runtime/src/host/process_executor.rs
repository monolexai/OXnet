use super::{worker::{self,Job,ProcessContext},control::Control,worker_transport::*};
use crate::{Error,prompt_segment::Exit};
use ox_memory::{Quota,Resources};
use std::{cell::Cell,fs::File,io::{BufReader,Write},os::{fd::{AsRawFd,FromRawFd},unix::{net::UnixStream,process::CommandExt}},
    process::{Child,Command,Stdio},sync::{Arc,mpsc,atomic::{AtomicBool,Ordering}},time::{Duration,Instant}};

const WIRE_FD:i32=197;
const LEASE_FD:i32=198;
const APPROVAL_FD:i32=196;
const REQUEST_BUFFERS:usize=256;
const CONTEXT_BUFFERS:usize=8192;
type Packet=(Vec<u8>,Option<mpsc::SyncSender<bool>>);
fn reliable(sender:&mpsc::SyncSender<Packet>,message:&SegmentMessage)->Result<(),Error>{
    let line=ox_host_wire::serialize_json_line(message).map_err(|e|Error::Budget(e.to_string()))?;
    let(tx,rx)=mpsc::sync_channel(1);
    sender.send((line.into_bytes(),Some(tx))).map_err(|_|Error::Custody("worker output closed".into()))?;
    if rx.recv_timeout(Duration::from_secs(3))!=Ok(true){return Err(Error::Custody("worker output not flushed".into()));}Ok(())
}

struct ChildOwner {child:Child,exited:bool,status:Option<std::process::ExitStatus>}
impl ChildOwner {
    fn group_gone(&self)->bool {
        (unsafe{libc::kill(-(self.child.id() as i32),0)})<0
            && std::io::Error::last_os_error().raw_os_error()==Some(libc::ESRCH)
    }
    fn signal_owned_group(&self){
        unsafe{libc::kill(-(self.child.id() as i32),libc::SIGKILL);}
    }
    fn poll_exit(&mut self)->Result<Option<std::process::ExitStatus>,Error>{
        if !self.exited {
            let mut info:libc::siginfo_t=unsafe{std::mem::zeroed()};
            let rc=unsafe{libc::waitid(libc::P_PID,self.child.id() as libc::id_t,&mut info,
                libc::WEXITED|libc::WNOHANG|libc::WNOWAIT)};
            if rc<0{return Err(std::io::Error::last_os_error().into());}
            if unsafe{info.si_pid()}==0{return Ok(None);}
            if unsafe{info.si_pid()}!=self.child.id() as i32{return Err(Error::Custody("foreign worker exit observation".into()));}
            self.signal_owned_group();
            let status=self.child.wait();self.exited=true;
            self.status=Some(status?);
        }
        Ok(if self.group_gone(){self.status}else{None})
    }
    fn stop(&mut self){if !self.exited{
        self.signal_owned_group();let _=self.child.kill();self.status=self.child.wait().ok();self.exited=true;
    }
        while !self.group_gone(){std::thread::sleep(Duration::from_millis(10));}
    }
}
impl Drop for ChildOwner {fn drop(&mut self){self.stop();}}

fn high_descriptor(fd:i32)->Result<File,Error>{
    let copy=unsafe{libc::fcntl(fd,libc::F_DUPFD_CLOEXEC,200)};
    if copy<0{return Err(std::io::Error::last_os_error().into());}
    Ok(unsafe{File::from_raw_fd(copy)})
}

pub(crate) fn run(job:&Job,abort:Arc<AtomicBool>,validated:&Cell<bool>,control:Control,resume:Option<&crate::journal::segment::Lease>)->Result<Exit,Error>{
    let db=worker::validate_job(job,resume.is_some())?;
    if control.boot()!=job.work.boot || control.abort_handle(&job.work).is_none(){return Err(Error::Custody("process handoff has no exact host control".into()));}
    validated.set(true);
    let _family=super::family::bind(&job.work,&job.config)?;
    let domain=control.bind_domain(&db,&job.work)?;
    let _checkpoint=domain.checkpoint.reserve(Resources {bytes:16384,buffers:1}).map_err(|e|Error::Budget(e.to_string()))?;
    let custody=if resume.is_some(){control.custody(&job.work)?}else{
        let lease=Arc::new(crate::execution_lease::ExecutionLease::acquire(&job.config.root,&job.work.session)?);
        control.retain_custody(&job.work,lease.clone())?;lease
    };
    let (lock,grant)=custody.delegation()?;
    let (mut parent,child_wire)=UnixStream::pair()?;
    let wire_fd=high_descriptor(child_wire.as_raw_fd())?;
    let lease_fd=high_descriptor(lock.as_raw_fd())?;
    let incarnation=uuid::Uuid::new_v4().to_string();
    let (approval_parent,approval_child)=UnixStream::pair()?;
    let approval_fd=high_descriptor(approval_child.as_raw_fd())?;
    let operator=crate::journal::questions::operator(&db,&job.work).ok().filter(|o|o.delegated()).map(|o|(o.session,o.generation));
    let _approval_host=super::approval_bridge::Host::start(approval_parent,control.clone(),job.work.clone(),incarnation.clone(),operator)?;
    let segment=resume.map_or(Ok(1),|l|l.revision.checked_add(1).filter(|v|*v<=i64::MAX as u64).ok_or_else(||Error::Custody("process segment exhausted".into())))?;
    let request=SegmentRequest {version:VERSION,incarnation:incarnation.clone(),work:job.work.clone(),segment,config:job.config.clone(),text:job.text.clone(),
        resume:resume.cloned(),custody:grant,
        environment:super::environment::of(job.config.conversation.as_deref()).map(|variables|(*variables).clone()),
    };
    let mut command=Command::new(std::env::current_exe()?);
    command.arg("worker-segment").envs(super::search_path::current().map(|path|("PATH",path)));
    command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).current_dir(&job.config.root).process_group(0);
    let wire_raw=wire_fd.as_raw_fd();let lease_raw=lease_fd.as_raw_fd();
    let approval_raw=approval_fd.as_raw_fd();
    unsafe{command.pre_exec(move||{
        if libc::dup2(wire_raw,WIRE_FD)<0 || libc::dup2(lease_raw,LEASE_FD)<0
            || libc::dup2(approval_raw,APPROVAL_FD)<0{return Err(std::io::Error::last_os_error());}
        Ok(())
    });}
    let mut child=ChildOwner {child:command.spawn()?,exited:false,status:None};
    let pid=child.child.id();
    drop(command);drop(child_wire);drop(wire_fd);drop(lease_fd);drop(lock);
    drop(approval_child);drop(approval_fd);
    parent.set_write_timeout(Some(Duration::from_secs(2)))?;
    write_frame(&mut parent,&request)?;
    drop(request);
    let read=parent.try_clone()?;
    let(tx,rx)=mpsc::sync_channel(16);
    let reader=std::thread::spawn(move||{let mut reader=BufReader::new(read);loop{
        let frame=read_frame::<SegmentMessage>(&mut reader);let terminal=frame.is_err();
        if tx.send(frame).is_err()||terminal{break;}
    }});
    let mut protocol=SegmentProtocol::new(job.work.clone(),segment,incarnation.clone(),pid);
    let mut result=None;let mut cancel_at=None;let mut preserve_sent=false;
    let outcome=loop {
        if abort.load(Ordering::SeqCst) || control.stopping() {
            if cancel_at.is_none(){
                let _=write_frame(&mut parent,&SegmentControl {version:VERSION,incarnation:incarnation.clone(),cancel:true,preserve:false});
                cancel_at=Some(Instant::now());
            }
            if cancel_at.is_some_and(|t|t.elapsed()>Duration::from_secs(2)){child.stop();break Err(Error::Cancelled("process worker stopped after cancellation grace"));}
        }
        if control.quiescing() && !preserve_sent {
            write_frame(&mut parent,&SegmentControl {version:VERSION,incarnation:incarnation.clone(),cancel:false,preserve:true})?;
            preserve_sent=true;
        }
        match rx.recv_timeout(Duration::from_millis(10)) {
            Ok(Ok(frame))=>{
                if let Err(error)=protocol.accept(&frame){child.stop();break Err(error);}
                match frame.event {
                    SegmentEvent::Ready {..}=>{
                        db.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'worker_ready',?2)",rusqlite::params![job.work.session,
                            serde_json::json!({"executor":"subprocess","pid":pid,"work":job.work,"segment":segment,"incarnation":incarnation}).to_string()])?;
                    }
                    SegmentEvent::Progress {value,reply_bytes}=>{
                        if let Some(bytes)=reply_bytes.filter(|_|value["type"]=="reply_committed") {
                            job.emit.send_view(crate::event_view::EventView::CommittedHint {
                                session:&job.work.session,admission:&job.work.operation,bytes});
                        }else{job.emit.send(value);}
                    }
                    SegmentEvent::Finished {result:reported,yielded}=>{
                        result=Some(match reported {Ok(id)=>Ok(yielded.map_or(Exit::Completed(id),Exit::Yielded)),Err(error)=>Err(error.into_native())});
                    }
                }
            }
            Ok(Err(_))|Err(mpsc::RecvTimeoutError::Disconnected)=>{
                match child.poll_exit()? {
                    Some(status)=>{break if status.success(){result.unwrap_or_else(||Err(Error::Custody("worker exit without terminal report".into())))}else{Err(Error::Custody(format!("worker exited {status}")))};}
                    None=>{
                        if let Err(error)=protocol.finish(){child.stop();break Err(error);}
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout)=>{}
        }
        if let Some(status)=child.poll_exit()? {
            if result.is_some(){break if status.success(){result.unwrap()}else{Err(Error::Custody(format!("worker exited {status}")))};}
        }
    };
    let _=parent.shutdown(std::net::Shutdown::Both);drop(rx);let _=reader.join();
    outcome
}

pub(crate) fn serve()->Result<(),Error>{
    let group=std::process::id() as i32;
    if unsafe{libc::getpgrp()}!=group{return Err(Error::Custody("worker must own its process group".into()));}
    for fd in [WIRE_FD,LEASE_FD,APPROVAL_FD] {if unsafe{libc::fcntl(fd,libc::F_SETFD,libc::FD_CLOEXEC)}<0{return Err(std::io::Error::last_os_error().into());}}
    let wire=unsafe{UnixStream::from_raw_fd(WIRE_FD)};
    let lock=unsafe{File::from_raw_fd(LEASE_FD)};
    let approval=unsafe{UnixStream::from_raw_fd(APPROVAL_FD)};
    let mut reader=BufReader::new(wire.try_clone()?);
    let start:SegmentRequest=read_frame(&mut reader)?;
    start.config.validate()?;
    if let (Some(conversation),Some(environment))=(&start.config.conversation,start.environment) {super::environment::keep(conversation,environment);}
    let custody=Arc::new(crate::execution_lease::ExecutionLease::from_delegated(lock,start.custody,&start.config.root,&start.work.session)?);
    wire.set_write_timeout(Some(Duration::from_secs(2)))?;
    let (writer,packets)=mpsc::sync_channel::<Packet>(16);
    std::thread::spawn(move||{let mut wire=wire;while let Ok((bytes,ack))=packets.recv(){
        let written=wire.write_all(&bytes).and_then(|_|wire.flush()).is_ok();
        if let Some(ack)=ack{let _=ack.send(written);}if !written{break;}
    }});
    let abort=Arc::new(AtomicBool::new(false));let signal=abort.clone();let preserve=Arc::new(AtomicBool::new(false));let preserve_signal=preserve.clone();let nonce=start.incarnation.clone();
    std::thread::spawn(move||loop {
        match read_frame::<SegmentControl>(&mut reader){
            Ok(message) if message.incarnation==nonce && message.cancel && !message.preserve=>signal.store(true,Ordering::SeqCst),
            Ok(message) if message.incarnation==nonce && message.preserve && !message.cancel=>preserve_signal.store(true,Ordering::SeqCst),
            _=>{signal.store(true,Ordering::SeqCst);std::thread::sleep(Duration::from_secs(2));
                unsafe{libc::kill(-group,libc::SIGKILL);}
                std::process::exit(70);}
        }
    });
    let make=|event|SegmentMessage {version:VERSION,incarnation:start.incarnation.clone(),work:start.work.clone(),segment:start.segment,event};
    reliable(&writer,&make(SegmentEvent::Ready {pid:std::process::id()}))?;
    let progress_writer=writer.clone();let work=start.work.clone();let nonce=start.incarnation.clone();let segment=start.segment;
    let committed_hint=serde_json::json!({"type":"reply_committed"});
    let emit=crate::rpc::Emit::new(move|value|{
        let (value,reply_bytes)=match value.committed_route() {
            Some((session,admission,bytes)) if session==work.session && admission==work.operation=>
                (crate::event_view::EventView::Legacy(&committed_hint),(bytes>=super::wal_maintenance::LARGE_REPLY_BYTES).then_some(bytes)),
            Some(_)=>return,
            None=>(value,None),
        };
        #[derive(serde::Serialize)]
        struct Progress<'a>{event:&'static str,value:crate::event_view::EventView<'a>,
            #[serde(skip_serializing_if="Option::is_none")] reply_bytes:Option<usize>}
        #[derive(serde::Serialize)]
        struct Frame<'a>{version:u32,incarnation:&'a str,work:&'a ox_host_wire::host::Work,segment:u64,event:Progress<'a>}
        let frame=Frame {version:VERSION,incarnation:&nonce,work:&work,segment,event:Progress{event:"progress",value,reply_bytes}};
        if let Ok(line)=ox_host_wire::serialize_json_line_with_limit(&frame,64*1024){
            let _=progress_writer.try_send((line.into_bytes(),None));
        }
    });
    let job=Job {work:start.work.clone(),config:start.config,text:start.text,emit,dispatch_on_worker:false};
    let context=ProcessContext {work:job.work.clone(),custody,request:super::memory::Budget::from_quota(Quota::new(Resources {bytes:super::memory::DEFAULT_LIMIT,buffers:REQUEST_BUFFERS})),
        context:Quota::new(Resources {bytes:128*1024*1024,buffers:CONTEXT_BUFFERS}),
        checkpoint:Quota::new(Resources {bytes:16384,buffers:1}),
        approval:Arc::new(super::approval_bridge::Client::new(approval,job.work.clone(),start.incarnation.clone(),abort.clone())),preserve};
    let validated=Cell::new(false);
    let result=worker::with_process_context(context,||worker::run_with_control(&job,abort,&validated,None,start.resume.as_ref(),None,None));
    let(result,yielded)=match result {Ok(Exit::Completed(id))=>(Ok(id),None),Ok(Exit::Yielded(lease))=>(Ok(job.work.session.clone()),Some(lease)),
        Err(error)=>(Err(SegmentFailure::from_native(error)),None)};
    reliable(&writer,&SegmentMessage {version:VERSION,incarnation:start.incarnation,work:job.work,segment:start.segment,event:SegmentEvent::Finished{result,yielded}})?;
    Ok(())
}

