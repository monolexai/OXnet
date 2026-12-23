use super::control::Control;
use oxv1_wire::host::{Failure, Work, Writer};
use serde::{Deserialize, Serialize};
use std::{io::{self, Read, Write}, net::Shutdown, os::{fd::AsRawFd, unix::net::UnixStream},
    sync::{Arc,Mutex,atomic::{AtomicBool,Ordering}}, thread, time::{Duration, Instant}};

const LIMIT: usize = 4096;
const WAIT: Duration = Duration::from_secs(2);
#[derive(Serialize, Deserialize)]
struct Query { version:u32, incarnation:String, work:Work, sequence:u64 }
#[derive(Serialize, Deserialize)]
struct Reply { version:u32, incarnation:String, work:Work, sequence:u64, clock:u64, writer:Result<Writer,Failure>, cancelled:bool,
    #[serde(default,skip_serializing_if="Option::is_none")]
    operator:Option<(String,Result<Writer,Failure>)> }

fn read<T:serde::de::DeserializeOwned>(stream:&mut UnixStream, idle:bool)->io::Result<T> {
    let mut bytes=Vec::new();let mut deadline=Instant::now()+WAIT;
    loop {
        let mut byte=[0u8];
        if idle && bytes.is_empty() {
            if stream.read(&mut byte)?==0 {return Err(io::ErrorKind::UnexpectedEof.into());}
            deadline=Instant::now()+WAIT;
        }else{
            loop {
                let left=deadline.checked_duration_since(Instant::now()).ok_or(io::ErrorKind::TimedOut)?;
                let mut fd=libc::pollfd{fd:stream.as_raw_fd(),events:libc::POLLIN,revents:0};
                let rc=unsafe{libc::poll(&mut fd,1,left.as_millis().saturating_add(1).min(i32::MAX as u128) as i32)};
                if rc==0 {return Err(io::ErrorKind::TimedOut.into());}
                if rc<0 {let e=io::Error::last_os_error();if e.kind()==io::ErrorKind::Interrupted{continue;}return Err(e);}
                let n=unsafe{libc::recv(stream.as_raw_fd(),byte.as_mut_ptr().cast(),1,libc::MSG_DONTWAIT)};
                if n==0 {return Err(io::ErrorKind::UnexpectedEof.into());}
                if n<0 {let e=io::Error::last_os_error();if matches!(e.kind(),io::ErrorKind::Interrupted|io::ErrorKind::WouldBlock){continue;}return Err(e);}
                if Instant::now()>=deadline{return Err(io::ErrorKind::TimedOut.into());}
                break;
            }
        }
        if byte[0]==b'\n' {return serde_json::from_slice(&bytes).map_err(io::Error::other);}
        if bytes.len()>=LIMIT {return Err(io::ErrorKind::InvalidData.into());}
        bytes.push(byte[0]);
    }
}
fn write(stream:&mut UnixStream,value:&impl Serialize)->io::Result<()> {
    let mut bytes=serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len()>LIMIT{return Err(io::ErrorKind::InvalidData.into());}bytes.push(b'\n');
    let deadline=Instant::now()+WAIT;let mut remaining=bytes.as_slice();
    while !remaining.is_empty(){
        let left=deadline.checked_duration_since(Instant::now()).filter(|d|!d.is_zero()).ok_or(io::ErrorKind::TimedOut)?;
        stream.set_write_timeout(Some(left.max(Duration::from_micros(1))))?;
        match stream.write(remaining){
            Ok(0)=>return Err(io::ErrorKind::WriteZero.into()),
            Ok(n)=>remaining=&remaining[n..],
            Err(e) if e.kind()==io::ErrorKind::Interrupted=>continue,
            Err(e)=>return Err(e),
        }
        if Instant::now()>=deadline{return Err(io::ErrorKind::TimedOut.into());}
    }Ok(())
}

pub(crate) struct Host { socket:UnixStream, thread:Option<thread::JoinHandle<()>> }
impl Host {
    pub(crate) fn start(socket:UnixStream,control:Control,work:Work,incarnation:String,operator:Option<(String,u64)>)->io::Result<Self>{
        let mut wire=socket.try_clone()?;
        let abort=control.abort_handle(&work);
        let thread=thread::Builder::new().name("ox-approval-bridge".into()).spawn(move||{
            let mut expected=1u64;
            while let Ok(q)=read::<Query>(&mut wire,true){
                if q.work!=work || q.incarnation!=incarnation {break;}
                let reply=Reply{version:1,incarnation:incarnation.clone(),work:work.clone(),sequence:expected,
                    clock:control.clock_ms(),writer:control.approval_writer(&work),
                    cancelled:control.stopping() || abort.as_ref().is_some_and(|a|a.load(Ordering::SeqCst)),
                    operator:operator.as_ref().map(|(session,generation)|(session.clone(),control.question_writer(&work,session,*generation)))};
                if write(&mut wire,&reply).is_err(){break;}
                let Some(next)=expected.checked_add(1)else{break;};expected=next;
            }
            let _=wire.shutdown(Shutdown::Both);
        })?;
        Ok(Self{socket,thread:Some(thread)})
    }
}
impl Drop for Host {fn drop(&mut self){let _=self.socket.shutdown(Shutdown::Both);if let Some(t)=self.thread.take(){let _=t.join();}}}

struct State { socket:UnixStream, next:u64, failed:bool }
pub(crate) struct Client { state:Mutex<State>, work:Work, incarnation:String, abort:Arc<AtomicBool> }
impl Client {
    pub(crate) fn new(socket:UnixStream,work:Work,incarnation:String,abort:Arc<AtomicBool>)->Self {
        Self{state:Mutex::new(State{socket,next:1,failed:false}),work,incarnation,abort}
    }
    fn query(&self)->Option<Reply>{
        let mut state=self.state.lock().ok()?;if state.failed{return None;}
        let sequence=state.next;
        let query=Query{version:1,incarnation:self.incarnation.clone(),work:self.work.clone(),sequence};
        let result=write(&mut state.socket,&query).and_then(|()|read::<Reply>(&mut state.socket,false));
        if let Ok(reply)=result {
            if reply.work==self.work && reply.incarnation==self.incarnation {
                if reply.cancelled {self.abort.store(true,Ordering::SeqCst);}
                if let Some(next)=sequence.checked_add(1){state.next=next;return Some(reply);}
            }
        }
        state.failed=true;let _=state.socket.shutdown(Shutdown::Both);None
    }
    pub(crate) fn clock_ms(&self)->u64 {self.query().map_or(u64::MAX,|r|r.clock)}
    pub(crate) fn writer(&self)->Result<Writer,Failure>{self.query().map_or(Err(Failure::Unauthorized),|r|r.writer)}
    pub(crate) fn question_writer(&self,operator:&str,generation:u64)->Result<Writer,Failure>{
        if operator==self.work.session {
            if generation!=self.work.generation {return Err(Failure::Unauthorized);}
            return self.writer();
        }
        match self.query().and_then(|r|r.operator) {
            Some((session,writer)) if session==operator=>writer.and_then(|w|if w.session==operator && w.generation==generation{Ok(w)}else{Err(Failure::Unauthorized)}),
            _=>Err(Failure::Unauthorized),
        }
    }
}

