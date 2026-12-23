use std::{io::{Read,Write},os::{fd::{AsRawFd,RawFd},unix::net::UnixStream},sync::{Condvar,Mutex},time::Duration};

#[derive(Default)]
pub(super) struct EventWake {epoch:Mutex<u64>,changed:Condvar}
impl EventWake {
    pub(super) fn epoch(&self)->u64 {*self.epoch.lock().unwrap_or_else(|p|p.into_inner())}
    pub(super) fn notify(&self) {
        let mut epoch=self.epoch.lock().unwrap_or_else(|p|p.into_inner());
        *epoch=epoch.wrapping_add(1);self.changed.notify_all();
    }
    pub(super) fn wait(&self,observed:u64,bound:Duration) {
        let epoch=self.epoch.lock().unwrap_or_else(|p|p.into_inner());
        let _result=self.changed.wait_timeout_while(epoch,bound,|current|*current==observed)
            .unwrap_or_else(|p|p.into_inner());
    }
}
pub(super) struct PollWake {reader:UnixStream,writer:UnixStream}
pub(super) struct OnFinish(pub(super) Option<super::control::Control>);
impl Drop for OnFinish {
    fn drop(&mut self) {if let Some(control)=&self.0 {control.wake_coordinator();control.wake_transport();}}
}
impl PollWake {
    pub(super) fn new()->std::io::Result<Self> {
        let (reader,writer)=UnixStream::pair()?;
        reader.set_nonblocking(true)?;writer.set_nonblocking(true)?;
        Ok(Self {reader,writer})
    }
    pub(super) fn fd(&self)->RawFd {self.reader.as_raw_fd()}
    pub(super) fn notify(&self) {
        loop {match (&self.writer).write(&[1]) {
            Err(e) if e.kind()==std::io::ErrorKind::Interrupted=>continue,
            _=>break,
        }}
    }
    pub(super) fn drain(&self) {
        let mut bytes=[0;1024];
        for _ in 0..64 {match (&self.reader).read(&mut bytes) {
            Ok(0)=>break,Ok(_)=>{},
            Err(e) if e.kind()==std::io::ErrorKind::Interrupted=>continue,
            Err(_)=>break,
        }}
    }
}

