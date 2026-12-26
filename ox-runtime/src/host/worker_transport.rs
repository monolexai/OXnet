use crate::journal::segment::Lease;
use ox_host_wire::{host::Work};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub(crate) const VERSION: u32 = 1;

#[derive(Serialize,Deserialize)]
pub(crate) struct SegmentRequest {
    pub version:u32,pub incarnation:String,pub work:Work,pub segment:u64,
    pub config:super::worker::Config,pub text:String,
    pub resume:Option<Lease>,pub custody:crate::execution_lease::Delegation,
    pub environment:Option<super::environment::Variables>,
}
#[derive(Serialize,Deserialize)]
pub(crate) struct SegmentMessage {
    pub version:u32,pub incarnation:String,pub work:Work,pub segment:u64,pub event:SegmentEvent,
}
#[derive(Serialize,Deserialize)]
#[serde(tag="event",rename_all="snake_case")]
pub(crate) enum SegmentEvent {
    Ready {pid:u32},Progress {value:Value,#[serde(default)] reply_bytes:Option<usize>},Finished {result:Result<String,SegmentFailure>,yielded:Option<Lease>},
}
#[derive(Serialize,Deserialize)]
pub(crate) struct SegmentControl {pub version:u32,pub incarnation:String,pub cancel:bool,#[serde(default)] pub preserve:bool}

pub(crate) fn read_frame<T:serde::de::DeserializeOwned>(reader:&mut impl std::io::BufRead)->Result<T,crate::Error> {
    let mut bytes=Vec::new();
    reader.read_until(b'\n',&mut bytes)?;
    if bytes.last()!=Some(&b'\n') {
        return Err(crate::Error::Custody("process frame missing or truncated".into()));
    }
    Ok(serde_json::from_slice(&bytes)?)
}
pub(crate) fn write_frame<T:Serialize>(writer:&mut impl std::io::Write,frame:&T)->Result<(),crate::Error> {
    let line=ox_host_wire::serialize_json_line(frame)
        .map_err(|e|crate::Error::Budget(e.to_string()))?;
    writer.write_all(line.as_bytes())?;writer.flush()?;Ok(())
}

#[derive(Debug,Serialize,Deserialize)]
#[serde(tag="kind",content="message",rename_all="snake_case")]
pub(crate) enum SegmentFailure {
    Budget(String),Conflict(String),Denied(String),Usage(String),Model(String),
    Custody(String),Io(String),Cancelled,Limited,
}
impl SegmentFailure {
    pub fn from_native(error:crate::Error)->Self {
        use crate::Error;
        let message=error.to_string().chars().take(1024).collect();
        match error {
            Error::Budget(_)=>Self::Budget(message),Error::Conflict(_)=>Self::Conflict(message),
            Error::Deny(_)=>Self::Denied(message),Error::Usage(_)=>Self::Usage(message),
            Error::Model(_)=>Self::Model(message),Error::Io(_)=>Self::Io(message),
            Error::Cancelled(_)=>Self::Cancelled,Error::Limited=>Self::Limited,
            _=>Self::Custody(message),
        }
    }
    pub fn into_native(self)->crate::Error {
        use crate::Error;
        match self {
            Self::Budget(s)=>Error::Budget(s),Self::Conflict(s)=>Error::Conflict(s),
            Self::Denied(s)=>Error::Deny(s),Self::Usage(s)=>Error::Usage(s),
            Self::Model(s)=>Error::Model(s.into()),Self::Io(s)=>Error::Io(s),Self::Custody(s)=>Error::Custody(s),
            Self::Cancelled=>Error::Cancelled("process worker cancelled"),Self::Limited=>Error::Limited,
        }
    }
}

#[derive(Clone,Copy,PartialEq,Eq)]
enum Phase {Starting,Running,Reported,Rejected}
pub(crate) struct SegmentProtocol {
    work:Work,segment:u64,incarnation:String,pid:u32,phase:Phase,
}
impl SegmentProtocol {
    pub fn new(work:Work,segment:u64,incarnation:String,pid:u32)->Self {
        Self {work,segment,incarnation,pid,phase:Phase::Starting}
    }
    pub fn accept(&mut self,message:&SegmentMessage)->Result<(),crate::Error>{
        let valid=message.work==self.work
            && message.segment==self.segment && message.incarnation==self.incarnation;
        let phase=if valid {match (&message.event,self.phase) {
            (SegmentEvent::Ready{pid},Phase::Starting) if *pid==self.pid=>Some(Phase::Running),
            (SegmentEvent::Progress{..},Phase::Running)=>Some(Phase::Running),
            (SegmentEvent::Finished{result,yielded},Phase::Running)
                if result.as_ref().is_ok_and(|id|id==&self.work.session) || (result.is_err()&&yielded.is_none()) => {
                if yielded.as_ref().is_none_or(|lease|lease.work==self.work && lease.revision==self.segment) {Some(Phase::Reported)}else{None}
            }
            _=>None,
        }}else{None};
        match phase {
            Some(phase)=>{self.phase=phase;Ok(())},
            None=>{self.phase=Phase::Rejected;Err(crate::Error::Custody("foreign, stale or out-of-order process frame".into()))},
        }
    }
    pub fn finish(&self)->Result<(),crate::Error>{
        if self.phase==Phase::Reported {Ok(())}
        else {Err(crate::Error::Custody("worker exit without a valid terminal report".into()))}
    }
}

