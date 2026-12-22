use alloc::string::String;
use crate::Fault;

#[derive(Clone,Debug,PartialEq,Eq)]
pub struct ApprovalBinding {
    pub boot:String,
    pub session:String,
    pub generation:u64,
    pub writer_epoch:u64,
    pub execution:String,
    pub call:String,
    pub intent_digest:[u8;32],
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum ApprovalVerdict { Waiting, Approved, Denied, Expired, Cancelled, Stale }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum Phase { Pending, Recording(ApprovalVerdict), Committed(ApprovalVerdict) }

#[derive(Clone,Debug,PartialEq,Eq)]
pub struct ApprovalCycle {
    binding:ApprovalBinding,
    issued_at:u64,
    expires_at:u64,
    phase:Phase,
}
impl ApprovalCycle {
    pub fn new(binding:ApprovalBinding,issued_at:u64,expires_at:u64)->Result<Self,Fault> {
        if [&binding.boot,&binding.session,&binding.execution,&binding.call].iter()
            .any(|id|id.is_empty() || id.len()>crate::MAX_REPLAY_ID_BYTES) {
            return Err(Fault("invalid approval scope or lifetime"));
        }
        Ok(Self {binding,issued_at,expires_at,phase:Phase::Pending})
    }
    pub fn decide(&mut self,binding:&ApprovalBinding,now:u64,approve:bool)->Result<ApprovalVerdict,Fault> {
        if &self.binding!=binding {return Err(Fault("approval reply binding mismatch"));}
        if let Phase::Recording(verdict)|Phase::Committed(verdict)=self.phase {return Ok(verdict);}
        let verdict=if now>=self.expires_at {ApprovalVerdict::Expired}
            else if approve {ApprovalVerdict::Approved}else{ApprovalVerdict::Denied};
        self.phase=Phase::Recording(verdict);Ok(verdict)
    }
    pub fn invalidate(&mut self,verdict:ApprovalVerdict) {
        self.phase=Phase::Recording(verdict);
    }
    pub fn committed(&mut self,verdict:ApprovalVerdict) {
        self.phase=Phase::Committed(verdict);
    }
    pub fn verdict(&self,current:&ApprovalBinding,now:u64)->ApprovalVerdict {
        if current!=&self.binding || now<self.issued_at {return ApprovalVerdict::Stale;}
        if now>=self.expires_at {return ApprovalVerdict::Expired;}
        match self.phase {Phase::Committed(verdict)=>verdict,_=>ApprovalVerdict::Waiting}
    }
}

