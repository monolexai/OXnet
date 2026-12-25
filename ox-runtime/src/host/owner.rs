use std::collections::{BTreeMap, BTreeSet, VecDeque};
use ox_host_wire::host::{Failure, Work, Writer};

struct Lease { token:Writer, expires:u64 }
struct Session { generation:u64, epoch:u64, last_dispatch:u64, observers:BTreeSet<u64>, writer:Option<Lease>, revoked_until:u64 }
struct Pending { bytes:usize, work:Option<Work>, uncertain:bool }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum PinKind { PendingWrite, Task, Approval, Checkpoint }
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct Pin { boot:String, session:String, generation:u64, serial:u64, kind:PinKind }
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stored { New, Replay }

pub struct Owner {
    boot:String, now:u64, serial:u64,
    connections:BTreeSet<u64>, sessions:BTreeMap<String,Session>,
    operations:BTreeMap<(String,String),Pending>, ready:VecDeque<(String,String)>, used:usize, closing:bool,
    pins:BTreeMap<u64,Pin>,
    suspended:BTreeSet<u64>,
}
fn valid(id:&str)->bool { !id.is_empty() && id.len()<=128 && !id.chars().any(char::is_control) }
impl Owner {
    pub fn new(boot:String)->Result<Self,Failure> {
        if !valid(&boot) {return Err(Failure::Invalid);}
        Ok(Self {boot,now:0,serial:0,connections:BTreeSet::new(),sessions:BTreeMap::new(),
            operations:BTreeMap::new(),ready:VecDeque::new(),used:0,closing:false,pins:BTreeMap::new(),suspended:BTreeSet::new()})
    }
    fn tick(&mut self,now:u64)->Result<(),Failure> {
        if now<self.now { return Err(Failure::Stale); } self.now=now; Ok(())
    }
    fn next_id(&mut self)->Result<u64,Failure> {
        self.serial=self.serial.checked_add(1).ok_or(Failure::Invalid)?;Ok(self.serial)
    }
    pub fn connect(&mut self)->Result<u64,Failure> {
        if self.closing { return Err(Failure::Busy); }
        let id=self.next_id()?;self.connections.insert(id);Ok(id)
    }
    pub fn connected(&self,connection:u64)->bool {self.connections.contains(&connection)}
    pub fn accepting(&self)->bool {!self.closing}
    pub fn generation(&self,id:&str)->Option<u64> {self.sessions.get(id).map(|s|s.generation)}
    pub fn activate(&mut self,id:&str)->Result<u64,Failure> {
        if let Some(session)=self.sessions.get(id) {return Ok(session.generation);}
        if self.closing {return Err(Failure::Busy);}
        if !valid(id) {return Err(Failure::Invalid);}
        let generation=self.next_id()?;
        self.sessions.insert(id.into(),Session {generation,epoch:0,last_dispatch:generation,observers:BTreeSet::new(),writer:None,revoked_until:0});
        Ok(generation)
    }
    pub fn counts(&self)->[usize;5] {
        [self.sessions.len(),self.active_count(),
            self.operations.len(),self.used,self.operations.values().filter(|p|p.uncertain).count()]
    }
    pub fn leases(&self)->Vec<(Writer,u64)> {
        self.sessions.values().filter_map(|s|s.writer.as_ref().map(|w|(w.token.clone(),w.expires))).collect()
    }
    pub fn connection_ids(&self)->Vec<u64> {self.connections.iter().copied().collect()}
    pub fn read_bindings(&self)->Vec<(u64,String)> {
        self.sessions.iter().flat_map(|(id,s)|s.observers.iter().map(move |c|(*c,id.clone()))).collect()
    }
    pub fn pin_counts(&self)->[usize;4] {
        let mut counts=[0;4];
        for pin in self.pins.values() {
            counts[match pin.kind {PinKind::PendingWrite=>0,PinKind::Task=>1,PinKind::Approval=>2,PinKind::Checkpoint=>3}]+=1;
        }
        counts
    }
    pub(crate) fn has_pin_capacity(&self)->bool {
        !self.closing
    }
    pub fn pin(&mut self,id:&str,generation:u64,kind:PinKind)->Result<Pin,Failure> {
        if self.closing {return Err(Failure::Busy);}
        if self.sessions.get(id).is_none_or(|s|s.generation!=generation) {return Err(Failure::Stale);}
        let serial=self.next_id()?;
        let pin=Pin {boot:self.boot.clone(),session:id.into(),generation,serial,kind};
        self.pins.insert(serial,pin.clone());Ok(pin)
    }
    pub fn release_pin(&mut self,pin:&Pin)->Result<(),Failure> {
        if self.pins.get(&pin.serial)!=Some(pin)
            || self.sessions.get(&pin.session).is_none_or(|s|s.generation!=pin.generation) {
            return Err(Failure::Stale);
        }
        self.pins.remove(&pin.serial);Ok(())
    }
    pub(crate) fn retains_work_pins(&self,work:&Work,task:&Pin,approval:Option<&Pin>)->bool {
        if work.boot!=self.boot || !self.suspended.contains(&work.dispatch)
            || self.sessions.get(&work.session).is_none_or(|s|s.generation!=work.generation)
            || self.operations.get(&(work.session.clone(),work.operation.clone()))
                .is_none_or(|p|p.uncertain || p.work.as_ref()!=Some(work))
            || task.kind!=PinKind::Task || task.boot!=work.boot || task.session!=work.session || task.generation!=work.generation {
            return false;
        }
        if approval.is_some_and(|pin|pin.kind!=PinKind::Approval || pin.serial==task.serial
            || pin.boot!=work.boot || pin.session!=work.session || pin.generation!=work.generation) {return false;}
        std::iter::once(task).chain(approval).all(|pin|self.pins.get(&pin.serial)==Some(pin))
    }
    pub fn release_work_pins(&mut self,task:&Pin,approval:Option<&Pin>)->Result<(),Failure> {
        if task.kind!=PinKind::Task || approval.is_some_and(|pin|pin.kind!=PinKind::Approval || pin.serial==task.serial
            || pin.session!=task.session || pin.generation!=task.generation || pin.boot!=task.boot) {
            return Err(Failure::Stale);
        }
        for pin in std::iter::once(task).chain(approval) {
            if self.pins.get(&pin.serial)!=Some(pin) || self.sessions.get(&pin.session).is_none_or(|s|s.generation!=pin.generation) {
                return Err(Failure::Stale);
            }
        }
        self.pins.remove(&task.serial);
        if let Some(pin)=approval {self.pins.remove(&pin.serial);}
        Ok(())
    }
    pub fn idle_candidates(&mut self,now:u64)->Result<Vec<(String,u64)>,Failure> {
        self.tick(now)?;
        for session in self.sessions.values_mut() {
            if session.writer.as_ref().is_some_and(|w|w.expires<=now) {session.writer=None;}
        }
        Ok(self.sessions.iter().filter(|(id,s)|s.observers.is_empty() && s.writer.is_none()
            && !self.operations.keys().any(|(session,_)|session==*id)
            && !self.pins.values().any(|p|p.session==**id))
            .map(|(id,s)|(id.clone(),s.generation)).collect())
    }
    pub fn evict_generation(&mut self,id:&str,generation:u64)->Result<(),Failure> {
        if self.sessions.get(id).is_none_or(|s|s.generation!=generation) {return Err(Failure::Stale);}
        self.evict_inner(id)
    }
    pub fn tracks(&self,session:&str,operation:&str)->bool {self.operations.contains_key(&(session.into(),operation.into()))}
    pub fn restore(&mut self,session:&str,operation:&str,bytes:usize,uncertain:bool)->Result<(),Failure> {
        if self.closing {return Err(Failure::Busy);}
        if self.tracks(session,operation) {return Ok(());}
        if !valid(session) || !valid(operation) || bytes==0 {return Err(Failure::Invalid);}
        self.activate(session)?;
        let key=(session.into(),operation.into());
        self.operations.insert(key.clone(),Pending {bytes,work:None,uncertain});self.used+=bytes;
        if !uncertain {self.ready.push_back(key);}Ok(())
    }
    pub fn queued_cancellable(&self,session:&str,operation:&str)->bool {
        !self.operations.get(&(session.into(),operation.into())).is_some_and(|p|p.work.is_some() || p.uncertain)
    }
    pub fn reconciliation_ready(&self,session:&str,operation:&str)->Result<(),Failure> {
        if self.closing {return Err(Failure::Busy);}
        if self.operations.get(&(session.into(),operation.into())).is_some_and(|p|p.work.is_some() || !p.uncertain) {
            return Err(Failure::Busy);
        }
        Ok(())
    }
    pub(crate) fn recovery_work(&mut self,writer:&Writer,operation:&str,now:u64)->Result<Work,Failure> {
        self.authorize_at(writer,now)?;self.reconciliation_ready(&writer.session,operation)?;
        if !self.tracks(&writer.session,operation) {return Err(Failure::Stale);}
        let dispatch=self.next_id()?;
        Ok(Work {boot:self.boot.clone(),session:writer.session.clone(),generation:writer.generation,operation:operation.into(),dispatch})
    }
    pub(crate) fn resident_recovery_work(&mut self,authority:&super::continuity::RecoveryAuthority)->Result<Work,Failure>{
        if self.closing || authority.boot()!=self.boot{return Err(Failure::Stale);}
        self.reconciliation_ready(authority.session(),authority.admission())?;
        if !self.tracks(authority.session(),authority.admission()){return Err(Failure::Stale);}
        let generation=self.sessions.get(authority.session()).ok_or(Failure::Stale)?.generation;
        let dispatch=self.next_id()?;
        Ok(Work{boot:self.boot.clone(),session:authority.session().into(),operation:authority.admission().into(),generation,dispatch})
    }
    pub(crate) fn adopted(&mut self,work:&Work)->Result<(),Failure> {
        self.reconciliation_ready(&work.session,&work.operation)?;
        if work.boot!=self.boot || self.sessions.get(&work.session).is_none_or(|s|s.generation!=work.generation) {return Err(Failure::Stale);}
        let pending=self.operations.get_mut(&(work.session.clone(),work.operation.clone())).ok_or(Failure::Stale)?;
        pending.work=Some(work.clone());pending.uncertain=false;self.suspended.insert(work.dispatch);Ok(())
    }
    pub fn reconciled_terminal(&mut self,session:&str,operation:&str)->Result<(),Failure> {
        self.reconciliation_ready(session,operation)?;
        let key=(session.into(),operation.into());
        if let Some(p)=self.operations.remove(&key) {self.used-=p.bytes;}
        self.ready.retain(|k|k!=&key);Ok(())
    }
    pub(crate) fn forget_queued(&mut self,session:&str,operation:&str)->Result<(),Failure> {
        let key=(session.into(),operation.into());
        if self.operations.get(&key).is_some_and(|p|p.work.is_some()) {return Err(Failure::Busy);}
        if let Some(p)=self.operations.remove(&key) {self.used-=p.bytes;}
        self.ready.retain(|k|k!=&key);Ok(())
    }
    pub fn quarantine_queued(&mut self,session:&str,operation:&str)->Result<(),Failure> {
        let key=(session.into(),operation.into());
        let p=self.operations.get_mut(&key).ok_or(Failure::Stale)?;
        if p.work.is_some() {return Err(Failure::Busy);}
        p.uncertain=true;self.ready.retain(|k|k!=&key);Ok(())
    }
    pub fn attach(&mut self,connection:u64,id:&str,generation:u64)->Result<(),Failure> {
        if !self.connections.contains(&connection) { return Err(Failure::Unauthorized); }
        if !valid(id) || generation==0 { return Err(Failure::Invalid); }
        if !self.sessions.contains_key(id) {
            self.sessions.insert(id.into(),Session {generation,epoch:0,last_dispatch:self.serial,observers:BTreeSet::new(),writer:None,revoked_until:0});
        }
        let session=self.sessions.get_mut(id).unwrap();
        if session.generation!=generation { return Err(Failure::Stale); }
        session.observers.insert(connection);Ok(())
    }
    pub fn acquire_persisted(&mut self,connection:u64,id:&str,now:u64,ttl:u64,
        persist:impl FnOnce(&Writer,u64)->Result<(),Failure>)->Result<Writer,Failure> {
        self.tick(now)?;
        if self.closing { return Err(Failure::Busy); }
        let expires=Some(now.saturating_add(ttl).min(i64::MAX as u64)).filter(|_|ttl>0).ok_or(Failure::Invalid)?;
        let session=self.sessions.get(id).ok_or(Failure::Stale)?;
        if !self.connections.contains(&connection) || !session.observers.contains(&connection) { return Err(Failure::Unauthorized); }
        if session.revoked_until>now { return Err(Failure::Busy); }
        let epoch=self.next_id()?;
        let session=self.sessions.get_mut(id).unwrap();
        let token=Writer {boot:self.boot.clone(),session:id.into(),generation:session.generation,connection,epoch};
        persist(&token,expires)?;
        session.epoch=epoch;
        session.writer=Some(Lease {token:token.clone(),expires});Ok(token)
    }
    pub fn authorize(&self,token:&Writer)->Result<(),Failure> {
        if token.boot!=self.boot || !self.connections.contains(&token.connection) { return Err(Failure::Stale); }
        let session=self.sessions.get(&token.session).ok_or(Failure::Stale)?;
        match &session.writer {
            Some(lease) if lease.token==*token && lease.expires>self.now=>Ok(()),
            _=>Err(Failure::Unauthorized),
        }
    }
    pub fn authorize_at(&mut self,token:&Writer,now:u64)->Result<(),Failure> {self.tick(now)?;self.authorize(token)}
    pub fn work(&self,session:&str,operation:&str)->Option<&Work> {
        self.operations.get(&(session.into(),operation.into())).and_then(|p|p.work.as_ref())
    }
    pub fn running_work(&self,session:&str)->Option<&Work> {
        self.operations.iter().find(|((s,_),p)|s==session && p.work.is_some() && !p.uncertain)
            .and_then(|(_,p)|p.work.as_ref())
    }
    pub fn cancel_queued(&mut self,session:&str,operation:&str)->Result<(),Failure> {
        let key=(session.into(),operation.into());
        let Some(p)=self.operations.get(&key) else {return Err(Failure::Stale);};
        if p.work.is_some() || p.uncertain {return Err(Failure::Busy);}
        let p=self.operations.remove(&key).unwrap();self.used-=p.bytes;self.ready.retain(|k|k!=&key);Ok(())
    }
    pub fn renew_persisted(&mut self,token:&Writer,now:u64,ttl:u64,
        persist:impl FnOnce(&Writer,u64)->Result<(),Failure>)->Result<(),Failure> {
        self.tick(now)?;self.authorize(token)?;
        if self.closing { return Err(Failure::Busy); }
        let expires=Some(now.saturating_add(ttl).min(i64::MAX as u64)).filter(|_|ttl>0).ok_or(Failure::Invalid)?;
        if let Err(error)=persist(token,expires) {
            if matches!(error,Failure::Storage|Failure::Uncertain) {
                let session=self.sessions.get_mut(&token.session).unwrap();
                let old=session.writer.take().map_or(0,|w|w.expires);
                session.revoked_until=session.revoked_until.max(old).max(expires);
            }
            return Err(error);
        }
        self.sessions.get_mut(&token.session).unwrap().writer.as_mut().unwrap().expires=expires;Ok(())
    }
    pub fn release_persisted(&mut self,token:&Writer,now:u64,
        persist:impl FnOnce(&Writer)->Result<(),Failure>)->Result<(),Failure> {
        self.tick(now)?;self.authorize(token)?;
        let result=persist(token);
        let session=self.sessions.get_mut(&token.session).unwrap();
        let old=session.writer.take().map_or(0,|w|w.expires);
        if matches!(result,Err(Failure::Storage|Failure::Uncertain)) { session.revoked_until=session.revoked_until.max(old); }
        result
    }
    pub fn disconnect_persisted(&mut self,connection:u64,
        persist:impl FnOnce(u64)->Result<(),Failure>)->Result<(),Failure> {
        if !self.connections.contains(&connection) { return Err(Failure::Unauthorized); }
        let result=persist(connection);
        self.connections.remove(&connection);
        for session in self.sessions.values_mut() {
            session.observers.remove(&connection);
            if session.writer.as_ref().is_some_and(|w|w.token.connection==connection) {
                let old=session.writer.take().map_or(0,|w|w.expires);
                if result.is_err() { session.revoked_until=session.revoked_until.max(old); }
            }
        }
        result
    }
    pub fn admit(&mut self,token:&Writer,op:&str,bytes:usize,now:u64,
        persist:impl FnOnce(&Writer)->Result<Stored,Failure>)->Result<Stored,Failure> {
        self.tick(now)?;self.authorize(token)?;
        if self.closing { return Err(Failure::Busy); }
        if !valid(op) || bytes==0 { return Err(Failure::Invalid); }
        let key=(token.session.clone(),op.into());
        if self.operations.contains_key(&key) {
            return match persist(token)? {Stored::Replay=>Ok(Stored::Replay),Stored::New=>Err(Failure::Storage)};
        }
        self.used+=bytes;
        match persist(token) {
            Ok(Stored::New)=>{
                self.operations.insert(key.clone(),Pending {bytes,work:None,uncertain:false});self.ready.push_back(key);Ok(Stored::New)
            }
            Err(Failure::Uncertain)=>{
                self.operations.insert(key,Pending {bytes,work:None,uncertain:true});Err(Failure::Uncertain)
            }
            other=>{self.used-=bytes;other}
        }
    }
    pub(super) fn has_ready(&self)->bool {!self.ready.is_empty()}
    pub(super) fn reserve_idle(&mut self,writer:&Writer,operation:&str)->Option<Work> {
        if self.closing || self.has_ready() || !self.suspended.is_empty()
            || self.operations.keys().any(|(session,_)|session==&writer.session) {return None;}
        Some(Work {boot:self.boot.clone(),session:writer.session.clone(),generation:writer.generation,
            operation:operation.to_owned(),dispatch:self.next_id().ok()?})
    }
    pub(super) fn assign_idle(&mut self,work:&Work) {
        let key=(work.session.clone(),work.operation.clone());
        self.ready.retain(|pending|pending!=&key);
        self.sessions.get_mut(&work.session).unwrap().last_dispatch=work.dispatch;
        self.operations.get_mut(&key).unwrap().work=Some(work.clone());
    }
    pub fn dispatch(&mut self)->Result<Option<Work>,Failure> {self.dispatch_ready(|_,_|true)}
    pub(crate) fn dispatch_ready(&mut self,mut eligible:impl FnMut(&str,&str)->bool)->Result<Option<Work>,Failure> {
        if self.closing { return Ok(None); }
        let at=self.ready.iter().enumerate()
            .filter(|(_, (session,operation))|!self.operations.iter().any(|((s,_),p)|s==session && (p.work.is_some() || p.uncertain)) && eligible(session,operation))
            .min_by_key(|(index,(session,_))|(self.sessions.get(session).map_or(u64::MAX,|s|s.last_dispatch),*index))
            .map(|(index,_)|index);
        let Some(at)=at else { return Ok(None); };
        let dispatch=self.next_id()?;
        let (session,operation)=self.ready.remove(at).unwrap();
        let generation=self.sessions.get(&session).ok_or(Failure::Stale)?.generation;
        self.sessions.get_mut(&session).unwrap().last_dispatch=dispatch;
        let work=Work {boot:self.boot.clone(),session:session.clone(),generation,operation:operation.clone(),dispatch};
        self.operations.get_mut(&(session,operation)).unwrap().work=Some(work.clone());Ok(Some(work))
    }
    pub fn settle(&mut self,work:&Work,confirmed:bool)->Result<(),Failure> {
        let key=(work.session.clone(),work.operation.clone());
        let pending=self.operations.get_mut(&key).ok_or(Failure::Stale)?;
        if pending.work.as_ref()!=Some(work) { return Err(Failure::Stale); }
        if pending.uncertain { return Err(Failure::Uncertain); }
        if !confirmed { pending.uncertain=true;return Err(Failure::Uncertain); }
        let pending=self.operations.remove(&key).unwrap();self.used-=pending.bytes;self.suspended.remove(&work.dispatch);Ok(())
    }
    pub(super) fn return_undelivered(&mut self, work: &Work) {
        let key = (work.session.clone(), work.operation.clone());
        if let Some(pending) = self.operations.get_mut(&key) {
            pending.work = None;
            self.ready.push_front(key);
        }
    }
    fn active_count(&self)->usize {self.operations.values().filter(|p|p.work.as_ref().is_some_and(|w|!self.suspended.contains(&w.dispatch))).count()}
    pub(crate) fn suspend(&mut self,work:&Work)->Result<(),Failure> {
        let p=self.operations.get(&(work.session.clone(),work.operation.clone())).ok_or(Failure::Stale)?;
        if p.work.as_ref()!=Some(work) || p.uncertain {return Err(Failure::Stale);}
        self.suspended.insert(work.dispatch);Ok(())
    }
    pub(crate) fn resume(&mut self,work:&Work)->Result<(),Failure> {
        if self.closing {return Err(Failure::Busy);}
        let p=self.operations.get(&(work.session.clone(),work.operation.clone())).ok_or(Failure::Stale)?;
        if p.work.as_ref()!=Some(work) || p.uncertain || !self.suspended.contains(&work.dispatch) {return Err(Failure::Stale);}
        let serial=self.next_id()?;
        self.suspended.remove(&work.dispatch);
        self.sessions.get_mut(&work.session).ok_or(Failure::Stale)?.last_dispatch=serial;Ok(())
    }
    pub(crate) fn ready_precedes_resume(&self,work:&Work)->bool {
        let resumed=self.sessions.get(&work.session).map_or(u64::MAX,|s|s.last_dispatch);
        self.ready.iter().filter(|(session,_)|!self.operations.iter().any(|((s,_),p)|s==session && (p.work.is_some() || p.uncertain)))
            .any(|(session,_)|self.sessions.get(session).is_some_and(|s|s.last_dispatch<=resumed))
    }
    fn evict_inner(&mut self,id:&str)->Result<(),Failure> {
        let session=self.sessions.get(id).ok_or(Failure::Stale)?;
        if !session.observers.is_empty() || session.writer.is_some()
            || self.operations.keys().any(|(s,_)|s==id)
            || self.pins.values().any(|p|p.session==id) { return Err(Failure::Busy); }
        self.sessions.remove(id);Ok(())
    }
    pub fn detach_persisted(&mut self,connection:u64,id:&str,
        persist:impl FnOnce(u64,&str)->Result<(),Failure>) -> Result<(),Failure> {
        let session=self.sessions.get_mut(id).ok_or(Failure::Stale)?;
        if !session.observers.contains(&connection) { return Err(Failure::Unauthorized); }
        let result=persist(connection,id);
        session.observers.remove(&connection);
        if session.writer.as_ref().is_some_and(|w|w.token.connection==connection) {
            let old=session.writer.take().map_or(0,|w|w.expires);
            if result.is_err() { session.revoked_until=session.revoked_until.max(old); }
        }
        result
    }
    pub fn begin_shutdown(&mut self) { self.closing=true; }
    pub fn drained(&self)->bool { self.operations.is_empty() && self.pins.is_empty() }
}

