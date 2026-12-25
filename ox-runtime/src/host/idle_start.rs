use super::{context::Stamp, control::Control, domains::Execution, family::RootFamily, resources::Resources, worker::Config};
use crate::{execution_lease::ExecutionLock, journal::{AdmissionRef,Journal}, session::{CommittedInput,Session}, ChatMsg,Error};
use ox_host_wire::host::Work;
use rusqlite::{params,OptionalExtension,Transaction};
use std::sync::Arc;
use std::sync::mpsc::{Receiver,SyncSender};

pub(super) struct Preparation {
    pub lock:Receiver<ExecutionLock>,
    pub workspace:SyncSender<crate::execution_context::Directory>,
    pub inputs:SyncSender<(Stamp,Arc<Resources>)>,
    pub prepared:Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Default)]
pub(crate) struct Warm {
    pub active:Option<crate::history_range::Active>,
    prior:Option<(i64,[u8;16],Vec<ChatMsg>)>,
    pub first:Option<crate::FirstRequest>,
    pub basis:Option<(i64,crate::Envelope)>,
    pub directory:Option<crate::execution_context::CwdScope>,
}
impl Warm {
    pub(super) fn has_history(&self)->bool {self.prior.is_some()}
    pub(super) fn prepare(control:&Control,config:&Config,session:&str,inputs:Receiver<(Stamp,Arc<Resources>)>)->Self {
        crate::tape::keep(Some(&config.root));
        let mut active=control.history_range(session);
        let prior=active.as_mut().and_then(|history|{
            let (revision,chats)=Session::execution_chats_at(&config.root,crate::session::jsonl_path(&config.root.join("sessions"),session),
                session,&mut history.views).ok().flatten()?;
            Some((revision,history.views.execution.observed_source()?,chats))
        });
        let first=inputs.recv().ok().and_then(|(stamp,resources)|{
            if !crate::journal::auth_dispatch::combines_http(&config.provider,config.auth_policy.dispatch) {return None;}
            crate::FirstRequest::prepare(resources,active.as_mut().map(|h|&mut h.views.model),Some(&stamp))
        });
        Self {active,prior,first,basis:None,directory:None}
    }
    pub(crate) fn envelope(&mut self,db:&rusqlite::Connection,input:Option<&Input>)->Option<crate::Envelope> {
        let (previous,source,mut chats)=self.prior.take()?;
        let (base,mut envelope)=self.basis.take()?;
        let (current,metadata,rewrite):(i64,i64,[u8;16])=db.prepare_cached("SELECT d.revision,e.revision,r.token FROM session_documents d
            JOIN session_heads e ON e.thread_id=d.session_id JOIN history_range_rewrites r ON r.rowid=1 WHERE d.session_id=?1").ok()?
            .query_row([&envelope.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).ok()?;
        if Some(metadata)!=envelope.expected_revision() || rewrite!=source || current!=input.map_or(base,|i|i.revision) {return None;}
        if previous!=current {
            let input=input.filter(|_|previous==base)?;
            chats.push(input.message.clone());
        }
        envelope.messages=chats;
        Some(envelope)
    }
}

pub(super) struct Candidate<'a> {
    pub work:&'a Work,
    pub config:&'a Config,
    pub control:&'a Control,
    pub ready:&'a Preparation,
}

pub(crate) struct Input {
    pub operation:String,
    pub message:ChatMsg,
    pub revision:i64,
    pub entry:String,
    pub claimed:CommittedInput,
}

pub(super) enum Start {Queued(ExecutionLock),Claimed(Input)}
pub(super) struct Started {
    pub start:Start,
    pub basis:(i64,crate::Envelope),
    pub stamp:Stamp,
    pub resources:Arc<Resources>,
    pub family:RootFamily,
    pub domain:Arc<Execution>,
}
impl Started {
    pub(super) fn input(&self)->Option<&Input> {
        match &self.start {Start::Claimed(input)=>Some(input),Start::Queued(_)=>None}
    }
}

impl Candidate<'_> {
    pub(super) fn claim(self,tx:&Transaction<'_>,admission:&AdmissionRef,stamp:Stamp,resources:Arc<Resources>)
        ->Result<Option<Started>,Error> {
        if resources.role.is_some() || resources.room_prefix.is_some() || resources.expanded.is_empty() {
            return Ok(None);
        }
        let Ok(lock)=self.ready.lock.try_recv() else {return Ok(None)};
        self.start(tx,admission,stamp,resources,lock)
    }

    fn start(self,tx:&Transaction<'_>,admission:&AdmissionRef,stamp:Stamp,resources:Arc<Resources>,lock:ExecutionLock)
        ->Result<Option<Started>,Error> {
        let other:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id<>?2 AND state IN ('queued','running'))
            OR EXISTS(SELECT 1 FROM host_user_children WHERE child=?1)
            OR EXISTS(SELECT 1 FROM execution_children WHERE child_session=?1)
            OR EXISTS(SELECT 1 FROM service_requests WHERE child_session=?1)
            OR EXISTS(SELECT 1 FROM admission_families WHERE session_id=?1 AND admission_id=?2)")?
            .query_row(params![admission.session_id,admission.id],|row|row.get(0))?;
        if other || !super::runtime::Runtime::queued_ready(tx,&self.work.boot,&admission.session_id,&admission.id)?
            || Journal::next_recovery(tx,&admission.session_id,0)?.is_some() {return Ok(None);}
        let Some(history)=crate::session::InputHead::read(tx,&admission.session_id)? else {return Ok(None)};
        let Some((version,raw))=tx.prepare_cached("SELECT revision,metadata FROM session_heads WHERE thread_id=?1")?.query_row([&admission.session_id],
            |row|Ok((row.get::<_,i64>(0)?,row.get::<_,String>(1)?))).optional()? else {return Ok(None)};
        let envelope:crate::Envelope=serde_json::from_str(&raw)?;
        if envelope.id!=admission.session_id {return Ok(None);}
        envelope.committed(version);
        let base=history.revision;
        super::portable::require_execution(tx)?;
        let family=RootFamily::new()?;
        let start=if self.ready.prepared.load(std::sync::atomic::Ordering::Acquire) {
            super::store::Store::dispatch_in(tx,self.work)?;
            family.write(tx,self.work,self.config)?;
            let custody=Arc::new(lock.register(tx)?);
            let message=crate::user_chat_with_images(resources.expanded.clone(),Vec::new());
            let mut payload=crate::initial_payload(&message,&self.config.model,&self.config.provider,&envelope.system_prompt,
                &self.config.thinking,Some(self.config.event_bytes),Some(&stamp),
                self.config.approval.as_ref(),Some((self.work,false)))?;
            payload["execution_epoch"]=serde_json::json!(custody.epoch);
            let operation=uuid::Uuid::new_v4().to_string();
            let inputs=std::slice::from_ref(admission);
            let selection=serde_json::json!({"provider":self.config.provider,"model":self.config.model,"thinking":self.config.thinking});
            let mut written=None;
            Journal::record_claim(tx,&admission.session_id,&operation,&serde_json::to_string(&payload)?,inputs,|tx| {
                let (revision,entry)=Session::write_input_in(tx,&admission.session_id,history,&message,selection,inputs)?;
                Journal::queue_file(tx,&admission.session_id,&format!("history-{revision}"),false)?;
                written=Some((revision,entry.clone()));
                Ok(Some((revision,entry)))
            })?;
            let segment=Journal::begin_reserved_segment(tx,self.work,&operation,&custody)?;
            let (revision,entry)=written.unwrap();
            Start::Claimed(Input {operation,message,revision,entry,claimed:CommittedInput {segment:Some(Ok(segment)),custody}})
        } else {
            Start::Queued(lock)
        };
        let domain=self.control.bind_root_domain(self.work,family.id())?;
        Ok(Some(Started {start,basis:(base,envelope),stamp,resources,family,domain}))
    }
}
