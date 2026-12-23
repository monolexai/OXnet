use crate::{assistant_publication::PendingAssistant, Envelope, Error};
use rusqlite::{params, OptionalExtension, Transaction};
use std::{cell::Cell, io::{self,Write}, path::{Path,PathBuf}, rc::Rc, sync::Arc};

fn write_metadata(file:&mut std::fs::File,metadata:&str)->io::Result<()> {
    file.write_all(metadata.as_bytes())?;
    file.write_all(b"\n")
}

fn sync_folder(path:&std::path::Path,session:&str,revision:i64,op:&str)->bool {
    let result=crate::atomic_file::sync_projection_folder(path);
    if let Err(error)=&result {crate::session::projection_failed(session,revision,&format!("completion {op} envelope"),error);}
    result.is_ok()
}

pub(crate) fn project_metadata(root:&Path,session:&str,path:&Path)->Result<(),Error> {
    let dir=path.parent().ok_or_else(||Error::Custody("missing projection parent".into()))?;
    std::fs::create_dir_all(dir)?;
    let _folder=crate::atomic_file::projection_lock(dir)?;
    crate::chmod(dir,0o700)?;
    let snapshot=crate::tape::load_snapshot_metadata(root,session)?
        .ok_or_else(||Error::Custody("missing canonical envelope".into()))?;
    #[cfg(target_os="linux")]
    if let Ok(staged)=crate::atomic_file::stage_unlinked(path,|f|write_metadata(f,&snapshot.metadata)) {
        if staged.publish(path).is_ok() {return Ok(crate::atomic_file::sync_projection_folder(path)?);}
    }
    crate::atomic_file::replace_projection(path,|f|write_metadata(f,&snapshot.metadata))?;
    Ok(())
}

pub(crate) struct FilePublisher {
    pub(crate) interval: Option<std::time::Duration>,
    host: crate::host::control::Control,
    memory: Arc<oxv1_memory::Quota>,
    root: PathBuf,
    session: String,
    latest: Cell<Option<Arc<crate::host::worker_io::Publication>>>,
}

thread_local! {
    static CURRENT:std::cell::RefCell<Option<Rc<FilePublisher>>> = const {std::cell::RefCell::new(None)};
}
pub(crate) struct FileScope(Option<Rc<FilePublisher>>);
impl Drop for FileScope {
    fn drop(&mut self) {CURRENT.with(|slot|*slot.borrow_mut()=self.0.take());}
}
impl FilePublisher {
    pub(crate) fn bind(publisher:Option<&Rc<Self>>)->FileScope {
        FileScope(CURRENT.with(|slot|slot.replace(publisher.cloned())))
    }
    pub(crate) fn current(session:&str)->Option<Rc<Self>> {
        CURRENT.with(|slot|slot.borrow().as_ref().filter(|p|p.session==session).cloned())
    }
    pub(crate) fn record(tx:&Transaction<'_>,session:&str,revision:i64,envelope:bool)->Result<(),Error> {
        let active=CURRENT.with(|slot|slot.borrow().as_ref().is_some_and(|p|p.session==session));
        if active {
            let kind=if envelope {"envelope"} else {"history"};
            crate::journal::Journal::queue_file(tx,session,&format!("{kind}-{revision}"),envelope)?;
        }
        Ok(())
    }
    pub(crate) fn new(db:&rusqlite::Connection,session:&str,active:Option<&crate::history_range::Active>)->Option<Rc<Self>> {
        let host=crate::host::worker::publication_control()?;
        let memory=active.map(|history|history.publication_memory()).unwrap_or_else(||host.context_memory());
        let latest=Cell::new(active.and_then(|history|history.views.publication.clone()));
        let root = Path::new(db.path()?).parent()?.to_owned();
        Some(Rc::new(Self {host,memory,interval:crate::durability::interval(&root),root,session:session.to_owned(),latest}))
    }
    pub(crate) fn schedule(&self,views:Option<&mut crate::history_range::Views>,terminal:bool,notice:Option<crate::host::worker_io::FileNotice>) {
        let seed=self.latest.take().and_then(|job|job.cursor())
            .or_else(||views.as_deref().and_then(|v|v.file_seed()));
        let root=self.root.clone();
        let session=self.session.clone();
        let retained=root.as_os_str().len()+session.len()*3;
        let ticket=self.host.publish_file(&self.session,seed,terminal,self.interval,&self.memory,retained,notice,move |cursor,envelope| {
            crate::tape::keep(Some(&root));
            let path=crate::session::jsonl_path(&root.join("sessions"),&session);
            let mut write=||->Result<(),Error> {
                let db=crate::tape::kept_for_publication(&crate::tape::path(&root))?;
                let pending=db.prepare_cached("SELECT token,envelope FROM session_file_outbox WHERE session_id=?1")?
                    .query_row([&session],|row|Ok((row.get::<_,String>(0)?,row.get::<_,bool>(1)?))).optional()?;
                drop(db);
                if envelope || pending.as_ref().is_some_and(|(_,meta)|*meta) {
                    project_metadata(&root,&session,&path.with_file_name("envelope.json"))?;
                }
                crate::session::project_committed_file(&root,&session,&path,Some(cursor))?;
                if let Some((token,_))=pending {
                    crate::tape::kept(&crate::tape::path(&root))?.execute(
                        "DELETE FROM session_file_outbox WHERE session_id=?1 AND token=?2",&[&session,&token])?;
                }
                Ok(())
            };
            let result=write();
            if let Err(e)=&result {eprintln!("Public conversation {session}: {e}");}
            result.is_ok()
        });
        if let Some(views)=views {views.publication=ticket.clone();}
        self.latest.set(ticket);
    }

    pub(crate) fn recover(host:&crate::host::control::Control,root:&Path,db:&rusqlite::Connection)->Result<(),Error> {
        let mut query=db.prepare("SELECT session_id FROM session_file_outbox")?;
        for row in query.query_map([],|r|r.get::<_,String>(0))? {
            let session=row?;
            if host.publication(&session).is_none() {
                let root=db.path().and_then(|p|Path::new(p).parent()).unwrap_or(root);
                Self {host:host.clone(),memory:host.context_memory(),root:root.to_owned(),session,interval:None,latest:Cell::new(None)}.schedule(None,true,None);
            }
        }
        Ok(())
    }
}

pub struct Completion {
    pub snapshot_range: Option<crate::history_range::SnapshotRange>,
    env: Envelope,
    assistant: Option<PendingAssistant>,
    metadata: Arc<str>,
    projection: PathBuf,
    revision: Option<i64>,
    operation_id: Option<String>,
}

impl Completion {
    pub fn prepare(env: Envelope, assistant: Option<PendingAssistant>) -> Result<Self, Error> {
        let projection = crate::envelope_path(&env.id)?;
        let metadata:Arc<str> = serde_json::to_string_pretty(&env.metadata())?.into();
        Ok(Self {
            snapshot_range: None,
            env,
            assistant,
            metadata,
            projection,
            revision: None,
            operation_id: None,
        })
    }

    pub fn commit(&mut self, tx: &Transaction<'_>, op: &str) -> Result<(), Error> {
        if let Some(assistant) = &mut self.assistant {
            assistant.commit(tx, &self.env.id, op)?;
        }
        let revision = crate::tape::save_tail_in(
            tx,
            &self.env.id,
            self.env.expected_revision(),
            &self.metadata,
            &self.env.messages,
            self.snapshot_range.as_ref().and_then(|range| range.previous),
        )?;
        tx.prepare_cached("INSERT INTO completion_links(operation_id,session_id,envelope_revision,history_revision,entry_id) VALUES(?1,?2,?3,?4,?5)")?
            .execute(params![op,self.env.id,revision,self.assistant.as_ref().and_then(|a| a.revision()),self.assistant.as_ref().map(|a| a.entry_id())])?;
        self.revision = Some(revision);
        self.operation_id = Some(op.into());
        Ok(())
    }

    pub(crate) fn publishes_history(&self) -> bool {
        self.assistant.is_some()
    }

    pub fn publish(self, db:&rusqlite::Connection, cursor: Option<&mut crate::history_range::Views>) -> Result<Envelope, Error> {
        self.publish_with(db,cursor,None)
    }

    pub(crate) fn publish_with(self,db:&rusqlite::Connection,mut views:Option<&mut crate::history_range::Views>,
        handoff:Option<Rc<FilePublisher>>) -> Result<Envelope,Error> {
        let revision = self
            .revision
            .ok_or_else(|| Error::Custody("completion has not committed".into()))?;
        let op = self
            .operation_id
            .as_deref()
            .ok_or_else(|| Error::Custody("completion has no operation".into()))?;
        self.env.committed(revision);
        if let Some(view) = views.as_deref_mut() {
            let snapshot=self.snapshot_range.map(|range| (revision, range.loaded));
            if view.execution.borrowed_len.is_some() {
                view.model.snapshot=snapshot;
            } else {
                view.execution.snapshot=snapshot;
            }
        }
        if let Some(assistant) = &self.assistant {
            let bytes = self.env.messages.last().filter(|m| m.role == "assistant")
                .map_or(0, |m| m.text.as_str().len().saturating_add(m.thinking.len()));
            assistant.notify_committed(db,&self.env.id,bytes);
        }
        if let Some(publisher)=handoff {
            let mut notice:Option<crate::host::worker_io::FileNotice>=None;
            if let Some(assistant)=self.assistant {
                let reply=assistant.terminal_event()?;
                let path=crate::session::jsonl_path(&publisher.root.join("sessions"),&self.env.id);
                let emit=crate::TOOL_EMIT.with(|slot|slot.borrow().clone());
                if let Some(send)=emit.and_then(|emit|reply.after_sync(db,&self.env.id,&path,emit,publisher.memory.clone())) {
                    notice=Some(Box::new(send));
                } else {reply.publish(crate::emit_tool);}
            }
            publisher.schedule(views,true,notice);
            return Ok(self.env);
        }
        let mut cursor=views.map(|v|v.file_for_write());
        let disk_root=db.path().and_then(|path|Path::new(path).parent());
        let projected:Result<(),Error>=if let Some(root)=disk_root {
            project_metadata(root,&self.env.id,&self.projection)
        } else {
            self.projection.parent().map_or(Ok(()), |parent| {
                use std::os::unix::fs::PermissionsExt;
                std::fs::create_dir_all(parent)?;
                std::fs::set_permissions(parent,std::fs::Permissions::from_mode(0o700))
            }).and_then(|_|crate::atomic_file::stage_projection(&self.projection,|file|write_metadata(file,&self.metadata))?.publish(&self.projection))
                .map_err(Error::from)
        };
        if let Err(e) = &projected {
            crate::session::projection_failed(&self.env.id, revision, &format!("completion {op} envelope"), e);
        }
        let ready=projected.is_ok();
        let published=self.assistant.map(|assistant|assistant.finish(cursor.as_deref_mut())).transpose()?;
        let folder=disk_root.is_some() || sync_folder(&self.projection,&self.env.id,revision,op);
        if let Some(assistant)=published {
            assistant.publish_terminal(db,&self.env.id,cursor.as_deref().and_then(Option::as_ref),ready && folder);
        }
        else if let Err(e)=crate::atomic_file::flush(&self.projection) {
            crate::session::projection_failed(&self.env.id,revision,&format!("completion {op} envelope"),&e);
        }
        Ok(self.env)
    }
}

