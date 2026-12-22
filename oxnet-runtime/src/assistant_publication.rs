use crate::{session::Session, Error};
use serde_json::{json, Value};

pub struct CommittedAssistant {
    event: Value,
    projection: Option<(std::path::PathBuf,[u8;16])>,
}

pub struct PendingAssistant {
    history: Session,
    execution_id: String,
    entry_id: String,
    revision: Option<i64>,
    final_attempt: Option<String>,
    rewrite: Option<[u8;16]>,
}

impl PendingAssistant {
    pub fn prepare(
        mut history: Session,
        message: Value,
        execution_id: &str,
    ) -> Self {
        let entry_id = history.append_message(message);
        Self {
            history,
            execution_id: execution_id.into(),
            entry_id,
            revision: None,
            final_attempt: None,
            rewrite: None,
        }
    }

    pub fn prepare_sampled(history: Session, message: Value, execution_id: &str, attempt: &str) -> Result<Self, Error> {
        if attempt.is_empty() {return Err(Error::Custody("final response attempt missing".into()));}
        let mut pending=Self::prepare(history,message,execution_id);
        pending.final_attempt=Some(attempt.to_owned());
        Ok(pending)
    }

    pub fn entry_id(&self) -> &str {
        &self.entry_id
    }
    pub fn revision(&self) -> Option<i64> {
        self.revision
    }

    pub(crate) fn notify_committed(&self, db:&rusqlite::Connection, session:&str, bytes:usize) {
        let route = db.prepare_cached("SELECT a.id,n.seq-1 FROM admissions a JOIN operations o ON o.id=a.execution_id
            JOIN history_nodes n ON n.session_id=a.session_id
            WHERE a.session_id=?1 AND a.execution_id=?2 AND n.id=?3 AND o.state='completed'")
            .and_then(|mut stmt|stmt.query_row(rusqlite::params![session,self.execution_id,self.entry_id],
                |r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?))));
        if let (Some(revision),Ok((admission,after)),Some(entry))=(self.revision,route,self.history.get_entry(&self.entry_id)) {
            crate::emit_tool_view(crate::event_view::EventView::CommittedReply {
                message:&entry["message"],session,admission:&admission,execution:&self.execution_id,
                entry:&self.entry_id,revision,after,bytes,
            });
        } else {
            crate::emit_tool(json!({"type":"reply_committed"}));
        }
    }

    pub fn commit(
        &mut self,
        tx: &rusqlite::Transaction<'_>,
        session: &str,
        op: &str,
    ) -> Result<(), Error> {
        let revision=self.history.write_in(tx)?;
        if let Some(attempt)=&self.final_attempt {
            tx.prepare_cached("INSERT INTO response_history_links(attempt_id,operation_id,session_id,history_revision,entry_id) VALUES(?1,?2,?3,?4,?5)")?
                .execute(rusqlite::params![attempt,op,session,revision,self.entry_id])?;
            self.rewrite=tx.prepare_cached("SELECT token FROM history_range_rewrites WHERE rowid=1")
                .and_then(|mut stmt|stmt.query_row([],|row|row.get(0))).ok();
        }
        self.revision = Some(revision);
        Ok(())
    }

    pub fn finish(self, cursor: Option<&mut Option<crate::session::FileCursor>>) -> Result<CommittedAssistant, Error> {
        let revision = self
            .revision
            .ok_or_else(|| Error::Custody("assistant is not committed".into()))?;
        let projected=self.history.confirm_and_project(revision,cursor)
            .map_err(|e| Error::Custody(format!("completion history revision {revision} committed; projection/verification failed: {e}")))?;
        let mut committed=self.message_end(revision);
        if !projected {committed.projection=None;}
        Ok(committed)
    }

    pub(crate) fn terminal_event(self) -> Result<CommittedAssistant, Error> {
        let revision=self.revision.ok_or_else(|| Error::Custody("assistant is not committed".into()))?;
        Ok(self.message_end(revision))
    }

    fn message_end(self,revision:i64)->CommittedAssistant {
        let (path,message)=self.history.into_appended_message();
        let mut event=json!({"type":"message_end","executionId":self.execution_id,"historyRevision":revision,"historyEntryId":self.entry_id});
        event["message"]=message;
        CommittedAssistant {
            projection: self.rewrite.map(|token|(path,token)),
            event,
        }
    }
}

impl CommittedAssistant {
    pub(crate) fn after_sync(&self,db:&rusqlite::Connection,session:&str,path:&std::path::Path,
        emit:crate::rpc::Emit,quota:std::sync::Arc<oxv1_memory::Quota>) -> Option<impl FnOnce(Option<&crate::session::FileCursor>)+Send+'static> {
        let token=self.projection.as_ref()?.1;
        let path=path.to_owned();
        let database=std::path::PathBuf::from(db.path()?);
        let size=crate::bounded_json::measure(&self.event,usize::MAX).ok()?;
        let memory=quota.reserve(oxv1_memory::Resources::bytes(size)).ok()?;
        let raw=serde_json::value::to_raw_value(&self.event).ok()?;
        let execution=self.event["executionId"].as_str()?.to_owned();
        let entry=self.event["historyEntryId"].as_str()?.to_owned();
        let revision=self.event["historyRevision"].as_i64()?;
        let session=session.to_owned();
        Some(move |cursor:Option<&crate::session::FileCursor>| {
            let _memory=memory;
            let event=raw.as_ref();
            let Some(cursor)=cursor else {emit.send_view(crate::event_view::EventView::StoredMessageEnd {event,published:None});return;};
            crate::tape::keep(database.parent());
            let route=crate::tape::kept_for_receipt(&database).ok()
                .and_then(|db|cursor.publication_route(&db,&path,&token,&session,(&execution,&entry,revision),true));
            if let Some((admission,after))=route {
                emit.send_view(crate::event_view::EventView::StoredMessageEnd {event,published:Some((&session,&admission,after))});
            }else{emit.send(json!({"type":"reply_lookup"}));}
        })
    }

    pub fn store_plan(history: Session, message: Value, execution_id: &str,
        journal: &mut crate::journal::Journal, attempt_id: &str, session:&str, calls:&[monolex_ai::ToolCall],
        dispatch:Option<&Value>) -> Result<Self, Error> {
        let mut pending = PendingAssistant::prepare(history, message, execution_id);
        let mut publisher = None;
        journal.plan_with_history(execution_id,attempt_id,session,calls,dispatch,|tx| {
            pending.commit(tx,session,execution_id)?;
            publisher = crate::completion::FilePublisher::current(session);
            Ok((pending.revision().unwrap(),pending.entry_id().to_owned()))
        })?;
        if let Some(publisher)=publisher {
            publisher.schedule(None,false,None);
            return pending.terminal_event();
        }
        pending.finish(None)
    }

    pub fn store(mut history: Session, message: Value, execution_id: &str) -> Result<Self, Error> {
        let entry_id = history.append_message(message.clone());
        history.flush().map_err(Error::Custody)?;
        Ok(Self {
            projection: None,
            event: json!({"type":"message_end","message":message,
            "executionId":execution_id,"historyRevision":history.history_revision(),"historyEntryId":entry_id}),
        })
    }

    pub fn publish(self, emit: impl FnOnce(Value)) {
        emit(self.event);
    }

    pub fn publish_terminal(self, db:&rusqlite::Connection, session:&str, cursor:Option<&crate::session::FileCursor>, files_ready:bool) {
        let Some(((path,token),cursor))=self.projection.as_ref().zip(cursor).filter(|_|files_ready) else {
            self.publish(crate::emit_tool);
            return;
        };
        if let Some((admission,after))=cursor.published_reply(db,path,token,session,&self.event) {
            crate::emit_tool_view(crate::event_view::EventView::PublishedReply {event:&self.event,session,admission:&admission,after});
        }else{
            crate::emit_tool(json!({"type":"reply_lookup"}));
        }
    }
}

