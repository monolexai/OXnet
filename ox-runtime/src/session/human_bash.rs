use super::*;
use crate::{host::human_bash::Request, journal::{HistoryReceipt,Journal}, Error};

impl Session {
    pub(crate) fn commit_human_bash(&mut self,journal:&mut Journal,operation:&str,call:&str,
        request:&Request,outcome:crate::tools::OutcomeView<'_>)->Result<HistoryReceipt,Error> {
        let storage=self.storage.clone().ok_or_else(||Error::Custody("human Bash history must be canonical".into()))?;
        let record=serde_json::to_value(outcome)?;
        let message=crate::host::human_bash::history_message(request,&record)?;
        let old_len=self.file_entries.len();let old_leaf=self.leaf_id.clone();
        let entry=self.append_message(message.clone());
        let result=journal.settle_with_history_view(operation,call,outcome,&storage.id,None,|tx| {
            let revision=self.write_in(tx)?;Ok((revision,entry))
        });
        let receipt=match result {
            Ok(receipt)=>receipt,
            Err(error)=>{self.file_entries.truncate(old_len);self.rebuild_index();self.leaf_id=old_leaf;return Err(error);}
        };
        if receipt.replayed {
            self.file_entries.truncate(old_len);self.rebuild_index();self.leaf_id=old_leaf;
            let actual=history::entry(&storage.root,&storage.id,&receipt.entry_id)?
                .ok_or_else(||Error::Custody("human Bash history receipt entry missing".into()))?;
            let mut expected=message;expected["timestamp"]=actual["message"]["timestamp"].clone();
            if actual["message"]!=expected {return Err(Error::Custody("human Bash history differs from effect receipt".into()));}
            *self=Self::open_existing_canonical(&storage.root,self.path.clone(),&storage.id).map_err(Error::Custody)?
                .ok_or_else(||Error::Custody("human Bash committed history missing".into()))?;
        } else {
            self.storage.as_ref().unwrap().revision.set(Some(receipt.revision));
            self.storage.as_ref().unwrap().committed_len.set(self.file_entries.len());
        }
        self.project_after_commit(receipt.revision,"human_bash");
        Ok(receipt)
    }

    pub(crate) fn record_human_bash_nonexecution(root:&Path,session:&str,journal:&mut Journal,
        operation:&str,call:&str,request:&Request,outcome:&Value)->Result<(),Error> {
        let (revision,head)=history::head(root,session)?.ok_or_else(||Error::Custody("human Bash history missing".into()))?;
        let entry_id=uuid::Uuid::new_v4().to_string();
        let entry=json!({"type":"message","id":entry_id,"parentId":head.leaf_id,"timestamp":iso_now(),
            "message":crate::host::human_bash::history_message(request,outcome)?});
        let receipt=journal.settle_with_history(operation,call,outcome,session,|tx| {
            let revision=history::save_in(tx,session,Some(revision),&head.header,&[entry],Some(&entry_id))?;
            Ok((revision,entry_id))
        })?;
        if let Err(error)=history::project(root,session,&jsonl_path(&root.join("sessions"),session)) {
            super::projection_failed(session,receipt.revision,"human_bash_nonexecution",&error);
        }
        Ok(())
    }
}
