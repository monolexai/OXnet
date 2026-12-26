use super::*;

fn sql<T>(r:rusqlite::Result<T>)->Result<T,Failure>{r.map_err(|_|Failure::Storage)}
impl Runtime {
    pub(super) fn hold_session_model(&mut self,session:&str,provider:&str,model:&str,thinking:&str,auto:bool)->Result<Value,Failure>{
        let receipt=json!({"status":"accepted","pending":true,"sessionId":session,"provider":provider,"model":model,"thinking":thinking,"auto":auto,"revision":null});
        sql(self.store.db().map_err(failure)?.execute("INSERT OR REPLACE INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES('session',?1,?2,?2)",params![session,receipt.to_string()]))?;
        self.held_changes=true;
        Ok(receipt)
    }

    pub(super) fn change_session(&mut self,session:&str,change:&str,value:Value)->Result<(),Failure>{
        if !self.session_busy(session).map_err(failure)? {return self.write_session_change(session,change,&value).map_err(failure);}
        let receipt=json!({"pending":true,"sessionId":session,"change":change,"value":value}).to_string();
        sql(self.store.db().map_err(failure)?.execute("INSERT OR REPLACE INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES(?1,?2,?3,?3)",params![change,session,receipt]))?;
        self.held_changes=true;
        Ok(())
    }

    fn write_session_change(&self,session:&str,change:&str,value:&Value)->Result<(),Error>{
        let (root,text)=(&self.config.root,value.as_str().unwrap_or_default());
        match change.strip_prefix("label ") {
            Some(entry)=>crate::session::Session::label_history(root,session,entry,text).map(drop),
            None if change=="name"=>crate::session::Session::name_history(root,session,text),
            None=>crate::session::Session::archive_history(root,session,value),
        }
    }

    pub(super) fn apply_pending_models(&mut self) {
        if !self.held_changes || self.control.stopping() || self.control.quiescing() {return;}
        let rows:Vec<(String,String,String)>={
            let Ok(db)=self.store.db() else {return;};
            let Ok(mut query)=db.prepare("SELECT grant_key,operation,receipt FROM host_model_delegation_operations WHERE json_extract(receipt,'$.pending')=1 ORDER BY rowid") else {return;};
            let Ok(mapped)=query.query_map([],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))) else {return;};
            let rows=mapped.filter_map(Result::ok).collect();
            rows
        };
        let mut held=false;
        for (key,operation,raw) in rows {
            let Ok(mut receipt)=serde_json::from_str::<Value>(&raw) else {continue;};
            if let (Some(session),Some(change))=(receipt["sessionId"].as_str(),receipt["change"].as_str()) {
                let waits=self.session_busy(session).unwrap_or(true) || self.write_session_change(session,change,&receipt["value"])
                    .is_err_and(|error|recovery_retryable(&error) || matches!(error,Error::Conflict(_)));
                held|=waits || self.store.db().map_err(failure).and_then(|db|sql(db.execute(
                    "DELETE FROM host_model_delegation_operations WHERE grant_key=?1 AND operation=?2",params![key,operation]))).is_err();
                continue;
            }
            let written=match (receipt["sessionId"].as_str(),receipt["provider"].as_str(),receipt["model"].as_str(),receipt["thinking"].as_str()) {
                (Some(session),Some(provider),Some(model),Some(thinking))=>{
                    if self.session_busy(session).unwrap_or(true) {held=true;continue;}
                    self.write_session_model(session,provider,model,thinking,receipt["auto"]==true)
                },
                _=>Err(Error::Custody("pending model receipt incomplete".into())),
            };
            match written {
                Ok(revision)=>receipt["revision"]=json!(revision),
                Err(error) if recovery_retryable(&error) || matches!(error,Error::Conflict(_))=>{held=true;continue;},
                Err(_)=>receipt["status"]=json!("refused"),
            }
            if let Some(fields)=receipt.as_object_mut() {fields.remove("pending");}
            let stored=self.store.db().map_err(failure).and_then(|db|sql(db.execute("UPDATE host_model_delegation_operations SET receipt=?3 WHERE grant_key=?1 AND operation=?2",params![key,operation,receipt.to_string()])));
            held|=stored.is_err();
        }
        self.held_changes=held;
    }
}
