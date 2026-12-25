use super::*;
use std::{collections::{BTreeMap,BTreeSet},fs::{self,OpenOptions},io::Write,path::PathBuf};
use ox_native::{Metadata,MetadataExt,OpenOptionsExt};
use sha2::{Digest,Sha256};

#[derive(Default)]
pub(super) struct Delegations {
    original:Option<(std::fs::File,std::fs::File)>,
    endpoint:Option<PathBuf>, peers:BTreeMap<u64,(u32,String)>, grants:BTreeMap<String,Grant>, held:bool,
}
impl Delegations {
    pub(super) fn capture(root:&std::path::Path)->Result<Self,Error>{
        let directory=OpenOptions::new().read(true).custom_flags(ox_native::O_NOFOLLOW|ox_native::O_DIRECTORY|ox_native::O_CLOEXEC).open(root)?;
        let database=OpenOptions::new().read(true).custom_flags(ox_native::O_NOFOLLOW|ox_native::O_CLOEXEC|ox_native::O_NONBLOCK).open(crate::tape::path(root))?;
        if !directory.metadata()?.is_dir() || !database.metadata()?.is_file(){return Err(Error::Custody("native model source object invalid".into()));}
        Ok(Self{original:Some((directory,database)),held:true,..Default::default()})
    }
    fn validate_original(&self,root:&std::path::Path)->Result<(),Failure>{
        let (held_root,held_db)=self.original.as_ref().ok_or(Failure::Unauthorized)?;
        let current_root=ox_native::symlink_metadata(root).map_err(|_|Failure::Stale)?;
        let current_db=ox_native::symlink_metadata(crate::tape::path(root)).map_err(|_|Failure::Stale)?;
        if !current_root.is_dir() || !current_db.is_file()
            || object(&current_root)!=object(&ox_native::file_metadata(held_root).map_err(|_|Failure::Stale)?)
            || object(&current_db)!=object(&ox_native::file_metadata(held_db).map_err(|_|Failure::Stale)?) {return Err(Failure::Stale);}
        Ok(())
    }
    pub(super) fn forget_peer(&mut self,c:u64){self.peers.remove(&c);}
}
#[derive(Clone)]
struct Grant {writer:Writer,source:Value,path:PathBuf,controller:(u32,String)}
fn object(m:&Metadata)->String {format!("{}:{}",m.dev(),m.ino())}
fn sql<T>(r:rusqlite::Result<T>)->Result<T,Failure>{r.map_err(|_|Failure::Storage)}
impl Runtime {
    pub(crate) fn model_delegation_endpoint(&mut self,path:PathBuf){self.model_delegation.endpoint=Some(path);}
    pub(crate) fn connect_peer(&mut self,pid:u32,birth:String)->Result<u64,Failure>{
        if super::super::process_identity::sample(pid).ok().as_deref()!=Some(&birth){return Err(Failure::Stale);}
        let c=self.connect()?;self.model_delegation.peers.insert(c,(pid,birth));Ok(c)
    }
    fn model_source(&self,session:&str)->Result<Value,Failure>{
        self.model_delegation.validate_original(&self.config.root)?;
        let root=ox_native::canonicalize(&self.config.root).map_err(|_|Failure::Storage)?;
        let database=root.join("threads.db");
        let db=rusqlite::Connection::open_with_flags(&database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|_|Failure::Storage)?;
        let tx=sql(db.unchecked_transaction())?;
        let document:String=sql(tx.query_row("SELECT document FROM session_documents WHERE session_id=?1 AND format_version>=2",[session],|r|r.get(0)))?;
        let document:Value=serde_json::from_str(&document).map_err(|_|Failure::Storage)?;
        let header=&document["header"];
        if header["id"]!=session {return Err(Failure::Stale);}
        let cwd=header["cwd"].as_str().ok_or(Failure::Stale)?;
        let cwd=ox_native::canonicalize(cwd).map_err(|_|Failure::Stale)?;
        let rm=ox_native::symlink_metadata(&root).map_err(|_|Failure::Storage)?;
        let dm=ox_native::symlink_metadata(&database).map_err(|_|Failure::Storage)?;
        if !rm.is_dir() || !dm.is_file() {return Err(Failure::Unauthorized);}
        let bytes=serde_json::to_vec(header).map_err(|_|Failure::Storage)?;
        self.model_delegation.validate_original(&self.config.root)?;
        Ok(json!({"schema":"oxv1.native-model-source.v1","root":root,"database":database,"rootObject":object(&rm),"databaseObject":object(&dm),"sessionId":session,"cwd":cwd,"header":header,"headerDigest":format!("{:x}",Sha256::digest(bytes))}))
    }
    fn validate_grant(&self,g:&Grant)->Result<(),Failure>{
        self.owner.authorize(&g.writer).map_err(|_|Failure::Stale)?;
        super::super::store::check_writer(&*self.store.db().map_err(failure)?,&g.writer,self.now()).map_err(failure)?;
        if !self.owner.connected(g.writer.connection)
            || super::super::process_identity::sample(g.controller.0).ok().as_ref()!=Some(&g.controller.1) {return Err(Failure::Stale);}
        self.model_delegation.validate_original(&self.config.root)
    }
    pub(super) fn delegate_models(&mut self,c:u64,writer:Writer)->Result<Value,Failure>{
        self.writer(c,&writer,self.now())?;
        let controller=self.model_delegation.peers.get(&c).cloned().ok_or(Failure::Unauthorized)?;
        let source=self.model_source(&writer.session)?;
        let endpoint=self.model_delegation.endpoint.clone().ok_or(Failure::Unauthorized)?;
        if let Some(g)=self.model_delegation.grants.values().find(|g|g.writer==writer && g.source==source){
            self.validate_grant(g)?;return Ok(grant_receipt(g));
        }
        self.retire_dead_grants();
        let token=uuid::Uuid::new_v4().simple().to_string()+&uuid::Uuid::new_v4().simple().to_string();
        let path=self.config.root.join(format!("{}.models-grant-{}.json",std::process::id(),uuid::Uuid::new_v4().simple()));
        let grant=Grant{writer,source,path:path.clone(),controller};
        self.validate_grant(&grant)?;
        let publication=json!({"schema":"oxv1.native-model-grant.v1","token":token,"socket":endpoint,
            "hostProcess":{"pid":std::process::id(),"birth":super::super::process_identity::current().map_err(|_|Failure::Storage)?},
            "executable":ox_native::canonicalize(std::env::current_exe().map_err(|_|Failure::Storage)?).map_err(|_|Failure::Storage)?,
            "controllerProcess":{"pid":grant.controller.0,"birth":grant.controller.1},"writer":grant.writer,"source":grant.source});
        let bytes=serde_json::to_vec(&publication).map_err(|_|Failure::Storage)?;
        if bytes.len()>32768{return Err(Failure::Busy);}
        let db=self.store.db().map_err(failure)?;
        sql(db.execute("INSERT OR IGNORE INTO host_model_delegation_grants(grant_key,session_id) VALUES(?1,?2)",params![grant_key(&token),grant.writer.session]))?;
        let live:BTreeSet<String>=self.model_delegation.grants.keys().map(|token|grant_key(token)).chain([grant_key(&token)]).collect();
        let _=compact_retired(&db,&live);drop(db);
        let mut file=OpenOptions::new().write(true).create_new(true).mode(0o600).custom_flags(ox_native::O_NOFOLLOW).open(&path).map_err(|_|Failure::Storage)?;
        file.write_all(&bytes).map_err(|_|Failure::Storage)?;
        file.sync_all().map_err(|_|Failure::Storage)?;
        let receipt=grant_receipt(&grant);
        self.model_delegation.grants.insert(token,grant);Ok(receipt)
    }
    fn delegated_snapshot_for(&self,g:&Grant)->Result<Value,Failure>{
        self.validate_grant(g)?;
        let (models,_)=self.models();
        let snapshot=crate::tape::load_snapshot_metadata(&self.config.root,&g.writer.session).map_err(failure)?.ok_or(Failure::Stale)?;
        let metadata:Value=serde_json::from_str(&snapshot.metadata).map_err(|_|Failure::Storage)?;
        let (provider,model,thinking)=match (metadata["model"].as_str(),metadata["thinking"].as_str()) {
            (Some(model),Some(thinking))=>(metadata["provider"].as_str().unwrap_or(&self.config.provider).to_owned(),model.to_owned(),thinking.to_owned()),
            _=>(self.config.provider.clone(),self.config.model.clone(),self.config.thinking.clone()),
        };
        self.validate_grant(g)?;
        Ok(json!({"source":g.source,"boot":g.writer.boot,"sessionId":g.writer.session,"sessionGeneration":g.writer.generation,
            "writerEpoch":g.writer.epoch,"revision":snapshot.revision,"provider":provider,"model":model,"thinking":thinking,
            "models":models,"idle":!self.session_busy(&g.writer.session).map_err(failure)?}))
    }
    pub(super) fn delegated_model_snapshot(&self,token:&str)->Result<Value,Failure>{
        self.delegated_snapshot_for(self.model_delegation.grants.get(token).ok_or(Failure::Unauthorized)?)
    }
    pub(super) fn delegated_model_operation(&self,token:&str,operation:&str)->Result<Value,Failure>{
        if !identity(operation){return Err(Failure::Invalid);}
        let key=grant_key(token);
        let db=self.store.db().map_err(failure)?;
        let row:Option<String>=sql(db.query_row("SELECT receipt FROM host_model_delegation_operations WHERE grant_key=?1 AND operation=?2",params![key,operation],|r|r.get(0)).optional())?;
        if let Some(row) = row {
            drop(db);
            let receipt: Value = serde_json::from_str(&row).map_err(|_| Failure::Storage)?;
            return Ok(self.confirm_model_receipt(&key, operation, receipt, self.model_delegation.grants.get(token)));
        }
        let session=match self.model_delegation.grants.get(token) {
            Some(g)=>g.writer.session.clone(),
            None=>sql(db.query_row("SELECT session_id FROM host_model_delegation_grants WHERE grant_key=?1",[&key],|r|r.get(0)).optional())?.ok_or(Failure::Unauthorized)?,
        };
        Ok(json!({"status":"missing","operationId":operation,"sessionId":session}))
    }
    fn retire_dead_grants(&mut self){
        let now=self.now();
        let Ok(db)=self.store.db() else {return;};
        let owner=&self.owner;
        let mut retired=Vec::new();
        self.model_delegation.grants.retain(|_,g| {
            let live=owner.authorize(&g.writer).is_ok()
                && !matches!(super::super::store::check_writer(&*db,&g.writer,now),Err(Error::Custody(_)|Error::Usage(_)));
            if !live {retired.push(g.path.clone());}
            live
        });
        for path in retired {let _=fs::remove_file(path);}
    }
    pub(super) fn delegated_model_set(&mut self,token:&str,operation:&str,expected:&Value,provider:&str,model:&str)->Result<Value,Failure>{
        if !identity(operation) || provider.is_empty() || provider.len()>256 || model.is_empty() || model.len()>256 {return Err(Failure::Invalid);}
        let intent=json!({"expected":expected,"provider":provider,"model":model});
        let key=grant_key(token);
        let prior:Option<(String,String)>=sql(self.store.db().map_err(failure)?.query_row("SELECT intent,receipt FROM host_model_delegation_operations WHERE grant_key=?1 AND operation=?2",params![key,operation],|r|Ok((r.get(0)?,r.get(1)?))).optional())?;
        if let Some((original,receipt))=prior {if original!=intent.to_string(){return Err(Failure::Stale);}return serde_json::from_str(&receipt).map_err(|_|Failure::Storage);}
        let g=self.model_delegation.grants.get(token).cloned().ok_or(Failure::Unauthorized)?;
        let result = self.apply_delegated_model(&g, &key, operation, &intent, expected, provider, model);
        if result.as_ref().is_ok_and(|receipt| receipt["pending"] == true) {self.model_delegation.held = true;}
        let Err(reason @ (Failure::Invalid | Failure::Busy | Failure::Unauthorized | Failure::Stale)) = result else {
            return result;
        };
        let refused = json!({"status":"refused","operationId":operation,"sessionId":g.writer.session,"reason":reason});
        let stored = self.store.db().map_err(failure).and_then(|db| sql(db.execute(
            "INSERT OR IGNORE INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES(?1,?2,?3,?4)",
            params![key, operation, intent.to_string(), refused.to_string()],
        )));
        if matches!(stored, Ok(1)) { Ok(refused) } else { Err(reason) }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_delegated_model(&self, g: &Grant, key: &str, operation: &str, intent: &Value,
        expected: &Value, provider: &str, model: &str) -> Result<Value, Failure> {
        let before=self.delegated_snapshot_for(g)?;
        if ["boot","sessionId","sessionGeneration","writerEpoch"].iter().any(|field|before[*field]!=expected[*field]) {return Err(Failure::Stale);}
        super::super::ui_auth_policy::read(&*self.store.db().map_err(failure)?,&g.writer.session).map_err(failure)?.validate_provider(provider).map_err(failure)?;
        let thinking=super::super::ui_defaults::select_thinking(&self.models,provider,model,before["thinking"].as_str().ok_or(Failure::Stale)?).map_err(failure)?;
        if self.config.local_runtime.is_some() && provider==self.config.provider && model==self.config.model && thinking!="off" {return Err(Failure::Invalid);}
        if crate::catalog_thinking(provider,model).map_err(failure)?.is_some_and(|m|!m.supports_thinking(&thinking)){return Err(Failure::Invalid);}
        let origin=self.clock;let now=||origin.elapsed().as_millis().min(i64::MAX as u128) as u64;
        let mut db=self.store.db().map_err(failure)?;
        let tx=sql(db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate))?;
        super::super::store::check_writer(&tx,&g.writer,now()).map_err(failure)?;
        let busy:bool=sql(tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",[&g.writer.session],|r|r.get(0)))?;
        if busy || before["idle"]!=true || self.control.stopping() || self.control.quiescing() {
            let receipt=json!({"status":"accepted","pending":true,"operationId":operation,"sessionId":g.writer.session,"sessionGeneration":g.writer.generation,"source":g.source,"revision":null,"provider":provider,"model":model,"thinking":thinking,"readback":null});
            sql(tx.execute("INSERT INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES(?1,?2,?3,?4)",params![key,operation,intent.to_string(),receipt.to_string()]))?;
            sql(tx.commit())?;
            return Ok(receipt);
        }
        let raw:String=sql(tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[&g.writer.session],|r|r.get(0)))?;
        let mut metadata:Value=serde_json::from_str(&raw).map_err(|_|Failure::Storage)?;
        if !metadata.is_object(){return Err(Failure::Storage);}
        metadata["provider"]=json!(provider);metadata["model"]=json!(model);metadata["thinking"]=json!(thinking);metadata["updated_at"]=json!(crate::session::iso_now());
        let revision=crate::tape::update_snapshot_metadata_in(&tx,&g.writer.session,&metadata.to_string()).map_err(failure)?;
        let receipt=json!({"status":"accepted","operationId":operation,"sessionId":g.writer.session,"sessionGeneration":g.writer.generation,"source":g.source,"revision":revision,"provider":provider,"model":model,"thinking":thinking,"readback":null});
        sql(tx.execute("INSERT INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES(?1,?2,?3,?4)",params![key,operation,intent.to_string(),receipt.to_string()]))?;
        sql(tx.commit())?;drop(db);
        Ok(self.confirm_model_receipt(key, operation, receipt, Some(g)))
    }

    fn confirm_model_receipt(&self, key: &str, operation: &str, receipt: Value, grant: Option<&Grant>) -> Value {
        let Some(grant) = grant.filter(|_| receipt["status"] == "accepted" && receipt["operationId"] == operation) else {
            return receipt;
        };
        let Ok(observed) = self.delegated_snapshot_for(grant) else { return receipt; };
        let Some(confirmed) = confirmed_model_receipt(&receipt, observed) else { return receipt; };
        let stored = self.store.db().map_err(failure).and_then(|db| sql(db.execute(
            "UPDATE host_model_delegation_operations SET receipt=?3 WHERE grant_key=?1 AND operation=?2 AND receipt=?4",
            params![key, operation, confirmed.to_string(), receipt.to_string()],
        )));
        if !matches!(stored, Ok(1)) {
            lib_diagnostic_output::line(format_args!("{}", json!({"type":"model_delegation_receipt_unpersisted","operationId":operation,"sessionId":receipt["sessionId"]})));
            return receipt;
        }
        confirmed
    }

    pub(super) fn hold_session_model(&mut self,session:&str,provider:&str,model:&str,thinking:&str,auto:bool)->Result<Value,Failure>{
        let receipt=json!({"status":"accepted","pending":true,"sessionId":session,"provider":provider,"model":model,"thinking":thinking,"auto":auto,"revision":null});
        sql(self.store.db().map_err(failure)?.execute("INSERT OR REPLACE INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES('session',?1,?2,?2)",params![session,receipt.to_string()]))?;
        self.model_delegation.held=true;
        Ok(receipt)
    }

    pub(super) fn change_session(&mut self,session:&str,change:&str,value:Value)->Result<(),Failure>{
        if !self.session_busy(session).map_err(failure)? {return self.write_session_change(session,change,&value).map_err(failure);}
        let receipt=json!({"pending":true,"sessionId":session,"change":change,"value":value}).to_string();
        sql(self.store.db().map_err(failure)?.execute("INSERT OR REPLACE INTO host_model_delegation_operations(grant_key,operation,intent,receipt) VALUES(?1,?2,?3,?3)",params![change,session,receipt]))?;
        self.model_delegation.held=true;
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
        if !self.model_delegation.held || self.control.stopping() || self.control.quiescing() {return;}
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
            if stored.is_err() {held=true;continue;}
            if let Some(g)=self.model_delegation.grants.iter().find(|(token,_)|grant_key(token)==key).map(|(_,g)|g.clone()) {
                let _=self.confirm_model_receipt(&key,&operation,receipt,Some(&g));
            }
        }
        self.model_delegation.held=held;
    }
}

fn confirmed_model_receipt(receipt: &Value, observed: Value) -> Option<Value> {
    if !receipt["revision"].is_i64() || !receipt["source"].is_object()
        || ["sessionId", "sessionGeneration", "source", "revision", "provider", "model", "thinking"]
            .iter().any(|field| receipt[*field] != observed[*field]) {
        return None;
    }
    let mut confirmed = receipt.clone();
    confirmed["status"] = json!("succeeded");
    confirmed["readback"] = observed;
    Some(confirmed)
}
fn grant_key(token:&str)->String{format!("{:x}",Sha256::digest(token.as_bytes()))}
const RETAINED_GRANTS:usize=256;
fn compact_retired(db:&rusqlite::Connection,live:&BTreeSet<String>)->rusqlite::Result<()>{
    let keys:Vec<String>=db.prepare("SELECT grant_key FROM host_model_delegation_grants ORDER BY rowid")?
        .query_map([],|r|r.get(0))?.collect::<Result<_,_>>()?;
    let mut excess=keys.len().saturating_sub(RETAINED_GRANTS);
    if excess==0 {return Ok(());}
    let tx=db.unchecked_transaction()?;
    for key in keys.iter().filter(|key|!live.contains(*key)) {
        if excess==0 {break;}
        tx.execute("DELETE FROM host_model_delegation_operations WHERE grant_key=?1 AND json_extract(receipt,'$.pending') IS NOT 1",[key])?;
        tx.execute("DELETE FROM host_model_delegation_grants WHERE grant_key=?1",[key])?;
        excess-=1;
    }
    tx.commit()
}
fn grant_receipt(g:&Grant)->Value{json!({"delegationFile":g.path,"controllerEpoch":g.writer.epoch,"scope":"session-model-only","revocation":"controller-change","sessionId":g.writer.session,"sessionGeneration":g.writer.generation})}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_delegated_readback_requires_the_original_committed_revision() {
        let accepted = json!({"status":"accepted","sessionId":"s","sessionGeneration":1,
            "source":{"headerDigest":"original"},"revision":17,"provider":"test","model":"model","thinking":"off"});
        let mut observed = accepted.clone();
        observed["revision"] = json!(18);
        assert!(confirmed_model_receipt(&accepted, observed).is_none());
        let confirmed = confirmed_model_receipt(&accepted, accepted.clone()).unwrap();
        assert_eq!(confirmed["status"], "succeeded");
        assert_eq!(confirmed["readback"]["revision"], 17);
    }
}

