use crate::Error;
use rusqlite::{Connection,OptionalExtension,params};
use serde::{Serialize,Deserialize};
use sha2::{Digest,Sha256};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Clone,Copy,Debug,Serialize,Deserialize,PartialEq,Eq,PartialOrd,Ord)]
#[serde(rename_all="snake_case")]
pub enum Profile {
    Local,
    Account,
    Remote,
    Mixed,
    Descendant {node:bool},
}
impl Profile {
    pub(crate) fn receiver(graph:&ox_host_wire::host::GraphPolicy)->Self {
        if graph.remote.is_some() {Self::Descendant {node:true}} else {Self::Remote}
    }
    fn of(graph:&serde_json::Value)->Result<Self,Error> {
        if graph["remote"].is_null() {
            return Ok(if graph["remote_leaf"].is_null() {Self::Local} else {Self::Remote});
        }
        let graph:ox_host_wire::host::GraphPolicy=serde_json::from_value(graph.clone())?;
        let Some(remote)=graph.remote else {return Ok(Self::Local)};
        Ok(if remote.schema.descendant_depth().is_some() {Self::Descendant {node:graph.remote_leaf.is_some()}}
            else if remote.allow_local_overlap {Self::Mixed} else {Self::Remote})
    }
    pub(crate) fn digest(self)->Result<String,Error> {
        thread_local! {
            static DIGESTS: RefCell<BTreeMap<Profile, String>> = const { RefCell::new(BTreeMap::new()) };
        }
        if let Some(value) = DIGESTS.with(|digests| digests.borrow().get(&self).cloned()) {
            return Ok(value);
        }
        let specs = crate::tools::profile_specs(None, self);
        let schema: Vec<_> = specs.iter().map(|s| (&s.name, &s.description, &s.parameters)).collect();
        let capabilities = crate::tools::containment_capabilities();
        let value = digest(&serde_json::to_string(&(2, schema, capabilities))?);
        DIGESTS.with(|digests| digests.borrow_mut().insert(self, value.clone()));
        Ok(value)
    }
}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
pub struct Stamp {
    pub cwd:PathBuf,pub system_digest:String,pub history_mode:String,
    pub root_identity:crate::execution_context::Identity,
    #[serde(default)]
    pub tool_contract_digest:Option<String>,
    #[serde(default)]
    pub tool_profile:Option<Profile>,
    #[serde(default,skip_serializing_if="Vec::is_empty")]
    pub machines:Vec<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub folder:Option<PathBuf>,
}
fn digest(text:&str)->String {format!("{:x}",Sha256::digest(text.as_bytes()))}

impl Stamp {
    pub(crate) fn profile(&self)->Profile {self.tool_profile.unwrap_or(Profile::Local)}
    pub(crate) fn mixed(&self)->bool {self.profile()==Profile::Mixed}
    pub(crate) fn batches_remote(&self)->bool {matches!(self.profile(),Profile::Mixed|Profile::Account)}
    pub(crate) fn descendant_node(&self)->bool {self.profile()==Profile::Descendant {node:true}}
    pub(crate) fn with_profile(mut self,profile:Profile)->Result<Self,Error> {
        self.tool_contract_digest=Some(profile.digest()?);
        self.tool_profile=Some(profile);
        Ok(self)
    }

    pub(crate) fn child_cwd(&self,requested:Option<&str>)->Result<Self,Error> {
        let requested=requested.unwrap_or(".");
        if requested.is_empty() {return Err(Error::Usage("child cwd is empty".into()));}
        let cwd=ox_native::canonicalize(self.cwd.join(requested)).map_err(|_|Error::Deny("child cwd does not exist".into()))?;
        if !cwd.starts_with(&self.cwd) {return Err(Error::Deny("child cwd must stay within the accepted parent workspace".into()));}
        let root_identity=crate::execution_context::Identity::capture_child(&self.cwd,&self.root_identity,&cwd)
            .map_err(|_|Error::Deny("child cwd or admitted parent directory changed".into()))?;
        let folder=self.folder.clone().or_else(||Some(self.cwd.clone()));
        Ok(Self {cwd,root_identity,folder,..self.clone()})
    }
    pub fn capture(db:&Connection,session:&str)->Result<Self,Error> {
        Self::capture_directory(db,session,ox_native::present).map(|(stamp,_)|stamp)
    }
    pub(super) fn capture_admitted(db:&Connection,session:&str)->Result<Self,Error> {
        Self::capture_directory(db,session,std::convert::identity).map(|(stamp,_)|stamp)
    }
    fn capture_directory(db:&Connection,session:&str,folder:fn(PathBuf)->PathBuf)->Result<(Self,crate::execution_context::Directory),Error> {
        let (cwd,system):(String,String)=db.prepare_cached("SELECT
            json_extract(h.document,'$.header.cwd'),COALESCE(json_extract(s.metadata,'$.system_prompt'),'')
            FROM session_documents h JOIN session_heads s ON s.thread_id=h.session_id
            WHERE h.session_id=?1 AND h.format_version=2")?.query_row([session],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let cwd=ox_native::canonicalize(folder(cwd.into()))?;
        let (directory,root_identity)=crate::execution_context::Directory::capture(cwd.clone()).map_err(|error|{
            if error.kind()==std::io::ErrorKind::NotADirectory {Error::Usage("accepted cwd is not a directory".into())}
            else {Error::from(error)}
        })?;
        Ok((Self {cwd,root_identity,system_digest:digest(&system),history_mode:"latest_at_claim_v1".into(),tool_contract_digest:None,tool_profile:None,machines:Vec::new(),folder:None}
            .with_profile(Profile::Local)?,directory))
    }
}
pub fn record(db:&Connection,session:&str,operation:&str,payload:&serde_json::Value,config:&super::worker::Config)->Result<Option<(Stamp,super::resources::Resources)>,Error> {
    record_for_worker(db,session,operation,payload,config,drop)
}
pub(super) fn record_for_worker(db:&Connection,session:&str,operation:&str,payload:&serde_json::Value,config:&super::worker::Config,
    offer:impl FnOnce(crate::execution_context::Directory))->Result<Option<(Stamp,super::resources::Resources)>,Error> {
    let prior:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2)",params![session,operation],|r|r.get(0))?;
    if prior {return Ok(None);}
    let mut profile=Profile::of(&payload["config"]["graph"])?;
    let folder:fn(PathBuf)->PathBuf=if profile==Profile::Local {ox_native::present} else {std::convert::identity};
    let (stamp,directory)=Stamp::capture_directory(db,session,folder)?;
    offer(directory);
    let mut machines=Vec::new();
    if profile==Profile::Local && config.limits.sandbox==super::limits::Sandbox::Off {
        machines=crate::journal::account_machines::list(db)?.into_iter().map(|(name,_)|name).collect();
        if !machines.is_empty() {profile=Profile::Account;}
        if let (Some(text),None)=(payload["text"].as_str(),payload.get("human_bash")) {
            crate::journal::account_machines::named_in(db,text,super::remote::wall_time_ms()?)?;
        }
    }
    let stamp=Stamp {machines,..stamp.with_profile(profile)?};
    let resources=super::resources::record(db,session,operation,payload,&stamp,config)?;
    db.execute("INSERT INTO host_admission_context(session_id,operation_id,stamp) VALUES(?1,?2,?3)",
        params![session,operation,serde_json::to_string(&stamp)?])?;
    Ok(Some((stamp,resources)))
}
pub fn load(db:&Connection,session:&str,operation:&str)->Result<Stamp,Error> {
    let raw:Option<String>=db.query_row("SELECT stamp FROM host_admission_context WHERE session_id=?1 AND operation_id=?2",params![session,operation],|r|r.get(0)).optional()?;
    let raw=raw.ok_or_else(||Error::Conflict("legacy admission has no frozen context; submit a new operation".into()))?;
    let mut stamp:Stamp=serde_json::from_str(&raw)?;
    if stamp.tool_profile.is_none() {
        let graph:Option<Option<String>>=db.query_row("SELECT json_extract(payload,'$.config.graph') FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],|r|r.get(0)).optional()?;
        if let Some(graph)=graph.flatten() {stamp.tool_profile=Some(Profile::of(&serde_json::from_str(&graph)?)?);}
    }
    Ok(stamp)
}

