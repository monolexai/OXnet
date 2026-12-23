use crate::remote::{canonical_uuid, valid_digest, HostBinding};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const MAX_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SESSIONS: usize = 16;
pub const MAX_NODES: usize = 4096;
pub const MAX_NODE_BYTES: usize = 256 * 1024;
pub const EXCLUSIONS: &[&str] = &["live_execution", "credentials", "writers_and_grants", "delivery_authority", "memory_bodies_and_external_provenance", "workspace_artifacts", "model_weights", "effective_source_configuration"];
pub fn digest(bytes: &[u8]) -> String { format!("sha256:{:x}", Sha256::digest(bytes)) }
pub fn exclusions(workspace:bool)->Vec<String> {EXCLUSIONS.iter().filter(|s|!workspace || **s!="workspace_artifacts").map(|s|s.to_string()).collect()}
fn text(s: &str, max: usize) -> bool { !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control) }
fn positive(n: u64) -> bool { n > 0 && n <= i64::MAX as u64 }
fn invalid() -> String { "invalid bounded archival snapshot or fork contract".into() }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prepare {
    pub operation_id: String,
    pub agent_id: String,
    pub expected_revision: u64,
    pub sessions: Vec<String>,
    pub include_config_projection: bool,
    pub include_memory: bool,
    #[serde(default)]
    pub memory_owner:Option<String>,
    pub include_workspace_artifacts: bool,
    #[serde(default)]
    pub workspaces:Vec<WorkspaceSelection>,
    pub expires_at_ms: u64,
}
impl Prepare {
    pub fn validate(&self) -> Result<(), String> {
        if !canonical_uuid(&self.operation_id) || !canonical_uuid(&self.agent_id)
            || !positive(self.expected_revision) || !positive(self.expires_at_ms)
            || self.workspaces.len()>4
            || self.sessions.is_empty() || self.sessions.len() > MAX_SESSIONS { return Err(invalid()); }
        let mut seen = BTreeSet::new();
        if self.sessions.iter().any(|s| !text(s,128) || s.contains('/') || s.contains("..") || !seen.insert(s)) { return Err(invalid()); }
        let mut resources=BTreeSet::new();
        for w in &self.workspaces {if !resource_id(&w.resource_id) || !self.sessions.contains(&w.session_id) || !text(&w.path,4096) || !w.path.starts_with('/') || !resources.insert(w.resource_id.to_ascii_lowercase()){return Err(invalid());}}
        Ok(())
    }
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct MemoryArchive {pub owner:String,pub session_id:String,pub payload_json:String,pub digest:String,pub authority:String}
impl MemoryArchive {pub fn validate(&self)->Result<(),String>{
    if self.payload_json.len()>262144||digest(self.payload_json.as_bytes())!=self.digest{return Err(invalid());}
    let v:serde_json::Value=serde_json::from_str(&self.payload_json).map_err(|_|invalid())?;
    if v["thread_id"]!=self.session_id||v["patches"].as_array().is_none_or(|a|a.len()>1024){return Err(invalid());}Ok(())
}}
pub fn resource_id(id:&str)->bool {!id.is_empty() && id.len()<=64 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'||b==b'-')}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct WorkspaceSelection {pub resource_id:String,pub session_id:String,pub path:String}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(tag="kind",rename_all="snake_case")]
pub enum WorkspaceKind {Directory,File {offer:crate::remote_artifact::Offer,executable:bool}}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct WorkspaceEntry {pub path:String,pub content:WorkspaceKind}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct WorkspaceArchive {pub selection:WorkspaceSelection,pub source_binding_digest:String,pub inspection_digest:String,pub entries:Vec<WorkspaceEntry>,pub bytes:u64,pub digest:String,#[serde(default,skip_serializing_if="Vec::is_empty")]pub omitted:Vec<String>}
pub fn member_name(name:&str)->bool {!name.is_empty() && name.len()<=1024 && name.is_ascii() && !name.starts_with('/') && !name.contains(['\\',':']) && !name.chars().any(char::is_control) && name.split('/').count()<=32 && name.split('/').all(|s|!s.is_empty()&&s!="."&&s!=".."&&!s.ends_with(['.',' '])&&!matches!(s.to_ascii_lowercase().as_str(),".ssh"|".aws"|"auth.json"|"credentials.json"|".env"))}
impl WorkspaceArchive {
    pub fn computed_digest(&self)->Result<String,String>{
        let encoded=if self.omitted.is_empty(){serde_json::to_vec(&(&self.selection,&self.source_binding_digest,&self.inspection_digest,&self.entries,self.bytes))}
            else{serde_json::to_vec(&(&self.selection,&self.source_binding_digest,&self.inspection_digest,&self.entries,self.bytes,&self.omitted))};
        Ok(digest(&encoded.map_err(|_|invalid())?))
    }
    pub fn validate(&self)->Result<(),String>{
        if !valid_digest(&self.source_binding_digest)||!valid_digest(&self.inspection_digest)||self.entries.len()>4096||self.bytes>crate::remote_artifact::MAX_BYTES||self.computed_digest()?!=self.digest{return Err(invalid());}
        let mut names=BTreeSet::new();let mut directories=BTreeSet::new();let mut total=0u64;
        for e in &self.entries{if !member_name(&e.path)||!names.insert(e.path.to_ascii_lowercase()){return Err(invalid());}
            if let Some((parent,_))=e.path.rsplit_once('/'){if !directories.contains(parent){return Err(invalid());}}
            match &e.content{WorkspaceKind::Directory=>{directories.insert(e.path.clone());},WorkspaceKind::File{offer,..}=>{offer.validate()?;total=total.checked_add(offer.bytes).ok_or_else(invalid)?;}}
        }if total!=self.bytes{return Err(invalid());}Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub agent_id: String, pub lineage_root: String, pub resident_revision: u64,
    pub boot: String, pub host_epoch: u64, pub root_store_id: String,
    pub store_incarnation: String, pub runtime_version: String, pub contract_digest: String,
    pub journal_event_highwater: u64, pub admission_event_highwater: u64,
    pub endpoint: Option<HostBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigProjection {
    pub provider: String, pub model: String, pub thinking: String, pub original_root: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Membership {
    pub agent_id:String, pub admission_id: String, pub execution_id: String, pub accepted_boot: String,
    pub resident_revision: u64, pub policy_digest: String, pub original_config_digest: String,
    pub policy_json:String,
    pub config_projection: Option<ConfigProjection>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveNode {
    pub sequence: u64, pub id: String, pub parent_id: Option<String>, pub kind: String,
    pub operation_id: String, pub payload_json: String, pub digest: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionArchive {
    pub session_id: String, pub history_revision: u64, pub leaf_id: Option<String>,
    pub header_json: String, pub memberships: Vec<Membership>, pub nodes: Vec<ArchiveNode>,
    pub digest: String,
}
impl SessionArchive {
    pub fn computed_digest(&self) -> Result<String,String> {
        Ok(digest(&serde_json::to_vec(&(&self.session_id,self.history_revision,&self.leaf_id,&self.header_json,&self.memberships,&self.nodes)).map_err(|_|invalid())?))
    }
    pub fn validate(&self) -> Result<(),String> {
        if !text(&self.session_id,128) || !positive(self.history_revision) || self.nodes.is_empty()
            || self.nodes.len()>MAX_NODES || self.memberships.is_empty() || self.memberships.len()>512
            || self.header_json.len()>MAX_NODE_BYTES || self.computed_digest()?!=self.digest { return Err(invalid()); }
        let header:serde_json::Value=serde_json::from_str(&self.header_json).map_err(|_|invalid())?;
        if header["id"]!=self.session_id { return Err(invalid()); }
        let mut admissions=BTreeSet::new();let mut executions=BTreeSet::new();
        for m in &self.memberships {
            if !canonical_uuid(&m.agent_id) || !text(&m.admission_id,128) || !text(&m.execution_id,128) || !canonical_uuid(&m.accepted_boot)
                || !positive(m.resident_revision) || !valid_digest(&m.policy_digest) || !valid_digest(&m.original_config_digest)
                || m.policy_json.len()>8192 || digest(m.policy_json.as_bytes())!=m.policy_digest
                || !admissions.insert(&m.admission_id) { return Err(invalid()); }
            let policy:serde_json::Value=serde_json::from_str(&m.policy_json).map_err(|_|invalid())?;
            if policy["agent_id"]!=m.agent_id
                || policy["session"]!=self.session_id || policy["admission"]!=m.admission_id || policy["accepted_boot"]!=m.accepted_boot
                || policy["resident_revision"]!=m.resident_revision
                || policy["config_digest"].as_str().is_none_or(|d|format!("sha256:{d}")!=m.original_config_digest) {return Err(invalid());}
            if let Some(c)=&m.config_projection {
                if !text(&c.provider,128) || !text(&c.model,1024) || !text(&c.thinking,128) || !text(&c.original_root,4096) { return Err(invalid()); }
            }
            executions.insert(m.execution_id.as_str());
        }
        let mut ids=BTreeSet::new();
        for node in &self.nodes {
            if !text(&node.id,256) || !text(&node.kind,128)
                || !executions.contains(node.operation_id.as_str()) || node.payload_json.len()>MAX_NODE_BYTES
                || digest(node.payload_json.as_bytes())!=node.digest
                || node.parent_id.as_ref().is_some_and(|p|!ids.contains(p.as_str())) { return Err(invalid()); }
            let value:serde_json::Value=serde_json::from_str(&node.payload_json).map_err(|_|invalid())?;
            if value["id"]!=node.id || value["type"]!=node.kind || value["parentId"].as_str()!=node.parent_id.as_deref()
                || (!value["parentId"].is_null() && !value["parentId"].is_string())
                || !ids.insert(node.id.as_str()) { return Err(invalid()); }
        }
        if self.leaf_id.as_ref().is_none_or(|leaf|!ids.contains(leaf.as_str())) { return Err(invalid()); }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema: String, pub snapshot_id: String, pub capture_mode: String,
    pub request: Prepare, pub source: Source, pub created_at_ms: u64,
    pub exclusions: Vec<String>, pub sessions: Vec<SessionArchive>, #[serde(default)] pub workspaces:Vec<WorkspaceArchive>, #[serde(default)] pub memory:Vec<MemoryArchive>, pub digest: String,
}
impl Snapshot {
    pub fn computed_digest(&self) -> Result<String,String> {
        Ok(digest(&serde_json::to_vec(&(&self.schema,&self.snapshot_id,&self.capture_mode,&self.request,&self.source,self.created_at_ms,&self.exclusions,&self.sessions,&self.workspaces,&self.memory)).map_err(|_|invalid())?))
    }
    pub fn validate(&self) -> Result<(),String> {
        self.request.validate()?;
        let s=&self.source;
        if !canonical_uuid(&self.snapshot_id) || s.agent_id!=self.request.agent_id || !canonical_uuid(&s.agent_id)
            || !canonical_uuid(&s.lineage_root) || !canonical_uuid(&s.boot) || !positive(s.host_epoch)
            || !canonical_uuid(&s.root_store_id)
            || !canonical_uuid(&s.store_incarnation) || !text(&s.runtime_version,64) || !valid_digest(&s.contract_digest)
            || s.journal_event_highwater>i64::MAX as u64 || s.admission_event_highwater>i64::MAX as u64
            || self.created_at_ms>=self.request.expires_at_ms
            || self.workspaces.len()!=self.request.workspaces.len()
            || self.sessions.len()!=self.request.sessions.len() || self.computed_digest()?!=self.digest { return Err(invalid()); }
        if let Some(e)=&s.endpoint {
            e.validate().map_err(|_|invalid())?;
            if e.endpoint.agent_id!=s.agent_id || e.endpoint.root_store_id!=s.root_store_id || e.host_boot!=s.boot { return Err(invalid()); }
        }
        for (session,id) in self.sessions.iter().zip(&self.request.sessions) {
            if &session.session_id!=id {return Err(invalid());}
            session.validate()?;
            if session.memberships.iter().any(|m|m.agent_id!=s.agent_id) {return Err(invalid());}
        }
        let mut bytes=0u64;for (workspace,selection) in self.workspaces.iter().zip(&self.request.workspaces){if &workspace.selection!=selection{return Err(invalid());}workspace.validate()?;bytes=bytes.checked_add(workspace.bytes).ok_or_else(invalid)?;}
        if bytes>crate::remote_artifact::MAX_BYTES{return Err(invalid());}
        if self.memory.len()!=(if self.request.include_memory{self.sessions.len()}else{0}){return Err(invalid());}
        for (memory,id) in self.memory.iter().zip(&self.request.sessions){memory.validate()?;if &memory.session_id!=id{return Err(invalid());}}
        Ok(())
    }
    pub fn from_slice(bytes:&[u8])->Result<Self,String> {
        if bytes.len()>MAX_BYTES {return Err(invalid());}
        let snapshot:Self=serde_json::from_slice(bytes).map_err(|_|invalid())?;
        snapshot.validate()?;Ok(snapshot)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkRequest {
    pub operation_id:String, pub snapshot_digest:String, pub reservation_id:String,
    pub destination_endpoint_id:String, pub provider:String, pub model:String, pub thinking:String,
}
impl ForkRequest {
    pub fn validate(&self)->Result<(),String> {
        if !canonical_uuid(&self.operation_id) || !canonical_uuid(&self.reservation_id)
            || !canonical_uuid(&self.destination_endpoint_id) || !valid_digest(&self.snapshot_digest)
            || !text(&self.provider,128) || !text(&self.model,1024) || !text(&self.thinking,128) {return Err(invalid());}
        Ok(())
    }
    pub fn digest(&self)->Result<String,String> {self.validate()?;Ok(digest(&serde_json::to_vec(self).map_err(|_|invalid())?))}
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkReceipt {
    pub schema:String, pub operation_id:String, pub request_digest:String,
    pub snapshot_id:String, pub snapshot_digest:String, pub reservation_id:String,
    pub destination_endpoint_id:String, pub target_root:String, pub workspace:String,
    pub target_device:u64, pub target_inode:u64, pub database_device:u64, pub database_inode:u64,
    pub root_store_id:String, pub agent_id:String, pub lineage_root:String,
    pub parent_agent_id:String, pub session_id:String, pub initial_boot:String,
    pub initial_mode:String, pub initial_revision:u64, pub exclusions:Vec<String>, #[serde(default)] pub restored_workspace_resources:Vec<String>, pub digest:String,
}
impl ForkReceipt {
    pub fn computed_digest(&self)->Result<String,String> {
        let mut value=serde_json::to_value(self).map_err(|_|invalid())?;
        value.as_object_mut().unwrap().remove("digest");
        Ok(digest(&serde_json::to_vec(&value).map_err(|_|invalid())?))
    }
    pub fn validate(&self)->Result<(),String> {
        if self.restored_workspace_resources.len()>4
            || [&self.operation_id,&self.snapshot_id,&self.reservation_id,&self.destination_endpoint_id,
                &self.root_store_id,&self.agent_id,&self.lineage_root,&self.parent_agent_id,&self.session_id,&self.initial_boot]
                .iter().any(|s|!canonical_uuid(s))
            || !text(&self.target_root,4096) || !text(&self.workspace,4096)
            || !valid_digest(&self.request_digest) || !valid_digest(&self.snapshot_digest)
            || self.computed_digest()?!=self.digest {return Err(invalid());}
        Ok(())
    }
}
