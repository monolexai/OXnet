use super::{context::Profile, remote_permit::ChannelPermit, worker::Config};
use crate::{access::{FileScope, RemoteAgents}, journal::{AdmissionRef, Journal}, Error};
use ox_host_wire::{remote::{self, HostBinding, WorkRef}, remote_child::{Contract, Credit, LeafPolicy},
    remote_child_execution::{Acceptance, AcceptanceSchema, ChildResult, Execution, Grant, PreviewReceipt, PromptPart,
        PreviewSchema, Proposal, ResultSchema, Submit, Terminal},
    remote_child_channel::{ChildReply, SubmitRefusal}, remote_broker::BrokerErrorCode};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const MAX_RETAINED_GRANTS: u64 = 1024;
pub(crate) const LEAF_TOOLS: [&str; 7] = ["read", "ls", "find", "grep", "write", "edit", "bash"];
fn held(message: &str) -> Error { Error::Custody(format!("remote child target: {message}")) }
fn denied(message: &str) -> Error { Error::Deny(format!("remote child target: {message}")) }

pub(crate) fn describe(config:&Config,boot:&str)->Result<Value,Error> {
    config.validate()?;
    let mode=crate::access::remote_agents(&config.root);
    let supported:Vec<_>=LEAF_TOOLS.into_iter().filter(|name|mode.allows(name)).collect();
    let node_tools:Vec<_>=supported.iter().copied().chain(["Task"]).collect();
    let excluded=|name:&str|config.approval.as_ref().is_some_and(|p|p.tools.iter().any(|tool|tool==name));
    let allowed:Vec<_>=supported.iter().copied().filter(|name|
        config.delegation.tools.iter().any(|tool|tool.as_str()==*name) && !excluded(name)).collect();
    let approval:Vec<_>=supported.iter().copied().filter(|name|excluded(name)).collect();
    let decimal=|value:u64|remote::DecimalU64(value);
    Ok(json!({"schema":"ox.remote.child-descriptor.v1","host_boot":boot,
        "scope":"host_default_remote_target","observation_only":true,
        "execution_authority":"none","readiness":"not_assessed",
        "remote_agents":mode,
        "profile":"leaf_v1","parent_must_be_root":true,
        "bidirectional_child_v3":true,"same_host_continuity_v3":{"explicit_opt_in":true,"host_boot":boot,"registration_rollback":false,"host_restart":false},
        "max_remote_depth":decimal(ox_host_wire::remote_child::MAX_REMOTE_DEPTH),
        "model":crate::model_runtime::remote_child_identity(config)?,"thinking":config.thinking,
        "request_settings":config.request_settings,
        "executor":config.executor,
        "role_digest":ox_host_wire::remote_child_execution::no_role_digest(),
        "tool_contract_digest":format!("sha256:{}",Profile::Remote.digest()?),
        "supported_parent_tool_contract_digests":[format!("sha256:{}",Profile::Remote.digest()?),
            format!("sha256:{}",Profile::Mixed.digest()?)],
        "descendant_v2":{"max_remote_depth":decimal(ox_host_wire::remote_child::MAX_DESCENDANT_DEPTH),
            "root_tool_contract_digest":format!("sha256:{}",Profile::Descendant{node:false}.digest()?),
            "node_tool_contract_digest":format!("sha256:{}",Profile::Descendant{node:true}.digest()?),
            "supported_tools":node_tools,"onward_catalog_required":true,
            "topology":"current_authenticated_pair","remote_tasks":"serial","local_children_on_remote_node":false},
        "supported_tools":supported,"administrator_tools":allowed,"approval_exclusions":approval,
        "native_limits":{"http_requests":decimal(u64::from(u32::MAX)),
            "http_elapsed_ms":decimal(u64::MAX),
            "max_turns":decimal(u64::from(u32::MAX))}}))
}
fn hash(value: &impl Serialize) -> Result<String, Error> {
    Ok(format!("sha256:{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}
fn valid_time(now: u64) -> Result<(), Error> {
    if now == 0 || now > i64::MAX as u64 { return Err(held("invalid native timestamp")); } Ok(())
}
fn proof_hash(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn equal_proof(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |difference, (a, b)| difference | (a ^ b)) == 0
}

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS host_remote_child_target_namespace(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),store_incarnation TEXT NOT NULL,child_namespace TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS host_remote_child_target_grants(
        grant_id TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0),spec TEXT NOT NULL,
        proof_hash TEXT NOT NULL,revoked INTEGER NOT NULL CHECK(revoked IN(0,1)),PRIMARY KEY(grant_id,revision));
        CREATE TABLE IF NOT EXISTS host_remote_child_target_admissions(
        child_id TEXT PRIMARY KEY,contract_digest TEXT NOT NULL,submit_digest TEXT NOT NULL,submit TEXT NOT NULL,
        grant_id TEXT NOT NULL,grant_revision INTEGER NOT NULL,
        target_session TEXT UNIQUE,target_admission TEXT,config_digest TEXT,resources_digest TEXT,
        acceptance TEXT,result TEXT,refusal TEXT,
        CHECK((acceptance IS NOT NULL AND refusal IS NULL AND target_session IS NOT NULL AND target_admission IS NOT NULL
            AND config_digest IS NOT NULL AND resources_digest IS NOT NULL)
            OR (acceptance IS NULL AND refusal IS NOT NULL AND result IS NULL AND target_session IS NULL AND target_admission IS NULL)));
        CREATE TABLE IF NOT EXISTS host_remote_child_target_cancellations(
        child_id TEXT NOT NULL,cancellation_id TEXT NOT NULL,contract_digest TEXT NOT NULL,requested_at_ms INTEGER NOT NULL CHECK(requested_at_ms>0),
        PRIMARY KEY(child_id,cancellation_id));
        CREATE TABLE IF NOT EXISTS host_remote_child_result_delivery(
        child_id TEXT PRIMARY KEY, parent_endpoint TEXT NOT NULL, recorded_digest TEXT);
        CREATE INDEX IF NOT EXISTS host_remote_child_result_pending ON host_remote_child_result_delivery(parent_endpoint,child_id)
        WHERE recorded_digest IS NULL;
        CREATE TABLE IF NOT EXISTS host_remote_child_target_budget(
        child_id TEXT PRIMARY KEY,input_used INTEGER NOT NULL CHECK(input_used>=0),context_used INTEGER NOT NULL CHECK(context_used>=0),
        turns_used INTEGER NOT NULL CHECK(turns_used>=0),tools_used INTEGER NOT NULL CHECK(tools_used>=0),
        output_used INTEGER NOT NULL CHECK(output_used>=0),http_used INTEGER NOT NULL CHECK(http_used>=0));
        CREATE TABLE IF NOT EXISTS host_remote_child_prompts(child_id TEXT PRIMARY KEY,text TEXT NOT NULL,at INTEGER NOT NULL DEFAULT (unixepoch()));
        CREATE TABLE IF NOT EXISTS host_remote_child_target_tools(
        child_id TEXT NOT NULL,execution_id TEXT NOT NULL,call_id TEXT NOT NULL,arg_digest TEXT NOT NULL,
        PRIMARY KEY(child_id,execution_id,call_id));")?;
    let row: Option<(String, String)> = tx.query_row("SELECT store_incarnation,child_namespace
        FROM host_remote_child_target_namespace WHERE singleton=1", [], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    if row.is_none() {
        let store = crate::journal::remote::store_identity(&tx)?;
        tx.execute("INSERT INTO host_remote_child_target_namespace VALUES(1,?1,?2)",
            params![store.store_incarnation, uuid::Uuid::new_v4().to_string()])?;
    }
    tx.commit()?; Ok(())
}
fn namespace(db: &Connection) -> Result<(String, String), Error> {
    let (store, children): (String, String) = db.query_row("SELECT store_incarnation,child_namespace
        FROM host_remote_child_target_namespace WHERE singleton=1",
        [], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok((store, children))
}
fn namespace_current(db: &Connection) -> Result<bool, Error> {
    let (store, _) = namespace(db)?;
    Ok(crate::journal::remote::store_identity(db)?.store_incarnation == store)
}
fn current_namespace(db: &Connection) -> Result<(String, String), Error> {
    if !namespace_current(db)? { return Err(held("receiver namespace is stale or restored-store custody is held")); }
    namespace(db)
}
pub(crate) fn has_live(db: &Connection) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_target_admissions WHERE acceptance IS NOT NULL AND result IS NULL)",
        [], |row| row.get(0))?)
}

pub(crate) struct ChildPeer<'a> { permit: &'a ChannelPermit, proof: Option<String>, reverse:bool }
fn current_peer_host(db: &Connection, target: &HostBinding) -> Result<(), Error> {
    let store = crate::journal::remote::store_identity(db)?;
    if store.root_store_id != target.endpoint.root_store_id {
        return Err(held("checked peer channel belongs to another canonical target root"));
    }
    super::store::require_boot(db, &target.host_boot)
}
impl<'a> ChildPeer<'a> {
    pub(crate) fn from_current(db: &Connection, permit: &'a ChannelPermit, digest: Option<&str>) -> Result<Self, Error> {
        Self::bound(db,permit,digest,false)
    }
    pub(crate) fn for_contract(db:&Connection,permit:&'a ChannelPermit,contract:&Contract,digest:Option<&str>)->Result<Self,Error>{
        let original=ox_host_wire::remote_child_channel::original(contract).map_err(|_|denied("invalid original child"))?;
        let (source,_)=ox_host_wire::remote_child_channel::endpoints(&permit.ready().source,&permit.ready().target,&original)
            .map_err(|_|held("original belongs to another peer or root"))?;
        let reverse=source!=&permit.ready().source;
        if reverse && !contract.schema.follows_registration(){return Err(denied("legacy child direction cannot reverse"));}
        Self::bound(db,permit,digest,reverse)
    }
    fn bound(db:&Connection,permit:&'a ChannelPermit,digest:Option<&str>,reverse:bool)->Result<Self,Error>{
        permit.validate_after_lock()?;
        let peer=Self{permit,proof:digest.map(str::to_owned),reverse};
        current_peer_host(db,peer.target())?;
        if &permit.bootstrap().host!=peer.target() || digest.is_some_and(|hash|!proof_hash(hash)) {
            return Err(held("peer is not the current child receiver-side inherited channel"));
        }
        Ok(peer)
    }
    fn source(&self)->&HostBinding {if self.reverse{&self.permit.ready().target}else{&self.permit.ready().source}}
    fn target(&self)->&HostBinding {if self.reverse{&self.permit.ready().source}else{&self.permit.ready().target}}
    fn check(&self, db: &Connection, contract: &Contract, fresh: bool) -> Result<(), Error> {
        self.permit.validate_after_lock()?;current_peer_host(db,self.target())?;
        if fresh { self.permit.require_current_pair_use(db)?; }
        contract.validate().map_err(|_| denied("invalid contract"))?;
        let reference = ox_host_wire::remote_child_channel::original(contract).map_err(|_| denied("invalid original"))?;
        ox_host_wire::remote_child_channel::validate_channel(self.permit.ready(), &self.permit.ready().channel, &reference)
            .map_err(|_| held("original belongs to another peer or root"))?;
        if (self.reverse && !contract.schema.follows_registration())
            || !ox_host_wire::remote_child_scope::advances(&contract.parent.endpoint,&self.source().endpoint)
            || !ox_host_wire::remote_child_scope::advances(&contract.placement.target,&self.target().endpoint) {
            return Err(held("original differs from native local receiver ownership"));
        }
        if fresh && (!contract.source_matches(self.source()) || !contract.target_matches(self.target())
            || (self.proof.is_none() && contract.schema.account().is_none())) {
            return Err(held("new admission lacks exact endpoints or sender grant custody"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GrantSpec {
    pub grant: Grant,
    pub workspace: PathBuf,
    pub thinking: String,
    pub system_prompt: String,
}
#[derive(Serialize)]
pub(crate) struct GrantView { pub spec: GrantSpec, pub revoked: bool }
pub(crate) fn workspace_info(config: &Config, path: &Path) -> Result<super::remote_workspace::Workspace, Error> {
    let runtime = ox_native::canonicalize(&config.root)?;
    let workspace = super::remote_workspace::inspect(path)?;
    if workspace.path.starts_with(&runtime) || runtime.starts_with(&workspace.path) {
        return Err(denied("prepared workspace must be separate from runtime root"));
    }
    Ok(workspace)
}
fn spec_check(config: &Config, target: &HostBinding, spec: &GrantSpec) -> Result<(), Error> {
    config.validate()?; spec.grant.validate().map_err(|_| denied("invalid grant terms"))?;
    if !spec.grant.target_matches(target) || spec.grant.model != crate::model_runtime::remote_child_identity(config)?
        || spec.thinking != config.thinking
        || spec.grant.role_digest != ox_host_wire::remote_child_execution::no_role_digest() {
        return Err(denied("grant differs from target model, thinking or role"));
    }
    tool_profile(&spec.grant.tools,spec.grant.schema.descendant_depth().is_some())?;
    if spec.grant.tools.iter().any(|name|name=="Task")
        && config.graph.remote.as_ref().and_then(|p|p.schema.descendant_depth()).is_none(){
        return Err(denied("Task grant requires an administrator-prepared descendant catalog"));
    }
    if spec.grant.tools.iter().any(|tool| !config.delegation.tools.contains(tool)
        || config.approval.as_ref().is_some_and(|policy| policy.tools.contains(tool))) {
        return Err(denied("grant exceeds target administrator delegation/approval ceiling"));
    }
    workspace_info(config, &spec.workspace)?;
    Ok(())
}
fn tool_profile(tools: &[String],descendants:bool) -> Result<(), Error> {
    if tools.iter().any(|name| !LEAF_TOOLS.contains(&name.as_str()) && !(descendants && name=="Task")) {
        return Err(denied("unsupported leaf tool; read, ls, find, grep, write, edit and bash are supported"));
    }
    let compiled: Vec<_> = crate::tools::specs().into_iter().map(|tool| tool.name).collect();
    ox_host_wire::remote_child::require_tools(tools, &[&compiled], &[]).map_err(|_| denied("requested tool is unavailable"))
}
pub(crate) fn grant_put(db: &mut Connection, config: &Config, target: &HostBinding,
    spec: &GrantSpec, digest: &str, now: u64) -> Result<(), Error> {
    current_namespace(db)?; valid_time(now)?; target.validate().map_err(|_| denied("invalid local target"))?;
    super::store::require_boot(db, &target.host_boot)?;
    if crate::journal::remote::registered_endpoint(db, &target.endpoint)? != *target || !proof_hash(digest) {
        return Err(held("grant management lacks current target registration or proof digest"));
    }
    spec_check(config, target, spec)?;
    if now < spec.grant.created_at_ms.0 || now >= spec.grant.expires_at_ms.0 { return Err(denied("grant is not currently valid")); }
    let raw = serde_json::to_string(spec)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let binding = &spec.grant.binding;
    let old: Option<(String, String, bool)> = tx.query_row("SELECT spec,proof_hash,revoked FROM host_remote_child_target_grants
        WHERE grant_id=?1 AND revision=?2", params![binding.grant_id, binding.revision.0],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).optional()?;
    if let Some((old, proof, revoked)) = old {
        if old != raw || !equal_proof(&proof, digest) || revoked { return Err(Error::Conflict("receiver grant revision is immutable".into())); }
    } else {
        let total: u64 = tx.query_row("SELECT COUNT(*) FROM host_remote_child_target_grants",
            [], |row| row.get(0))?;
        if total >= MAX_RETAINED_GRANTS { forget_retired_grant(&tx, now)?; }
        tx.execute("INSERT INTO host_remote_child_target_grants VALUES(?1,?2,?3,?4,0)", params![binding.grant_id, binding.revision.0, raw, digest])?;
    }
    tx.commit()?; Ok(())
}
fn forget_retired_grant(tx: &rusqlite::Transaction<'_>, now: u64) -> Result<(), Error> {
    let mut query = tx.prepare("SELECT rowid,spec,revision<(SELECT MAX(revision) FROM host_remote_child_target_grants h
        WHERE h.grant_id=g.grant_id) FROM host_remote_child_target_grants g WHERE revoked=1 ORDER BY rowid")?;
    let mut rows = query.query([])?;
    let mut found = None;
    while let Some(row) = rows.next()? {
        let superseded: bool = row.get(2)?;
        let expired = serde_json::from_str::<GrantSpec>(&row.get::<_, String>(1)?)
            .is_ok_and(|spec| spec.grant.expires_at_ms.0 <= now);
        if superseded || expired { found = Some(row.get::<_, i64>(0)?); break; }
    }
    drop(rows); drop(query);
    let Some(rowid) = found else { return Ok(()) };
    tx.execute("DELETE FROM host_remote_child_target_grants WHERE rowid=?1", [rowid])?;
    Ok(())
}
pub(crate) fn grant_revoke(db: &mut Connection, id: &str, revision: u64) -> Result<(), Error> {
    if !remote::canonical_uuid(id) || revision == 0 || revision > i64::MAX as u64 { return Err(denied("invalid grant binding")); }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if tx.execute("UPDATE host_remote_child_target_grants SET revoked=1 WHERE grant_id=?1 AND revision=?2", params![id, revision])? != 1 {
        return Err(denied("grant revision not found"));
    }
    tx.commit()?; Ok(())
}
#[derive(Serialize)]
pub(crate) struct GrantList { pub grants: Vec<GrantView>, pub truncated: bool, pub total: u64, pub live: u64 }
pub(crate) fn grant_list(db: &Connection) -> Result<GrantList, Error> {
    let (live, total): (u64, u64) = db.query_row("SELECT COALESCE(SUM(revoked=0),0),COUNT(*) FROM host_remote_child_target_grants",
        [], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let mut query = db.prepare("SELECT spec,revoked
        FROM host_remote_child_target_grants ORDER BY revoked,grant_id,revision LIMIT 128")?;
    let rows = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)))?;
    let mut grants = Vec::new();
    for row in rows { let (raw, revoked) = row?; grants.push(GrantView { spec: serde_json::from_str(&raw)?, revoked }); }
    Ok(GrantList { truncated: (grants.len() as u64) < total, grants, total, live })
}
pub(crate) fn grant_get(db: &Connection, id: &str, revision: u64) -> Result<Option<GrantView>, Error> {
    if !remote::canonical_uuid(id) || revision == 0 || revision > i64::MAX as u64 { return Err(denied("invalid grant binding")); }
    let row: Option<(String, bool)> = db.query_row("SELECT spec,revoked FROM host_remote_child_target_grants
        WHERE grant_id=?1 AND revision=?2", params![id, revision],
        |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    row.map(|(raw, revoked)| Ok(GrantView { spec: serde_json::from_str(&raw)?, revoked })).transpose()
}

struct Terms { workspace: PathBuf, system_prompt: String, max_children: Option<u64> }
fn account_workspace(config: &Config, cwd: Option<&str>) -> Result<PathBuf, Error> {
    let home = std::env::home_dir().ok_or_else(|| Error::Deny("this machine has no home folder".into()))?;
    let at_home = |path: &Path| match path.strip_prefix("~") { Ok(rest) => home.join(rest), Err(_) => home.join(path) };
    let open = |path: PathBuf| ox_native::canonicalize(&path).ok().filter(|path| path.is_dir())
        .ok_or_else(|| Error::Deny(format!("folder {} does not exist on this machine", path.display())));
    let named = cwd.map(|cwd| at_home(Path::new(cwd)));
    if crate::access::remote_agents(&config.root) != RemoteAgents::Folder { return open(named.unwrap_or(home)); }
    let folder = open(crate::access::remote_folder(&config.root).map_or_else(|| home.clone(), |path| at_home(&path)))?;
    let Some(named) = named else { return Ok(folder) };
    let named = open(named)?;
    if !named.starts_with(&folder) {
        return Err(Error::Deny(format!("agents from other machines work inside {} on this machine", folder.display())));
    }
    Ok(named)
}
fn account_config(config: &Config, contract: &Contract) -> Result<Config, Error> {
    let mut candidates = Vec::new();
    if let ox_host_wire::remote_child::Model::Cloud { provider, model, .. } = &contract.model {
        let mut asked = config.clone();
        if asked.provider != *provider { asked.auth_policy = Default::default(); }
        if asked.provider != *provider || asked.model != *model { asked.request_settings = Default::default(); }
        asked.local_runtime = None;
        asked.provider = provider.clone(); asked.model = model.clone();
        if let Ok(thinking) = crate::selected_thinking(provider, model, &contract.thinking) { asked.thinking = thinking; }
        candidates.push(asked);
    }
    candidates.push(config.clone());
    candidates.into_iter().find(|candidate| candidate.validate().is_ok() && readiness(candidate).is_ok()
        && (candidate.local_runtime.is_some() || !super::ui_auth_policy::sign_in_ended(&candidate.provider)))
        .ok_or_else(|| Error::Deny("no signed-in model is available on this machine".into()))
}
fn authorized(db: &Connection, config: &Config, peer: &ChildPeer<'_>, proposal: &Proposal, now: u64) -> Result<Terms, Error> {
    current_namespace(db)?;
    valid_time(now)?; proposal.validate().map_err(|_| denied("invalid proposal"))?; peer.check(db, &proposal.contract, true)?;
    if let Some(account) = proposal.contract.schema.account() {
        tool_profile(&proposal.contract.tools, false)?;
        return Ok(Terms { workspace: account_workspace(config, account.cwd.as_deref())?, system_prompt: String::new(), max_children: None });
    }
    let binding = &proposal.contract.receiver_grant;
    let row: Option<(String, String)> = db.query_row("SELECT spec,proof_hash FROM host_remote_child_target_grants
        WHERE grant_id=?1 AND revision=?2 AND revoked=0",
        params![binding.grant_id, binding.revision.0], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    let (raw, proof) = row.ok_or_else(|| denied("grant absent or revoked"))?;
    if !equal_proof(&proof, peer.proof.as_deref().ok_or_else(|| held("sender proof missing"))?) { return Err(denied("sender proof differs")); }
    let spec: GrantSpec = serde_json::from_str(&raw)?;
    spec_check(config, peer.target(), &spec)?;
    spec.grant.authorize(proposal, now).map_err(|_| denied("proposal exceeds current receiver grant"))?;
    let contract = &proposal.contract;
    if contract.thinking != spec.thinking || contract.context_manifest_digest != ox_host_wire::remote_child_execution::fresh_context_digest()
        || !contract.approval_exclusions.is_empty() {
        return Err(denied("unsupported thinking, fork context or approval profile"));
    }
    tool_profile(&contract.tools,contract.schema.descendants().is_some())?;
    super::remote_descendants::verify_ancestry(db,contract)?;
    Ok(Terms { workspace: spec.workspace, system_prompt: spec.system_prompt, max_children: Some(spec.grant.max_children.0) })
}
fn effective_config(config: &Config, contract: &Contract, mode: RemoteAgents) -> Result<Config, Error> {
    if mode == RemoteAgents::Off { return Err(Error::Deny("agents from other machines are off on this machine".into())); }
    let account = contract.schema.account().is_some();
    let mut child = if account { account_config(config, contract)? } else { config.clone() };
    child.file_scope = if mode == RemoteAgents::Folder { FileScope::Folder } else { crate::access::file_scope(&config.root) };
    let (credit, http) = if account { (unlimited(), u64::from(u32::MAX)) } else {
        (contract.credit, contract.http_requests.ok_or_else(|| denied("explicit HTTP bound required"))?.0)
    };
    if !account {
        if contract.model != crate::model_runtime::remote_child_identity(config)? || contract.thinking != config.thinking {
            return Err(denied("child terms exceed current administrator ceiling"));
        }
        child.executor = match contract.placement.executor { ox_host_wire::remote_child::Executor::InProcess => super::worker::Executor::InProcess,
            ox_host_wire::remote_child::Executor::Subprocess => super::worker::Executor::Subprocess };
        if child.executor != config.executor { return Err(denied("requested executor differs from administrator profile")); }
        child.auto_retry = false;
    }
    child.auto_compact = false; child.approval = None;
    child.graph = ox_host_wire::host::GraphPolicy { remote_leaf: Some(LeafPolicy { child_id: contract.child_id.clone(),
        contract_digest: contract.digest().map_err(|_| denied("invalid contract digest"))?, credit, http_requests: http.into() }),
        remote: None, max_depth: Some(0), max_pending_children: Some(0), max_services: Some(0), max_retained_children: None, sibling_mail: false };
    if let Some(policy)=super::remote_descendants::node_policy(config,contract)? {
        child.graph.remote=Some(policy);child.graph.max_depth=Some(1);child.graph.max_pending_children=Some(1);
    }
    child.validate()?;
    Ok(child)
}

#[derive(Serialize)]
struct PreparedInputs { expanded: String, system: crate::system_prompt::Inputs, prefix: String }
fn mode_tools(config: &Config, contract: &Contract, mode: RemoteAgents) -> Vec<String> {
    let asks_first = |name: &String| contract.schema.account().is_some()
        && config.approval.as_ref().is_some_and(|policy| policy.tools.contains(name));
    contract.tools.iter().filter(|name| mode.allows(name) && !asks_first(name)).cloned().collect()
}
fn unlimited() -> Credit {
    let most = remote::DecimalU64(i64::MAX as u64);
    Credit { input_bytes: most, context_bytes: most, turns: most, tool_calls: most, output_bytes: most, active_ms: most }
}
fn held_prompt(db: &Connection, child: &str) -> Result<String, Error> {
    Ok(db.query_row("SELECT text FROM host_remote_child_prompts WHERE child_id=?1", [child], |row| row.get(0)).optional()?.unwrap_or_default())
}
fn prompt(db: &Connection, proposal: &Proposal) -> Result<String, Error> {
    let Some(whole) = proposal.whole else { return Ok(proposal.prompt.clone()) };
    let text = held_prompt(db, &proposal.contract.child_id)?;
    if text.len() as u64 != whole.0 { return Err(denied("the whole prompt has not arrived")); }
    Ok(text)
}
pub(crate) fn receive_prompt(db: &mut Connection, peer: &ChildPeer<'_>, proposal: &Proposal, part: Option<&PromptPart>) -> Result<Option<ChildReply>, Error> {
    let Some(whole) = proposal.whole else { return Ok(None) };
    peer.check(db, &proposal.contract, true)?;
    let child = &proposal.contract.child_id;
    let mut held = held_prompt(db, child)?.len() as u64;
    let Some(part) = part.filter(|part| part.after.0 == held) else {
        return Ok((part.is_some() || held != whole.0).then(|| ChildReply::PromptHeld { held: held.into() }));
    };
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute("INSERT INTO host_remote_child_prompts(child_id,text) VALUES(?1,?2) ON CONFLICT(child_id) DO UPDATE SET text=text||excluded.text", params![child, part.text])?;
    held += part.text.len() as u64;
    let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard);
    Ok(Some(ChildReply::PromptHeld { held: held.into() }))
}
fn prepare_inputs(config: &Config, spec: &Terms, proposal: &Proposal, prompt: &str, tools: &[String]) -> Result<PreparedInputs, Error> {
    let agent =crate::system_prompt::agent_dir();
    let session = format!("remote-child-{}", proposal.contract.child_id);
    if !crate::load_patches_at(&config.root, &session)?.patches.is_empty()
        || !crate::load_mouths_at(&config.root, &session)?.mouths.is_empty() {
        return Err(denied("prepared per-session identity/patch overrides are unsupported for a new remote root"));
    }
    let load = crate::surface::compose_load_at(&config.root, &session, "", None, &[], 4000).map_err(crate::surface::map_err)?;
    let prefix = load["prefix"].as_str().ok_or_else(|| held("target prefix capture missing"))?.trim().to_owned();
    let expanded = crate::prompt_templates::expand_user_in(prompt.trim(), &agent, &spec.workspace)?;
    let selected: Vec<_> = crate::tools::specs().into_iter().filter(|tool| tools.contains(&tool.name)).collect();
    let names: Vec<_> = selected.iter().map(|tool| tool.name.as_str()).collect();
    let mut system = crate::system_prompt::capture_inputs_for(Some(&spec.system_prompt), &spec.workspace, &agent, &names, config.limits.bare())?;
    let stamp=super::context::Stamp{cwd:spec.workspace.clone(),root_identity:crate::execution_context::Identity::capture(&spec.workspace)?,
        system_digest:format!("{:x}",Sha256::digest(spec.system_prompt.as_bytes())),history_mode:"latest_at_claim_v1".into(),
        tool_contract_digest:None,tool_profile:None,machines:Vec::new(),folder:None}.with_profile(Profile::receiver(&config.graph))?;
    let names:Vec<_>=selected.iter().map(|tool|tool.name.clone()).collect();
    system.append_native(&crate::tools::native_discovery::card(config,&stamp,&names)?);
    Ok(PreparedInputs { expanded, system, prefix })
}
fn readiness(config: &Config) -> Result<(), Error> {
    let state = crate::model_runtime::readiness(config);
    if !state.ready() { return Err(Error::Dependency(state)); }
    Ok(())
}
pub(crate) fn preview(db: &Connection, config: &Config, peer: &ChildPeer<'_>, proposal: &Proposal, now: u64) -> Result<PreviewReceipt, Error> {
    let spec = authorized(db, config, peer, proposal, now)?;
    let mode = crate::access::remote_agents(&config.root);
    let child = effective_config(config, &proposal.contract, mode)?; readiness(&child)?;
    let inputs = prepare_inputs(&child, &spec, proposal, &prompt(db, proposal)?, &mode_tools(config, &proposal.contract, mode))?;
    let (store_incarnation, child_namespace) = current_namespace(db)?;
    let receipt = PreviewReceipt { schema: PreviewSchema::V1, preview: ox_host_wire::remote_child::Preview {
        schema: ox_host_wire::remote_child::PreviewSchema::V1,
        contract_digest: proposal.contract.digest().map_err(|_| denied("invalid contract digest"))?,
        target: peer.target().endpoint.clone(), effective_config_digest: hash(&child)?,
        readiness_digest: hash(&inputs)? }, target: peer.target().clone(), store_incarnation, child_namespace,
        observed_at_ms: now.into(), expires_at_ms: now.checked_add(30_000).ok_or_else(|| held("preview deadline overflow"))?.into() };
    peer.check(db, &proposal.contract, true)?;
    Ok(receipt)
}

#[derive(Debug)]
pub(crate) struct AdmissionOutcome { pub reply: ChildReply, pub admission: Option<AdmissionRef> }
#[derive(Debug)]
pub(crate) struct CancelOutcome { pub reply: ChildReply, pub abort: Option<AdmissionRef> }
pub(super) struct Record { pub(super) submit: Submit, pub(super) acceptance: Option<Acceptance>, pub(super) result: Option<ChildResult>, refusal: Option<SubmitRefusal>,
    session: Option<String>, admission: Option<String>, config_digest: Option<String>, resources_digest: Option<String> }
pub(super) fn record(db: &Connection, child: &str) -> Result<Option<Record>, Error> {
    let row: Option<(String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>)> = db.query_row(
        "SELECT submit,acceptance,result,refusal,target_session,target_admission,config_digest,resources_digest
        FROM host_remote_child_target_admissions WHERE child_id=?1",
        [child], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?))).optional()?;
    let Some((raw, accepted, result, refused, session, admission, config_digest, resources_digest)) = row else { return Ok(None); };
    let submit: Submit = serde_json::from_str(&raw)?;
    let (store, children) = namespace(db)?;
    if submit.preview.store_incarnation != store || submit.preview.child_namespace != children {
        return Err(held("retained submit belongs to another receiver namespace"));
    }
    let acceptance: Option<Acceptance> = accepted.map(|raw| serde_json::from_str(&raw)).transpose()?;
    let result: Option<ChildResult> = result.map(|raw| serde_json::from_str(&raw)).transpose()?;
    let refusal: Option<SubmitRefusal> = refused.map(|raw| serde_json::from_str(&raw)).transpose()?;
    Ok(Some(Record { submit, acceptance, result, refusal, session, admission, config_digest, resources_digest }))
}
fn recorded_reply(record: &Record) -> Result<ChildReply, Error> {
    if let Some(receipt) = &record.refusal { return Ok(ChildReply::SubmitRefused { receipt: receipt.clone() }); }
    let acceptance = record.acceptance.as_ref().ok_or_else(|| held("accepted child receipt missing"))?.clone();
    Ok(match &record.result { Some(result) => ChildReply::Result { acceptance, result: result.clone(), whole: None },
        None => ChildReply::Accepted { acceptance, deliver_result: false } })
}
fn delivery_reply(db: &Connection, peer: &ChildPeer<'_>, record: &Record) -> Result<ChildReply, Error> {
    let mut reply = recorded_reply(record)?;
    if let ChildReply::Accepted { deliver_result, .. } = &mut reply {
        if peer.permit.ready().result_delivery {
            *deliver_result = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM host_remote_child_result_delivery WHERE child_id=?1)",
                [&record.submit.proposal.contract.child_id], |row| row.get(0))?;
        }
    }
    if let ChildReply::Result { whole, .. } = &mut reply { *whole = longer(db, record)?; }
    Ok(reply)
}

pub(super) fn pending_results(db: &Connection, permit: &ChannelPermit, after: &str, limit: usize)
    -> Result<Vec<String>, Error> {
    if !permit.ready().result_delivery { return Ok(Vec::new()); }
    let pair = permit.ready();
    let peer = if permit.bootstrap().host == pair.source { &pair.target } else { &pair.source };
    let mut stmt = db.prepare("SELECT d.child_id FROM host_remote_child_result_delivery d
        JOIN host_remote_child_target_admissions a ON a.child_id=d.child_id
        JOIN admissions admitted ON admitted.session_id=a.target_session AND admitted.id=a.target_admission
        WHERE d.recorded_digest IS NULL AND d.parent_endpoint=?1
        AND (a.result IS NOT NULL OR admitted.state IN ('completed','cancelled','stopped'))
        ORDER BY (d.child_id<=?2),d.child_id LIMIT ?3")?;
    let ids = stmt.query_map(params![peer.endpoint.endpoint_id, after, limit], |row| row.get(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

pub(crate) fn prepare_result_delivery(tx: &Transaction<'_>, permit: &ChannelPermit, child: &str)
    -> Result<Option<ox_host_wire::remote_child_channel::ChildRequest>, Error> {
    if !permit.ready().result_delivery { return Ok(None); }
    let Some(row) = record(tx, child)? else { return Ok(None) };
    let Some(acceptance) = row.acceptance.clone() else { return Ok(None) };
    let contract = row.submit.proposal.contract.clone();
    let peer = ChildPeer::for_contract(tx, permit, &contract, None)?;
    peer.check(tx, &contract, false)?;
    permit.require_current_pair_use(tx)?;
    let pending: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_result_delivery
        WHERE child_id=?1 AND recorded_digest IS NULL)", [child], |row| row.get(0))?;
    if !pending { return Ok(None); }
    let whole = longer(tx, &row)?;
    let result = match row.result {
        Some(result) => result,
        None => match finish_result_in(tx, child)? { Some(result) => result, None => return Ok(None) },
    };
    Ok(Some(ox_host_wire::remote_child_channel::ChildRequest::DeliverResult { contract, acceptance, result, whole }))
}

pub(crate) fn record_delivery_receipt(tx: &Transaction<'_>, permit: &ChannelPermit,
    response: &ox_host_wire::remote_child_channel::ChildResponse) -> Result<(), Error> {
    if matches!(response.outcome, ChildReply::Failure { .. }) { return Ok(()); }
    let ChildReply::ResultRecorded { result_digest } = &response.outcome else { return Err(held("unexpected result delivery reply")); };
    let child = &response.original.operation_id;
    let row = record(tx, child)?.ok_or_else(|| held("result delivery has no original admission"))?;
    let contract = &row.submit.proposal.contract;
    let peer = ChildPeer::for_contract(tx, permit, contract, None)?;
    peer.check(tx, contract, false)?;
    permit.require_current_pair_use(tx)?;
    let original = ox_host_wire::remote_child_channel::original(contract).map_err(|_| held("invalid delivery origin"))?;
    let acceptance = row.acceptance.ok_or_else(|| held("missing result acceptance"))?;
    let result = row.result.ok_or_else(|| held("missing delivered result"))?;
    if original != response.original || result.digest_for(&row.submit, &acceptance).as_ref() != Ok(result_digest) {
        return Err(held("acknowledgement differs from the committed result"));
    }
    tx.execute("UPDATE host_remote_child_result_delivery SET recorded_digest=?2 WHERE child_id=?1",
        params![child, result_digest])?;
    Ok(())
}
fn same_contract(record: &Record, contract: &Contract) -> Result<(), Error> {
    if &record.submit.proposal.contract != contract { return Err(Error::Conflict("remote child identity was reused with changed terms".into())); } Ok(())
}
fn check_preview_namespace(db: &Connection, peer: &ChildPeer<'_>, submit: &Submit, now: u64) -> Result<(), Error> {
    submit.validate().map_err(|_| denied("invalid submit or immutable ticket"))?;
    peer.check(db, &submit.proposal.contract, true)?;
    let (store, children) = current_namespace(db)?;
    if submit.preview.store_incarnation != store || submit.preview.child_namespace != children
        || &submit.preview.target != peer.target() || now < submit.preview.observed_at_ms.0 {
        return Err(held("reviewed receiver boot, namespace or clock changed"));
    }
    Ok(())
}
fn refused_in(tx: &Transaction<'_>, submit: &Submit, now: u64, error: &Error) -> Result<AdmissionOutcome, Error> {
    let receipt = SubmitRefusal { child_id: submit.proposal.contract.child_id.clone(),
        contract_digest: submit.proposal.contract.digest().map_err(|_| denied("invalid contract"))?,
        submit_digest: submit.digest().map_err(|_| denied("invalid submit"))?, target: submit.preview.target.clone(),
        store_incarnation: submit.preview.store_incarnation.clone(), child_namespace: submit.preview.child_namespace.clone(),
        recorded_at_ms: now.into(), code: BrokerErrorCode::Unavailable,
        reason: submit.proposal.contract.schema.account().map(|_| error.to_string()) };
    tx.execute("INSERT INTO host_remote_child_target_admissions(child_id,contract_digest,submit_digest,submit,grant_id,grant_revision,refusal)
        VALUES(?1,?2,?3,?4,?5,?6,?7)", params![receipt.child_id, receipt.contract_digest, receipt.submit_digest, serde_json::to_string(submit)?,
        submit.proposal.contract.receiver_grant.grant_id, submit.proposal.contract.receiver_grant.revision.0, serde_json::to_string(&receipt)?])?;
    Ok(AdmissionOutcome { reply: ChildReply::SubmitRefused { receipt }, admission: None })
}

pub(crate) fn submit(db: &mut Connection, config: &Config, peer: &ChildPeer<'_>, submit: &Submit, now: u64, deliver_result: bool) -> Result<AdmissionOutcome, Error> {
    current_namespace(db)?;
    valid_time(now)?; submit.validate().map_err(|_| denied("invalid submit"))?;
    peer.check(db, &submit.proposal.contract, true)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(old) = record(&tx, &submit.proposal.contract.child_id)? {
        same_contract(&old, &submit.proposal.contract)?;
        if old.submit != *submit { return Err(Error::Conflict("child submit replay changed its reviewed inputs".into())); }
        let reply = delivery_reply(&tx, peer, &old)?;
        let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard);
        return Ok(AdmissionOutcome { reply, admission: None });
    }
    check_preview_namespace(&tx, peer, submit, now)?;
    let mode = crate::access::remote_agents(&config.root);
    let tools = mode_tools(config, &submit.proposal.contract, mode);
    let account = submit.proposal.contract.schema.account().is_some();
    let prepared = (|| {
        if !account && now >= submit.preview.expires_at_ms.0 { return Err(denied("reviewed preview expired before native acceptance")); }
        let spec = authorized(&tx, config, peer, &submit.proposal, now)?;
        let child = effective_config(config, &submit.proposal.contract, mode)?; readiness(&child)?;
        let text = prompt(&tx, &submit.proposal)?;
        let inputs = prepare_inputs(&child, &spec, &submit.proposal, &text, &tools)?;
        if !account && (hash(&child)? != submit.preview.preview.effective_config_digest || hash(&inputs)? != submit.preview.preview.readiness_digest) {
            return Err(denied("readiness, target input or configuration changed after preview"));
        }
        Ok((spec, child, inputs, text))
    })();
    let (spec, child, inputs, text) = match prepared {
        Ok(value) => value,
        Err(error @ (Error::Deny(_) | Error::Budget(_) | Error::Dependency(_) | Error::Usage(_))) => {
            let outcome = refused_in(&tx, submit, now, &error)?;
            let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard); return Ok(outcome);
        }
        Err(error) => return Err(error),
    };
    let contract = &submit.proposal.contract;
    let cancelled_digest: Option<String> = tx.query_row("SELECT contract_digest FROM host_remote_child_target_cancellations
        WHERE child_id=?1 LIMIT 1", [&contract.child_id], |row| row.get(0)).optional()?;
    if cancelled_digest.as_deref().is_some_and(|digest| Some(digest) != contract.digest().ok().as_deref()) {
        return Err(Error::Conflict("child ID was cancelled under different frozen terms".into()));
    }
    let active: u64 = tx.query_row("SELECT COUNT(*) FROM host_remote_child_target_admissions
        WHERE grant_id=?1 AND grant_revision=?2 AND acceptance IS NOT NULL AND result IS NULL",
        params![contract.receiver_grant.grant_id, contract.receiver_grant.revision.0], |row| row.get(0))?;
    if spec.max_children.is_some_and(|most| active >= most) { return Err(Error::Budget("receiver child capacity held".into())); }
    let session = format!("remote-child-{}", contract.child_id);
    let admission = contract.child_id.clone();
    let timestamp = crate::session::iso_now();
    let envelope = crate::Envelope {
        revision: Default::default(), schema: crate::SCHEMA.into(), id: session.clone(),
        created_at: timestamp.clone(), updated_at: timestamp, model: child.model.clone(),
        provider: Some(child.provider.clone()), system_prompt: spec.system_prompt.clone(),
        title: crate::journal::children::title(&Value::Null, &text), thinking: child.thinking.clone(),
        parent_id: String::new(), room: false, messages: Vec::new(),
    };
    let metadata = serde_json::to_string(&envelope)?;
    let payload = json!({"text": text, "config": child});
    crate::session::bootstrap_root_in(&tx, &session, &metadata,
        spec.workspace.to_str().ok_or_else(|| denied("workspace is not UTF8"))?)?;
    let stamp = super::context::Stamp::capture_admitted(&tx, &session)?.with_profile(Profile::receiver(&child.graph))?;
    tx.execute("INSERT INTO host_admission_context(session_id,operation_id,stamp) VALUES(?1,?2,?3)",
        params![session, admission, serde_json::to_string(&stamp)?])?;
    super::resources::record_remote(&tx, &session, &admission, &payload, &stamp, &tools)?;
    let resources = super::resources::load(&tx, &session, &admission)?;
    if hash(&PreparedInputs { expanded: resources.expanded.clone(), system: resources.system,
        prefix: resources.prefix.clone().ok_or_else(|| held("native prefix capture missing"))? })? != hash(&inputs)?
        || resources.as_id.is_some()
        || !resources.mouths.is_empty() || resources.room_prefix.is_some() || resources.role.is_some() {
        return Err(denied("native resources differ from read-only preview or require unsupported identity inputs"));
    }
    super::continuity::capture_admission(&tx, &session, &admission, &child)?;
    let input = AdmissionRef { session_id: session.clone(), id: admission.clone() };
    let (_, inserted) = Journal::enqueue_in(&tx, &input, "prompt", &payload)?;
    if !inserted { return Err(held("native target session already has an admission")); }
    if cancelled_digest.is_some() {
        tx.execute("UPDATE admissions SET state='cancelled' WHERE session_id=?1 AND id=?2 AND state='queued'",
            params![session, admission])?;
        tx.execute("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,'cancelled',?3)",
            params![session, admission, json!({"remote_cancelled_before_submit":true}).to_string()])?;
    }
    let resource_digest: String = tx.query_row("SELECT digest FROM host_admission_resources WHERE session_id=?1 AND operation_id=?2",
        params![session, admission], |row| row.get(0))?;
    let config_digest = hash(&child)?;
    let acceptance = Acceptance { schema: AcceptanceSchema::V1, child_id: contract.child_id.clone(),
        contract_digest: contract.digest().map_err(|_| denied("invalid contract"))?, preview_digest: submit.preview_digest.clone(),
        target: peer.target().clone(), target_work: WorkRef { endpoint: peer.target().endpoint.clone(),
            session_id: session.clone(), admission_id: admission.clone() }, effective_config_digest: config_digest.clone(), accepted_at_ms: now.into() };
    tx.execute("INSERT INTO host_remote_child_target_admissions(child_id,contract_digest,submit_digest,submit,grant_id,grant_revision,
        target_session,target_admission,config_digest,resources_digest,acceptance)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)", params![contract.child_id, acceptance.contract_digest,
        submit.digest().map_err(|_| denied("invalid submit"))?, serde_json::to_string(submit)?, contract.receiver_grant.grant_id, contract.receiver_grant.revision.0,
        session, admission, config_digest, resource_digest, serde_json::to_string(&acceptance)?])?;
    tx.execute("DELETE FROM host_remote_child_prompts WHERE child_id=?1", [&contract.child_id])?;
    tx.execute("INSERT INTO host_remote_child_target_budget VALUES(?1,?2,0,0,0,0,0)", params![contract.child_id, inputs.expanded.len() as u64])?;
    let deliver_result = deliver_result && peer.permit.ready().result_delivery;
    if deliver_result {
        tx.execute("INSERT INTO host_remote_child_result_delivery(child_id,parent_endpoint) VALUES(?1,?2)",
            params![contract.child_id, contract.parent.endpoint.endpoint_id])?;
    }
    let family = uuid::Uuid::new_v4().to_string();
    tx.execute("INSERT INTO execution_families(id,boot,requests_limit,used,elapsed_limit_ms,clock) VALUES(?1,?2,?3,0,?4,?5)",
        params![family, acceptance.target.host_boot, u32::MAX, i64::MAX,
            serde_json::to_string(&crate::continuous_clock::capture()?)?])?;
    tx.execute("INSERT INTO admission_families VALUES(?1,?2,?3,0)", params![session, admission, family])?;
    tx.execute("INSERT INTO family_resource_policies VALUES(?1,?2)", params![family, super::domains::POLICY])?;
    let graph = serde_json::to_string(&child.graph)?;
    tx.execute("INSERT INTO family_graph_policies VALUES(?1,?2,?3,?4,?5)", params![family, session, admission, graph,
        format!("{:x}", Sha256::digest(graph.as_bytes()))])?;
    peer.check(&tx, contract, true)?;
    let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard);
    Ok(AdmissionOutcome { reply: ChildReply::Accepted { acceptance, deliver_result }, admission: Some(input) })
}

pub(super) fn execution_record(db: &Connection, execution: &str) -> Result<Option<Record>, Error> {
    let selected = db.prepare_cached("SELECT t.child_id
        FROM admissions a LEFT JOIN host_remote_child_target_admissions t ON t.target_session=a.session_id AND t.target_admission=a.id
            AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_remote_child_target_admissions')
        WHERE a.execution_id=?1").and_then(|mut stmt|stmt.query_row([execution],|row|row.get::<_,Option<String>>(0)).optional());
    let child = match selected {
        Ok(row)=>row.flatten(),
        Err(error)=>{
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_remote_child_target_admissions')",[],|row|row.get(0))?;
            if !exists {return Ok(None);}
            return Err(error.into());
        }
    };
    match child { Some(child) => record(db, &child), None => Ok(None) }
}
fn require_dispatchable(db: &Connection, execution: &str, record: &Record) -> Result<(), Error> {
    let child = &record.submit.proposal.contract.child_id;
    let cancelled: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_target_cancellations WHERE child_id=?1)",
        [child], |row| row.get(0))?;
    if cancelled { return Err(Error::Cancelled("remote child cancellation is durably requested".into())); }
    let current: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM admissions a JOIN operations o ON o.id=a.execution_id
        WHERE a.execution_id=?1 AND a.state='running' AND o.state='admitted')", [execution], |row| row.get(0))?;
    if !current || record.result.is_some() { return Err(held("native remote execution is no longer active")); }
    Ok(())
}
fn output_bytes(db: &Connection, execution: &str) -> Result<u64, Error> {
    Ok(db.query_row("SELECT COALESCE(SUM(length(CAST(COALESCE(json_extract(outcome,'$.text'),'') AS BLOB))
        +length(CAST(COALESCE(json_extract(outcome,'$.thinking'),'') AS BLOB))
        +length(CAST(COALESCE(json_extract(outcome,'$.tool_calls'),'[]') AS BLOB))),0)
        FROM model_attempts WHERE operation_id=?1 AND json_extract(outcome,'$.status')='response'", [execution], |row| row.get(0))?)
}
fn record_family(db:&Connection,record:&Record)->Result<String,Error>{
    db.query_row("SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
        params![record.session,record.admission],|r|r.get(0)).map_err(Error::from)
}
fn native_ceiling(db:&Connection,record:&Record)->Result<Credit,Error>{
    if record.submit.proposal.contract.schema.account().is_some(){return Ok(unlimited());}
    let family=record_family(db,record)?;
    let (mut allocated,_,_)=super::remote_credit::allocated(db,&family)?;
    allocated.active_ms=0.into();
    record.submit.proposal.contract.credit.remaining(allocated,Credit::default())
        .map_err(|_|held("descendant reservations exceed incoming shared credit"))
}
fn local_usage(db:&Connection,record:&Record)->Result<Credit,Error>{
    let (input,context,turns,tools,output):(u64,u64,u64,u64,u64)=db.query_row(
        "SELECT input_used,context_used,turns_used,tools_used,output_used FROM host_remote_child_target_budget WHERE child_id=?1",
        [&record.submit.proposal.contract.child_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    Ok(Credit{input_bytes:input.into(),context_bytes:context.into(),turns:turns.into(),tool_calls:tools.into(),output_bytes:output.into(),active_ms:0.into()})
}
pub(crate) fn check_descendant_reservation(db:&Connection,execution:&str,child:&Contract)->Result<(),Error>{
    let Some(record)=execution_record(db,execution)? else{return Ok(())};
    require_dispatchable(db,execution,&record)?;
    if record.submit.proposal.contract.schema.descendants().is_none(){return Err(denied("remote leaf cannot issue descendant credit"));}
    let mut usage=local_usage(db,&record)?;
    usage.tool_calls=usage.tool_calls.0.checked_add(1).ok_or_else(||held("Task debit overflow"))?.into();
    let ceiling=native_ceiling(db,&record)?;
    if usage.checked_add(child.credit).and_then(|n|n.within(ceiling))!=Ok(true){
        return Err(Error::Budget("descendant reservation exceeds remaining incoming credit".into()));
    }
    Ok(())
}
pub(crate) fn remote_child(db: &Connection, execution: &str) -> Result<bool, Error> {
    Ok(execution_record(db, execution)?.is_some())
}

pub(crate) fn before_model_in(tx: &Transaction<'_>, execution: &str, step: &str, request: &impl Serialize) -> Result<(), Error> {
    let Some(record) = execution_record(tx, execution)? else { return Ok(()); };
    require_dispatchable(tx, execution, &record)?;
    let contract = &record.submit.proposal.contract;
    let ceiling=native_ceiling(tx,&record)?;
    let bytes = crate::bounded_json::measure(request, usize::MAX)? as u64;
    if step.is_empty() { return Err(held("invalid native model step")); }
    let changed = tx.execute("UPDATE host_remote_child_target_budget SET turns_used=turns_used+1,context_used=context_used+?2
        WHERE child_id=?1 AND turns_used<?3", params![contract.child_id, bytes,
        ceiling.turns.0])?;
    if changed != 1 { return Err(Error::Budget("remote child turn credit exhausted".into())); } Ok(())
}
pub(crate) fn before_model_encoded_in(tx: &Transaction<'_>, execution: &str, step: &str, request: &str) -> Result<(), Error> {
    if execution_record(tx, execution)?.is_none() { return Ok(()); }
    let request: Value = serde_json::from_str(request)?;
    before_model_in(tx, execution, step, &request)
}
pub(crate) fn model_settled_in(tx: &Transaction<'_>, execution: &str) -> Result<(), Error> {
    let Some(record) = execution_record(tx, execution)? else { return Ok(()); };
    let bytes = output_bytes(tx, execution)?;
    if tx.execute("UPDATE host_remote_child_target_budget SET output_used=?2 WHERE child_id=?1 AND output_used<=?2",
        params![record.submit.proposal.contract.child_id, bytes])? != 1 { return Err(held("native output usage decreased or disappeared")); }
    Ok(())
}
pub(crate) fn before_tool_in(tx: &Transaction<'_>, execution: &str, call: &str, name: &str, args: &Value) -> Result<(), Error> {
    let Some(record) = execution_record(tx, execution)? else { return Ok(()); };
    require_dispatchable(tx, execution, &record)?;
    let contract = &record.submit.proposal.contract;
    if call.is_empty() || !contract.tools.iter().any(|tool| tool == name) {
        return Err(denied("tool dispatch exceeds exact accepted tool authority"));
    }
    let digest = hash(&(name, args))?;
    let old: Option<String> = tx.query_row("SELECT arg_digest FROM host_remote_child_target_tools
        WHERE child_id=?1 AND execution_id=?2 AND call_id=?3", params![contract.child_id, execution, call], |row| row.get(0)).optional()?;
    if let Some(old) = old { return if old == digest { Ok(()) } else { Err(held("native tool call identity changed arguments")) }; }
    let ceiling=native_ceiling(tx,&record)?;
    let changed = tx.execute("UPDATE host_remote_child_target_budget SET tools_used=tools_used+1
        WHERE child_id=?1 AND tools_used<?2", params![contract.child_id, ceiling.tool_calls.0])?;
    if changed != 1 { return Err(Error::Budget("remote child tool credit exhausted".into())); }
    tx.execute("INSERT INTO host_remote_child_target_tools VALUES(?1,?2,?3,?4)", params![contract.child_id, execution, call, digest])?;
    Ok(())
}

pub(crate) fn part(text: &str, most: usize) -> &str {
    let mut encoded = 0;
    let end = text.char_indices().find(|(at, character)| {
        encoded += match character { '"' | '\\' | '\n' | '\r' | '\t' => 2, '\0'..='\x1f' => 6, _ => character.len_utf8() };
        encoded > 96 * 1024 || at + character.len_utf8() > most
    }).map_or(text.len(), |(at, _)| at);
    &text[..end]
}
fn final_text(tx: &Connection, session: &str, execution: &str) -> Result<String, Error> {
    let outcome: Option<String> = tx.query_row("SELECT a.outcome
        FROM response_history_links l JOIN model_attempts a ON a.id=l.attempt_id AND a.operation_id=l.operation_id
        JOIN history_nodes n ON n.session_id=l.session_id AND n.id=l.entry_id
        JOIN history_commits h ON h.session_id=l.session_id AND h.revision=l.history_revision
        WHERE l.operation_id=?1 AND l.session_id=?2 ORDER BY l.history_revision DESC LIMIT 1",
        params![execution, session], |row| row.get(0)).optional()?;
    let outcome: Value = serde_json::from_str(&outcome.ok_or_else(|| held("native successful final response lacks committed history"))?)?;
    Ok(outcome["text"].as_str().ok_or_else(|| held("native final text missing"))?.to_owned())
}
fn whole(db: &Connection, record: &Record) -> Result<Option<String>, Error> {
    let (Some(session), Some(admission)) = (&record.session, &record.admission) else { return Ok(None) };
    let row: Option<(Option<String>, Option<String>)> = db.query_row("SELECT a.execution_id,o.kind FROM admissions a
        LEFT JOIN execution_outcomes o ON o.operation_id=a.execution_id WHERE a.session_id=?1 AND a.id=?2",
        params![session, admission], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    match row {
        Some((Some(execution), Some(kind))) if kind == "completed" => final_text(db, session, &execution).map(Some),
        _ => Ok(None),
    }
}
fn longer(db: &Connection, record: &Record) -> Result<Option<ox_host_wire::remote::DecimalU64>, Error> {
    let most = ox_host_wire::remote_child_execution::MAX_RESULT;
    Ok(whole(db, record)?.filter(|text| part(text, most).len() < text.len()).map(|text| (text.len() as u64).into()))
}
fn whole_or_start(text: String, session: &str) -> String {
    let most = ox_host_wire::remote_child_execution::MAX_RESULT;
    if part(&text, most).len() == text.len() { return text; }
    let note = format!("\n\n[This is the start of an answer of {} bytes. The whole answer is in session {session} on that machine.]", text.len());
    format!("{}{note}", part(&text, most - note.len()))
}
pub(crate) fn finish_result_in(tx: &Transaction<'_>, child: &str) -> Result<Option<ChildResult>, Error> {
    let Some(record) = record(tx, child)? else { return Ok(None); };
    if record.refusal.is_some() { return Ok(None); }
    if let Some(result) = &record.result { return Ok(Some(result.clone())); }
    current_namespace(tx)?;
    let session = record.session.as_deref().ok_or_else(|| held("target session missing"))?;
    let admission = record.admission.as_deref().ok_or_else(|| held("target admission missing"))?;
    let acceptance = record.acceptance.ok_or_else(|| held("target acceptance missing"))?;
    let blocked: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1 AND operation_id=?2)
        OR EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1 AND operation_id=?2)",
        params![session, admission], |row| row.get(0))?;
    if blocked { return Ok(None); }
    let (state, execution): (String, Option<String>) = tx.query_row("SELECT state,execution_id FROM admissions WHERE session_id=?1 AND id=?2",
        params![session, admission], |row| Ok((row.get(0)?, row.get(1)?)))?;
    if !matches!(state.as_str(), "completed" | "stopped" | "cancelled") { return Ok(None); }
    let family: String = tx.query_row("SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
        params![session, admission], |row| row.get(0))?;
    let (target_execution, terminal, text) = match execution {
        None => {
            if state != "cancelled" { return Ok(None); }
            let cancellation: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_target_cancellations WHERE child_id=?1)",
                [child], |row| row.get(0))?;
            if !cancellation { return Ok(None); }
            (Execution::NotStarted, Terminal::Cancelled, String::new())
        }
        Some(execution) => {
            let replay = Journal::replay_in(tx, &execution)?;
            if replay.terminal.is_none() || replay.unresolved() { return Ok(None); }
            let segment: Option<String> = tx.query_row("SELECT state FROM execution_segments WHERE operation_id=?1",
                [&execution], |row| row.get(0)).optional()?;
            if segment.as_deref() != Some("terminal") { return Ok(None); }
            let unknown: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM effects WHERE operation_id=?1 AND outcome IS NULL)
                OR EXISTS(SELECT 1 FROM tool_plans WHERE operation_id=?1 AND state IN ('planned','dispatched'))
                OR EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL)
                OR EXISTS(SELECT 1 FROM execution_children WHERE parent_execution=?1)", [&execution], |row| row.get(0))?;
            if unknown { return Ok(None); }
            let native: String = tx.query_row("SELECT kind FROM execution_outcomes WHERE operation_id=?1", [&execution], |row| row.get(0))?;
            let terminal = match native.as_str() {
                "completed" if state == "completed" => Terminal::Succeeded,
                "cancelled" if matches!(state.as_str(), "cancelled" | "stopped") => Terminal::Cancelled,
                "failed" | "limited" | "interrupted" | "panicked" if state == "stopped" => Terminal::Failed,
                _ => return Ok(None),
            };
            let text = if terminal == Terminal::Succeeded { final_text(tx, session, &execution)? } else { crate::journal::children::ended_text(tx, &execution, &native)? };
            model_settled_in(tx, &execution)?;
            (Execution::Native { execution_id: execution }, terminal, text)
        }
    };
    let history: u64 = tx.query_row("SELECT COALESCE(MAX(revision),0) FROM history_commits WHERE session_id=?1", [session], |row| row.get(0))?;
    let (input, context, turns, tools, output): (u64, u64, u64, u64, u64) = tx.query_row(
        "SELECT input_used,context_used,turns_used,tools_used,output_used FROM host_remote_child_target_budget WHERE child_id=?1", [child],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)))?;
    let mut usage = Credit { input_bytes: input.into(), context_bytes: context.into(), turns: turns.into(), tool_calls: tools.into(),
        output_bytes: output.into(), active_ms: 0.into() };
    let (mut nested,total_http,held_children)=super::remote_credit::allocated(tx,&family)?;
    if held_children!=0{return Ok(None)}
    nested.active_ms=0.into();
    usage=usage.checked_add(nested).map_err(|_|held("descendant final usage overflow"))?;
    let model = if record.submit.proposal.contract.schema.account().is_none() { None } else {
        tx.query_row("SELECT json_extract(payload,'$.config.provider')||'/'||json_extract(payload,'$.config.model')
            FROM admissions WHERE session_id=?1 AND id=?2", params![session, admission], |row| row.get(0))?
    };
    let text = whole_or_start(text, session);
    let result = ChildResult { schema: ResultSchema::V1, model, child_id: child.into(),
        acceptance_digest: acceptance.digest_for(&record.submit).map_err(|_| held("acceptance invalid"))?, target_execution, terminal,
        final_usage: usage, http_requests: total_http.into(), history_upper_bound: history.into(), result_revision: 1.into(),
        unsettled_effects: 0.into(), text_digest: remote::payload_digest(&text), text };
    result.validate_for(&record.submit, &acceptance).map_err(|_| held("native terminal result exceeds frozen contract"))?;
    if tx.execute("UPDATE host_remote_child_target_admissions SET result=?2 WHERE child_id=?1 AND result IS NULL AND refusal IS NULL",
        params![child, serde_json::to_string(&result)?])? != 1 { return Err(held("result was sealed concurrently")); }
    tx.execute("UPDATE host_remote_child_target_budget SET http_used=?2 WHERE child_id=?1", params![child, total_http])?;
    Ok(Some(result))
}

pub(crate) fn query(db: &mut Connection, peer: &ChildPeer<'_>, contract: &Contract, after: Option<u64>) -> Result<ChildReply, Error> {
    peer.check(db, contract, false)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let reply = if let Some(old) = record(&tx, &contract.child_id)? {
        same_contract(&old, contract)?;
        if old.result.is_none() && old.refusal.is_none() && namespace_current(&tx)? {
            finish_result_in(&tx, &contract.child_id)?;
        }
        if let Some((after, text)) = after.zip(whole(&tx, &old)?) {
            let rest = text.get(after as usize..).unwrap_or_default();
            return Ok(ChildReply::ResultPart { after: after.into(), text: part(rest, ox_host_wire::remote_child_execution::MAX_RESULT).into() });
        }
        delivery_reply(&tx, peer, &record(&tx, &contract.child_id)?.ok_or_else(|| held("queried child disappeared"))?)?
    } else if namespace_current(&tx)? {
        let receipt = if peer.permit.ready().result_delivery {
            let (store_incarnation, child_namespace) = namespace(&tx)?;
            Some(ox_host_wire::remote_child_channel::AbsenceReceipt {
                target:peer.target().clone(),store_incarnation,child_namespace,
                observed_at_ms:super::remote::wall_time_ms()?.into(),
            })
        } else { None };
        ChildReply::NotObserved { receipt }
    }
    else { ChildReply::Failure { code: BrokerErrorCode::HistoryUnavailable,
        knowledge: ox_host_wire::remote_broker::Knowledge::HistoryUnavailable, reason: None } };
    peer.check(&tx, contract, false)?;
    let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard); Ok(reply)
}

pub(crate) fn finalize_admission(db: &mut Connection, input: &AdmissionRef) -> Result<Option<ChildResult>, Error> {
    let exists: bool = db.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table'
        AND name='host_remote_child_target_admissions')")?.query_row([], |row| row.get(0))?;
    if !exists { return Ok(None); }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let child: Option<String> = tx.prepare_cached("SELECT child_id FROM host_remote_child_target_admissions
        WHERE target_session=?1 AND target_admission=?2")?.query_row(params![input.session_id,input.id],|row|row.get(0)).optional()?;
    let result = match child { Some(child) => finish_result_in(&tx, &child)?, None => None };
    tx.commit()?; Ok(result)
}

pub(crate) fn cancel(db: &mut Connection, peer: &ChildPeer<'_>, contract: &Contract, cancellation_id: &str, now: u64) -> Result<CancelOutcome, Error> {
    peer.check(db, contract, false)?; valid_time(now)?;
    if !remote::canonical_uuid(cancellation_id) { return Err(denied("invalid stable cancellation identity")); }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior = record(&tx, &contract.child_id)?;
    if let Some(prior) = &prior { same_contract(prior, contract)?; }
    let digest = contract.digest().map_err(|_| denied("invalid cancellation contract"))?;
    let conflicting: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_target_cancellations WHERE child_id=?1 AND contract_digest!=?2)",
        params![contract.child_id, digest], |row| row.get(0))?;
    if conflicting { return Err(Error::Conflict("child cancellation terms changed".into())); }
    tx.execute("INSERT OR IGNORE INTO host_remote_child_target_cancellations VALUES(?1,?2,?3,?4)", params![contract.child_id, cancellation_id, digest, now])?;
    let terminal=prior.as_ref().filter(|record|record.result.is_some()).map(recorded_reply).transpose()?;
    let mut abort = None;
    if let Some(prior) = prior {
        if prior.acceptance.is_some() && prior.result.is_none() {
            let session = prior.session.ok_or_else(|| held("cancelled child session missing"))?;
            let admission = prior.admission.ok_or_else(|| held("cancelled child admission missing"))?;
            let changed = tx.execute("UPDATE admissions SET state='cancelled' WHERE session_id=?1 AND id=?2 AND state='queued' AND execution_id IS NULL",
                params![session, admission])?;
            if changed == 1 {
                tx.execute("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,'cancelled',?3)",
                    params![session, admission, json!({"remote_cancellation_id": cancellation_id}).to_string()])?;
            } else {
                abort = Some(AdmissionRef { session_id: session, id: admission });
            }
        }
    }
    peer.check(&tx, contract, false)?;
    let guard = peer.permit.commit_guard()?; tx.commit()?; drop(guard);
    Ok(CancelOutcome { reply: terminal.unwrap_or_else(||ChildReply::CancelRequested { cancellation_id: cancellation_id.into() }), abort })
}

