use super::{context::Stamp,worker::Config};
use crate::Error;
use oxv1_wire::delegation::{Policy,DEFAULT_TOOLS};
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::{Value,json};

const POLICY_BYTES:usize=4096;

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_delegation_policy(session TEXT PRIMARY KEY,policy TEXT NOT NULL)")?;
    Ok(())
}

fn session_identity(session:&str)->Result<(),Error> {
    if !super::runtime::identity(session) {return Err(Error::Usage("invalid delegation session identity".into()));}
    Ok(())
}

fn stored(db:&Connection,session:&str)->Result<Option<Policy>,Error> {
    session_identity(session)?;
    let raw:Option<String>=db.query_row("SELECT policy FROM host_delegation_policy WHERE session=?1",[session],|row|row.get(0)).optional()?;
    raw.map(|raw| {
        let policy:Policy=serde_json::from_str(&raw).map_err(|_|Error::Custody("invalid stored delegation policy".into()))?;
        policy.validate().map_err(|_|Error::Custody("invalid stored delegation policy".into()))?;
        Ok(policy)
    }).transpose()
}

pub(super) fn read(db:&Connection,session:&str,default:&Policy)->Result<Policy,Error> {
    default.validate().map_err(Error::Usage)?;
    Ok(stored(db,session)?.unwrap_or_else(||default.clone()))
}

pub(super) fn observation(db:&Connection,session:&str,default:&Policy)->Result<Value,Error> {
    default.validate().map_err(Error::Usage)?;
    let saved=stored(db,session)?;
    let source=if saved.is_some(){"session_override"}else{"host_default"};
    Ok(json!({"session":session,"policy":saved.unwrap_or_else(||default.clone()),
        "source":source,"applies_to":"next_admission","accepted_admissions_unchanged":true,
        "observation_only":true}))
}

pub(super) fn write(db:&Connection,session:&str,policy:&Policy)->Result<(),Error> {
    session_identity(session)?;
    policy.validate().map_err(Error::Usage)?;
    let raw=serde_json::to_string(policy)?;
    if raw.len()>POLICY_BYTES {return Err(Error::Budget("delegation policy exceeds its byte limit".into()));}
    db.execute("INSERT INTO host_delegation_policy(session,policy) VALUES(?1,?2)
        ON CONFLICT(session) DO UPDATE SET policy=excluded.policy",params![session,raw])?;
    Ok(())
}

fn tool_view(config:&Config,stamp:&Stamp,names:&[String])->Result<Value,Error> {
    let parent_can_delegate=names.iter().any(|name|name=="Task");
    let effective=if parent_can_delegate {super::delegation::grant(config,names,None)?}else{Vec::new()};
    let approval_excluded:Vec<_>=names.iter().filter(|name|config.delegation.tools.contains(name)
        && config.approval.as_ref().is_some_and(|policy|policy.tools.contains(name))).cloned().collect();
    Ok(json!({"policy":config.delegation,"parent_tools":names,"parent_can_delegate":parent_can_delegate,
        "effective_child_ceiling":effective,"approval_excluded_tools":approval_excluded,
        "graph_policy":config.graph,"worker_executor":config.executor,
        "tool_contract_digest":stamp.tool_contract_digest}))
}

fn accepted(db:&Connection,session:&str,operation:&str)->Result<Value,Error> {
    if !super::runtime::identity(operation) {return Err(Error::Usage("invalid admission identity".into()));}
    let raw:Option<String>=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],|row|row.get(0)).optional()?;
    let raw=raw.ok_or_else(||Error::Conflict("admission not found in the attached session".into()))?;
    let payload:Value=serde_json::from_str(&raw)?;
    let config:Config=serde_json::from_value(payload["config"].clone())?;
    config.delegation.validate().map_err(Error::Custody)?;
    let stamp=super::context::load(db,session,operation)?;
    let resources=super::resources::load(db,session,operation)?;
    let mut view=tool_view(&config,&stamp,resources.tool_names.as_deref().unwrap_or(&[]))?;
    view["operation"]=json!(operation);
    view["frozen"]=json!(true);
    Ok(view)
}

pub(super) fn capabilities(db:&Connection,session:&str,operation:Option<&str>,boot_config:&Config)->Result<Value,Error> {
    session_identity(session)?;
    if operation.is_some_and(|id|!super::runtime::identity(id)) {return Err(Error::Usage("invalid admission identity".into()));}
    let tx=db.unchecked_transaction()?;
    let mut config=boot_config.clone();
    config.delegation=read(&tx,session,&boot_config.delegation)?;
    let patches=crate::load_patches_at(&config.root,session)?;
    let allow:Vec<_>=patches.patches.iter().filter(|patch|patch.class=="skill").map(|patch|patch.name.clone()).collect();
    let names:Vec<_>=crate::tools::specs_filtered((!allow.is_empty()).then_some(allow.as_slice())).into_iter().map(|spec|spec.name).collect();
    let stamp=Stamp::capture(&tx,session)?;
    let mut next=tool_view(&config,&stamp,&names)?;
    next["frozen"]=json!(false);
    next["applies_to"]=json!("next_admission");
    next["role_may_narrow"]=json!(true);
    let admission=operation.map(|operation|accepted(&tx,session,operation)).transpose()?;
    let schemas:Vec<_>=crate::tools::specs().into_iter().map(|tool|json!({"name":tool.name,"description":tool.description,"parameters":tool.parameters})).collect();
    let mut vocabulary:Vec<_>=DEFAULT_TOOLS.to_vec();vocabulary.extend(["write","edit","bash"]);
    let value=json!({"session":session,"observation_only":true,
        "compiled":{"schemas":schemas,"native_child_vocabulary":vocabulary,
            "delegation_requires":"host_admission","standalone_delegation":false,
            "unsupported_native_integrations":["mcp","ext_tools","persistent_pty"]},
        "next_admission":next,"admission":admission});
    tx.commit()?;
    Ok(value)
}

