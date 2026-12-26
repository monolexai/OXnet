use super::worker::Config;
use crate::Error;
use ox_resources::roles::{AcceptedRole, Catalog, Selection, Settings};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, Deserialize};
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Frozen {
    pub requested: Selection,
    pub accepted: AcceptedRole,
    pub settings: Settings,
    pub native_config_digest:String,
    pub role_inputs_digest:Option<String>,
    pub request_overrides:Option<Value>,
}
fn cwd(db:&Connection,session:&str)->Result<PathBuf,Error> {
    Ok(super::context::Stamp::capture(db,session)?.cwd)
}
pub(super) fn catalog(db:&Connection,session:&str)->Result<Catalog,Error> {
    let cwd=cwd(db,session)?;
    catalog_at(&cwd)
}
fn catalog_at(cwd:&std::path::Path)->Result<Catalog,Error> {
    let agent=crate::system_prompt::agent_dir();
    let agent=if agent.is_absolute(){agent}else{cwd.join(agent)};
    Catalog::load(cwd,&ox_resources::Config {agent_dir:agent}).map_err(Error::Usage)
}
pub(crate) fn catalog_for_admission(db:&Connection,session:&str,operation:&str)->Result<Value,Error> {
    let stamp=super::context::load(db,session,operation)?;stamp.child_cwd(None)?;
    Ok(serde_json::to_value(catalog_at(&stamp.cwd)?)?)
}
pub(crate) fn preview(db:&Connection,session:&str,operation:&str,text:&str,config:&Config,id:&str,overrides:Value)->Result<(Config,Frozen),Error> {
    let catalog=catalog(db,session)?;
    let requested_overrides=overrides.clone();
    let (config,mut role)=resolve(catalog,config,id,overrides,"inherit")?;
    role.request_overrides=Some(requested_overrides);
    let stamp=super::context::Stamp::capture(db,session)?;
    role.role_inputs_digest=Some(super::resources::role_inputs_digest(db,session,&config,&stamp,&role)?);
    let digest=root_digest(session,operation,text,&stamp,&role)?;
    role.accepted.effective_settings_digest=digest.clone();role.requested.expected_effective_settings_digest=digest;
    Ok((config,role))
}
fn root_digest(session:&str,operation:&str,text:&str,stamp:&super::context::Stamp,role:&Frozen)->Result<String,Error> {
    ox_resources::roles::digest("oxv1.root.role.v1",&(session,operation,text,stamp,&role.native_config_digest,&role.role_inputs_digest,&role.request_overrides)).map_err(Error::Usage)
}
pub(super) fn verify_root(session:&str,operation:&str,text:&str,stamp:&super::context::Stamp,role:&Frozen)->Result<(),Error> {
    if root_digest(session,operation,text,stamp,role)?!=role.accepted.effective_settings_digest {return Err(Error::Conflict("root context changed after role preview".into()));}
    Ok(())
}
pub(crate) fn preview_child(db:&Connection,session:&str,operation:&str,config:&Config,id:&str,overrides:Value,selected:Option<&[String]>)->Result<(Config,Frozen),Error> {
    let stamp=super::context::load(db,session,operation)?;
    stamp.child_cwd(None)?;
    let raw:String=db.query_row("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],|r|r.get(0))?;
    let parent_config:Config=serde_json::from_str(&raw)?;
    let resources=super::resources::load(db,session,operation)?;
    let parent_names=resources.tool_names.ok_or_else(||Error::Custody("parent tool ceiling missing".into()))?;
    if !parent_names.iter().any(|n|n=="Task") {return Err(Error::Deny("parent has not granted native Task delegation".into()));}
    let names=super::delegation::grant(&parent_config,&parent_names,selected)?;
    let has_read=names.iter().any(|n|matches!(n.as_str(),"read"|"ls"|"find"|"grep"));
    let ceiling=super::delegation::role_ceiling(&names);
    let resolved=resolve(catalog_at(&stamp.cwd)?,config,id,overrides,ceiling)?;
    if !has_read && resolved.1.accepted.locked_fields.contains(&ox_resources::roles::Field::Tools) && serde_json::to_value(&resolved.1.settings.tools)?=="read_only" {
        return Err(Error::Deny("locked read-only role exceeds inherited parent tools".into()));
    }
    Ok(resolved)
}
fn resolve(catalog:Catalog,config:&Config,id:&str,overrides:Value,ceiling:&str)->Result<(Config,Frozen),Error> {
    let overrides:Settings=serde_json::from_value(overrides)?;
    let parent=Settings {model:Some(format!("{}/{}",config.provider,config.model)),reasoning_effort:Some(config.thinking.clone()),tools:Some(serde_json::from_value(json!(ceiling))?),instructions:None};
    let (settings,mut accepted)=catalog.resolve(id,&parent,&overrides,parent.tools.as_ref().unwrap()).map_err(Error::Usage)?;
    let mut effective=config.clone();
    if let Some(model)=&settings.model {
        let (provider,model)=model.split_once('/').ok_or_else(||Error::Usage("role model missing provider".into()))?;
        if provider!=config.provider {return Err(Error::Deny("role cannot change provider owner".into()));}
        if !crate::model_runtime::permits_model(config,provider,model) {return Err(Error::Deny("role model unavailable in accepted provider".into()));}
        effective.model=model.into();
    }
    if let Some(thinking)=&settings.reasoning_effort {effective.thinking=thinking.clone();}
    effective.validate()?;
    accepted.effective_settings_digest=ox_resources::roles::digest("oxv1.role.settings.v1",&(&effective,&settings)).map_err(Error::Usage)?;
    let requested=Selection {role_id:id.into(),catalog_revision:accepted.catalog_revision.clone(),resolved_content_digest:accepted.resolved_content_digest.clone(),expected_effective_settings_digest:accepted.effective_settings_digest.clone()};
    let native_config_digest=accepted.effective_settings_digest.clone();
    Ok((effective,Frozen {requested,accepted,settings,native_config_digest,role_inputs_digest:None,request_overrides:None}))
}
pub(crate) fn bind_task(db:&Connection,session:&str,operation:&str,role:&mut Frozen,args:&Value)->Result<(),Error> {
    if role.accepted.locked_fields.contains(&ox_resources::roles::Field::Tools) {
        if let Some(tools)=args.get("tools").and_then(Value::as_array) {
            let ceiling=if tools.is_empty() {"none"}else if tools.iter().all(|n|matches!(n.as_str(),Some("read"|"ls"|"find"|"grep"))) {"read_only"}else{"inherit"};
            let locked=serde_json::to_value(&role.settings.tools)?;
            let has_read=tools.iter().any(|n|matches!(n.as_str(),Some("read"|"ls"|"find"|"grep")));
            if (ceiling=="none" && locked!="none") || (ceiling=="read_only" && locked=="inherit") || (locked=="read_only" && !has_read) {
                return Err(Error::Deny("locked role tools conflict with explicit child ceiling".into()));
            }
        }
    }
    let mut task=args.clone();
    task.as_object_mut().ok_or_else(||Error::Usage("Task must be an object".into()))?.remove("role");
    let parent_digest:String=db.query_row("SELECT digest FROM host_admission_resources WHERE session_id=?1 AND operation_id=?2",params![session,operation],|r|r.get(0))?;
    let digest=ox_resources::roles::digest("oxv1.child.role.task.v1",&(session,operation,&parent_digest,&role.native_config_digest,&task)).map_err(Error::Usage)?;
    role.accepted.effective_settings_digest=digest.clone();role.requested.expected_effective_settings_digest=digest;
    Ok(())
}
pub(crate) fn child(db:&Connection,session:&str,operation:&str,args:&Value,config:&Config)->Result<Option<(Config,Frozen)>,Error> {
    let Some(selection)=args.get("role") else {return Ok(None);};
    let selection:Selection=serde_json::from_value(selection.clone())?;
    let mut overrides=json!({});
    if let Some(model)=args.get("model") {overrides["model"]=json!(format!("{}/{}",config.provider,model.as_str().unwrap_or("")));}
    if let Some(thinking)=args.get("thinking") {overrides["reasoning_effort"]=thinking.clone();}
    let selected:Option<Vec<String>>=args.get("tools").cloned().map(serde_json::from_value).transpose()?;
    let (config,mut role)=preview_child(db,session,operation,config,&selection.role_id,overrides,selected.as_deref())?;
    bind_task(db,session,operation,&mut role,args)?;
    if role.requested!=selection {return Err(Error::Conflict("child role preview is stale".into()));}
    Ok(Some((config,role)))
}
pub(super) fn applied(db:&Connection,work:&ox_host_wire::host::Work,config:&Config,resources:&super::resources::Resources)->Result<(),Error> {
    let admitted:Option<String>=db.query_row("SELECT json_extract(payload,'$.role') FROM admissions WHERE session_id=?1 AND id=?2",params![work.session,work.operation],|r|r.get(0))?;
    let Some(role)=&resources.role else {
        return if admitted.is_none(){Ok(())}else{Err(Error::Custody("accepted role lost its resource snapshot".into()))};
    };
    let digest=ox_resources::roles::digest("oxv1.role.settings.v1",&(config,&role.settings)).map_err(Error::Usage)?;
    let event=json!({"work":work,"operation":work.operation,"role_id":role.accepted.role_id,"effective_settings_digest":role.accepted.effective_settings_digest,"native_config_digest":digest,"provider":config.provider,"model":config.model,"thinking":config.thinking,"tools":resources.tool_names,"stage":"worker_bound_before_model"});
    db.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'role_applied',?2)",params![work.session,event.to_string()])?;
    Ok(())
}
pub(super) fn payload(db:&Connection,session:&str,operation:&str,text:&str,config:&Config,selection:Value,overrides:Value)->Result<Value,Error> {
    let selection:Selection=serde_json::from_value(selection)?;
    let requested=json!({"selection":selection,"overrides":overrides});
    let prior:Option<String>=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],|r|r.get(0)).optional()?;
    if let Some(prior)=prior {
        let prior:Value=serde_json::from_str(&prior)?;
        if prior["role_request"]!=requested || prior["text"]!=text {
            return Err(Error::Conflict("role operation conflicts with admitted request".into()));
        }
        return Ok(prior);
    }
    let (effective,frozen)=preview(db,session,operation,text,config,&selection.role_id,overrides)?;
    if frozen.requested!=selection {return Err(Error::Conflict("role preview is stale; preview again".into()));}
    Ok(json!({"text":text,"config":effective,"role_request":requested,"role":frozen}))
}
pub(super) fn restrict(names:&mut Vec<String>,role:&Frozen)->Result<(),Error> {
    match serde_json::to_value(&role.settings.tools)?.as_str() {
        Some("none")=>names.clear(),
        Some("read_only")=>{
            names.retain(|n|matches!(n.as_str(),"read"|"ls"|"find"|"grep"));
            if names.is_empty() && role.accepted.locked_fields.contains(&ox_resources::roles::Field::Tools) {return Err(Error::Deny("locked role tools conflict with native tool ceiling".into()));}
        },
        Some("inherit")=>{},
        _=>return Err(Error::Deny("unknown frozen role tool policy".into())),
    }
    Ok(())
}

