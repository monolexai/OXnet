use crate::Error;
use rusqlite::{Connection,OptionalExtension,params};
use serde::{Serialize,Deserialize};
use sha2::{Digest,Sha256};
use super::{context::Stamp,worker::Config};

#[derive(Serialize,Deserialize)]
pub struct Resources {
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub role:Option<super::roles::Frozen>,
    version:u32,original_digest:String,pub expanded:String,pub system:crate::system_prompt::Inputs,
    #[serde(default)]
    pub tool_names:Option<Vec<String>>,
    #[serde(default)]
    pub prefix:Option<String>,
    #[serde(default)]
    pub as_id:Option<String>,
    #[serde(default)]
    pub mouths:Vec<String>,
    #[serde(default)]
    pub room_prefix:Option<String>,
    #[serde(default)]
    pub user_label:Option<String>,
    #[serde(default)]
    binding_digest:Option<String>,
}
impl Resources {
    pub(crate) fn workspace_receipts(&self)->bool {self.version==5 && self.tool_names.as_ref().is_some_and(|names|names.iter().any(|name|name=="Evidence"))}
}
fn digest(text:&str)->String {format!("{:x}",Sha256::digest(text.as_bytes()))}
pub(crate) fn inputs_digest(names:&[String],system:&crate::system_prompt::Inputs)->Result<String,Error> {
    let mut base=serde_json::to_value(system)?;
    if let Some(object)=base.as_object_mut(){object.remove("native");}
    ox_resources::roles::digest("oxv1.role.inputs.v1",&(names,base)).map_err(Error::Usage)
}
pub(super) fn role_inputs_digest(db:&Connection,session:&str,config:&Config,stamp:&Stamp,role:&super::roles::Frozen)->Result<String,Error> {
    let system:String=db.query_row("SELECT COALESCE(json_extract(metadata,'$.system_prompt'),'') FROM session_heads WHERE thread_id=?1",[session],|r|r.get(0))?;
    let patches=crate::load_patches_at(&config.root,session)?;
    let allow:Vec<_>=patches.patches.iter().filter(|p|p.class=="skill").map(|p|p.name.clone()).collect();
    let mut names=crate::tools::selected_names((!allow.is_empty()).then_some(&allow));
    names.retain(|name|config.limits.offers(name));
    super::roles::restrict(&mut names,role)?;
    let refs:Vec<_>=names.iter().map(String::as_str).collect();
    let mut system=crate::system_prompt::capture_inputs_for(Some(&system),&stamp.cwd,&crate::system_prompt::agent_dir(),&refs,config.limits.bare())?;
    system.append_native(&crate::tools::native_discovery::card(config,stamp,&names)?);
    if let Some(instructions)=role.settings.instructions.as_deref() {system.append_role(instructions)?;}
    inputs_digest(&names,&system)
}
fn binding_digest(session:&str,operation:&str,text:&str,config:&Config,stamp:&Stamp)->Result<String,Error> {
    Ok(digest(&serde_json::to_string(&(session,operation,text,config,stamp))?))
}
pub(super) fn append_remote_in(db:&Connection,session:&str,operation:&str,trailer:&str)->Result<(usize,String,String),Error> {
    let mut resources=load(db,session,operation)?;
    let prefix_bytes=resources.expanded.len();let prefix_digest=digest(&resources.expanded);
    resources.expanded.push_str(trailer);
    let raw=String::from_utf8(monolex_ai::budget::encode_request(&resources)?).map_err(|e|Error::Usage(e.to_string()))?;
    let checksum=digest(&raw);
    if db.execute("UPDATE host_admission_resources SET snapshot=?3,digest=?4
        WHERE session_id=?1 AND operation_id=?2",params![session,operation,raw,checksum])?!=1 {
        return Err(Error::Custody("new remote resource snapshot disappeared".into()));
    }
    Ok((prefix_bytes,prefix_digest,checksum))
}
pub fn record(db:&Connection,session:&str,operation:&str,payload:&serde_json::Value,stamp:&Stamp,config:&Config)->Result<Resources,Error> {
    record_selected(db,session,operation,payload,stamp,config,None)
}
pub(crate) fn record_remote(db:&Connection,session:&str,operation:&str,payload:&serde_json::Value,stamp:&Stamp,tools:&[String])->Result<(),Error> {
    let config=serde::Deserialize::deserialize(&payload["config"])?;
    record_selected(db,session,operation,payload,stamp,&config,Some(tools)).map(drop)
}
fn record_selected(db:&Connection,session:&str,operation:&str,payload:&serde_json::Value,stamp:&Stamp,config:&Config,tools:Option<&[String]>)->Result<Resources,Error> {
    config.validate()?;
    let text=payload["text"].as_str().ok_or_else(||Error::Usage("missing accepted input".into()))?;
    let (system,title,room):(String,String,bool)=db.prepare_cached(
        "SELECT COALESCE(json_extract(metadata,'$.system_prompt'),''),
            COALESCE(json_extract(metadata,'$.title'),''),
            COALESCE(json_extract(metadata,'$.room'),0) FROM session_heads WHERE thread_id=?1"
    )?.query_row([session],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?;
    let agent=crate::system_prompt::agent_dir();
    let expanded=if let Some(value)=payload.get("human_bash") {
        let request:super::human_bash::Request=serde_json::from_value(value.clone())?;
        super::human_bash::validate(&request)?;
        text.to_owned()
    } else {
        crate::prompt_templates::expand_user_in(text.trim(),&agent,&stamp.cwd)?
    };
    let patches=crate::load_patches_at(&config.root,session)?;
    let allow:Vec<_>=patches.patches.iter().filter(|p|p.class=="skill").map(|p|p.name.clone()).collect();
    let role:Option<super::roles::Frozen>=payload.get("role").cloned().map(serde_json::from_value).transpose()?;
    if let Some(role)=&role {super::roles::verify_root(session,operation,text,stamp,role)?;}
    let mut names=crate::tools::selected_names((!allow.is_empty()).then_some(&allow));
    if payload.get("human_bash").is_none() {names.retain(|name|config.limits.offers(name));}
    if let Some(role)=&role {super::roles::restrict(&mut names,role)?;}
    if let Some(tools)=tools {
        ox_host_wire::remote_child::require_tools(tools,&[&names],&[])
            .map_err(|_|Error::Deny("remote tools exceed target compiled/workspace authority".into()))?;
        names.retain(|name|tools.contains(name));
    }
    let tool_names:Option<Vec<String>>=Some(names);
    let tool_name_refs:Vec<_>=tool_names.as_ref().expect("captured tool names").iter().map(String::as_str).collect();
    let mut system=crate::system_prompt::capture_inputs_for(Some(&system),&stamp.cwd,&agent,&tool_name_refs,config.limits.bare())?;
    let mut native=crate::tools::native_discovery::card(&config,stamp,tool_names.as_deref().unwrap_or(&[]))?;
    let servers=super::worker::with_config(config,||crate::mcp::lines(tool_names.as_deref().unwrap_or(&[])));
    if let Some(lines)=servers {native.push_str("\n\n");native.push_str(&lines);}
    system.append_native(&native);
    if let Some(instructions)=role.as_ref().and_then(|r|r.settings.instructions.as_deref()) {system.append_role(instructions)?;}
    if let Some(role)=&role {
        if role.role_inputs_digest.as_deref()!=Some(inputs_digest(tool_names.as_ref().unwrap(),&system)?.as_str()) {return Err(Error::Conflict("role resources changed after preview".into()));}
    }
    let mouths=crate::load_mouths_at(&config.root,session)?.mouths;
    let as_id=if mouths.len()==1 {mouths.first().cloned()} else {None};
    let mut user_label=Some("user".to_string());
    let mut binds:Vec<_>=patches.patches.into_iter().map(|p|crate::surface::PatchBind {class:p.class,name:p.name,knw:p.knw}).collect();
    if let Some(id)=&as_id {
        let meta=crate::surface::id_get_at(&config.root,id).map_err(crate::surface::map_err)?;
        user_label=Some(if meta.name.is_empty(){id.clone()}else{meta.name.clone()});
        if !meta.home_thread.is_empty() {
            for p in crate::load_patches_at(&config.root,&meta.home_thread)?.patches {
                if !binds.iter().any(|b|b.class==p.class && b.name==p.name && b.knw==p.knw){binds.push(crate::surface::PatchBind {class:p.class,name:p.name,knw:p.knw});}
            }
        }
    }
    let load=crate::surface::compose_load_at(&config.root,session,&title,as_id.as_deref(),&binds,4000).map_err(crate::surface::map_err)?;
    let prefix=Some(load["prefix"].as_str().unwrap_or("").trim().to_string());
    let room_prefix=room.then(||crate::group_room_prefix_using(&title,as_id.as_deref(),&mouths,|id|crate::surface::id_get_at(&config.root,id).ok()));
    let value=Resources {role,version:5,binding_digest:Some(binding_digest(session,operation,text,&config,stamp)?),original_digest:digest(text),expanded,system,tool_names,prefix,as_id,mouths,room_prefix,user_label};
    let raw=String::from_utf8(monolex_ai::budget::encode_request(&value)?).map_err(|e|Error::Usage(e.to_string()))?;
    db.execute("INSERT INTO host_admission_resources(session_id,operation_id,snapshot,digest) VALUES(?1,?2,?3,?4)",params![session,operation,raw,digest(&raw)])?;
    Ok(value)
}
pub fn load(db:&Connection,session:&str,operation:&str)->Result<Resources,Error> {
    let row:Option<String>=db.query_row("SELECT snapshot FROM host_admission_resources
        WHERE session_id=?1 AND operation_id=?2",params![session,operation],|r|r.get(0)).optional()?;
    let raw=row.ok_or_else(||Error::Conflict("accepted resource snapshot missing; submit a new operation".into()))?;
    let value:Resources=serde_json::from_str(&raw)?;
    if value.tool_names.is_none() || value.prefix.is_none() || value.user_label.is_none() {
        return Err(Error::Conflict("accepted resource snapshot identity mismatch".into()));
    }
    Ok(value)
}

pub(crate) fn inherit_child(db:&Connection,parent:&ox_host_wire::host::Work,child:&str,prompt:&str,config:&Config,delegation_tool:&str)->Result<(),Error> {
    let stamp=super::context::load(db,&parent.session,&parent.operation)?;
    inherit_child_at(db,parent,child,prompt,config,delegation_tool,&stamp)
}
pub(crate) fn inherit_child_at(db:&Connection,parent:&ox_host_wire::host::Work,child:&str,prompt:&str,config:&Config,delegation_tool:&str,child_stamp:&Stamp)->Result<(),Error> {
    inherit_child_selected_at(db,parent,child,prompt,config,delegation_tool,child_stamp,None)
}
pub(crate) fn inherit_child_selected_at(db:&Connection,parent:&ox_host_wire::host::Work,child:&str,prompt:&str,config:&Config,delegation_tool:&str,child_stamp:&Stamp,selected:Option<&[String]>)->Result<(),Error> {
    let stamp=super::context::load(db,&parent.session,&parent.operation)?;
    let parent_config:Config=serde_json::from_str(&db.query_row::<String,_,_>("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",params![parent.session,parent.operation],|r|r.get(0))?)?;
    let mut resources=load(db,&parent.session,&parent.operation)?;
    resources.role=None;
    if !child_stamp.cwd.starts_with(&stamp.cwd) {
        return Err(Error::Deny("child context exceeds accepted parent bootstrap".into()));
    }
    if !resources.tool_names.as_ref().is_some_and(|names|names.iter().any(|n|n==delegation_tool)) {return Err(Error::Deny("Delegation outside accepted parent tools".into()));}
    resources.tool_names=Some(super::delegation::grant(&parent_config,resources.tool_names.as_deref().unwrap(),selected)?);
    resources.original_digest=digest(prompt);resources.expanded=prompt.to_owned();
    resources.system.cwd=child_stamp.cwd.clone();
    resources.binding_digest=Some(binding_digest(child,"child",prompt,config,child_stamp)?);
    resources.as_id=None;resources.mouths.clear();resources.room_prefix=None;resources.user_label=Some("user".into());
    resources.version=5;
    resources.system.append_native(&crate::tools::native_discovery::child_card(config,child_stamp,resources.tool_names.as_deref().unwrap_or(&[]))?);
    let raw=serde_json::to_string(&resources)?;
    db.execute("INSERT INTO host_admission_resources VALUES(?1,'child',?2,?3)",params![child,raw,digest(&raw)])?;
    db.execute("INSERT INTO host_admission_context VALUES(?1,'child',?2)",params![child,serde_json::to_string(child_stamp)?])?;Ok(())
}

pub(crate) fn record_child(db:&Connection,child:&str,payload:&serde_json::Value,config:&Config,stamp:&Stamp,selected:Option<&[String]>)->Result<(),Error> {
    let mut resources=record(db,child,"child",payload,stamp,config)?;
    resources.tool_names=Some(super::delegation::grant(config,resources.tool_names.as_deref().unwrap_or(&[]),selected)?);
    resources.system.append_native(&crate::tools::native_discovery::child_card(config,stamp,resources.tool_names.as_deref().unwrap_or(&[]))?);
    let raw=serde_json::to_string(&resources)?;
    db.execute("UPDATE host_admission_resources SET snapshot=?2,digest=?3 WHERE session_id=?1 AND operation_id='child'",params![child,raw,digest(&raw)])?;
    db.execute("INSERT INTO host_admission_context VALUES(?1,'child',?2)",params![child,serde_json::to_string(stamp)?])?;Ok(())
}

pub(crate) fn bind_child_role(db:&Connection,child:&str,config:&Config,stamp:&Stamp,role:super::roles::Frozen)->Result<(),Error> {
    let mut resources=load(db,child,"child")?;
    super::roles::restrict(resources.tool_names.as_mut().ok_or_else(||Error::Custody("child tool ceiling missing".into()))?,&role)?;
    if let Some(instructions)=role.settings.instructions.as_deref() {resources.system.append_role(instructions)?;}
    resources.system.append_native(&crate::tools::native_discovery::child_card(config,stamp,resources.tool_names.as_deref().unwrap_or(&[]))?);
    resources.role=Some(role);
    let raw=serde_json::to_string(&resources)?;
    db.execute("UPDATE host_admission_resources SET snapshot=?2,digest=?3 WHERE session_id=?1 AND operation_id='child'",params![child,raw,digest(&raw)])?;
    Ok(())
}

pub(crate) fn copy_user_child_admission(db:&Connection,child:&str,operation:&str,text:&str)->Result<serde_json::Value,Error> {
    if operation=="child" {return Err(Error::Conflict("initial child operation is immutable".into()));}
    let raw:String=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id='child'",[child],|r|r.get(0))?;
    let initial:serde_json::Value=serde_json::from_str(&raw)?;
    let config:Config=serde_json::from_value(initial["config"].clone())?;
    let stamp=super::context::load(db,child,"child")?;
    stamp.child_cwd(None)?;
    let mut resources=load(db,child,"child")?;
    resources.original_digest=digest(text);resources.expanded=text.into();
    resources.binding_digest=Some(binding_digest(child,operation,text,&config,&stamp)?);
    let mut payload=serde_json::json!({"text":text,"config":config});
    if let Some(role)=&resources.role {payload["role"]=serde_json::to_value(role)?;}
    let prior:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND id=?2)",params![child,operation],|r|r.get(0))?;
    if !prior {
        let raw=serde_json::to_string(&resources)?;
        db.execute("INSERT INTO host_admission_resources VALUES(?1,?2,?3,?4)",params![child,operation,raw,digest(&raw)])?;
        db.execute("INSERT INTO host_admission_context VALUES(?1,?2,?3)",params![child,operation,serde_json::to_string(&stamp)?])?;
    }
    Ok(payload)
}

