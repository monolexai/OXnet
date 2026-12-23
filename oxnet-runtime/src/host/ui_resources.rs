use crate::Error;
use rusqlite::Connection;
use serde_json::{json,Value};
use std::path::Path;

fn config(cwd:&Path)->Result<ox_resources::Config,Error> {
    let agent=crate::system_prompt::agent_dir();
    let agent_dir=if agent.is_absolute(){agent}else{cwd.join(agent)};
    Ok(ox_resources::Config {agent_dir})
}
pub fn catalog(db:&Connection,session:&str)->Result<Value,Error> {
    let stamp=super::context::Stamp::capture(db,session)?;
    let mut value=catalog_at(&stamp.cwd,&config(&stamp.cwd)?)?;
    value["sessionId"]=json!(session);
    Ok(value)
}
fn catalog_at(cwd:&Path,config:&ox_resources::Config)->Result<Value,Error> {
    let trusted=ox_resources::trust::decision(cwd,config).map_err(Error::Usage)?;
    let skills=ox_resources::skills::load(cwd,config,&[]).map_err(Error::Usage)?;
    let templates=if ox_resources::templates::disabled(){ox_resources::templates::Catalog::default()}else{ox_resources::templates::load(cwd,config,&[]).map_err(Error::Usage)?};
    let mut commands=Vec::new();
    for skill in &skills.skills {commands.push(json!({"name":format!("skill:{}",skill.name),"description":skill.description,"source":"skill","path":skill.file_path}));}
    for template in &templates.templates {commands.push(json!({"name":template.name,"description":template.description,"source":"prompt","path":template.file_path}));}
    let mut diagnostics=serde_json::to_value(&skills.diagnostics)?.as_array().cloned().unwrap_or_default();
    diagnostics.extend(serde_json::to_value(&templates.diagnostics)?.as_array().cloned().unwrap_or_default());
    Ok(json!({"sessionGeneration":0,"cwd":cwd,"trusted":trusted,
        "skills":skills.skills,"templates":templates.templates,"commands":commands,"diagnostics":diagnostics,
        "observationOnly":true,"acceptedInputs":"frozen_at_admission"}))
}
pub fn set_trust(db:&Connection,session:&str,choice:&str)->Result<Value,Error> {
    let stamp=super::context::Stamp::capture(db,session)?;
    let config=config(&stamp.cwd)?;
    let mut result=ox_resources::trust::set(&stamp.cwd,&config,choice).map_err(Error::Usage)?;
    result["sessionId"]=json!(session);
    result["sessionGeneration"]=json!(0);
    result["acceptedInputs"]=json!("unchanged; applies to subsequent admissions");
    Ok(result)
}

