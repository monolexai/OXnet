use crate::{err,Result,wire::Wire};
use serde_json::{json,Value};
use std::{collections::BTreeMap,path::{Path,PathBuf}};
struct Request {socket:PathBuf,session:String,command:Value}
fn file(path:&str)->Result<String> {
    if !Path::new(path).is_absolute(){return Err(err("role input file must be absolute"));}
    Ok(std::fs::read_to_string(path)?)
}
fn request(args:&[String])->Result<Request> {
    let operation=args.first().map(String::as_str).ok_or_else(||err("role catalog|preview|submit required"))?;
    if !matches!(operation,"catalog"|"preview"|"submit"|"read"){return Err(err("unknown role command"));}
    let mut flags=BTreeMap::new();let mut i=1;
    while i<args.len(){let flag=args[i].as_str();
        let allowed=matches!(flag,"--socket"|"--session") || (operation!="catalog" && flag=="--operation") || (matches!(operation,"preview"|"submit") && matches!(flag,"--text-file"|"--overrides-file")) || (operation=="preview" && flag=="--role") || (operation=="submit" && flag=="--selection-file");
        if !allowed || i+1>=args.len() || flags.insert(flag,args[i+1].as_str()).is_some(){return Err(err("unknown/duplicate role flag"));}i+=2;
    }
    let required=|name|flags.get(name).copied().ok_or_else(||err(format!("{name} required")));
    let socket=PathBuf::from(required("--socket")?);if !socket.is_absolute(){return Err(err("socket must be absolute"));}
    let session=required("--session")?.to_owned();if !crate::identity(&session){return Err(err("invalid exact session"));}
    let mut command=json!({"type":format!("role_{operation}")});
    if operation!="catalog" {
        let id=required("--operation")?;if !crate::identity(id){return Err(err("invalid exact operation"));}
        if operation=="read" {return Ok(Request{socket,session:session.clone(),command:json!({"type":"get_operation","session":session,"operation":id})});}
        let text=file(required("--text-file")?)?;if text.is_empty(){return Err(err("empty role text"));}
        let overrides=match flags.get("--overrides-file"){Some(path)=>serde_json::from_str::<Value>(&file(path)?)?,None=>json!({})};
        command["operation"]=json!(id);command["text"]=json!(text);command["overrides"]=overrides;
        if operation=="preview" {command["role_id"]=json!(required("--role")?);}else{
            command["type"]=json!("submit_role");command["role"]=serde_json::from_str(&file(required("--selection-file")?)?)?;
        }
    }
    Ok(Request{socket,session,command})
}
fn execute(request:&Request,mut call:impl FnMut(Value)->Result<Value>)->Result<Value> {
    call(json!({"type":"attach","session":request.session}))?;
    if request.command["type"]=="get_operation" {
        let mut value=call(request.command.clone())?;
        value["roleObservation"]=json!({"requested":value["role"]["requested"],"accepted":value["role"]["accepted"],"applied":value["roleApplied"],"stage":value["roleApplied"]["stage"].as_str().unwrap_or("unobserved"),"scope":"exact native operation; missing evidence remains unknown; provider acceptance not inferred"});
        return Ok(value);
    }
    let granted=call(json!({"type":"acquire_writer","session":request.session,"ttl_ms":60000}))?;
    let writer=granted["writer"].clone();
    let mut command=request.command.clone();command["writer"]=writer.clone();
    let result=call(command);
    let _=call(json!({"type":"release_writer","writer":writer}));
    result
}
pub fn run(args:&[String])->Result<()> {
    if args.len()==1 && matches!(args[0].as_str(),"--help"|"-h") {println!("{}",include_str!("initiate/initiate.md"));return Ok(());}
    let request=request(args)?;let mut wire=Wire::connect(&request.socket)?;
    println!("{}",serde_json::to_string_pretty(&execute(&request,|command|wire.call(command))?)?);Ok(())
}
