use crate::{err,prompt_io::{read_line_until,write_all_until},Result};
use ox_wire::prompt::*;
use ox_native::RootStream;
use std::{collections::BTreeMap,path::Path,time::{Duration,Instant}};

pub fn run(args:&[String])->Result<()> {
    if args.len()%2!=0 {return Err(err("send requires flag/value pairs"));}
    let mut flags=BTreeMap::new();
    for pair in args.chunks_exact(2) {
        if !matches!(pair[0].as_str(),"--socket"|"--session"|"--sender-kind"|"--sender-id"|"--message-id"|"--text"|"--mode")
            || flags.insert(pair[0].as_str(),pair[1].as_str()).is_some() {return Err(err("invalid or duplicate send flag"));}
    }
    let get=|key|flags.get(key).copied().ok_or_else(||err(format!("missing {key}")));
    let path=Path::new(get("--socket")?);
    if !path.is_absolute(){return Err(err("socket must be absolute"));}
    let kind=match get("--sender-kind")? {"human"=>SenderKind::Human,"agent"=>SenderKind::Agent,_=>return Err(err("invalid sender kind"))};
    let mode=match flags.get("--mode").copied().unwrap_or("prompt") {"prompt"=>PromptMode::Prompt,"steer"=>PromptMode::Steer,_=>return Err(err("invalid prompt mode"))};
    let prompt=PromptSubmission {origin:PromptOrigin{message_id:get("--message-id")?.into(),session_id:get("--session")?.into(),sender_id:get("--sender-id")?.into(),sender_kind:kind},text:get("--text")?.into()};
    let mut stream=ox_native::connect_root(path)?;
    let hello_deadline=Instant::now()+Duration::from_secs(5);
    let hello=read(&mut stream,hello_deadline)?;
    if hello["session"]["id"]!=prompt.origin.session_id {return Err(err("root session mismatch"));}
    let mut bytes=serde_json::to_vec(&PromptAccessRequest::SendPrompt{prompt:prompt.clone(),mode})?;
    bytes.push(b'\n');
    let exchange_deadline=Instant::now()+Duration::from_secs(35);
    let result=(|| -> Result<PromptReceipt> {
        write_all_until(&mut stream,&bytes,exchange_deadline)?;
        Ok(serde_json::from_value(read(&mut stream,exchange_deadline)?)?)
    })();
    let receipt=result.unwrap_or_else(|_|PromptReceipt::for_prompt(&prompt,PromptStatus::Unknown,Some("transport_unknown")));
    println!("{}",serde_json::to_string(&receipt)?);
    if !matches!(receipt.status,PromptStatus::Accepted|PromptStatus::Queued) {return Err(err("prompt acceptance unconfirmed; no automatic retry"));}
    Ok(())
}

fn read(stream:&mut RootStream,deadline:Instant)->Result<serde_json::Value> {
    Ok(serde_json::from_slice(&read_line_until(stream,deadline)?)?)
}

