use crate::{err, wire::Wire, Result};
use ox_host_wire::{remote::{self, MessageIntent}, remote_management::Management};
use serde_json::{json, Value};
use std::{io::Read, path::PathBuf};

enum Request { Observe, Manage(Management), Queue(MessageIntent), Transport(ox_host_wire::remote_management::Transport),Child(ox_host_wire::remote_management::ChildManagement),Placement(ox_host_wire::remote_management::PlacementManagement) }
struct Options { verb: String, socket: PathBuf }

fn options(args: &[String]) -> Result<Options> {
    let verb = args.first().filter(|v| matches!(v.as_str(), "observe"|"manage"|"queue"|"transport"|"child"|"placement"))
        .ok_or_else(|| err("usage: ox remote observe|manage|queue|transport|child|placement --socket PATH [--expect-boot UUID]; all actions except observe read one JSON object from stdin"))?.clone();
    let mut socket = None;
    let mut index = 1;
    while index < args.len() {
        let value = args.get(index + 1).ok_or_else(|| err("remote selector needs a value"))?;
        match args[index].as_str() {
            "--socket" if socket.is_none() => socket = Some(PathBuf::from(value)),
            "--expect-boot" => {}
            _ => return Err(err("unknown, duplicate or invalid remote selector")),
        }
        index += 2;
    }
    let socket = socket.filter(|path| path.is_absolute()).ok_or_else(|| err("an absolute --socket is required"))?;
    Ok(Options { verb, socket })
}

fn request(verb: &str, bytes: &[u8]) -> Result<Request> {
    match verb {
        "observe" => Ok(Request::Observe),
        "queue" => Ok(Request::Queue(MessageIntent::from_slice(bytes)?)),
        "transport"=>Ok(Request::Transport(remote::decode_request(bytes)?)),
        "child"=>Ok(Request::Child(remote::decode_request(bytes)?)),
        "placement"=>Ok(Request::Placement(remote::decode_request(bytes)?)),
        "manage" => {
            let value: Management = remote::decode_request(bytes)?;
            if matches!(value, Management::QueueMessage { .. }) {
                return Err(err("queue accepts a MessageIntent; its writer is acquired on this connection, never read from stdin"));
            }
            Ok(Request::Manage(value))
        }
        _ => Err(err("unknown remote action")),
    }
}

fn invoke(request: Request, mut call: impl FnMut(Value) -> Result<Value>) -> Result<Value> {
    let hello = call(json!({"type":"hello"}))?;
    let boot = hello["boot"].as_str()
        .ok_or_else(|| err("remote management requires an exact native boot"))?.to_owned();
    let command = |value: Management| -> Result<Value> {
        Ok(serde_json::to_value(ox_host_wire::host::Command::RemoteManage { boot: boot.clone(), request: value })?)
    };
    let observed = call(command(Management::Observe {})?)?;
    let source = json!({"host_boot":boot,"identity":observed["identity"],"endpoint":observed["endpoint"]});
    let result = match request {
        Request::Observe => observed,
        Request::Manage(value) => call(command(value)?)?,
        Request::Transport(value)=>call(serde_json::to_value(ox_host_wire::host::Command::RemoteTransport {boot:boot.clone(),request:value})?)?,
        Request::Child(value)=>call(serde_json::to_value(ox_host_wire::host::Command::RemoteChildManage{boot:boot.clone(),request:value})?)?,
        Request::Placement(value)=>call(serde_json::to_value(ox_host_wire::host::Command::PlacementManage{boot:boot.clone(),request:value})?)?,
        Request::Queue(intent) => {
            let binding:remote::HostBinding=serde_json::from_value(observed["endpoint"].clone())?;
            if binding.endpoint!=intent.source_work.endpoint {
                return Err(err("message source differs from the observed native endpoint"));
            }
            let session = &intent.source_work.session_id;
            call(json!({"type":"attach","session":session}))?;
            let acquired = call(json!({"type":"acquire_writer","session":session,"ttl_ms":30000}))?;
            let writer: ox_host_wire::host::Writer = serde_json::from_value(acquired["writer"].clone())?;
            let release = serde_json::to_value(ox_host_wire::host::Command::ReleaseWriter { writer: writer.clone() })?;
            let result = call(command(Management::QueueMessage { writer, intent })?);
            let _ = call(release);
            result?
        }
    };
    Ok(json!({"schema":"ox.remote.cli-result.v1","source":source,"result":result}))
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    let options = options(args)?;
    let mut bytes = Vec::new();
    if options.verb != "observe" {
        std::io::stdin().lock().take(remote::MAX_REQUEST_BYTES as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > remote::MAX_REQUEST_BYTES { return Err(err("remote JSON exceeds 128 KiB")); }
    }
    let request = request(&options.verb, &bytes)?;
    let mut wire = Wire::connect(&options.socket)?;
    let result = invoke(request, |value| wire.call(value))?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

