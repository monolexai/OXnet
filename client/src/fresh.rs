use crate::{err,Result,wire::Wire};
use ox_host_wire::fresh::Descriptor;
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use ox_native::OpenOptionsExt;
use std::{fs::OpenOptions,io::Write,path::{Path,PathBuf}};

pub fn descriptor(args:&[String])->Result<Option<Descriptor>> {
    if !args.iter().any(|s|s=="--fresh-root-descriptor") {return Ok(None);}
    if args.len()!=2 || args[0]!="--fresh-root-descriptor" {return Err(err("explicit fresh descriptor cannot combine with a session or other rpc args"));}
    let path=Path::new(&args[1]);
    if !path.is_absolute() {return Err(err("descriptor must use an absolute path without symlinks"));}
    crate::local::private_dir(path.parent().ok_or_else(||err("descriptor parent missing"))?)?;
    let raw=std::fs::read(path)?;
    let descriptor:Descriptor=serde_json::from_slice(&raw)?;descriptor.validate().map_err(err)?;
    for path in [&descriptor.settings.agent_dir,&descriptor.settings.auth_dir,&descriptor.settings.session_dir] {crate::local::private_dir(path)?;}
    let parent=descriptor.publication_path.parent().ok_or_else(||err("publication parent missing"))?;
    crate::local::private_dir(parent)?;
    Ok(Some(descriptor))
}

pub fn own_host(descriptor:&Descriptor)->bool {descriptor.flavor=="ox-v1"}
pub fn root(descriptor:Option<&Descriptor>)->Result<PathBuf> {
    descriptor.filter(|d|own_host(d)).map(|d|d.settings.session_dir.clone()).map_or_else(crate::local::root,Ok)
}
pub fn take_folders(args:&[String])->Result<()> {
    if let Some(d)=descriptor(args)?.filter(|d|!own_host(d)) {
        let usual=PathBuf::from(ox_native::home().ok_or_else(||err("HOME missing"))?).join(".ox");
        for (name,folder,known) in [("OX_CODING_AGENT_DIR",&d.settings.agent_dir,usual.clone()),("OX_AUTH_DIR",&d.settings.auth_dir,usual.join("auth")),
            ("OX_CODING_AGENT_SESSION_DIR",&d.settings.session_dir,usual.join("sessions"))] {
            if *folder!=known {std::env::set_var(name,folder);}
        }
    }
    Ok(())
}
pub fn profile(root:&Path,descriptor:&Descriptor)->Result<PathBuf> {
    let dir=root.join("clients").join("fresh");crate::local::private_dir(&dir)?;
    Ok(dir.join(format!("{:x}.json",Sha256::digest(descriptor.operation_id.as_bytes()))))
}
pub fn create(wire:&mut Wire,descriptor:&Descriptor)->Result<Value> {
    let prior=query(wire,descriptor)?;
    if prior["found"]==true {
        return Ok(prior);
    }
    wire.call(json!({"type":"session_create_keyed","key":descriptor.operation_id,"request_digest":descriptor.request_digest,"flavor":"ox-v1","cwd":descriptor.expected_cwd,"settings":descriptor.settings}))
}
fn query(wire:&mut Wire,d:&Descriptor)->Result<Value> {wire.call(json!({"type":"session_create_query","key":d.operation_id,"request_digest":d.request_digest}))}
pub fn publish(wire:&mut Wire,d:&Descriptor,socket:&Path,session:&str,generation:u64)->Result<()> {
    let receipt=query(wire,d)?;
    let host_pid=receipt["host_pid"].as_u64().and_then(|n|u32::try_from(n).ok()).ok_or_else(||err("host pid missing"))?;
    let host_birth=crate::process_identity::sample(host_pid).map_err(err)?;
    let env=|name:&str|std::env::var(name).map_err(|_|err(format!("exact PTY identity missing: {name}")));
    let pty_session=env("MONOLEX_PTY_SESSION")?;let pty_boot=env("MONOLEX_PTY_DAEMON_BOOT_ID")?;
    let pty_generation:u64=env("MONOLEX_PTY_SESSION_GENERATION")?.parse()?;
    let value=json!({"schema":"monolex.ox-worktree-publication.v1","operationId":d.operation_id,"requestDigest":d.request_digest,"flavor":"ox-v1",
        "pty":{"session_id":pty_session,"daemon_boot_id":pty_boot,"session_generation":pty_generation},
        "publisherProcess":{"pid":std::process::id(),"startIdentity":crate::process_identity::current().map_err(err)?},
        "nativeOwner":{"pid":host_pid,"startIdentity":host_birth,"instanceId":receipt["host_boot"],"sessionId":session,"sessionGeneration":generation,"socket":socket},
        "createdOwnerId":receipt["created_boot"],"cwd":d.expected_cwd,"settings":d.settings});
    let path=&d.publication_path;let parent=path.parent().unwrap();crate::local::private_dir(parent)?;
    let _publication_lock=crate::local::Lock::acquire(&path.with_extension("publication.lock"))?;
    let raw=serde_json::to_vec(&value)?;
    let tmp:PathBuf=parent.join(format!(".native-publication-{}",uuid::Uuid::new_v4()));
    let mut file=OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
    file.write_all(&raw)?;file.sync_all()?;
    std::fs::rename(&tmp,path)?;ox_native::sync_folder(parent)?;Ok(())
}
