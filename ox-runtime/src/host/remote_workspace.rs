use crate::{execution_context::Identity,Error};
use serde::{Deserialize,Serialize};
use sha2::{Digest,Sha256};
use std::{collections::BTreeSet,fs,io::Read,path::{Path,PathBuf},time::{Duration,Instant}};
use ox_native::{Metadata,MetadataExt,OpenOptionsExt};

const MAX_ENTRIES:usize=4096;
const MAX_BYTES:u64=128*1024*1024;
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub(crate) struct Workspace {
    pub path:PathBuf,
    pub identity:Identity,
    pub binding_digest:String,
    pub artifact_manifest_digest:String,
    pub bytes:u64,
    pub entries:u64,
}
#[derive(Serialize)]
struct Entry {path:String,kind:&'static str,bytes:u64,executable:bool,digest:Option<String>}
fn denied(message:&str)->Error {Error::Deny(format!("remote workspace: {message}"))}
fn digest(domain:&[u8],value:&impl Serialize)->Result<String,Error> {
    let mut hash=Sha256::new();hash.update(domain);hash.update([0]);hash.update(serde_json::to_vec(value)?);
    Ok(format!("sha256:{:x}",hash.finalize()))
}
fn member(path:&Path)->Result<String,Error> {
    let name=path.to_str().ok_or_else(||denied("non-UTF8 member"))?;
    if name.is_empty() || name.len()>1024 || !name.is_ascii() || name.contains('\\')
        || name.chars().any(char::is_control) || name.split('/').any(|part|part.is_empty() || part=="." || part=="..") {
        return Err(denied("unsupported or noncanonical member name"));
    }
    Ok(name.into())
}
fn same(a:&Metadata,b:&Metadata)->bool {
    a.dev()==b.dev() && a.ino()==b.ino() && a.len()==b.len() && a.mode()==b.mode()
        && a.nlink()==b.nlink() && a.mtime()==b.mtime() && a.mtime_nsec()==b.mtime_nsec()
        && a.ctime()==b.ctime() && a.ctime_nsec()==b.ctime_nsec()
}
pub(crate) fn inspect(path:&Path)->Result<Workspace,Error> {
    if !path.is_absolute() || ox_native::canonicalize(path)?!=path {return Err(denied("root must be an absolute canonical directory"));}
    let root=ox_native::symlink_metadata(path)?;
    if !root.is_dir() {
        return Err(denied("root ownership or mutation permissions are not private"));
    }
    let identity=Identity::capture(path)?;
    let deadline=Instant::now()+Duration::from_secs(5);
    let mut entries=Vec::new();let mut names=BTreeSet::new();let mut bytes=0u64;
    walk(path,path,&identity,0,deadline,&mut entries,&mut names,&mut bytes)?;
    entries.sort_by(|a,b|a.path.cmp(&b.path));
    let binding_digest=digest(b"ox.remote.workspace-binding.v1",&(path,&identity,root.ctime(),root.ctime_nsec()))?;
    let artifact_manifest_digest=digest(b"ox.remote.workspace-artifacts.ascii.v1",&entries)?;
    Ok(Workspace{path:path.into(),identity,binding_digest,artifact_manifest_digest,bytes,entries:entries.len() as u64})
}
fn walk(root:&Path,directory:&Path,identity:&Identity,depth:usize,deadline:Instant,
    entries:&mut Vec<Entry>,names:&mut BTreeSet<String>,bytes:&mut u64)->Result<(),Error> {
    if depth>32 || Instant::now()>=deadline {return Err(Error::Budget("remote workspace inspection depth/time bound".into()));}
    Identity::capture_child(root,identity,directory)?;
    for item in fs::read_dir(directory)? {
        if entries.len()>=MAX_ENTRIES || Instant::now()>=deadline {return Err(Error::Budget("remote workspace entry/time bound".into()));}
        let item=item?;let path=item.path();let meta=ox_native::symlink_metadata(&path)?;
        let relative=path.strip_prefix(root).map_err(|_|denied("member escaped root"))?;
        let name=member(relative)?;
        if !names.insert(name.to_ascii_lowercase()) {return Err(denied("case-folding member collision"));}
        if meta.file_type().is_symlink() {
            return Err(denied("symlink or foreign member"));
        }
        if meta.is_dir() {
            entries.push(Entry{path:name,kind:"directory",bytes:0,executable:false,digest:None});
            walk(root,&path,identity,depth+1,deadline,entries,names,bytes)?;
        } else if meta.is_file() {
            *bytes=bytes.checked_add(meta.len()).filter(|sum|*sum<=MAX_BYTES).ok_or_else(||Error::Budget("remote workspace byte bound".into()))?;
            let mut file=fs::OpenOptions::new().read(true).custom_flags(ox_native::O_NOFOLLOW|ox_native::O_NONBLOCK).open(&path)?;
            let opened=ox_native::file_metadata(&file)?;
            if !opened.is_file() || !same(&meta,&opened) {return Err(denied("member changed before reading"));}
            let mut hash=Sha256::new();let mut count=0u64;let mut buffer=[0u8;65536];
            loop {
                if Instant::now()>=deadline {return Err(Error::Budget("remote workspace read deadline".into()));}
                let read=file.read(&mut buffer)?;if read==0 {break;}
                count=count.checked_add(read as u64).filter(|n|*n<=meta.len()).ok_or_else(||denied("member grew during read"))?;
                hash.update(&buffer[..read]);
            }
            entries.push(Entry{path:name,kind:"file",bytes:count,executable:meta.mode()&0o111!=0,digest:Some(format!("sha256:{:x}",hash.finalize()))});
        } else {return Err(denied("special, shared-link or writable-by-others member"));}
    }
    Ok(())
}

