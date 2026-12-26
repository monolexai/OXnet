use std::{cell::RefCell, collections::{BTreeMap, HashSet}, fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write}, path::{Path, PathBuf}};
use base64::{engine::general_purpose::STANDARD, Engine};
use ox_native::{MetadataExt, OpenOptionsExt};
use serde::{Deserialize, Serialize};
use crate::Error;

const TOLD: usize = 8 * 1024 * 1024;
thread_local! {
    static CALL: RefCell<Option<String>> = const {RefCell::new(None)};
    static WRITTEN: RefCell<Option<Vec<Written>>> = const {RefCell::new(None)};
}
pub(crate) fn with_call_id<T>(id:&str, f:impl FnOnce()->T)->T {
    struct Reset(Option<String>);
    impl Drop for Reset {fn drop(&mut self){CALL.with(|c|*c.borrow_mut()=self.0.take());}}
    let _reset=Reset(CALL.with(|c|c.replace(Some(id.into())))); f()
}
fn err(message:impl Into<String>)->Error {Error::Custody(message.into())}

#[derive(Serialize,Deserialize)]
struct Effect { user:String, call:String, path:PathBuf, before:Option<Vec<u8>>, after:Vec<u8> }
#[derive(Serialize,Deserialize,PartialEq)]
struct Applied {device:u64,inode:u64}
#[derive(Serialize,Deserialize)]
pub(crate) struct Written {path:PathBuf,before:Option<String>,after:String,applied:Applied}
#[derive(Serialize,Deserialize,PartialEq)]
struct RestorePlan {effects:Vec<PathBuf>,source:Option<Vec<u8>>,target:Option<Vec<u8>>}
fn durable_json<T:Serialize>(path:&Path,value:&T)->Result<(),Error> {
    let temporary=path.with_extension(format!("pending-{}",uuid::Uuid::new_v4()));
    let mut file=BufWriter::new(OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary)?);
    serde_json::to_writer(&mut file,value).map_err(|e|err(e.to_string()))?;file.flush()?;file.get_ref().sync_all()?;
    fs::hard_link(&temporary,path)?;ox_native::sync_folder(path.parent().unwrap())?;
    fs::remove_file(temporary)?;Ok(())
}
fn directory(root:&Path,session:&str)->Result<PathBuf,Error> {
    if session.is_empty() || session.contains(['/', '\\']) || session=="." || session==".." {
        return Err(err("invalid rewind session identity"));
    }
    Ok(ox_native::canonicalize(root)?.join("rewind").join(session))
}
fn resolved(path:&Path)->Result<PathBuf,Error> {
    match ox_native::canonicalize(path) {
        Err(e) if e.kind()==std::io::ErrorKind::NotFound=>match (path.parent(),path.file_name()) {
            (Some(parent),Some(name))=>Ok(resolved(parent)?.join(name)),
            _=>Err(e.into()),
        },
        path=>Ok(path?),
    }
}
fn open_existing(path:&Path)->Result<Option<File>,Error> {
    let file=match OpenOptions::new().read(true).write(true).custom_flags(ox_native::O_NONBLOCK).open(path) {
        Ok(file)=>file, Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(None), Err(e)=>return Err(e.into()),
    };
    let m=file.metadata()?;
    if !m.is_file() {return Err(err("rewind requires a regular file"));}
    crate::file_lock::try_lock(&file).map_err(|e|err(format!("file is busy: {e}")))?;
    Ok(Some(file))
}
fn bytes(file:&mut File)->Result<Vec<u8>,Error> {
    file.seek(SeekFrom::Start(0))?;let mut b=Vec::new();
    file.read_to_end(&mut b)?;Ok(b)
}
fn same_file(path:&Path,file:&File)->Result<(),Error> {
    let a=ox_native::metadata(path)?;let b=ox_native::file_metadata(file)?;
    if a.dev()!=b.dev() || a.ino()!=b.ino() {return Err(err("file identity changed during rewind"));} Ok(())
}
fn persist(path:&Path,effect:&Effect)->Result<(),Error> {
    let mut file=BufWriter::new(OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?);
    serde_json::to_writer(&mut file,effect).map_err(|e|err(e.to_string()))?;
    file.flush()?;file.get_ref().sync_all()?; ox_native::sync_folder(path.parent().unwrap())?; Ok(())
}
fn records(root:&Path,session:&str)->Result<Vec<(PathBuf,Effect)>,Error> {
    let dir=directory(root,session)?;
    let listing=match fs::read_dir(&dir) {Ok(v)=>v,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]),Err(e)=>return Err(e.into())};
    let mut paths=Vec::new();for p in listing {let p=p?.path();if p.extension().is_some_and(|e|e=="json") {paths.push(p);}}
    paths.sort();let mut out=Vec::new();
    for path in paths {
        let Ok(file)=File::open(&path) else {continue;};
        let Ok(effect)=serde_json::from_reader(BufReader::new(file)) else {continue;};
        out.push((path,effect));
    } Ok(out)
}

pub(crate) fn write(path:&Path,after:&[u8])->Result<(),Error> {
    let (cwd, directory_handle)=crate::execution_context::current_directory()?;
    let current=ox_native::metadata(&cwd)?;let admitted=ox_native::file_metadata(&directory_handle)?;
    if current.dev()!=admitted.dev() || current.ino()!=admitted.ino() {
        return Err(err("admitted execution directory was replaced"));
    }
    let mut file=open_existing(path)?;
    let telling=WRITTEN.with(|written|written.borrow().is_some());
    let earlier=telling.then(||file.as_mut().map(bytes).transpose().ok()).flatten();
    let mut record=None;
    if let Some(context)=context() {
        record=(|| -> Result<PathBuf,Error> {
            let before=file.as_mut().map(bytes).transpose()?;
            note(&context,path,before,after.into())
        })().ok();
    }
    if file.is_none() {
        if let Some(parent)=path.parent(){fs::create_dir_all(parent)?;}
        let created=OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(path)?;
        crate::file_lock::try_lock(&created).map_err(|e|err(e.to_string()))?;file=Some(created);
    }
    let mut file=file.unwrap();same_file(path,&file)?;
    file.seek(SeekFrom::Start(0))?;
    (|| -> std::io::Result<()> {file.write_all(after)?;file.set_len(after.len() as u64)?;file.sync_all()})()
        .map_err(|e|err(format!("native file effect uncertain; inspect file before retrying: {e}")))?;
    let applied=|| -> Result<Applied,Error> {let m=ox_native::file_metadata(&file)?;Ok(Applied{device:m.dev(),inode:m.ino()})};
    if let Some(record)=record {let _=durable_json(&record.with_extension("applied"),&applied()?);}
    if let Some(before)=earlier.filter(|before|before.as_ref().map_or(0,Vec::len)+after.len()<=TOLD) {
        let change=Written {path:path.into(),before:before.map(|before|STANDARD.encode(before)),after:STANDARD.encode(after),applied:applied()?};
        WRITTEN.with(|written|written.borrow_mut().get_or_insert_default().push(change));
    }
    Ok(())
}

type Context=(PathBuf,String,String,String);
fn context()->Option<Context> {
    let env=crate::tools::session_env()?;
    let call=CALL.with(|c|c.borrow().clone())?;
    let root=crate::runtime_root().ok()?;
    let session=crate::session::Session::open_existing_canonical(&root,
        crate::session::jsonl_path(&root.join("sessions"),&env.session_id),&env.session_id).ok()??;
    let branch=session.get_leaf_id().map(|id|session.get_branch(&id)).unwrap_or_default();
    let user=branch.iter().rev().find(|e|e["type"]=="message" && e["message"]["role"]=="user")
        .and_then(|e|e["id"].as_str())?.to_owned();
    Some((root,env.session_id,user,call))
}
fn note((root,session,user,call):&Context,path:&Path,before:Option<Vec<u8>>,after:Vec<u8>)->Result<PathBuf,Error> {
    let dir=directory(root,session)?;fs::create_dir_all(&dir)?;
    let stamp=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(|e|err(e.to_string()))?.as_nanos();
    let record_path=dir.join(format!("{stamp:039}-{}.json",uuid::Uuid::new_v4()));
    persist(&record_path,&Effect{user:user.clone(),call:call.clone(),path:resolved(path)?,before,after})
        .map_err(|error|{let _=fs::remove_file(&record_path);error})?;
    Ok(record_path)
}

pub(crate) fn told<T>(work:impl FnOnce()->T)->(T,Vec<Written>) {
    WRITTEN.with(|written|*written.borrow_mut()=Some(Vec::new()));
    let done=work();
    (done,WRITTEN.with(|written|written.borrow_mut().take()).unwrap_or_default())
}
pub(crate) fn keep(written:Vec<Written>) {
    let Some(context)=(!written.is_empty()).then(context).flatten() else {return;};
    for change in written {
        let bytes=|text:String|STANDARD.decode(text).ok();
        let (before,after)=(change.before.map(bytes),bytes(change.after));
        let (Some(after),None|Some(Some(_)))=(after,&before) else {continue;};
        if let Ok(record)=note(&context,&change.path,before.flatten(),after) {
            let _=durable_json(&record.with_extension("applied"),&change.applied);
        }
    }
}

pub(crate) fn uncovered(root:&Path,session:&str,user:&str,calls:&[String])->Result<Vec<String>,Error> {
    let rows=records(root,session)?;let ids:HashSet<_>=rows.iter().filter(|(_,e)|e.user==user).map(|(_,e)|e.call.as_str()).collect();
    Ok(calls.iter().filter(|c|!ids.contains(c.as_str())).cloned().collect())
}

pub(crate) fn restore(root:&Path,session:&str,users:&[String])->Result<(Vec<String>,Vec<String>),Error> {
    restore_checked(root,session,users,||Ok(()))
}
fn plan_file(root:&Path,session:&str,path:&Path,effects:&[(PathBuf,Effect)])->Result<(PathBuf,Option<File>,Option<Vec<u8>>,Option<Vec<u8>>,bool),Error> {
    let mut file=open_existing(path)?;let current=file.as_mut().map(bytes).transpose()?;
    let mut last_applied=None;
    for (record,_) in effects {
        let receipt=record.with_extension("applied");
        let applied:Applied=serde_json::from_reader(File::open(&receipt).map_err(|e|err(format!("rewind unavailable: native effect has no confirmed applied receipt: {e}")))?).map_err(|e|err(e.to_string()))?;
        if last_applied.as_ref().is_some_and(|prior|prior!=&applied) {return Err(err("rewind conflict: file identity changed between tracked effects"));}
        last_applied=Some(applied);
    }
    if let Some(f)=&file {let m=ox_native::file_metadata(f)?;let a=last_applied.as_ref().unwrap();if a.device!=m.dev()||a.inode!=m.ino(){return Err(err("rewind conflict: file was replaced outside tracked effects"));}}
    let effect_ids:Vec<_>=effects.iter().map(|(p,_)|p.clone()).collect();
    use sha2::Digest;
    let key=format!("{:x}",sha2::Sha256::digest(serde_json::to_vec(&effect_ids).map_err(|e|err(e.to_string()))?));
    let plan_path=directory(root,session)?.join(format!("{key}.restore-plan"));
    let done_path=plan_path.with_extension("restore-done");
    let done=done_path.try_exists()?;
    if plan_path.try_exists()? {
        let plan:RestorePlan=serde_json::from_reader(File::open(&plan_path)?).map_err(|e|err(e.to_string()))?;
        if current!=plan.target && (done || current!=plan.source) {
            return Err(err(format!("rewind conflict: file differs from durable restore plan: {}",path.display())));
        }
        return Ok((plan_path,file,current,plan.target,done));
    }
    let mut expected=current.clone();
    let already_restored=expected==effects.first().unwrap().1.before;
    for (_,e) in effects.iter().rev().filter(|_|!already_restored) {
        if expected.as_deref()==Some(e.after.as_slice()) {expected=e.before.clone();}
        else if expected!=e.before {return Err(err(format!("rewind conflict; file changed outside recorded effects: {}",path.display())));}
    }
    let plan=RestorePlan{effects:effect_ids,source:current.clone(),target:expected.clone()};
    durable_json(&plan_path,&plan)?;
    Ok((plan_path,file,current,expected,false))
}
fn restore_checked(root:&Path,session:&str,users:&[String],mut after_file:impl FnMut()->Result<(),Error>)->Result<(Vec<String>,Vec<String>),Error> {
    let mut by_path:BTreeMap<PathBuf,Vec<(PathBuf,Effect)>>=BTreeMap::new();
    for (record,effect) in records(root,session)? {
        if users.contains(&effect.user) {
            by_path.entry(effect.path.clone()).or_default().push((record,effect));
        }
    }
    let mut plans=Vec::new();let mut skipped=Vec::new();
    for (path,effects) in by_path {
        match plan_file(root,session,&path,&effects) {
            Ok((plan_path,file,current,target,done))=>plans.push((path,plan_path,file,current,target,done)),
            Err(error)=>skipped.push(format!("{}: {error}",path.display())),
        }
    }
    let mut restored=Vec::new();
    for (path,plan_path,mut file,current,target,done) in plans {
        let applied=(|| -> Result<(),Error> {
            if let Some(f)=&file {same_file(&path,f)?;}
            if target!=current {
                match target {
                    Some(data)=>{
                        if file.is_none() {file=Some(OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(&path)?);}
                        let f=file.as_mut().unwrap();same_file(&path,f)?;f.seek(SeekFrom::Start(0))?;f.write_all(&data)?;f.set_len(data.len() as u64)?;f.sync_all()?;
                    }
                    None=>{fs::remove_file(&path)?;ox_native::sync_folder(path.parent().unwrap())?;}
                }
            }
            Ok(())
        })();
        if let Err(error)=applied {skipped.push(format!("{}: {error}",path.display()));continue;}
        if !done {after_file()?;durable_json(&plan_path.with_extension("restore-done"),&true)?;restored.push(path.display().to_string());}
    }
    Ok((restored,skipped))
}

