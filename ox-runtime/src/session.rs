use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
pub(crate) const HISTORY_PAGE_BYTES:usize=ox_host_wire::DEFAULT_MAX_FRAME_BYTES-64*1024;
pub(crate) const INPUT_HISTORY_BYTES:usize=HISTORY_PAGE_BYTES-64*1024;

pub(crate) fn check_input_history_size(expanded:&str,payloads:&[Value])->Result<(),crate::Error> {
    let mut images=Vec::new();let mut origins=Vec::new();let mut inputs=Vec::new();
    for payload in payloads {
        let attached=payload.get("prompt_images").cloned().unwrap_or_else(||json!([]));
        if let Some(values)=attached.as_array(){images.extend(values.iter().cloned());}
        if let Some(origin)=payload.get("prompt_origin"){origins.push(origin.clone());}
        if payloads.len()>1 {
            inputs.push(json!({"id":payload["prompt_origin"]["message_id"].as_str().unwrap_or("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),"text":payload["text"],"prompt_origin":payload["prompt_origin"],"images":attached}));
        }
    }
    let message:crate::ChatMsg=serde_json::from_value(json!({"role":"user","text":expanded,"images":images,"ts":"x".repeat(64)}))?;
    let mut value=crate::chat_value(&message);
    if origins.len()==1 {value["prompt_origin"]=origins.remove(0);}else if !origins.is_empty(){value["prompt_origins"]=json!(origins);}
    if payloads.len()>1 {value["admission_inputs"]=json!(inputs);}
    ox_host_wire::serialize_json_line_with_limit(&value,INPUT_HISTORY_BYTES)
        .map_err(|_|crate::Error::Budget("canonical input exceeds readable history envelope".into()))?;
    Ok(())
}

mod history;
pub(crate) use history::{project_committed_file, FileCursor};
mod human_bash;
pub(crate) mod child_context;
pub(crate) use history::managed;
pub(crate) use history::side;
pub(crate) use history::ox_record;
pub(crate) fn init_canonical(root:&Path)->Result<(),crate::Error> {drop(history::open(root)?);drop(crate::tape::conn(root)?);Ok(())}
pub(crate) fn bootstrap_root_in(tx:&rusqlite::Transaction<'_>,id:&str,metadata:&str,cwd:&str)->Result<(),crate::Error> {
    crate::tape::save_snapshot_in(tx,id,None,metadata,&[])?;
    let header=json!({"type":"session","version":CURRENT_SESSION_VERSION,"id":id,"cwd":cwd,"timestamp":iso_now()});
    history::save_in(tx,id,None,&header,&[],None)?;Ok(())
}
pub(crate) fn bootstrap_child_in(tx:&rusqlite::Transaction<'_>,id:&str,parent:&str,metadata:&str,cwd:&str)->Result<(),crate::Error> {
    crate::tape::save_snapshot_in(tx,id,None,metadata,&[])?;
    let header=json!({"type":"session","version":CURRENT_SESSION_VERSION,"id":id,"cwd":cwd,
        "timestamp":iso_now(),"parentSession":parent});
    history::save_in(tx,id,None,&header,&[],None)?;Ok(())
}

#[derive(Clone)]
struct StorageBinding {
    root: PathBuf,
    id: String,
    revision: std::cell::Cell<Option<i64>>,
    committed_len: std::cell::Cell<usize>,
    selected: bool,
}

pub const CURRENT_SESSION_VERSION: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCwdIssue {
    pub session_file: Option<String>,
    pub session_cwd: String,
    pub fallback_cwd: String,
}

pub fn missing_session_cwd_issue(
    session_cwd: &str,
    fallback_cwd: &str,
    session_file: Option<&str>,
) -> Option<SessionCwdIssue> {
    if session_cwd.is_empty() || Path::new(session_cwd).exists() {
        return None;
    }
    Some(SessionCwdIssue {
        session_file: session_file.map(str::to_string),
        session_cwd: session_cwd.to_string(),
        fallback_cwd: fallback_cwd.to_string(),
    })
}

pub fn format_missing_session_cwd_error(issue: &SessionCwdIssue) -> String {
    let session_file = issue
        .session_file
        .as_deref()
        .map(|path| format!("\nSession file: {path}"))
        .unwrap_or_default();
    format!(
        "Stored session working directory does not exist: {}{session_file}\nCurrent working directory: {}",
        issue.session_cwd, issue.fallback_cwd
    )
}

pub fn format_missing_session_cwd_prompt(issue: &SessionCwdIssue) -> String {
    format!(
        "cwd from session file does not exist\n{}\n\ncontinue in current cwd\n{}",
        issue.session_cwd, issue.fallback_cwd
    )
}

pub(crate) enum InputCustody<'a> {
    Owned(std::sync::Arc<crate::execution_lease::ExecutionLease>),
    Root(crate::host::family::RootStart<'a>),
}

pub(crate) struct CommittedInput {
    pub(crate) segment: Option<Result<crate::journal::segment::Lease, crate::Error>>,
    pub(crate) custody: std::sync::Arc<crate::execution_lease::ExecutionLease>,
}

pub(crate) struct InputHead {
    pub revision:i64,
    head:history::Head,
}
impl InputHead {
    pub(crate) fn read(db:&rusqlite::Connection,id:&str)->Result<Option<Self>,crate::Error> {
        let Some((revision,mut head))=history::read_head(db,id)? else {return Ok(None)};
        if head.header["type"]!="session" {
            return Err(crate::Error::Custody("history header/session identity mismatch".into()));
        }
        migrate_to_current_version(std::slice::from_mut(&mut head.header));
        Ok(Some(Self {revision,head}))
    }
}

fn message_entry(id:&str,parent:Option<&str>,message:Value)->Value {
    let mut entry=json!({"type":"message","id":id,"parentId":parent,"timestamp":iso_now()});
    entry["message"]=message;
    entry
}

#[derive(Clone)]
pub struct Session {
    storage: Option<StorageBinding>,
    pub path: PathBuf,
    pub cwd: String,
    file_entries: Vec<Value>,
    by_id: HashMap<String, usize>,
    leaf_id: Option<String>,
    labels_by_id: HashMap<String, String>,
    label_timestamps_by_id: HashMap<String, String>,
}

pub fn parse_session_entries(content: &str) -> Vec<Value> {
    let mut entries = Vec::new();
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(entry) = serde_json::from_str::<Value>(line) {
            entries.push(entry);
        }
    }
    entries
}

fn generate_id(by_id: &HashSet<String>) -> String {
    for _ in 0..100 {
        let full = uuid::Uuid::new_v4().simple().to_string();
        let id = full[..8].to_string();
        if !by_id.contains(&id) {
            return id;
        }
    }
    uuid::Uuid::new_v4().to_string()
}

fn migrate_v1_to_v2(entries: &mut [Value]) {
    let mut ids = HashSet::new();
    let mut prev_id: Option<String> = None;
    for i in 0..entries.len() {
        if entries[i].get("type").and_then(|x| x.as_str()) == Some("session") {
            entries[i]["version"] = json!(2);
            continue;
        }
        let id = generate_id(&ids);
        ids.insert(id.clone());
        entries[i]["id"] = json!(id.clone());
        entries[i]["parentId"] = json!(prev_id);
        prev_id = Some(id);
        if entries[i].get("type").and_then(|x| x.as_str()) == Some("compaction") {
            if let Some(idx) = entries[i]
                .get("firstKeptEntryIndex")
                .and_then(|x| x.as_u64())
                .map(|n| n as usize)
            {
                let kept_id = entries.get(idx).and_then(|target| {
                    if target.get("type").and_then(|x| x.as_str()) == Some("session") {
                        None
                    } else {
                        target.get("id").cloned()
                    }
                });
                if let Some(tid) = kept_id {
                    entries[i]["firstKeptEntryId"] = tid;
                }
                if let Some(obj) = entries[i].as_object_mut() {
                    obj.remove("firstKeptEntryIndex");
                }
            }
        }
    }
}

fn migrate_v2_to_v3(entries: &mut [Value]) {
    for entry in entries.iter_mut() {
        if entry.get("type").and_then(|x| x.as_str()) == Some("session") {
            entry["version"] = json!(3);
            continue;
        }
        if entry.get("type").and_then(|x| x.as_str()) == Some("message")
            && entry.pointer("/message/role").and_then(|x| x.as_str()) == Some("hookMessage")
        {
            entry["message"]["role"] = json!("custom");
        }
    }
}

pub fn migrate_to_current_version(entries: &mut [Value]) -> bool {
    let version = entries
        .iter()
        .find(|e| e.get("type").and_then(|x| x.as_str()) == Some("session"))
        .and_then(|e| e.get("version").and_then(|x| x.as_u64()))
        .unwrap_or(1) as u32;
    if version >= CURRENT_SESSION_VERSION {
        return false;
    }
    if version < 2 {
        migrate_v1_to_v2(entries);
    }
    if version < 3 {
        migrate_v2_to_v3(entries);
    }
    true
}

impl Session {
    pub(crate) fn record_nonexecution(root:&Path, session:&str, journal:&mut crate::journal::Journal,
        operation:&str, call:&str, tool:&str, outcome:&Value)->Result<(),crate::Error> {
        use crate::Error;
        if fs::canonicalize(journal.database_path()?)?!=fs::canonicalize(crate::tape::path(root))? {
            return Err(Error::Custody("recovery history database mismatch".into()));
        }
        if let Some(request)=journal.human_bash_plan(operation,call)? {
            return Self::record_human_bash_nonexecution(root,session,journal,operation,call,&request,outcome);
        }
        let (revision,head)=history::head(root,session)?.ok_or_else(||Error::Custody("pending plan history missing".into()))?;
        let entry_id=uuid::Uuid::new_v4().to_string();
        let entry=json!({"type":"message","id":entry_id,"parentId":head.leaf_id,"timestamp":iso_now(),
            "message":{"role":"toolResult","toolCallId":call,"toolName":tool,"content":outcome["content"],
                "status":"cancelled","exitCode":outcome["exitCode"],"isError":true,"timestamp":iso_now()}});
        let receipt=journal.settle_with_history(operation,call,outcome,session,|tx| {
            let revision=history::save_in(tx,session,Some(revision),&head.header,&[entry],Some(&entry_id))?;
            Ok((revision,entry_id))
        })?;
        if let Err(e)=history::project(root,session,&jsonl_path(&root.join("sessions"),session)) {
            projection_failed(session,receipt.revision,"nonexecution",&e);
        }
        Ok(())
    }
    pub(crate) fn close_unknown_effects(root:&Path,session:&str,journal:&mut crate::journal::Journal)->Result<(),crate::Error> {
        let content=json!([{"type":"text","text":"This tool's turn ended before its result was known. What it did is not known, and it was not run again."}]);
        let details=json!({"outcomeUnknown":true});
        for (operation,call,tool) in journal.unknown_effects(session)? {
            let outcome=json!({"status":"failed","exitCode":null,"content":content,"details":details});
            let tool=if journal.human_bash_plan(&operation,&call)?.is_some() {None} else {tool};
            let place=match tool {
                Some(tool)=>history::head(root,session)?.map(|head|(tool,head)),
                None=>None,
            };
            let Some((tool,(revision,head)))=place else {
                journal.close_unknown_effect(&operation,&call,&outcome,session,None::<fn(&rusqlite::Transaction<'_>)->Result<(i64,String),crate::Error>>)?;
                continue;
            };
            let entry_id=uuid::Uuid::new_v4().to_string();
            let entry=json!({"type":"message","id":entry_id,"parentId":head.leaf_id,"timestamp":iso_now(),
                "message":{"role":"toolResult","toolCallId":call,"toolName":tool,"content":outcome["content"],
                    "details":details,"status":"failed","exitCode":null,"isError":true,"timestamp":iso_now()}});
            let revision_written=journal.close_unknown_effect(&operation,&call,&outcome,session,Some(|tx:&rusqlite::Transaction<'_>| {
                let revision=history::save_in(tx,session,Some(revision),&head.header,&[entry],Some(&entry_id))?;
                Ok((revision,entry_id))
            }))?;
            if let Err(e)=history::project(root,session,&jsonl_path(&root.join("sessions"),session)) {
                projection_failed(session,revision_written.unwrap_or_default(),"unknown outcome",&e);
            }
        }
        Ok(())
    }
    pub(crate) fn set_execution_cwd(&mut self,cwd:&Path)->Result<(),String> {
        let cwd=ox_native::canonicalize(cwd).map_err(|e|e.to_string())?;
        if !cwd.is_dir() { return Err("session cwd is not a directory".into()); }
        let next=cwd.display().to_string();
        let before=self.history_revision();
        let header=self.file_entries.first_mut().and_then(Value::as_object_mut)
            .ok_or("session header missing")?;
        let previous_header=header.insert("cwd".into(),Value::String(next.clone()));
        let previous_cwd=std::mem::replace(&mut self.cwd,next);
        let result=self.flush();
        if result.is_err() && self.history_revision()==before {
            self.cwd=previous_cwd;
            let header=self.file_entries.first_mut().and_then(Value::as_object_mut).unwrap();
            match previous_header {Some(value)=>{header.insert("cwd".into(),value);},None=>{header.remove("cwd");}}
        }
        result
    }
    pub(crate) fn canonical_cwd(root:&Path,id:&str) -> Result<Option<String>,crate::Error> {
        Self::canonical_cwd_in(&mut *history::open(root)?,id)
    }
    pub(crate) fn canonical_cwd_in(db:&mut rusqlite::Connection,id:&str) -> Result<Option<String>,crate::Error> {
        history::migrate_session(db,id)?;
        let Some((_,head))=history::read_head(db,id)? else { return Ok(None); };
        if head.header["id"]!=id { return Err(crate::Error::Custody("session cwd header identity mismatch".into())); }
        let cwd=head.header["cwd"].as_str().filter(|s|!s.is_empty())
            .ok_or_else(||crate::Error::Custody("canonical session cwd missing".into()))?;
        Ok(Some(cwd.into()))
    }
    pub fn history_page(root: &Path, id: &str, after: i64,
        limit: usize, byte_limit: usize) -> Result<Value, String> {
        let page = history::page(root, id, after, limit, byte_limit)
            .map_err(|e| e.to_string())?;
        serde_json::to_value(page).map_err(|e| e.to_string())
    }
    pub(crate) fn history_page_in(db:&mut rusqlite::Connection,id:&str,after:i64,limit:usize,offset:Option<u64>,lz4:bool)->Result<Value,crate::Error> {
        use base64::Engine;
        let tx = db.transaction()?;
        let page = history::page_tx(&tx, id, after, limit, HISTORY_PAGE_BYTES)?;
        let oversized = page.oversized;
        let mut result = serde_json::to_value(page)?;
        if let Some(seq) = oversized {
            let rowid = tx.query_row(
                "SELECT rowid FROM history_nodes WHERE session_id=?1 AND seq=?2",
                rusqlite::params![id, seq], |row| row.get(0),
            )?;
            let blob = tx.blob_open(rusqlite::DatabaseName::Main, "history_nodes", "payload", rowid, true)?;
            let start = offset.unwrap_or(0).min(blob.len() as u64) as usize;
            let mut bytes = vec![0; (blob.len() - start).min(HISTORY_PAGE_BYTES / 2)];
            blob.read_at_exact(&mut bytes, start)?;
            result["moreParts"] = Value::Bool(start + bytes.len() < blob.len());
            let packed = lz4.then(|| lz4_flex::block::compress(&bytes));
            let (field, part) = match packed {
                Some(block) if block.len() < bytes.len() => ("entryPartLz4", block),
                _ => ("entryPart", bytes),
            };
            result[field] = Value::String(base64::engine::general_purpose::STANDARD.encode(part));
        }
        Ok(result)
    }
    pub(crate) fn completion_message_in(tx:&rusqlite::Transaction<'_>,session:&str,id:&str,after:i64,limit:usize)->Option<Value> {
        let mut page=history::page_tx(tx,session,after,1,limit).ok()?;
        let mut entry=page.entries.pop()?;
        if entry["id"]!=id || entry["message"]["role"]!="assistant" {return None;}
        Some(entry["message"].take())
    }
    pub(crate) fn fork_at(root:&Path,id:&str,at:&str,before:bool)->Result<Option<(i64,Option<String>)>,crate::Error> {
        history::fork(root,id,at,before)
    }
    pub(crate) fn clone_history(root:&Path,id:&str,target:&str,head:Option<(&str,bool)>,share_cache:bool)->Result<Option<bool>,crate::Error> {
        let copied=history::ui::clone_session(root,id,target,head,share_cache)?;
        if copied.is_some() {history::interchange::write_files(root,target,"copied");}
        Ok(copied)
    }
    pub(crate) fn import_history(root:&Path,target:&str,path:&Path,cwd:Option<&str>,defaults:&Value)->Result<Value,crate::Error> {
        let imported=history::interchange::import(root,target,path,cwd,defaults)?;
        history::interchange::write_files(root,target,"imported");
        Ok(imported)
    }
    pub(crate) fn opened(root:&Path,named:&str,defaults:&Value)->Result<Option<String>,crate::Error> {
        history::interchange::opened(root,named,defaults)
    }
    pub(crate) fn take_over(root:&Path,defaults:&Value)->Result<String,crate::Error> {
        history::interchange::take_over(root,defaults)
    }
    pub(crate) fn label_history(root:&Path,id:&str,entry:&str,label:&str)->Result<Value,crate::Error> {
        let _lease=crate::execution_lease::ExecutionLease::acquire_admin(root,id)?;
        history::interchange::label(root,id,entry,label)
    }
    pub(crate) fn navigate_summary(root:&Path,id:&str,at:&str,provider:&str,model:&str,thinking:&str)->Result<Value,crate::Error> {
        let _lease=crate::execution_lease::ExecutionLease::acquire_admin(root,id)?;
        history::interchange::summarize(root,id,at,provider,model,thinking)
    }
    pub(crate) fn navigate_summary_leased(root:&Path,id:&str,at:&str,provider:&str,model:&str,thinking:&str)->Result<Value,crate::Error> {
        history::interchange::summarize(root,id,at,provider,model,thinking)
    }
    pub(crate) fn name_history(root:&Path,id:&str,name:&str)->Result<(),crate::Error> {
        let _lease=crate::execution_lease::ExecutionLease::acquire_admin(root,id)?;
        history::ui::name(root,id,name)?;
        history::interchange::write_files(root,id,"named");
        Ok(())
    }
    pub(crate) fn archive_history(root:&Path,id:&str,mark:&Value)->Result<(),crate::Error> {
        history::ui::archive(root,id,mark)?;
        history::interchange::write_files(root,id,"archived");
        Ok(())
    }
    pub(crate) fn rewind_history(root:&Path,id:&str,turn:Option<usize>)->Result<Value,crate::Error> {
        let _lease=crate::execution_lease::ExecutionLease::acquire_admin(root,id)?;
        history::ui::rewind(root,id,turn)
    }

    fn new_header(id: &str, cwd: &str, parent_session: Option<&str>) -> Value {
        let timestamp = iso_now();
        json!({
            "type": "session",
            "version": CURRENT_SESSION_VERSION,
            "id": id,
            "timestamp": timestamp,
            "cwd": cwd,
            "parentSession": parent_session,
        })
    }

    pub(crate) fn create_empty(db:&mut rusqlite::Connection,id:&str,metadata:&str,cwd:&str)->Result<(),crate::Error> {
        let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        crate::tape::save_snapshot_in(&tx,id,None,metadata,&[])?;
        history::save_in(&tx,id,None,&Self::new_header(id,cwd,None),&[],None)?;
        tx.commit()?;
        Ok(())
    }

    pub fn create(
        path: PathBuf,
        id: &str,
        cwd: &str,
        parent_session: Option<&str>,
    ) -> Result<Self, String> {
        let header = Self::new_header(id, cwd, parent_session);
        let mut session = Self {
            storage: None,
            path,
            cwd: cwd.to_string(),
            file_entries: vec![header],
            by_id: HashMap::new(),
            leaf_id: None,
            labels_by_id: HashMap::new(),
            label_timestamps_by_id: HashMap::new(),
        };
        session.rebuild_index();
        Ok(session)
    }

    pub fn open_existing_canonical(
        root: &Path,
        path: PathBuf,
        id: &str,
    ) -> Result<Option<Self>, String> {
        let Some((revision, head, entries)) = history::load(root, id).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        let mut session = Self::from_entries(path, id, entries)?;
        session.leaf_id = head.leaf_id;
        session.storage = Some(StorageBinding {
            root: root.into(),
            id: id.into(),
            revision: std::cell::Cell::new(Some(revision)),
            committed_len: std::cell::Cell::new(session.file_entries.len()),
            selected: false,
        });
        Ok(Some(session))
    }

    pub(crate) fn open_execution_canonical(root: &Path, path: PathBuf, id: &str)
        -> Result<Option<Self>, crate::Error> {
        let Some((revision,head,entries))=history::load_selected(root,id)? else {return Ok(None);};
        let mut session=Self::from_entries(path,id,entries).map_err(crate::Error::Custody)?;
        session.leaf_id=head.leaf_id;
        session.storage=Some(StorageBinding {root:root.into(),id:id.into(),
            revision:std::cell::Cell::new(Some(revision)),
            committed_len:std::cell::Cell::new(session.file_entries.len()),selected:true});
        Ok(Some(session))
    }

    pub(crate) fn open_execution_head(root: &Path, path: PathBuf, id: &str)
        -> Result<Option<Self>, crate::Error> {
        let Some(mut session)=Self::open_head(root,path,id)? else {return Ok(None);};
        if let Some(storage)=session.storage.as_mut() {storage.selected=true;}
        Ok(Some(session))
    }

    pub(crate) fn execution_chats(root: &Path, path: PathBuf, id: &str, views: &mut crate::history_range::Views)
        -> Result<Option<Vec<crate::ChatMsg>>, crate::Error> {
        Ok(Self::execution_chats_at(root,path,id,views)?.map(|(_,chats)|chats))
    }
    pub(crate) fn execution_chats_at(root:&Path,path:PathBuf,id:&str,views:&mut crate::history_range::Views)
        ->Result<Option<(i64,Vec<crate::ChatMsg>)>,crate::Error> {
        let mut db = history::open(root)?;
        history::migrate_session(&mut db, id)?;
        let tx = db.transaction()?;
        let view=&mut views.execution;
        view.observe(&tx);
        let borrowed=views.model.usable_for_execution(view);
        let prefix=if borrowed {&views.model} else {&*view};
        if prefix.ready() {
            if let Some((revision, head)) = history::read_head(&tx, id)? {
                let boundary = crate::history_range::Head { revision, count: head.count, leaf: head.leaf_id };
                let delta=prefix.delta(&tx,id,&boundary,|raw,key,parent,kind| {
                    let value:Value=serde_json::from_slice(raw)?;
                    if value["id"].as_str()!=Some(key) || value["parentId"].as_str()!=parent || value["type"].as_str()!=Some(kind) {
                        return Ok(None);
                    }
                    Ok(Some(context_entry_to_chat(&value).map(crate::execution_chat)))
                });
                if let Some((cursor, added, mut chats)) = delta.ok().flatten()
                    .and_then(|(cursor, added)| Some((cursor, added, prefix.chats(&tx, id)?))) {
                    drop(tx);
                    if borrowed {
                        chats.extend(added.into_iter().flatten());
                        if view.ready() {view.clear();}
                        view.snapshot=views.model.snapshot;
                        view.borrowed_len=Some(chats.len());
                        return Ok(Some((revision,chats)));
                    }
                    view.updating();
                    for chat in added.into_iter().flatten() {
                        view.remember_chat(&chat);
                        chats.push(chat);
                    }
                    view.finish(cursor);
                    return Ok(Some((revision,chats)));
                }
            }
        }
        view.clear();
        let Some((revision,head,entries,complete)) = history::load_selected_in(&tx, id)? else {return Ok(None);};
        drop(tx);
        let mut session = Self::from_entries(path, id, entries).map_err(crate::Error::Custody)?;
        session.leaf_id = head.leaf_id.clone();
        let chats = crate::history_chats(&session);
        if complete && session.leaf_id.as_ref().is_none_or(|leaf| session.by_id.contains_key(leaf)) {
            for chat in &chats { view.remember_chat(chat); }
            view.finish(crate::history_range::Cursor {count:head.count,leaf:head.leaf_id});
        }
        Ok(Some((revision,chats)))
    }

    pub(crate) fn open_head(root: &Path, path: PathBuf, id: &str) -> Result<Option<Self>, crate::Error> {
        let Some((revision,head))=history::head(root,id)? else {return Ok(None);};
        let mut session=Self::from_entries(path,id,vec![head.header]).map_err(crate::Error::Custody)?;
        session.leaf_id=head.leaf_id;
        session.storage=Some(StorageBinding {root:root.into(),id:id.into(),
            revision:std::cell::Cell::new(Some(revision)),
            committed_len:std::cell::Cell::new(session.file_entries.len()),selected:false});
        Ok(Some(session))
    }

    pub fn open_canonical(
        root: &Path,
        path: PathBuf,
        id: &str,
        cwd: &str,
        seed: &[Value],
    ) -> Result<Self, String> {
        Self::open_canonical_typed(root,path,id,cwd,seed).map_err(|e|e.to_string())
    }

    pub(crate) fn open_canonical_typed(root:&Path,path:PathBuf,id:&str,cwd:&str,seed:&[Value])->Result<Self,crate::Error> {
        Self::open_canonical_seeded(root,path,id,cwd,seed.iter().cloned())
    }

    pub(crate) fn open_canonical_seeded(root:&Path,path:PathBuf,id:&str,cwd:&str,seed:impl IntoIterator<Item=Value>)->Result<Self,crate::Error> {
        use crate::Error;
        if let Some(session) = Self::open_existing_canonical(root, path.clone(), id).map_err(Error::Custody)? {
            return Ok(session);
        }
        let mut session = if path.is_file() {
            let entries=crate::bounded_json::read_lines(fs::File::open(&path)?)
                .map_err(|error|Error::Custody(format!("invalid legacy history: {error}")))?;
            Self::from_entries(path.clone(), id, entries).map_err(Error::Custody)?
        } else {
            let mut session = Self::create(path.clone(), id, cwd, None).map_err(Error::Custody)?;
            for message in seed {
                session.append_message(message);
            }
            session
        };
        let binding = StorageBinding {
            root: root.into(),
            id: id.into(),
            revision: std::cell::Cell::new(None),
            committed_len: std::cell::Cell::new(session.file_entries.len()),
            selected: false,
        };
        match history::save(root,id,None,session.get_header().ok_or_else(||Error::Custody("history header missing".into()))?,
            &session.file_entries[1..],session.leaf_id.as_deref()) {
            Ok(revision) => binding.revision.set(Some(revision)),
            Err(crate::Error::Conflict(_)) => {
                return Self::open_existing_canonical(root, path, id).map_err(Error::Custody)?
                    .ok_or_else(|| Error::Custody("winning history missing".into()))
            }
            Err(e) => return Err(e),
        }
        session.storage = Some(binding);
        Ok(session)
    }

    fn from_entries(path: PathBuf, id: &str, mut entries: Vec<Value>) -> Result<Self, String> {
        if entries
            .first()
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str)
            != Some("session")
            || entries
                .first()
                .and_then(|v| v.get("id"))
                .and_then(Value::as_str)
                != Some(id)
        {
            return Err("history header/session identity mismatch".into());
        }
        let mut ids = HashSet::new();
        for entry in entries.iter().skip(1) {
            if let Some(id) = entry.get("id").and_then(Value::as_str) {
                if !ids.insert(id) {
                    return Err("duplicate history entry ID".into());
                }
            }
        }
        migrate_to_current_version(&mut entries);
        let cwd = entries[0].get("cwd").and_then(Value::as_str).unwrap_or("");
        let mut session = Self::create(path, id, cwd, None)?;
        session.file_entries = entries;
        session.rebuild_index();
        Ok(session)
    }

    fn rebuild_index(&mut self) {
        self.by_id.clear();
        self.labels_by_id.clear();
        self.label_timestamps_by_id.clear();
        let mut last_id = None;
        for (i, entry) in self.file_entries.iter().enumerate() {
            if entry.get("type").and_then(|x| x.as_str()) == Some("session") {
                continue;
            }
            if let Some(id) = entry.get("id").and_then(|x| x.as_str()) {
                self.by_id.insert(id.to_string(), i);
                last_id = Some(id.to_string());
            }
            if entry.get("type").and_then(|x| x.as_str()) == Some("label") {
                if let (Some(target), Some(label)) = (
                    entry.get("targetId").and_then(|x| x.as_str()),
                    entry.get("label").and_then(|x| x.as_str()),
                ) {
                    if !label.is_empty() {
                        self.labels_by_id
                            .insert(target.to_string(), label.to_string());
                        if let Some(ts) = entry.get("timestamp").and_then(|x| x.as_str()) {
                            self.label_timestamps_by_id
                                .insert(target.to_string(), ts.to_string());
                        }
                    } else {
                        self.labels_by_id.remove(target);
                        self.label_timestamps_by_id.remove(target);
                    }
                }
            }
        }
        self.leaf_id = last_id;
    }

    pub fn get_header(&self) -> Option<&Value> {
        self.file_entries
            .iter()
            .find(|e| e.get("type").and_then(|x| x.as_str()) == Some("session"))
    }

    pub fn get_entries(&self) -> Vec<Value> {
        self.file_entries
            .iter()
            .filter(|e| e.get("type").and_then(|x| x.as_str()) != Some("session"))
            .cloned()
            .collect()
    }

    pub(crate) fn restore_fork_selection(&self, env: &mut crate::Envelope) {
        if let Some((provider, model, thinking)) = history::selection::at(&self.file_entries) {
            env.provider = Some(provider.to_owned());
            env.model = model.to_owned();
            env.thinking = thinking;
        }
    }

    pub fn get_leaf_id(&self) -> Option<String> {
        self.leaf_id.clone()
    }

    pub fn history_revision(&self) -> Option<i64> {
        self.storage.as_ref().and_then(|s| s.revision.get())
    }

    pub fn get_entry(&self, id: &str) -> Option<&Value> {
        self.by_id.get(id).and_then(|i| self.file_entries.get(*i))
    }

    pub(crate) fn into_appended_message(mut self) -> (PathBuf, Value) {
        let entry=self.file_entries.last_mut().expect("assistant message appended");
        (self.path,entry["message"].take())
    }

    fn next_id(&self) -> String {
        if self.storage.is_some() { return uuid::Uuid::new_v4().to_string(); }
        generate_id(&self.by_id.keys().cloned().collect())
    }

    fn push_entry(&mut self, entry: Value) -> String {
        let id = entry
            .get("id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        self.file_entries.push(entry);
        self.by_id.insert(id.clone(), self.file_entries.len() - 1);
        self.leaf_id = Some(id.clone());
        id
    }

    pub fn append_message(&mut self, message: Value) -> String {
        let id = self.next_id();
        let entry=message_entry(&id,self.leaf_id.as_deref(),message);
        self.push_entry(entry)
    }

    pub fn replace_active_context(&mut self, messages: &[Value]) {
        let id = self.next_id();
        self.push_entry(
            json!({"type":"context_reset","id":id,"parentId":Value::Null,"timestamp":iso_now()}),
        );
        for message in messages {
            self.append_message(message.clone());
        }
    }

    pub fn discard_last_assistant(&mut self) -> bool {
        let Some(leaf) = self
            .leaf_id
            .as_ref()
            .and_then(|id| self.get_entry(id))
            .cloned()
        else {
            return false;
        };
        if leaf.pointer("/message/role").and_then(Value::as_str) != Some("assistant") {
            return false;
        }
        let id = self.next_id();
        self.push_entry(json!({"type":"attempt_discarded","id":id,
            "parentId":leaf.get("parentId"),"discardedEntryId":leaf.get("id"),"timestamp":iso_now()}));
        true
    }

    pub(crate) fn append_hook_text(&mut self, event: &str, text: &str) -> String {
        let id = self.next_id();
        let entry = json!({"type":"custom_message","customType":"hook","id":id,"parentId":self.leaf_id,
            "timestamp":iso_now(),"content":text,"display":false,"details":{"event":event}});
        self.push_entry(entry)
    }

    pub(crate) fn refuse_last_prompt(&mut self, reason: &str) {
        let Some(prompt) = self.context_entry_refs().into_iter().rev()
            .find(|entry| entry["message"]["role"] == "user").cloned() else { return };
        let id = self.next_id();
        self.push_entry(json!({"type":"prompt_refused","id":id,"parentId":prompt["parentId"],
            "refusedEntryId":prompt["id"],"reason":reason,"timestamp":iso_now()}));
    }

    pub(crate) fn start_owed(&self) -> Option<&'static str> {
        let entries = self.context_entry_refs();
        if entries.iter().any(|entry| entry["type"] == "custom_message" && entry["details"]["event"] == "SessionStart") {
            return None;
        }
        if entries.iter().any(|entry| entry["type"] == "compaction") {
            return Some("compact");
        }
        let messages = entries.iter().filter(|entry| entry["message"]["role"] == "user").count();
        Some(if messages > 1 { "resume" } else { "startup" })
    }

    pub fn context_entry_ids(&self) -> Vec<String> {
        self.context_entry_refs()
            .into_iter()
            .filter(|entry|context_entry_has_chat(entry))
            .map(|entry| {
                entry
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            })
            .collect()
    }

    pub(crate) fn context_entry_refs(&self) -> Vec<&Value> {
        context_entry_refs(self.file_entries.iter().filter(|e|e["type"]!="session"),self.leaf_id.as_deref())
    }

    pub(crate) fn context_chats(&self) -> impl Iterator<Item=ContextChat> + '_ {
        self.context_entry_refs().into_iter().filter_map(context_entry_to_chat)
    }

    pub(crate) fn context_stats(root:&Path,id:&str)->Result<Option<history::ContextStats>,crate::Error> {
        history::context_stats(root,id)
    }
    pub(crate) fn first_user_text(root:&Path,id:&str)->Result<Option<String>,crate::Error> {
        history::first_user_text(root,id)
    }
    pub(crate) fn last_assistant(root:&Path,id:&str)->Result<Option<Option<String>>,crate::Error> {
        history::last_assistant(root,id)
    }

    pub(crate) fn entries_envelope(root:&Path,id:&str,since:Option<&str>)->Result<Option<Value>,crate::Error> {
        history::entries_envelope(root,id,since)
    }
    pub(crate) fn write_export_html(root:&Path,id:&str,out:&mut dyn std::io::Write)->Result<(),crate::Error> {
        history::write_export_html(root,id,out)
    }
    pub(crate) fn active_entries(root:&Path,id:&str)->Result<Option<(Value,Vec<Value>)>,crate::Error> {
        history::active_entries(root,id)
    }
    pub(crate) fn commit_control_metadata(root:&Path,id:&str,metadata:&str,entry:Value)->Result<Option<(i64,i64)>,crate::Error> {
        history::commit_control_metadata(root,id,metadata,entry)
    }
    pub(crate) fn project_canonical(root:&Path,id:&str)->Result<(),crate::Error> {
        history::project(root,id,&jsonl_path(&root.join("sessions"),id))
    }

    pub(crate) fn messages_envelope(root:&Path,id:&str,fork_candidates:bool)->Result<Option<Value>,crate::Error> {
        let Some((_,mut envelope))=history::whole_entries(root,id,None)? else {return Ok(None);};
        let Value::Array(entries)=envelope["entries"].take() else {return Err(crate::Error::Custody("invalid bounded entries".into()));};
        let mut messages=Vec::new();
        for mut entry in entries {
            if entry["type"]!="message" {continue;}
            if fork_candidates {
                if entry["message"]["role"]!="user" {continue;}
                let Some(id)=entry["id"].as_str() else {continue;};
                messages.push(json!({"entryId":id,"text":message_text(&entry["message"])}));
            } else if let Some(message)=entry.get_mut("message") {
                messages.push(message.take());
            }
        }
        Ok(Some(json!({"messages":messages})))
    }

    pub(crate) fn tree_envelope(root:&Path,id:&str)->Result<Option<Value>,crate::Error> {
        use crate::Error;
        let Some((header,mut envelope))=history::whole_entries(root,id,None)? else {return Ok(None);};
        let Value::Array(mut entries)=envelope["entries"].take() else {return Err(Error::Custody("invalid bounded entries".into()));};
        let positions:HashMap<&str,usize>=entries.iter().enumerate().filter_map(|(n,e)|e["id"].as_str().map(|id|(id,n))).collect();
        for (n,entry) in entries.iter().enumerate() {
            if entry["parentId"].as_str().and_then(|id|positions.get(id)).is_some_and(|parent|*parent>=n) {
                return Err(Error::Custody("tree has a cyclic or forward edge".into()));
            }
        }
        drop(positions);
        entries.insert(0,header);
        let mut view=Self::from_entries(PathBuf::new(),id,entries).map_err(Error::Custody)?;
        view.leaf_id=envelope["leafId"].as_str().map(str::to_owned);
        Ok(Some(view.get_tree()))
    }

    pub fn append_compaction(
        &mut self,
        summary: &str,
        first_kept_entry_id: &str,
        tokens_before: usize,
    ) -> String {
        let id = self.next_id();
        let entry = json!({
            "type": "compaction",
            "id": id,
            "parentId": self.leaf_id,
            "timestamp": iso_now(),
            "summary": summary,
            "firstKeptEntryId": first_kept_entry_id,
            "tokensBefore": tokens_before,
        });
        self.push_entry(entry)
    }

    pub fn append_thinking_level_change(&mut self, thinking_level: &str) -> String {
        let id = self.next_id();
        let entry = json!({
            "type": "thinking_level_change",
            "id": id,
            "parentId": self.leaf_id,
            "timestamp": iso_now(),
            "thinkingLevel": thinking_level,
        });
        self.push_entry(entry)
    }

    pub fn append_model_change(&mut self, provider: &str, model_id: &str) -> String {
        let id = self.next_id();
        let entry = json!({
            "type": "model_change",
            "id": id,
            "parentId": self.leaf_id,
            "timestamp": iso_now(),
            "provider": provider,
            "modelId": model_id,
        });
        self.push_entry(entry)
    }

    #[allow(dead_code)]
    pub fn append_label(&mut self, target_id: &str, label: Option<&str>) -> Result<String, String> {
        if !self.by_id.contains_key(target_id) {
            return Err(format!("Entry {target_id} not found"));
        }
        let id = self.next_id();
        let label_val = label.unwrap_or("");
        let ts = iso_now();
        let entry = json!({
            "type": "label",
            "id": id,
            "parentId": self.leaf_id,
            "timestamp": ts,
            "targetId": target_id,
            "label": label,
        });
        self.push_entry(entry);
        if !label_val.is_empty() {
            self.labels_by_id
                .insert(target_id.to_string(), label_val.to_string());
            self.label_timestamps_by_id
                .insert(target_id.to_string(), ts);
        } else {
            self.labels_by_id.remove(target_id);
            self.label_timestamps_by_id.remove(target_id);
        }
        Ok(id)
    }

    pub fn get_branch(&self, from_id: &str) -> Vec<Value> {
        let mut path = Vec::new();
        let mut current = self.get_entry(from_id).cloned();
        while let Some(entry) = current {
            let parent = entry
                .get("parentId")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string());
            path.push(entry);
            current = parent.and_then(|p| self.get_entry(&p).cloned());
        }
        path.reverse();
        path
    }

    pub fn get_tree(&self) -> Value {
        let entries = self.get_entries();
        let mut child_ids: HashMap<String, Vec<String>> = HashMap::new();
        let mut by_id: HashMap<String, Value> = HashMap::new();
        let mut roots: Vec<String> = Vec::new();
        for entry in &entries {
            let Some(id) = entry.get("id").and_then(|x| x.as_str()) else {
                continue;
            };
            by_id.insert(id.to_string(), entry.clone());
            child_ids.entry(id.to_string()).or_default();
        }
        for entry in &entries {
            let Some(id) = entry.get("id").and_then(|x| x.as_str()) else {
                continue;
            };
            let parent_id = entry.get("parentId").and_then(|x| x.as_str());
            if parent_id.is_none() || parent_id == Some(id) {
                roots.push(id.to_string());
            } else if let Some(pid) = parent_id {
                if by_id.contains_key(pid) {
                    child_ids
                        .entry(pid.to_string())
                        .or_default()
                        .push(id.to_string());
                } else {
                    roots.push(id.to_string());
                }
            }
        }
        for children in child_ids.values_mut() {
            children.sort_by(|a, b| {
                let ta = by_id
                    .get(a)
                    .and_then(|e| e.get("timestamp").and_then(|x| x.as_str()))
                    .unwrap_or("");
                let tb = by_id
                    .get(b)
                    .and_then(|e| e.get("timestamp").and_then(|x| x.as_str()))
                    .unwrap_or("");
                ta.cmp(tb)
            });
        }
        fn node_of(
            id: &str,
            by_id: &HashMap<String, Value>,
            child_ids: &HashMap<String, Vec<String>>,
            labels: &HashMap<String, String>,
            label_ts: &HashMap<String, String>,
        ) -> Value {
            let children: Vec<Value> = child_ids
                .get(id)
                .into_iter()
                .flatten()
                .map(|cid| node_of(cid, by_id, child_ids, labels, label_ts))
                .collect();
            json!({
                "entry": by_id.get(id),
                "children": children,
                "label": labels.get(id),
                "labelTimestamp": label_ts.get(id),
            })
        }
        let tree: Vec<Value> = roots
            .iter()
            .map(|id| {
                node_of(
                    id,
                    &by_id,
                    &child_ids,
                    &self.labels_by_id,
                    &self.label_timestamps_by_id,
                )
            })
            .collect();
        json!({
            "tree": tree,
            "leafId": self.leaf_id,
        })
    }

    pub fn create_branched_session(
        &self,
        leaf_id: &str,
        new_path: PathBuf,
        new_id: &str,
    ) -> Result<Session, String> {
        let mut path = self.get_branch(leaf_id);
        if path.is_empty() {
            return Err(format!("Entry {leaf_id} not found"));
        }
        if let Some(source) = &self.storage {
            let db = history::open(&source.root).map_err(|err| err.to_string())?;
            history::selection::recover(&db, &source.id, &mut path);
        }
        let mut path_without_labels = Vec::new();
        let mut path_parent_id: Option<String> = None;
        for entry in &path {
            if entry.get("type").and_then(|x| x.as_str()) == Some("label") {
                continue;
            }
            let mut cloned = entry.clone();
            cloned["parentId"] = json!(path_parent_id);
            path_parent_id = cloned
                .get("id")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string());
            path_without_labels.push(cloned);
        }
        let timestamp = iso_now();
        let header = json!({
            "type": "session",
            "version": CURRENT_SESSION_VERSION,
            "id": new_id,
            "timestamp": timestamp,
            "cwd": self.cwd,
            "parentSession": self.path.display().to_string(),
        });
        let mut path_entry_ids: HashSet<String> = path_without_labels
            .iter()
            .filter_map(|e| e.get("id").and_then(|x| x.as_str()).map(|s| s.to_string()))
            .collect();
        let mut labels_to_write: Vec<(String, String, String)> = Vec::new();
        for (target_id, label) in &self.labels_by_id {
            if path_entry_ids.contains(target_id) {
                let ts = self
                    .label_timestamps_by_id
                    .get(target_id)
                    .cloned()
                    .unwrap_or_else(iso_now);
                labels_to_write.push((target_id.clone(), label.clone(), ts));
            }
        }
        let mut parent_id = path_without_labels
            .last()
            .and_then(|e| e.get("id").and_then(|x| x.as_str()).map(|s| s.to_string()));
        let mut label_entries = Vec::new();
        for (target_id, label, label_ts) in labels_to_write {
            let id = generate_id(&path_entry_ids);
            path_entry_ids.insert(id.clone());
            let entry = json!({
                "type": "label",
                "id": id,
                "parentId": parent_id,
                "timestamp": label_ts,
                "targetId": target_id,
                "label": label,
            });
            parent_id = Some(id);
            label_entries.push(entry);
        }
        let mut file_entries = vec![header];
        file_entries.extend(path_without_labels);
        file_entries.extend(label_entries);
        let mut session = Session {
            storage: self.storage.as_ref().map(|s| StorageBinding {
                root: s.root.clone(),
                id: new_id.into(),
                revision: std::cell::Cell::new(None),
                committed_len: std::cell::Cell::new(1),
                selected: false,
            }),
            path: new_path,
            cwd: self.cwd.clone(),
            file_entries,
            by_id: HashMap::new(),
            leaf_id: None,
            labels_by_id: HashMap::new(),
            label_timestamps_by_id: HashMap::new(),
        };
        session.rebuild_index();
        session.flush()?;
        Ok(session)
    }

    pub(crate) fn flush_with_snapshot_revision(&self)->Result<(),String> {
        if self.storage.is_none() {return Err("compaction requires canonical storage".into());}
        self.flush()
    }

    pub fn flush(&self) -> Result<(), String> {
        let revision = if let Some(storage) = &self.storage {
            let revision = history::save(
                &storage.root,
                &storage.id,
                storage.revision.get(),
                self.get_header().ok_or("history header missing")?,
                &self.file_entries[storage.committed_len.get()..],
                self.leaf_id.as_deref(),
            )
            .map_err(|e| e.to_string())?;
            storage.revision.set(Some(revision));
            storage.committed_len.set(self.file_entries.len());
            Some(revision)
        } else {
            None
        };
        match (self.project(), revision) {
            (Err(e), Some(revision)) => {
                self.project_failed(revision, "history", &e);
                Ok(())
            }
            (result, _) => result,
        }
    }

    pub(crate) fn write_in(&self, tx: &rusqlite::Transaction<'_>) -> Result<i64, crate::Error> {
        let storage = self
            .storage
            .as_ref()
            .ok_or_else(|| crate::Error::Custody("history is not canonical".into()))?;
        let path = tx
            .path()
            .ok_or_else(|| crate::Error::Custody("transaction has no database".into()))?;
        let database=crate::tape::path(&storage.root);
        if Path::new(path)!=database && fs::canonicalize(path)? != fs::canonicalize(database)? {
            return Err(crate::Error::Custody(
                "completion history database mismatch".into(),
            ));
        }
        history::save_in(
            tx,
            &storage.id,
            storage.revision.get(),
            self.get_header().ok_or_else(||crate::Error::Custody("history header missing".into()))?,
            &self.file_entries[storage.committed_len.get()..],
            self.leaf_id.as_deref(),
        )
    }

    pub(crate) fn confirm_and_project(
        &self,
        revision: i64,
        cursor: Option<&mut Option<FileCursor>>,
    ) -> Result<bool, String> {
        let storage = self.storage.as_ref().ok_or("history is not canonical")?;
        if let Err(e) = history::project_with_cursor(&storage.root, &storage.id, &self.path, cursor) {
            projection_failed(&storage.id, revision, "completion", &e);
            return Ok(false);
        }
        Ok(true)
    }

    fn project_after_commit(&self, revision: i64, what: &str) {
        if let Err(e) = self.project() {
            self.project_failed(revision, what, &e);
        }
    }
    fn project_failed(&self, revision: i64, what: &str, error: &dyn std::fmt::Display) {
        projection_failed(self.storage.as_ref().map_or("", |storage| storage.id.as_str()), revision, what, error);
    }

    fn project(&self) -> Result<(), String> {
        if let Some(storage) = &self.storage {
            if let Some(publisher)=crate::completion::FilePublisher::current(&storage.id) {
                publisher.schedule(None,false,None);
                return Ok(());
            }
            return history::project(&storage.root, &storage.id, &self.path)
                .map_err(|e| e.to_string());
        }
        crate::atomic_file::replace(&self.path, |f| {
            for entry in &self.file_entries {
                serde_json::to_writer(&mut *f, entry)?;
                f.write_all(b"\n")?;
            }
            Ok(())
        })
        .map_err(|e| e.to_string())
    }

    pub(crate) fn write_input_in(tx:&rusqlite::Transaction<'_>,session:&str,head:InputHead,input:&crate::ChatMsg,
        selection:Value,inputs:&[crate::journal::AdmissionRef])->Result<(i64,String),crate::Error> {
        let mut message=crate::chat_value(input);
        history::selection::record(&mut message,selection);
        let mut origins=Vec::new();
        let mut admission_inputs=Vec::new();
        for admitted in inputs {
            let raw:Option<String>=tx.prepare_cached("SELECT json_extract(payload,'$.prompt_origin') FROM admissions WHERE session_id=?1 AND id=?2")?
                .query_row(rusqlite::params![session,admitted.id],|row|row.get(0))?;
            if let Some(raw)=raw {
                let origin:ox_host_wire::host::PromptOrigin=serde_json::from_str(&raw)?;
                origins.push(serde_json::to_value(origin)?);
            }
            if inputs.len()>1 {
                let raw:String=tx.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",rusqlite::params![session,admitted.id],|row|row.get(0))?;
                let payload:Value=serde_json::from_str(&raw)?;
                admission_inputs.push(json!({"id":admitted.id,"text":payload["text"],"prompt_origin":payload["prompt_origin"],"images":payload.get("prompt_images").cloned().unwrap_or_else(||json!([]))}));
            }
        }
        if origins.len()==1 {message["prompt_origin"]=origins.remove(0);}
        else if !origins.is_empty() {message["prompt_origins"]=json!(origins);}
        if !admission_inputs.is_empty() {message["admission_inputs"]=json!(admission_inputs);}
        let entry=uuid::Uuid::new_v4().to_string();
        let row=message_entry(&entry,head.head.leaf_id.as_deref(),message);
        let count=history::next_count(head.head.count)?;
        history::append_node(tx,session,count,&row)?;
        let revision=history::finish_save(tx,session,Some(head.revision),&head.head.header,count,Some(&entry))?;
        Ok((revision,entry))
    }

    pub(crate) fn commit_input(
        root:&Path,
        session:&str,
        journal: &mut crate::journal::Journal,
        op: &str,
        input: &crate::ChatMsg,
        payload: Value,
        inputs: &[crate::journal::AdmissionRef],
        project_input: bool,
        cursor: Option<&mut Option<FileCursor>>,
        start: Option<&ox_host_wire::host::Work>,
        custody: InputCustody<'_>,
        before_commit: impl FnOnce(),
    ) -> Result<Option<(CommittedInput,i64,String)>, crate::Error> {
        use crate::Error;
        let mut written = None;
        let selection = json!({"provider":payload["provider"],"model":payload["model"],"thinking":payload["thinking"]});
        let registered=matches!(&custody,InputCustody::Root(_));
        let claimed = journal.claim_with_history(session, op, payload, inputs, custody, |tx| {
                    let head=InputHead::read(tx,session)?.ok_or_else(||Error::Custody("input history must be canonical".into()))?;
                    let (revision,entry_id)=Self::write_input_in(tx,session,head,input,selection,inputs)?;
                    written = Some((revision,entry_id.clone()));
                    Ok((revision, entry_id))
                }, |tx, custody| {
                    let segment=start.map(|work|crate::journal::Journal::start_segment_with_input(tx,work,op,&custody,registered)).transpose()?;
                    if matches!(segment,Some(Ok(_))) { before_commit(); }
                    Ok(CommittedInput {segment,custody})
                })?;
        let Some(claimed)=claimed else {return Ok(None)};
        let (revision,entry) = written
            .ok_or_else(|| Error::Custody("input committed without history revision".into()))?;
        if project_input {
            if let Err(error) = history::project_with_cursor(root,session,&jsonl_path(&root.join("sessions"),session),cursor) {
                projection_failed(session,revision,"input",&error);
            }
        }
        Ok(Some((claimed,revision,entry)))
    }

    pub(crate) fn commit_steer(
        &mut self,
        journal: &mut crate::journal::Journal,
        seq: i64,
        message: &Value,
    ) -> Result<i64, crate::Error> {
        use crate::Error;
        let storage = self
            .storage
            .clone()
            .ok_or_else(|| Error::Custody("steer history must be canonical".into()))?;
        let old_len = self.file_entries.len();
        let old_leaf = self.leaf_id.clone();
        let revision = match journal.deliver_steer(&storage.id, seq, |tx| {
            let mut message=message.clone();
            let raw:Option<String>=tx.query_row("SELECT prompt_origin FROM host_steers WHERE seq=?1 AND session_id=?2",rusqlite::params![seq,storage.id],|r|r.get(0))?;
            if let Some(raw)=raw {message["prompt_origin"]=serde_json::from_str(&raw)?;}
            self.append_message(message);
            self.write_in(tx)
        }) {
            Ok(revision) => revision,
            Err(error) => {
                self.file_entries.truncate(old_len);
                self.rebuild_index();
                self.leaf_id = old_leaf;
                return Err(error);
            }
        };
        let bound = self
            .storage
            .as_ref()
            .ok_or_else(|| Error::Custody("steer history lost its binding".into()))?;
        bound.revision.set(Some(revision));
        bound.committed_len.set(self.file_entries.len());
        self.project_after_commit(revision, "steer");
        Ok(revision)
    }

    pub fn commit_tool_result(
        &mut self,
        journal: &mut crate::journal::Journal,
        op: &str,
        call_id: &str,
        tool_name: &str,
        outcome: &Value,
    ) -> Result<crate::journal::HistoryReceipt, crate::Error> {
        self.commit_tool_result_with_checkpoint(journal,op,call_id,tool_name,outcome,None)
    }
    pub(crate) fn commit_tool_result_with_checkpoint(
        &mut self,journal:&mut crate::journal::Journal,op:&str,call_id:&str,tool_name:&str,
        outcome:&Value,checkpoint:Option<std::sync::Arc<ox_memory::Quota>>,
    )->Result<crate::journal::HistoryReceipt,crate::Error> {
        self.commit_tool_result_view(journal,op,call_id,tool_name,crate::tools::OutcomeView::Legacy(outcome),checkpoint)
    }
    pub(crate) fn commit_tool_result_view(
        &mut self,journal:&mut crate::journal::Journal,op:&str,call_id:&str,tool_name:&str,
        outcome:crate::tools::OutcomeView<'_>,checkpoint:Option<std::sync::Arc<ox_memory::Quota>>,
    )->Result<crate::journal::HistoryReceipt,crate::Error> {
        use crate::Error;
        let storage = self
            .storage
            .clone()
            .ok_or_else(|| Error::Custody("tool history must be canonical".into()))?;
        let status=outcome.status();
        let old_len = self.file_entries.len();
        let old_leaf = self.leaf_id.clone();
        let mut message = json!({"role":"toolResult","toolCallId":call_id,
            "toolName":tool_name,"content":outcome.content(),"status":status,
            "exitCode":outcome.exit_code(),"isError":status != Some("succeeded"),"timestamp":iso_now()});
        if let Some(details) = outcome.details() {
            message["details"] = details.clone();
        }
        if let Some(display)=outcome.display_output() {message["displayOutput"]=serde_json::to_value(display)?;}
        let entry_id = self.append_message(message);
        let result = journal.settle_with_history_view(op, call_id, outcome, &storage.id, checkpoint, |tx| {
                    let revision = self.write_in(tx)?;
                    Ok((revision, entry_id))
                });
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(e) => {
                self.file_entries.truncate(old_len);
                self.rebuild_index();
                self.leaf_id = old_leaf;
                return Err(e);
            }
        };
        if receipt.replayed {
            self.file_entries.truncate(old_len);
            self.rebuild_index();
            self.leaf_id = old_leaf;
            let committed_entry=history::entry(&storage.root,&storage.id,&receipt.entry_id)?;
            let refreshed = if storage.selected {
                Self::open_execution_canonical(&storage.root,self.path.clone(),&storage.id)?
            } else {
                Self::open_existing_canonical(&storage.root,self.path.clone(),&storage.id).map_err(Error::Custody)?
            }.ok_or_else(|| Error::Custody("committed history is missing".into()))?;
            let message = committed_entry.as_ref()
                .and_then(|e| e.get("message"))
                .ok_or_else(|| Error::Custody("linked history entry is missing".into()))?;
            if message["role"] != "toolResult"
                || message["isError"].as_bool() != Some(status != Some("succeeded"))
                || message["toolCallId"] != call_id
                || message["toolName"] != tool_name
                || !outcome.content().matches(&message["content"])
                || message["status"].as_str() != status
                || !outcome.exit_code().matches(&message["exitCode"])
                || !outcome.display_matches(message)
            {
                return Err(Error::Custody(
                    "linked history entry does not match effect receipt".into(),
                ));
            }
            *self = refreshed;
        } else {
            self.storage
                .as_ref()
                .unwrap()
                .revision
                .set(Some(receipt.revision));
            self.storage.as_ref().unwrap().committed_len.set(self.file_entries.len());
        }
        self.project_after_commit(receipt.revision, "effect");
        Ok(receipt)
    }

    pub fn user_fork_messages(&self) -> Value {
        let messages: Vec<Value> = self
            .get_entries()
            .into_iter()
            .filter(|e| {
                e.get("type").and_then(|x| x.as_str()) == Some("message")
                    && e.pointer("/message/role").and_then(|x| x.as_str()) == Some("user")
            })
            .filter_map(|e| {
                let id = e.get("id")?.as_str()?;
                let text = message_text(e.get("message")?);
                Some(json!({"entryId": id, "text": text}))
            })
            .collect();
        json!({"messages": messages})
    }

    pub fn session_data(&self) -> Value {
        json!({
            "header": self.get_header(),
            "entries": self.get_entries(),
            "leafId": self.leaf_id,
            "systemPrompt": Value::Null,
            "tools": Value::Null,
        })
    }

    pub fn message_values(&self) -> Vec<Value> {
        self.get_entries()
            .into_iter()
            .filter(|e| e.get("type").and_then(|x| x.as_str()) == Some("message"))
            .filter_map(|e| e.get("message").cloned())
            .collect()
    }

    #[allow(dead_code)]
    pub fn build_context_entries(&self) -> Vec<Value> {
        build_context_entries(&self.get_entries(), self.leaf_id.as_deref())
    }

    #[allow(dead_code)]
    pub fn build_session_context(&self) -> Value {
        build_session_context(&self.get_entries(), self.leaf_id.as_deref())
    }
}

pub fn build_session_path(entries: &[Value], leaf_id: Option<&str>) -> Vec<Value> {
    let mut index: HashMap<String, usize> = HashMap::new();
    for (i, e) in entries.iter().enumerate() {
        if let Some(id) = e.get("id").and_then(|x| x.as_str()) {
            index.insert(id.to_string(), i);
        }
    }
    let leaf_idx = leaf_id
        .and_then(|id| index.get(id).copied())
        .or_else(|| entries.len().checked_sub(1));
    let Some(mut idx) = leaf_idx else {
        return vec![];
    };
    let mut path = Vec::new();
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(idx) {
            break;
        }
        path.push(entries[idx].clone());
        let parent = entries[idx].get("parentId").and_then(|x| x.as_str());
        match parent.and_then(|p| index.get(p).copied()) {
            Some(p) => idx = p,
            None => break,
        }
    }
    path.reverse();
    path
}

pub fn build_context_entries(entries: &[Value], leaf_id: Option<&str>) -> Vec<Value> {
    context_entry_refs(entries.iter(),leaf_id).into_iter().cloned().collect()
}

fn context_entry_refs<'a>(entries:impl Iterator<Item=&'a Value>,leaf_id:Option<&str>)->Vec<&'a Value> {
    let entries:Vec<_>=entries.collect();
    let index:HashMap<&str,usize>=entries.iter().enumerate()
        .filter_map(|(i,e)|e["id"].as_str().map(|id|(id,i))).collect();
    let Some(mut current)=leaf_id.and_then(|id|index.get(id).copied())
        .or_else(||entries.len().checked_sub(1)) else {return vec![];};
    let mut path=Vec::new();let mut seen=HashSet::new();
    loop {
        if !seen.insert(current) {break;}
        let entry=entries[current];path.push(entry);
        let Some(parent)=entry["parentId"].as_str().and_then(|id|index.get(id).copied()) else {break;};
        current=parent;
    }
    path.reverse();
    let compaction = path
        .iter()
        .rev()
        .find(|e| e.get("type").and_then(|x| x.as_str()) == Some("compaction"))
        .copied();
    let Some(compaction) = compaction else {
        return path;
    };
    let compaction_id = compaction
        .get("id")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let Some(compaction_idx) = path
        .iter()
        .position(|e| e.get("id").and_then(|x| x.as_str()) == Some(compaction_id.as_str()))
    else {
        return path;
    };
    let first_kept = compaction
        .get("firstKeptEntryId")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string());
    let mut context = vec![compaction];
    let mut found = false;
    for entry in path.iter().take(compaction_idx) {
        if entry.get("id").and_then(|x| x.as_str()) == first_kept.as_deref() {
            found = true;
        }
        if found {
            context.push(*entry);
        }
    }
    context.extend(path.iter().skip(compaction_idx + 1).copied());
    context
}

fn context_entry_has_chat(entry:&Value)->bool {
    match entry["type"].as_str() {
        Some("compaction")=>true,
        Some("branch_summary")=>entry["summary"].as_str().is_some_and(|s|!s.is_empty()),
        Some("custom_message")=>!content_parts(&entry["content"]).0.is_empty(),
        Some("message")=>match entry["message"]["role"].as_str() {
            Some("assistant") if ox_wire::aborted::excluded_from_context(&entry["message"])=>false,
            Some("user"|"assistant"|"toolResult"|"tool"|"compactionSummary"|"branchSummary")=>true,
            Some("bashExecution")=>entry["message"]["excludeFromContext"].as_bool()!=Some(true),
            _=>false,
        },
        _=>false,
    }
}

pub fn session_entry_to_context_messages(entry: &Value) -> Vec<Value> {
    match entry.get("type").and_then(|x| x.as_str()) {
        Some("message") => {
            let mut msg = entry.get("message").cloned().unwrap_or(json!({}));
            if msg.get("content").is_none()
                || msg.get("content").map(|c| c.is_null()).unwrap_or(false)
            {
                msg["content"] = json!([]);
            }
            vec![msg]
        }
        Some("custom_message") => vec![json!({
            "role": "custom",
            "customType": entry.get("customType"),
            "content": entry.get("content").cloned().unwrap_or(json!([])),
            "display": entry.get("display").cloned().unwrap_or(json!(false)),
            "details": entry.get("details"),
            "timestamp": entry.get("timestamp"),
        })],
        Some("branch_summary") => {
            let summary = entry.get("summary").and_then(|x| x.as_str()).unwrap_or("");
            if summary.is_empty() {
                return vec![];
            }
            vec![json!({
                "role": "branchSummary",
                "summary": summary,
                "fromId": entry.get("fromId"),
                "timestamp": 0,
            })]
        }
        Some("compaction") => vec![json!({
            "role": "compactionSummary",
            "summary": entry.get("summary"),
            "tokensBefore": entry.get("tokensBefore"),
            "timestamp": 0,
        })],
        _ => vec![],
    }
}

pub const COMPACTION_SUMMARY_PREFIX: &str =
    "OX checkpoint for earlier turns\n\n<summary>\n";
pub const COMPACTION_SUMMARY_SUFFIX: &str = "\n</summary>";
pub(crate) fn compaction_summary_text(summary:&str)->String {
    format!("{COMPACTION_SUMMARY_PREFIX}{summary}{COMPACTION_SUMMARY_SUFFIX}")
}
pub const BRANCH_SUMMARY_PREFIX: &str =
    "Notes from the branch OX just left\n\n<summary>\n";
pub const BRANCH_SUMMARY_SUFFIX: &str = "</summary>";

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContextChat {
    pub provider_content:Option<Value>,
    pub role: String,
    pub text: String,
    pub thinking: String,
    pub tool_call_id: Option<String>,
    pub tool_calls: Vec<(String, String, String)>,
    pub images: Vec<(String, String)>,
}

fn content_parts(
    content: &Value,
) -> (
    String,
    Vec<(String, String)>,
    String,
    Vec<(String, String, String)>,
) {
    if let Some(s) = content.as_str() {
        return (s.to_string(), vec![], String::new(), vec![]);
    }
    let Some(arr) = content.as_array() else {
        return (String::new(), vec![], String::new(), vec![]);
    };
    let mut text = String::new();
    let mut images = Vec::new();
    let mut thinking = String::new();
    let mut tool_calls = Vec::new();
    for b in arr {
        match b.get("type").and_then(|x| x.as_str()).unwrap_or("") {
            "text" => {
                if let Some(t) = b.get("text").and_then(|x| x.as_str()) {
                    text.push_str(t);
                }
            }
            "thinking" => {
                if let Some(t) = b.get("thinking").and_then(|x| x.as_str()) {
                    thinking.push_str(t);
                }
            }
            "image" => {
                let data = b.get("data").and_then(|x| x.as_str()).unwrap_or("");
                let mime = b
                    .get("mimeType")
                    .or_else(|| b.get("mime_type"))
                    .and_then(|x| x.as_str())
                    .unwrap_or("");
                if !data.is_empty() && !mime.is_empty() {
                    images.push((data.to_string(), mime.to_string()));
                }
            }
            "toolCall" => {
                let id = b
                    .get("id")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let name = b
                    .get("name")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let arguments = match b.get("arguments") {
                    Some(a) if a.is_string() => a.as_str().unwrap_or("{}").to_string(),
                    Some(a) => a.to_string(),
                    None => "{}".into(),
                };
                tool_calls.push((id, name, arguments));
            }
            _ => {}
        }
    }
    (text, images, thinking, tool_calls)
}

pub fn bash_execution_to_text(
    command: &str,
    output: &str,
    exit_code: Option<i64>,
    cancelled: bool,
    truncated: bool,
    full_output_path: Option<&str>,
) -> String {
    let mut text = format!("Ran `{command}`\n");
    if output.is_empty() {
        text.push_str("(no output)");
    } else {
        text.push_str("```\n");
        text.push_str(output);
        text.push_str("\n```");
    }
    if cancelled {
        text.push_str("\n\n(command cancelled)");
    } else if let Some(code) = exit_code {
        if code != 0 {
            text.push_str(&format!("\n\nCommand exited with code {code}"));
        }
    }
    if truncated {
        if let Some(path) = full_output_path {
            text.push_str(&format!("\n\n[Output truncated. Full output: {path}]"));
        }
    }
    text
}

pub fn bash_execution_message(
    command: &str,
    output: &str,
    exit_code: Option<i64>,
    cancelled: bool,
    truncated: bool,
    full_output_path: Option<&str>,
    exclude_from_context: bool,
) -> Value {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let mut msg = json!({
        "role": "bashExecution",
        "command": command,
        "output": output,
        "exitCode": exit_code,
        "cancelled": cancelled,
        "truncated": truncated,
        "timestamp": ts,
        "excludeFromContext": exclude_from_context,
    });
    if let Some(path) = full_output_path {
        if !path.is_empty() {
            msg["fullOutputPath"] = json!(path);
        }
    }
    msg
}

fn bash_execution_to_text_from_msg(m: &Value) -> String {
    let command = m.get("command").and_then(|x| x.as_str()).unwrap_or("");
    let output = m.get("output").and_then(|x| x.as_str()).unwrap_or("");
    let exit_code = m.get("exitCode").and_then(|x| x.as_i64());
    let cancelled = m
        .get("cancelled")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let truncated = m
        .get("truncated")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let path = m.get("fullOutputPath").and_then(|x| x.as_str());
    bash_execution_to_text(command, output, exit_code, cancelled, truncated, path)
}

fn context_message_to_chat(m: &Value) -> Option<ContextChat> {
    let role = m.get("role").and_then(|x| x.as_str())?;
    match role {
        "bashExecution" => {
            if m.get("excludeFromContext").and_then(|x| x.as_bool()) == Some(true) {
                return None;
            }
            Some(ContextChat {
                role: "user".into(),
                text: bash_execution_to_text_from_msg(m),
                ..Default::default()
            })
        }
        "compactionSummary" => {
            let summary = m.get("summary").and_then(|x| x.as_str()).unwrap_or("");
            Some(ContextChat {
                role: "user".into(),
                text: compaction_summary_text(summary),
                ..Default::default()
            })
        }
        "branchSummary" => {
            let summary = m.get("summary").and_then(|x| x.as_str()).unwrap_or("");
            Some(ContextChat {
                role: "user".into(),
                text: format!("{BRANCH_SUMMARY_PREFIX}{summary}{BRANCH_SUMMARY_SUFFIX}"),
                ..Default::default()
            })
        }
        "assistant" if ox_wire::aborted::excluded_from_context(m) => None,
        "user" | "assistant" => {
            let (text, images, thinking, tool_calls) = content_parts(&m["content"]);
            Some(ContextChat {
                role: role.into(),
                provider_content:m.get("providerContent").filter(|v|!v.is_null()).cloned(),
                text,
                thinking,
                tool_calls,
                images,
                tool_call_id: None,
            })
        }
        "toolResult" | "tool" => {
            let (text, images, _, _) = content_parts(&m["content"]);
            let tool_call_id = m
                .get("toolCallId")
                .or_else(|| m.get("tool_call_id"))
                .and_then(|x| x.as_str())
                .map(str::to_string);
            Some(ContextChat {
                role: "tool".into(),
                text,
                images,
                tool_call_id,
                ..Default::default()
            })
        }
        _ => None,
    }
}

fn context_entry_to_chat(entry:&Value)->Option<ContextChat> {
    match entry["type"].as_str() {
        Some("message")=>context_message_to_chat(&entry["message"]),
        Some("compaction")=>Some(ContextChat {
            role:"user".into(),
            text:compaction_summary_text(entry["summary"].as_str().unwrap_or("")),
            ..Default::default()
        }),
        Some("branch_summary")=> {
            let summary=entry["summary"].as_str().filter(|s|!s.is_empty())?;
            Some(ContextChat {role:"user".into(),text:format!("{BRANCH_SUMMARY_PREFIX}{summary}{BRANCH_SUMMARY_SUFFIX}"),..Default::default()})
        },
        Some("custom_message")=> {
            let text=content_parts(&entry["content"]).0;
            (!text.is_empty()).then(||ContextChat {role:"user".into(),text,..Default::default()})
        },
        _=>None,
    }
}

pub fn chats_from_context(context: &Value) -> Vec<ContextChat> {
    let Some(arr) = context.get("messages").and_then(|x| x.as_array()) else {
        return vec![];
    };
    arr.iter().filter_map(context_message_to_chat).collect()
}

pub fn build_session_context(entries: &[Value], leaf_id: Option<&str>) -> Value {
    let path = build_session_path(entries, leaf_id);
    let mut thinking_level = "off".to_string();
    let mut model = Value::Null;
    for entry in &path {
        match entry.get("type").and_then(|x| x.as_str()) {
            Some("thinking_level_change") => {
                if let Some(l) = entry.get("thinkingLevel").and_then(|x| x.as_str()) {
                    thinking_level = l.to_string();
                }
            }
            Some("model_change") => {
                model = json!({
                    "provider": entry.get("provider"),
                    "modelId": entry.get("modelId"),
                });
            }
            Some("message") => {
                if entry.pointer("/message/role").and_then(|x| x.as_str()) == Some("assistant") {
                    if let Some(m) = entry.get("message") {
                        if m.get("provider").is_some() || m.get("model").is_some() {
                            model = json!({
                                "provider": m.get("provider"),
                                "modelId": m.get("model"),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let messages: Vec<Value> = build_context_entries(entries, leaf_id)
        .iter()
        .flat_map(session_entry_to_context_messages)
        .collect();
    json!({
        "messages": messages,
        "thinkingLevel": thinking_level,
        "model": model,
    })
}

pub fn message_from_parts(
    role: &str,
    text: &str,
    ts: &str,
    tool_call_id: Option<&str>,
    tool_calls: &[(String, String, String)],
    images: &[(String, String)],
    thinking: &str,
) -> Value {
    message_from_borrowed_parts(role,text,ts,tool_call_id,
        tool_calls.iter().map(|(id,name,args)|(id.as_str(),name.as_str(),args.as_str())),
        images.iter().map(|(data,mime)|(data.as_str(),mime.as_str())),thinking)
}

pub(crate) fn message_from_borrowed_parts<'a>(role:&str,text:&str,ts:&str,tool_call_id:Option<&str>,
    tool_calls:impl IntoIterator<Item=(&'a str,&'a str,&'a str)>,
    images:impl IntoIterator<Item=(&'a str,&'a str)>,thinking:&str)->Value {
    if role == "tool" {
        let mut content = vec![json!({"type": "text", "text": text})];
        for (data, mime) in images {
            content.push(json!({"type": "image", "data": data, "mimeType": mime}));
        }
        let mut message=json!({
            "role": "toolResult",
            "toolCallId": tool_call_id,
            "isError": false,
            "timestamp": ts,
        });
        message["content"]=Value::Array(content);return message;
    }
    let mut content = Vec::new();
    if role == "assistant" && !thinking.is_empty() {
        content.push(json!({
            "type": "thinking",
            "thinking": thinking,
            "thinkingSignature": "",
            "redacted": false,
        }));
    }
    if !text.is_empty() {
        content.push(json!({"type": "text", "text": text}));
    }
    if role == "assistant" {
        for (id, name, arguments) in tool_calls {
            let args: Value = serde_json::from_str(arguments).unwrap_or(json!({}));
            let mut call=json!({
                "type": "toolCall",
                "id": id,
                "name": name,
            });
            call["arguments"]=args;content.push(call);
        }
    }
    for (data, mime) in images {
        content.push(json!({"type": "image", "data": data, "mimeType": mime}));
    }
    let mut message=json!({
        "role": role,
        "timestamp": ts,
    });
    message["content"]=Value::Array(content);message
}

pub fn entry_user_text(entry: &Value) -> String {
    entry.get("message").map(message_text).unwrap_or_default()
}

fn message_text(message: &Value) -> String {
    if let Some(s) = message.get("content").and_then(|c| c.as_str()) {
        return s.to_string();
    }
    if let Some(arr) = message.get("content").and_then(|c| c.as_array()) {
        return arr
            .iter()
            .filter_map(|b| b.get("text").and_then(|t| t.as_str()))
            .collect::<Vec<_>>()
            .join("");
    }
    String::new()
}

pub fn jsonl_path(sessions_root: &Path, id: &str) -> PathBuf {
    sessions_root.join(id).join("session.jsonl")
}

#[allow(dead_code)]
pub fn fork_from(
    source_path: &Path,
    new_path: PathBuf,
    new_id: &str,
    cwd: &str,
) -> Result<Session, String> {
    let raw = fs::read_to_string(source_path).map_err(|e| e.to_string())?;
    let source_entries = parse_session_entries(&raw);
    let timestamp = iso_now();
    let header = json!({
        "type": "session",
        "version": CURRENT_SESSION_VERSION,
        "id": new_id,
        "timestamp": timestamp,
        "cwd": cwd,
        "parentSession": source_path.display().to_string(),
    });
    let mut file_entries = vec![header];
    for entry in source_entries {
        if entry.get("type").and_then(|x| x.as_str()) != Some("session") {
            file_entries.push(entry);
        }
    }
    let mut session = Session {
        storage: None,
        path: new_path,
        cwd: cwd.to_string(),
        file_entries,
        by_id: HashMap::new(),
        leaf_id: None,
        labels_by_id: HashMap::new(),
        label_timestamps_by_id: HashMap::new(),
    };
    session.rebuild_index();
    session.flush()?;
    Ok(session)
}

fn civil_from_unix_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m, d)
}

pub fn iso_from_millis(ms: u128) -> String {
    let secs = (ms / 1000) as i64;
    let millis = (ms % 1000) as u32;
    let days = secs.div_euclid(86400);
    let tod = secs.rem_euclid(86400) as u32;
    let hour = tod / 3600;
    let min = (tod % 3600) / 60;
    let sec = tod % 60;
    let (y, m, d) = civil_from_unix_days(days);
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}.{millis:03}Z")
}

pub(crate) fn projection_failed(session: &str, revision: i64, after: &str, error: &dyn std::fmt::Display) {
    eprintln!("{}", json!({"type":"history_projection_failed","session":session,"revision":revision,"after":after,"error":error.to_string()}));
}
pub fn iso_now() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    iso_from_millis(ms)
}

