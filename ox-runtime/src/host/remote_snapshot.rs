use crate::Error;
use ox_host_wire::remote_snapshot::{self as wire, ArchiveNode, ConfigProjection, Membership, Prepare, SessionArchive, Snapshot, Source};
use rusqlite::{params, Connection, OpenFlags};
use serde_json::Value;
use std::{collections::BTreeSet, fs::{self,File,OpenOptions}, io::{Read,Write},
    path::{Path,PathBuf}, time::{Duration,Instant,SystemTime,UNIX_EPOCH}};
use ox_native::{DirBuilderExt,OpenOptionsExt};

const MAX_ADMISSIONS:usize=512;
pub(super) fn denied(message:&str)->Error {Error::Custody(format!("settled snapshot: {message}"))}
pub(super) fn now_ms()->Result<u64,Error> {
    u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).map_err(|_|denied("clock unavailable"))?.as_millis())
        .map_err(|_|denied("clock exceeds range"))
}
pub(super) fn private_root(path:&Path)->Result<(),Error> {
    let m=fs::symlink_metadata(path)?;
    if !path.is_absolute() || ox_native::canonicalize(path)?!=path || !m.is_dir() {
        return Err(denied("canonical private owned directory required"));
    }
    Ok(())
}
pub(super) fn new_path(path:&Path)->Result<(),Error> {
    let parent=path.parent().ok_or_else(||denied("destination parent missing"))?;
    private_root(parent)?;
    if !path.is_absolute() || !matches!(path.file_name(),Some(name) if !name.is_empty())
        || path.to_str().is_none_or(|s|s.len()>4096 || s.chars().any(char::is_control))
        || path.components().any(|c|matches!(c,std::path::Component::ParentDir|std::path::Component::CurDir)) {
        return Err(denied("destination must have an exact absolute name"));
    }
    Ok(())
}
pub(super) fn create_file(path:&Path)->Result<File,Error> {
    Ok(OpenOptions::new().read(true).write(true).create_new(true).mode(0o600)
        .custom_flags(ox_native::O_NONBLOCK).open(path)?)
}
pub(super) fn existing_lock(path:&Path)->Result<File,Error> {
    let file=OpenOptions::new().read(true).write(true).custom_flags(ox_native::O_NONBLOCK).open(path)?;
    crate::file_lock::try_lock(&file).map_err(|_|denied("live native owner retains custody"))?;
    Ok(file)
}
struct Offline { _host:File, _executors:Vec<File> }
impl Offline {
    fn acquire(root:&Path)->Result<Self,Error> {
        private_root(root)?;
        let host=existing_lock(&root.join("host.lock"))?;
        let mut executors=Vec::new();let locks=root.join("execution-locks");
        if locks.try_exists()? {
            for entry in fs::read_dir(&locks)? {
                let entry=entry?;
                if entry.path().extension().is_none_or(|e|e!="lock") {continue;}
                executors.push(existing_lock(&entry.path())?);
            }
        }
        Ok(Self{_host:host,_executors:executors})
    }
}
pub(super) fn reader(path:&Path)->Result<Connection,Error> {
    let db=Connection::open_with_flags(path,OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_millis(500))?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")?;
    Ok(db)
}
fn has_table(db:&Connection,table:&str)->Result<bool,Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",[table],|r|r.get(0))?)
}
pub(super) fn settled(db:&Connection,now:u64)->Result<(),Error> {
    if !super::residency::retirement_idle(db)? {return Err(denied("root has unsettled work"));}
    for sql in [
        "SELECT EXISTS(SELECT 1 FROM execution_segments WHERE state!='terminal')",
        "SELECT EXISTS(SELECT 1 FROM execution_children WHERE state='waiting')",
        "SELECT EXISTS(SELECT 1 FROM peer_messages WHERE state='pending')",
        "SELECT EXISTS(SELECT 1 FROM host_steers WHERE delivered=0 AND cancelled=0)",
    ] {
        if db.query_row(sql,[],|r|r.get::<_,bool>(0))? {return Err(denied("continuation, child, or queued input remains"));}
    }
    let pending:bool=db.query_row("SELECT
        EXISTS(SELECT 1 FROM remote_outbox WHERE state!='refused') OR
        EXISTS(SELECT 1 FROM remote_inbox WHERE (disposition='pending' AND expires_at>?1)
          OR (disposition='consumed' AND acknowledged=0))",[now],|r|r.get(0))?;
    if pending {return Err(denied("remote delivery remains unresolved"));}
    if !has_table(db,"family_remote_child_relations")? && has_table(db,"family_remote_child_credit")? && db.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_credit)",[],|r|r.get::<_,bool>(0))? {
        return Err(denied("remote child source proof domain missing"));
    }
    for table in ["remote_child_prepared","remote_child_relations","host_remote_child_executions"] {
        if has_table(db,table)? {
            if db.query_row(&format!("SELECT EXISTS(SELECT 1 FROM {table})"),[],|r|r.get::<_,bool>(0))? {
                return Err(denied("remote child requires independent settled join proof"));
            }
        }
    }
    let target_schema:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name LIKE 'host_remote_child_target_%')",[],|r|r.get(0))?;
    if target_schema&&super::remote_target::has_live(db)?{return Err(denied("target remote child still lacks a retained settled result"));}
    if has_table(db,"host_child_mail")? && db.query_row("SELECT EXISTS(SELECT 1 FROM host_child_mail)",[],|r|r.get::<_,bool>(0))? {
        return Err(denied("recorded child mail lacks a settled disposition"));
    }
    Ok(())
}
fn bounded_text(row:&rusqlite::Row<'_>,index:usize,limit:usize)->rusqlite::Result<String> {
    match row.get_ref(index)? {
        rusqlite::types::ValueRef::Text(bytes) if bytes.len()<=limit=>std::str::from_utf8(bytes).map(str::to_owned).map_err(|_|rusqlite::Error::InvalidQuery),
        rusqlite::types::ValueRef::Blob(bytes) if bytes.len()<=limit=>std::str::from_utf8(bytes).map(str::to_owned).map_err(|_|rusqlite::Error::InvalidQuery),
        _=>Err(rusqlite::Error::InvalidQuery),
    }
}
fn membership(db:&Connection,session:&str,agent:&str,config_projection:bool)->Result<Vec<Membership>,Error> {
    let mut query=db.prepare("SELECT id,execution_id,CASE WHEN length(CAST(payload AS BLOB))<=8388608
        THEN json_extract(payload,'$.config') END FROM admissions WHERE session_id=?1 ORDER BY seq LIMIT 513")?;
    let mut rows=query.query([session])?;let mut out=Vec::new();
    while let Some(row)=rows.next()? {
        if out.len()>=MAX_ADMISSIONS {return Err(denied("admission proof bound exceeded"));}
        let admission=bounded_text(row,0,128)?;
        let execution=bounded_text(row,1,128)?;
        let policy=super::continuity::policy_for(db,session,&admission)?.ok_or_else(||denied("selected session has unowned or pre-enrollment admissions"))?;
        let p=serde_json::to_value(&policy)?;
        if p["agent_id"]!=agent {return Err(denied("selected admission belongs to another resident"));}
        let raw=bounded_text(row,2,wire::MAX_NODE_BYTES)?;
        let config:super::worker::Config=serde_json::from_str(&raw)?;
        let expected=p["config_digest"].as_str().ok_or_else(||denied("accepted config digest absent"))?;
        let policy_json=serde_json::to_string(&policy)?;
        out.push(Membership{agent_id:agent.into(),admission_id:admission,execution_id:execution,
            accepted_boot:p["accepted_boot"].as_str().ok_or_else(||denied("accepted boot absent"))?.into(),
            resident_revision:p["resident_revision"].as_u64().ok_or_else(||denied("accepted revision absent"))?,
            policy_digest:wire::digest(policy_json.as_bytes()),policy_json,original_config_digest:format!("sha256:{expected}"),
            config_projection:config_projection.then(||ConfigProjection{provider:config.provider,model:config.model,thinking:config.thinking,original_root:config.root.to_string_lossy().into_owned()})});
    }
    if out.is_empty(){return Err(denied("empty or unproven resident session membership"));}Ok(out)
}
fn extract_session(db:&Connection,id:&str,agent:&str,include_config:bool,remaining:&mut usize)->Result<SessionArchive,Error> {
    let memberships=membership(db,id,agent,include_config)?;
    *remaining=remaining.checked_sub(serde_json::to_vec(&memberships)?.len()).ok_or_else(||denied("aggregate membership byte bound exceeded"))?;
    let executions:BTreeSet<&str>=memberships.iter().map(|m|m.execution_id.as_str()).collect();
    let (revision,document):(u64,String)=db.query_row("SELECT revision,CASE WHEN length(CAST(document AS BLOB))<=262144 THEN document END
        FROM session_documents WHERE session_id=?1",[id],|r|Ok((r.get(0)?,bounded_text(r,1,wire::MAX_NODE_BYTES)?)))?;
    let head:Value=serde_json::from_str(&document)?;
    *remaining=remaining.checked_sub(document.len().saturating_mul(2)).ok_or_else(||denied("aggregate header byte bound exceeded"))?;
    if head["header"]["id"]!=id {return Err(denied("canonical history header invalid"));}
    let mut q=db.prepare("SELECT seq,id,parent_id,kind,CASE WHEN length(payload)<=262144 THEN payload END FROM history_nodes WHERE session_id=?1 ORDER BY seq LIMIT 4097")?;
    let mut rows=q.query([id])?;let mut nodes=Vec::new();let mut bytes=0usize;
    while let Some(row)=rows.next()? {
        if nodes.len()>=wire::MAX_NODES {return Err(denied("history node bound exceeded"));}
        let seq:u64=row.get(0)?;let node=bounded_text(row,1,256)?;
        let parent=if row.get_ref(2)?==rusqlite::types::ValueRef::Null {None}else{Some(bounded_text(row,2,256)?)};
        let kind=bounded_text(row,3,128)?;let raw=bounded_text(row,4,wire::MAX_NODE_BYTES)?;
        bytes=bytes.checked_add(raw.len()).filter(|b|*b<=wire::MAX_BYTES).ok_or_else(||denied("history byte bound exceeded"))?;
        let mut links=db.prepare("SELECT operation_id FROM (
            SELECT operation_id,history_revision FROM operation_history_links WHERE session_id=?1 AND entry_id=?2
            UNION SELECT operation_id,history_revision FROM response_history_links WHERE session_id=?1 AND entry_id=?2
            UNION SELECT operation_id,history_revision FROM effect_history_links WHERE session_id=?1 AND entry_id=?2
            UNION SELECT operation_id,history_revision FROM completion_links WHERE session_id=?1 AND entry_id=?2) AS links
            WHERE links.history_revision>0 AND links.history_revision<=?3 AND EXISTS(SELECT 1 FROM history_commits h
                WHERE h.session_id=?1 AND h.revision=links.history_revision)
            AND EXISTS(SELECT 1 FROM operations o JOIN execution_outcomes x ON x.operation_id=o.id
                WHERE o.id=links.operation_id AND o.session_id=?1 AND o.state IN('completed','stopped') AND x.kind!='uncertain')
            GROUP BY operation_id LIMIT 2")?;
        let owners=links.query_map(params![id,node,revision],|r|bounded_text(r,0,128))?.collect::<Result<Vec<_>,_>>()?;
        if owners.len()!=1 || !executions.contains(owners[0].as_str()) {return Err(denied("history node lacks exact resident execution membership"));}
        let node=ArchiveNode{sequence:seq,id:node,parent_id:parent,kind,operation_id:owners[0].clone(),digest:wire::digest(raw.as_bytes()),payload_json:raw};
        *remaining=remaining.checked_sub(serde_json::to_vec(&node)?.len()).ok_or_else(||denied("aggregate archive byte bound exceeded"))?;
        nodes.push(node);
    }
    let mut archive=SessionArchive{session_id:id.into(),history_revision:revision,leaf_id:head["leaf_id"].as_str().map(str::to_owned),
        header_json:serde_json::to_string(&head["header"])?,memberships,nodes,digest:String::new()};
    archive.digest=archive.computed_digest().map_err(denied_owned)?;
    archive.validate().map_err(denied_owned)?;Ok(archive)
}
fn denied_owned(message:String)->Error {denied(&message)}
struct Capture {path:PathBuf}
impl Drop for Capture {fn drop(&mut self){let _=fs::remove_dir_all(&self.path);}}
fn capture(db:&Connection,parent:&Path)->Result<Capture,Error> {
    let path=parent.join(format!(".snapshot-capture-{}",uuid::Uuid::new_v4()));
    fs::DirBuilder::new().mode(0o700).create(&path)?;
    let capture=Capture{path};
    let path=capture.path.join("private.db");drop(create_file(&path)?);
    let mut output=Connection::open_with_flags(path,OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let backup=rusqlite::backup::Backup::new(db,&mut output)?;
    let deadline=Instant::now()+Duration::from_secs(15);
    loop {
        if Instant::now()>=deadline {return Err(denied("backup deadline exceeded; no snapshot published"));}
        match backup.step(128)? {
            rusqlite::backup::StepResult::Done=>break,
            rusqlite::backup::StepResult::Busy|rusqlite::backup::StepResult::Locked=>std::thread::sleep(Duration::from_millis(10)),
            _=>{},
        }
    }
    drop(backup);drop(output);Ok(capture)
}
pub(crate) fn read(path:&Path)->Result<Snapshot,Error> {
    let mut file=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(path)?;
    let m=file.metadata()?;
    if !m.is_file() || m.len()>wire::MAX_BYTES as u64 {return Err(denied("snapshot file is unsafe or oversized"));}
    let mut bytes=Vec::new();Read::by_ref(&mut file).take(wire::MAX_BYTES as u64+1).read_to_end(&mut bytes)?;
    Snapshot::from_slice(&bytes).map_err(denied_owned)
}
pub(crate) fn prepare(source_root:&Path,output:&Path,request:&Prepare)->Result<Snapshot,Error> {
    request.validate().map_err(denied_owned)?;new_path(output)?;
    if source_root==output.parent().unwrap() || output.starts_with(source_root) {return Err(denied("snapshot destination must be outside source root"));}
    if output.try_exists()? {
        let snapshot=read(output)?;
        if snapshot.request!=*request {return Err(denied("snapshot operation replay changed immutable request"));}
        let _owner=Offline::acquire(source_root)?;let db=reader(&crate::tape::path(source_root))?;
        if crate::journal::remote::store_identity(&db)?.root_store_id!=snapshot.source.root_store_id {return Err(denied("snapshot replay selected another source root"));}
        return Ok(snapshot);
    }
    let now=now_ms()?;
    if request.expires_at_ms<=now || request.expires_at_ms.saturating_sub(now)>24*60*60*1000 {return Err(denied("snapshot expiry must be within 24 hours"));}
    let _owner=Offline::acquire(source_root)?;
    let mut source=reader(&crate::tape::path(source_root))?;
    let tx=source.transaction()?;
    settled(&tx,now)?;
    let observed=super::residency::observe_in(&tx)?;
    if observed["resident"]["agent_id"]!=request.agent_id {return Err(denied("source resident identity or revision changed"));}
    let captured=capture(&tx,output.parent().unwrap())?;
    tx.commit()?;
    let private=reader(&captured.path.join("private.db"))?;
    let integrity:String=private.query_row("PRAGMA integrity_check(1)",[],|r|r.get(0))?;
    if integrity!="ok" {return Err(denied("private backup integrity failed"));}
    let identity=crate::journal::remote::store_identity(&private)?;
    let endpoint=crate::journal::remote::endpoint(&private)?;
    let s=Source{agent_id:request.agent_id.clone(),lineage_root:observed["resident"]["lineage_root"].as_str().ok_or_else(||denied("lineage absent"))?.into(),
        resident_revision:observed["resident"]["revision"].as_u64().ok_or_else(||denied("revision absent"))?,boot:observed["boot"].as_str().ok_or_else(||denied("boot absent"))?.into(),
        host_epoch:observed["frontier"]["host_epoch"].as_u64().ok_or_else(||denied("epoch absent"))?,
        root_store_id:identity.root_store_id,store_incarnation:identity.store_incarnation,
        runtime_version:env!("CARGO_PKG_VERSION").into(),contract_digest:format!("sha256:{}",identity.contract_digest),endpoint,
        journal_event_highwater:private.query_row("SELECT COALESCE(MAX(seq),0) FROM journal_events",[],|r|r.get(0))?,
        admission_event_highwater:private.query_row("SELECT COALESCE(MAX(seq),0) FROM admission_events",[],|r|r.get(0))?};
    let mut sessions=Vec::new();
    let mut remaining=wire::MAX_BYTES-128*1024;
    for id in &request.sessions {sessions.push(extract_session(&private,id,&request.agent_id,request.include_config_projection,&mut remaining)?);}
    let mut workspaces=Vec::new();
    if request.include_workspace_artifacts {
        let store=super::remote_artifacts::Store::open(&super::remote_artifacts::sidecar(output)?,super::remote_artifacts::DEFAULT_QUOTA)?;
        for selection in &request.workspaces {
            let session=sessions.iter().find(|s|s.session_id==selection.session_id).ok_or_else(||denied("workspace has no proven selected session"))?;
            let header:Value=serde_json::from_str(&session.header_json)?;let cwd=header["cwd"].as_str().ok_or_else(||denied("selected session has no workspace root"))?;
            let path=Path::new(&selection.path);
            if !Path::new(cwd).is_absolute() || !path.starts_with(cwd) || path.starts_with(source_root) || source_root.starts_with(path) {
                return Err(denied("workspace must be an explicit session CWD subtree excluding canonical source state"));
            }
            workspaces.push(super::remote_artifacts::capture_workspace(selection,&request.operation_id,&store)?);
        }
    }
    let mut snapshot=Snapshot{schema:"oxv1.settled-history-snapshot.v1".into(),snapshot_id:uuid::Uuid::new_v4().to_string(),capture_mode:"offline_settled_selected_history".into(),
        request:request.clone(),source:s,created_at_ms:now,exclusions:wire::exclusions(request.include_workspace_artifacts),sessions,workspaces,
        memory:if request.include_memory{capture_patch_metadata(source_root,&request.sessions)?}else{Vec::new()},digest:String::new()};
    snapshot.digest=snapshot.computed_digest().map_err(denied_owned)?;snapshot.validate().map_err(denied_owned)?;
    let bytes=serde_json::to_vec(&snapshot)?;
    if bytes.len()>wire::MAX_BYTES {return Err(denied("sealed logical snapshot exceeds bound"));}
    if now_ms()?>=request.expires_at_ms{return Err(denied("snapshot expired before sealed publication"));}
    let staging=captured.path.join("sealed.json");let mut file=create_file(&staging)?;
    file.write_all(&bytes)?;file.sync_all()?;drop(file);
    fs::hard_link(&staging,output)?;fs::remove_file(&staging)?;
    ox_native::sync_folder(output.parent().unwrap())?;
    Ok(snapshot)
}

fn capture_patch_metadata(root:&Path,sessions:&[String])->Result<Vec<wire::MemoryArchive>,Error>{
    let identity=crate::execution_context::Identity::capture(root)?;let mut archives=Vec::new();
    for session in sessions{let path=root.join("sessions").join(session).join("patches.json");
        crate::execution_context::Identity::capture_child(root,&identity,path.parent().unwrap())?;
        let mut file=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(&path)?;let before=file.metadata()?;
        if !before.is_file()||before.len()>262144{return Err(denied("selected native patch metadata is not a private bounded file"));}
        let mut bytes=Vec::new();Read::by_ref(&mut file).take(262145).read_to_end(&mut bytes)?;
        if bytes.len()>262144{return Err(denied("native patch metadata changed during capture"));}
        let parsed:crate::PatchFile=serde_json::from_slice(&bytes)?;
        if parsed.thread_id!=*session||parsed.patches.len()>1024{return Err(denied("unknown native memory owner/schema or patch fields"));}
        for patch in &parsed.patches{if patch.name.len()>4096||patch.knw.as_ref().is_some_and(|s|s.len()>65536){return Err(denied("native patch metadata exceeds archival profile"));}}
        let payload_json=String::from_utf8(bytes).map_err(|_|denied("native patch metadata not UTF8"))?;
        archives.push(wire::MemoryArchive{owner:"native_session_patches_v0".into(),session_id:session.clone(),digest:wire::digest(payload_json.as_bytes()),payload_json,authority:"archive_only".into()});
    }Ok(archives)
}
