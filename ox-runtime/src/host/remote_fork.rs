use super::remote_snapshot::{self,denied};
use crate::Error;
use ox_host_wire::remote_snapshot::{self as wire,ForkReceipt,ForkRequest};
use rusqlite::{params,Connection,TransactionBehavior};
use serde_json::json;
use std::{fs::{self,File,OpenOptions},io::{Read,Write},path::Path};
use ox_native::{DirBuilderExt,MetadataExt,OpenOptionsExt};

fn init(db:&Connection)->Result<(),Error> {
    init_archive(db)?;
    db.execute_batch("CREATE TABLE host_fork_operations(operation_id TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);")?;Ok(())
}
pub(super) fn init_archive(db:&Connection)->Result<(),Error>{
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_ancestor_archives(
        snapshot_digest TEXT PRIMARY KEY,manifest TEXT NOT NULL,bytes INTEGER NOT NULL,content_digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS host_ancestor_references(session_id TEXT PRIMARY KEY,snapshot_digest TEXT NOT NULL,
            source_agent TEXT NOT NULL,authority TEXT NOT NULL CHECK(authority='archive_only'));")?;
    Ok(())
}
#[path="remote_move_import.rs"]
mod move_import;
pub(crate) use move_import::{import_move_in,prepare_move_workspace,move_receipt_in,move_query,MoveSettings,MoveReceipt};
fn text(row:&rusqlite::Row<'_>,i:usize,limit:usize)->rusqlite::Result<String> {
    match row.get_ref(i)? {
        rusqlite::types::ValueRef::Text(b) if b.len()<=limit=>std::str::from_utf8(b).map(str::to_owned).map_err(|_|rusqlite::Error::InvalidQuery),
        _=>Err(rusqlite::Error::InvalidQuery),
    }
}
pub(crate) fn query(target_root:&Path,operation_id:&str)->Result<ForkReceipt,Error> {
    remote_snapshot::private_root(target_root)?;
    let mut db=remote_snapshot::reader(&crate::tape::path(target_root))?;
    let tx=db.transaction()?;
    let raw:String=tx.query_row("SELECT receipt FROM host_fork_operations WHERE operation_id=?1",[operation_id],|r|text(r,0,16384))?;
    let receipt:ForkReceipt=serde_json::from_str(&raw)?;
    if Path::new(&receipt.target_root)!=target_root {return Err(denied("fork receipt belongs to another physical root"));}
    tx.commit()?;Ok(receipt)
}

pub(crate) fn activate(snapshot_path:&Path,target_root:&Path,request:&ForkRequest)->Result<ForkReceipt,Error> {
    let home=ox_native::home().ok_or_else(||denied("local fork custody home unavailable"))?;
    let app=std::path::PathBuf::from(home).join(".monolex");
    if !app.try_exists()? {fs::DirBuilder::new().mode(0o700).create(&app)?;ox_native::sync_folder(app.parent().unwrap())?;}
    remote_snapshot::private_root(&app)?;
    activate_with_custody(&app.join("oxv1-fork-operations-v1"),snapshot_path,target_root,request)
}

fn retain_witness(path:&Path,expected:&[u8])->Result<File,Error> {
    let replay=path.try_exists()?;
    let file=if replay {
        let mut file=remote_snapshot::existing_lock(path)?;
        if file.metadata()?.len()>16384 {return Err(denied("fork custody witness oversized"));}
        let mut old=Vec::new();Read::by_ref(&mut file).take(16385).read_to_end(&mut old)?;
        if old!=expected {return Err(denied("fork operation or reservation already binds another request or physical root"));}
        file
    } else {
        let mut file=remote_snapshot::create_file(path)?;
        file.lock()?;
        file.write_all(expected)?;file.sync_all()?;
        ox_native::sync_folder(path.parent().unwrap())?;file
    };
    Ok(file)
}
fn activate_with_custody(custody_root:&Path,snapshot_path:&Path,target_root:&Path,request:&ForkRequest)->Result<ForkReceipt,Error> {
    request.validate().map_err(|_|denied("invalid fork request"))?;
    remote_snapshot::new_path(target_root)?;
    remote_snapshot::new_path(custody_root)?;
    if !custody_root.try_exists()? {
        match fs::DirBuilder::new().mode(0o700).create(custody_root) {
            Ok(())=>{},Err(error) if error.kind()==std::io::ErrorKind::AlreadyExists=>{},Err(error)=>return Err(error.into()),
        }
    }
    remote_snapshot::private_root(custody_root)?;
    ox_native::sync_folder(custody_root.parent().ok_or_else(||denied("fork custody parent absent"))?)?;
    let operation_path=custody_root.join(format!("operation-{}.json",request.operation_id));
    let reservation_path=custody_root.join(format!("reservation-{}.json",request.reservation_id));
    let expected=serde_json::to_vec(&json!({"schema":"oxv1.local-fork-operation.v1","request_digest":request.digest().map_err(|_|denied("fork request invalid"))?,"target_root":target_root}))?;
    let _operation=retain_witness(&operation_path,&expected)?;
    let _reservation=retain_witness(&reservation_path,&expected)?;
    activate_reserved(snapshot_path,target_root,request)
}

fn activate_reserved(snapshot_path:&Path,target_root:&Path,request:&ForkRequest)->Result<ForkReceipt,Error> {
    if target_root.try_exists()? {
        let receipt=query(target_root,&request.operation_id)?;
        if request.digest().map_err(|_|denied("invalid fork replay"))?!=receipt.request_digest {return Err(denied("fork replay changed immutable request"));}
        return Ok(receipt);
    }
    let snapshot=remote_snapshot::read(snapshot_path)?;
    if snapshot.digest!=request.snapshot_digest || remote_snapshot::now_ms()?>=snapshot.request.expires_at_ms {
        return Err(denied("snapshot digest differs or snapshot expired"));
    }
    let artifact_store=if snapshot.workspaces.is_empty(){None}else{
        Some(super::remote_artifacts::Store::read(&super::remote_artifacts::sidecar(snapshot_path)?)?)
    };
    crate::rpc::parse_thinking_level(&request.thinking).map_err(|_|denied("target thinking level invalid"))?;
    fs::DirBuilder::new().mode(0o700).create(target_root)?;
    ox_native::sync_folder(target_root.parent().unwrap())?;
    let lock=remote_snapshot::create_file(&target_root.join("host.lock"))?;
    lock.lock()?;
    let mut intent=remote_snapshot::create_file(&target_root.join("fork-reservation.json"))?;
    intent.write_all(&serde_json::to_vec(&json!({"schema":"oxv1.inert-fork-reservation.v1","request":request,"target_root":target_root}))?)?;
    intent.sync_all()?;
    let workspace=target_root.join("workspace");fs::DirBuilder::new().mode(0o700).create(&workspace)?;
    if let Some(store)=&artifact_store{for resource in &snapshot.workspaces{super::remote_artifacts::restore_workspace(store,resource,&workspace.join(&resource.selection.resource_id))?;}}
    drop(remote_snapshot::create_file(&crate::tape::path(target_root))?);
    let journal=crate::journal::Journal::open(target_root)?;
    crate::session::init_canonical(target_root)?;
    let mut db=Connection::open(crate::tape::path(target_root))?;
    db.execute_batch("PRAGMA synchronous=FULL; PRAGMA busy_timeout=500;
        CREATE TABLE host_incarnation(singleton INTEGER PRIMARY KEY CHECK(singleton=1),boot TEXT NOT NULL);
        CREATE TABLE host_verification_pending(session_id TEXT NOT NULL,operation_id TEXT NOT NULL,PRIMARY KEY(session_id,operation_id));
        CREATE TABLE host_verification_quarantine(session_id TEXT NOT NULL,operation_id TEXT NOT NULL,PRIMARY KEY(session_id,operation_id));
        CREATE TABLE host_compactions(seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,compaction_id TEXT NOT NULL,
            reason TEXT NOT NULL,finished INTEGER NOT NULL DEFAULT 0,revision INTEGER,compacted INTEGER,kept INTEGER,error TEXT,
            UNIQUE(session_id,compaction_id));")?;
    super::residency::init(&db)?;super::continuity::init(&db)?;crate::model_runtime::init(&db)?;super::quiesce::init(&db)?;
    init(&db)?;
    let identity=crate::journal::remote::store_identity(&db)?;
    let physical=crate::execution_context::Identity::capture(target_root)?;
    let database=ox_native::symlink_metadata(crate::tape::path(target_root))?;
    let agent=uuid::Uuid::new_v4().to_string();let session=uuid::Uuid::new_v4().to_string();let boot=uuid::Uuid::new_v4().to_string();
    let mut receipt=ForkReceipt{schema:"oxv1.paused-fork.v1".into(),operation_id:request.operation_id.clone(),request_digest:request.digest().map_err(|_|denied("fork request invalid"))?,
        snapshot_id:snapshot.snapshot_id.clone(),snapshot_digest:snapshot.digest.clone(),reservation_id:request.reservation_id.clone(),
        destination_endpoint_id:request.destination_endpoint_id.clone(),target_root:target_root.to_string_lossy().into_owned(),workspace:workspace.to_string_lossy().into_owned(),
        target_device:physical.device,target_inode:physical.inode,database_device:database.dev(),database_inode:database.ino(),
        root_store_id:identity.root_store_id,agent_id:agent.clone(),lineage_root:agent,parent_agent_id:snapshot.source.agent_id.clone(),session_id:session.clone(),
        initial_boot:boot.clone(),initial_mode:"paused".into(),initial_revision:1,exclusions:snapshot.exclusions.clone(),restored_workspace_resources:snapshot.workspaces.iter().map(|w|w.selection.resource_id.clone()).collect(),digest:String::new()};
    receipt.digest=receipt.computed_digest().map_err(|_|denied("fork receipt cannot be sealed"))?;receipt.validate().map_err(|_|denied("fork receipt invalid"))?;
    let archive=serde_json::to_string(&snapshot)?;let timestamp=crate::session::iso_now();
    let metadata=json!({"schema":crate::SCHEMA,"id":session,"created_at":timestamp,"updated_at":timestamp,"title":"",
        "provider":request.provider,"model":request.model,"thinking":request.thinking,"messages":[]});
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute("INSERT INTO host_incarnation VALUES(1,?1)",[&boot])?;
    tx.execute("INSERT INTO host_ancestor_archives VALUES(?1,?2,?3,?4)",params![snapshot.digest,archive,archive.len() as u64,wire::digest(archive.as_bytes())])?;
    crate::session::bootstrap_root_in(&tx,&session,&metadata.to_string(),&workspace.to_string_lossy())?;
    tx.execute("INSERT INTO host_ancestor_references VALUES(?1,?2,?3,'archive_only')",params![session,snapshot.digest,snapshot.source.agent_id])?;
    tx.execute("INSERT INTO host_fork_operations VALUES(?1,?2,?3)",params![request.operation_id,serde_json::to_string(request)?,serde_json::to_string(&receipt)?])?;
    super::residency::enroll_fork_in(&tx,&receipt)?;
    if remote_snapshot::now_ms()?>=snapshot.request.expires_at_ms {return Err(denied("snapshot expired before atomic activation commit"));}
    tx.commit()?;
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(db);drop(journal);ox_native::sync_folder(target_root)?;
    ox_native::sync_folder(target_root.parent().unwrap())?;
    drop(lock);
    Ok(receipt)
}

pub(crate) fn require_bootable_root(root:&Path)->Result<(),Error>{
    let marker=root.join("fork-reservation.json");
    if !fs::symlink_metadata(&marker).map(|_|true).or_else(|e|if e.kind()==std::io::ErrorKind::NotFound{Ok(false)}else{Err(e)})?{return Ok(());}
    let mut file=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(marker)?;
    let m=file.metadata()?;if !m.is_file()||m.len()>16384{return Err(denied("inert fork reservation is malformed"));}
    let mut bytes=Vec::new();Read::by_ref(&mut file).take(16385).read_to_end(&mut bytes)?;let value:serde_json::Value=serde_json::from_slice(&bytes)?;
    if value["target_root"]!=root.to_string_lossy().as_ref(){return Err(denied("inert fork reservation root differs"));}
    let request:ForkRequest=serde_json::from_value(value["request"].clone())?;let receipt=query(root,&request.operation_id)?;
    if request.digest().map_err(|_|denied("inert fork reservation request invalid"))?!=receipt.request_digest{return Err(denied("inert fork reservation has no exact completed activation"));}Ok(())
}
