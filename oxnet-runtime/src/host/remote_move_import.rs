use super::{remote_snapshot,denied};
use crate::Error;
use oxv1_wire::{remote_placement::{self as placement,Command,VerifiedReceipt,SignedReceipt,Action,Phase},remote_snapshot::{self as wire,Snapshot}};
use rusqlite::{Connection,Transaction,params};
use serde::{Serialize,Deserialize};
use std::{fs::{self,File},os::unix::fs::{DirBuilderExt,MetadataExt},path::Path};

#[derive(Debug,Clone,Serialize,Deserialize)]
pub(crate) struct MoveSettings{pub provider:String,pub model:String,pub thinking:String}
#[derive(Debug,Clone,Serialize,Deserialize)]
pub(crate) struct MoveReceipt{
    pub schema:String,pub operation_id:String,pub transfer_id:String,pub snapshot_digest:String,
    pub agent_id:String,pub lineage_root:String,pub session_id:String,pub initial_boot:String,
    pub target_root:String,pub workspace:String,pub target_device:u64,pub target_inode:u64,pub database_device:u64,pub database_inode:u64,
    pub authority_id:String,pub authority_epoch:String,pub source_resident_revision:u64,pub settings:MoveSettings,
    pub initial_mode:String,pub initial_revision:u64,
}
#[derive(Serialize,Deserialize)]
struct Origin{receipt:MoveReceipt,command:Command,authority:SignedReceipt}
fn verify_context(db:&Connection,snapshot:&Snapshot,c:&Command,proof:&VerifiedReceipt)->Result<(),Error>{
    let r=&proof.receipt().record;let target=c.target.as_ref().ok_or_else(||denied("move target absent"))?;
    let (account,agent,key,owner):(String,String,String,String)=db.query_row("SELECT account_id,agent_id,authority_key,owner_key FROM host_portable_identity WHERE singleton=1",[],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?;
    placement::VerifiedReceipt::verify(proof.signed().clone(),c,&key).map_err(|_|denied("move import lacks pinned authority proof"))?;
    if c.action!=Action::Commit||r.phase!=Phase::Committed||r.current!=*target||r.account_id!=account||r.agent_id!=agent||agent!=snapshot.source.agent_id||c.agent_id!=agent
        ||target.owner_key!=owner||c.snapshot_digest.as_deref()!=Some(snapshot.digest.as_str())||r.snapshot_digest!=c.snapshot_digest||r.reservation_id!=c.reservation_id
        ||snapshot.source.root_store_id!=c.source.root_store_id||snapshot.source.boot!=c.source.host_boot_id{return Err(denied("move commit differs from exact source/target snapshot"));}
    let root=Path::new(&target.root_path);let physical=crate::execution_context::Identity::capture(root)?;
    let expected=root.join("threads.db");if db.path().map(Path::new)!=Some(expected.as_path())||physical.device.to_string()!=target.root_device||physical.inode.to_string()!=target.root_inode
        ||crate::journal::remote::store_identity(db)?.root_store_id!=target.root_store_id{return Err(denied("move commit names another physical target"));}
    let original:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_portable_operations WHERE operation_id=?1 AND command_digest=?2)",params![c.operation_id,c.digest().map_err(|_|denied("invalid move command"))?],|row|row.get(0))?;
    if !original{return Err(denied("exact native move operation not retained"));}
    let transfer=c.transfer_id.as_ref().ok_or_else(||denied("move transfer absent"))?;
    let state:String=db.query_row("SELECT state FROM host_portable_transfers WHERE transfer_id=?1",[transfer],|row|row.get(0))?;
    if !matches!(state.as_str(),"prepared"|"activated_paused"){return Err(denied("move native reservation differs"));}Ok(())
}
pub(crate) fn prepare_move_workspace(snapshot_path:&Path,target_root:&Path)->Result<(),Error>{
    remote_snapshot::private_root(target_root)?;let _lock=remote_snapshot::existing_lock(&target_root.join("host.lock"))?;
    let snapshot=remote_snapshot::read(snapshot_path)?;let workspace=target_root.join("workspace");
    if workspace.try_exists()?{return verify_workspace(&snapshot,&workspace);}
    fs::DirBuilder::new().mode(0o700).create(&workspace)?;
    if !snapshot.workspaces.is_empty(){let store=super::super::remote_artifacts::Store::read(&super::super::remote_artifacts::sidecar(snapshot_path)?)?;
        for resource in &snapshot.workspaces{super::super::remote_artifacts::restore_workspace(&store,resource,&workspace.join(&resource.selection.resource_id))?;}}
    File::open(&workspace)?.sync_all()?;File::open(target_root)?.sync_all()?;verify_workspace(&snapshot,&workspace)
}
fn verify_workspace(snapshot:&Snapshot,workspace:&Path)->Result<(),Error>{
    remote_snapshot::private_root(workspace)?;
    for resource in &snapshot.workspaces{let observed=super::super::remote_workspace::inspect(&workspace.join(&resource.selection.resource_id))?;
        if observed.artifact_manifest_digest!=resource.inspection_digest{return Err(denied("move workspace bytes changed after readiness"));}}Ok(())
}
pub(crate) fn import_move_in(tx:&Transaction<'_>,snapshot:&Snapshot,c:&Command,proof:&VerifiedReceipt,settings:&MoveSettings)->Result<MoveReceipt,Error>{
    snapshot.validate().map_err(|_|denied("move snapshot invalid"))?;verify_context(tx,snapshot,c,proof)?;
    let target=c.target.as_ref().unwrap();super::super::store::require_boot(tx,&target.host_boot_id)?;
    let empty:bool=tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM host_resident_profile) AND NOT EXISTS(SELECT 1 FROM session_documents)
        AND NOT EXISTS(SELECT 1 FROM admissions) AND NOT EXISTS(SELECT 1 FROM operations) AND NOT EXISTS(SELECT 1 FROM remote_grants)",[],|r|r.get(0))?;
    if !empty{return Err(denied("same-Agent move requires an inert empty target"));}
    crate::rpc::parse_thinking_level(&settings.thinking).map_err(|_|denied("move target thinking invalid"))?;
    if settings.provider.is_empty()||settings.provider.len()>128||settings.model.is_empty()||settings.model.len()>1024||settings.provider.chars().any(char::is_control)||settings.model.chars().any(char::is_control){return Err(denied("move target model settings invalid"));}
    let root=Path::new(&target.root_path);let workspace=root.join("workspace");verify_workspace(snapshot,&workspace)?;
    super::init_archive(tx)?;tx.execute_batch("CREATE TABLE IF NOT EXISTS host_resident_move_origin(singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,origin TEXT NOT NULL,digest TEXT NOT NULL);")?;
    let session=uuid::Uuid::new_v4().to_string();let database=fs::symlink_metadata(root.join("threads.db"))?;
    let receipt=MoveReceipt{schema:"oxv1.paused-move-import.v1".into(),operation_id:c.operation_id.clone(),transfer_id:c.transfer_id.clone().unwrap(),snapshot_digest:snapshot.digest.clone(),
        agent_id:snapshot.source.agent_id.clone(),lineage_root:snapshot.source.lineage_root.clone(),session_id:session.clone(),initial_boot:target.host_boot_id.clone(),
        target_root:target.root_path.clone(),workspace:workspace.to_string_lossy().into_owned(),target_device:target.root_device.parse().map_err(|_|denied("invalid target device"))?,target_inode:target.root_inode.parse().map_err(|_|denied("invalid target inode"))?,
        database_device:database.dev(),database_inode:database.ino(),authority_id:proof.receipt().authority_id.clone(),authority_epoch:proof.receipt().record.epoch.clone(),source_resident_revision:snapshot.source.resident_revision,settings:settings.clone(),initial_mode:"paused".into(),initial_revision:1};
    let archive=serde_json::to_string(snapshot)?;tx.execute("INSERT INTO host_ancestor_archives VALUES(?1,?2,?3,?4)",params![snapshot.digest,archive,archive.len() as u64,wire::digest(archive.as_bytes())])?;
    let timestamp=crate::session::iso_now();let metadata=serde_json::json!({"schema":crate::SCHEMA,"id":session,"created_at":timestamp,"updated_at":timestamp,"title":"","provider":settings.provider,"model":settings.model,"thinking":settings.thinking,"messages":[]});
    crate::session::bootstrap_root_in(tx,&session,&metadata.to_string(),&workspace.to_string_lossy())?;
    tx.execute("INSERT INTO host_ancestor_references VALUES(?1,?2,?3,'archive_only')",params![session,snapshot.digest,snapshot.source.agent_id])?;
    let origin=serde_json::to_string(&Origin{receipt:receipt.clone(),command:c.clone(),authority:proof.signed().clone()})?;
    super::super::residency::enroll_move_in(tx,&receipt,&origin)?;Ok(receipt)
}
pub(crate) fn validate_move_origin_in(db:&Connection)->Result<(),Error>{
    let raw:String=db.query_row("SELECT origin FROM host_resident_move_origin WHERE singleton=1",[],|r|super::text(r,0,65536))?;
    let origin:Origin=serde_json::from_str(&raw)?;let receipt=&origin.receipt;
    let archive:String=db.query_row("SELECT manifest FROM host_ancestor_archives WHERE snapshot_digest=?1",[&receipt.snapshot_digest],|r|super::text(r,0,wire::MAX_BYTES))?;
    let snapshot=Snapshot::from_slice(archive.as_bytes()).map_err(|_|denied("move ancestor archive invalid"))?;
    let key:String=db.query_row("SELECT authority_key FROM host_portable_identity WHERE singleton=1",[],|r|r.get(0))?;
    let verified=VerifiedReceipt::verify(origin.authority,&origin.command,&key).map_err(|_|denied("move authority proof invalid"))?;verify_context(db,&snapshot,&origin.command,&verified)
}
pub(crate) fn move_receipt_in(db:&Connection,operation:&str)->Result<MoveReceipt,Error>{
    let raw:String=db.query_row("SELECT origin FROM host_resident_move_origin WHERE singleton=1",[],|r|super::text(r,0,65536))?;
    let origin:Origin=serde_json::from_str(&raw)?;let receipt=origin.receipt;
    if receipt.operation_id!=operation{return Err(denied("move receipt belongs to another operation"));}
    validate_move_origin_in(db)?;Ok(receipt)
}
pub(crate) fn move_query(root:&Path,operation:&str)->Result<MoveReceipt,Error>{
    remote_snapshot::private_root(root)?;let mut db=remote_snapshot::reader(&crate::tape::path(root))?;let tx=db.transaction()?;
    let receipt=move_receipt_in(&tx,operation)?;tx.commit()?;Ok(receipt)
}

