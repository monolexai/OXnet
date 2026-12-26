use crate::Error;
use ox_host_wire::remote_placement::{self as wire,Action,Command,OwnerKey,Phase,Placement,SignedCommand,SignedReceipt,VerifiedReceipt};
use rusqlite::{params,Connection,OptionalExtension,Transaction,TransactionBehavior};
use std::{fs::{self,File,OpenOptions},io::{Read,Write},path::{Path,PathBuf}};
use ox_native::{MetadataExt,OpenOptionsExt};

fn deny(s:&str)->Error{Error::Custody(format!("portable placement: {s}"))}
fn valid<T>(result:Result<T,wire::Invalid>)->Result<T,Error>{result.map_err(|_|deny("invalid signed placement evidence"))}
fn bounded(row:&rusqlite::Row<'_>,i:usize)->rusqlite::Result<String>{match row.get_ref(i)? {
    rusqlite::types::ValueRef::Text(bytes) if bytes.len()<=wire::MAX_BYTES=>std::str::from_utf8(bytes).map(str::to_owned).map_err(|_|rusqlite::Error::InvalidQuery),
    _=>Err(rusqlite::Error::InvalidQuery),}}
const PORTABLE_SCHEMA:&str="CREATE TABLE IF NOT EXISTS host_portable_identity(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL CHECK(version=1),account_id TEXT NOT NULL,agent_id TEXT NOT NULL,
    authority_key TEXT NOT NULL,owner_key TEXT NOT NULL,epoch TEXT NOT NULL,revision TEXT NOT NULL,current TEXT NOT NULL,
    phase TEXT NOT NULL CHECK(phase IN('held','owned','prepared','released','target_inert','activated_paused')),
    boot TEXT NOT NULL,authority_receipt TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS host_portable_transfers(transfer_id TEXT PRIMARY KEY,request TEXT NOT NULL,
      state TEXT NOT NULL CHECK(state IN('prepared','aborting','released','aborted','activated_paused')),native_receipt TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS host_portable_operations(operation_id TEXT PRIMARY KEY,command_digest TEXT NOT NULL,signed_command TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS host_portable_boot_receipts(boot TEXT PRIMARY KEY,command TEXT NOT NULL,receipt TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS host_portable_latest(singleton INTEGER PRIMARY KEY CHECK(singleton=1),command TEXT NOT NULL,receipt TEXT NOT NULL);";
pub(crate) fn init(db:&Connection)->Result<(),Error>{
    let present:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name GLOB 'host_portable_*' OR tbl_name GLOB 'host_portable_*')",[],|r|r.get(0))?;
    if !present{let tx=db.unchecked_transaction()?;tx.execute_batch(PORTABLE_SCHEMA)?;tx.commit()?;}
    Ok(())}
fn exists(db:&Connection,name:&str)->Result<bool,Error>{Ok(db.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)")?.query_row([name],|r|r.get(0))?)}
struct Identity{account:String,agent:String,key:String,owner_key:String,epoch:String,revision:String,current:Placement,phase:String,boot:String}
fn identity(db:&Connection)->Result<Option<Identity>,Error>{
    let selected=db.prepare_cached("SELECT account_id,agent_id,authority_key,owner_key,epoch,revision,current,phase,boot
        FROM host_portable_identity WHERE singleton=1 AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_portable_identity')")
        .and_then(|mut stmt|stmt.query_row([],|r|Ok((bounded(r,0)?,bounded(r,1)?,bounded(r,2)?,bounded(r,3)?,bounded(r,4)?,bounded(r,5)?,bounded(r,6)?,bounded(r,7)?,bounded(r,8)?))).optional());
    let row=match selected {
        Ok(row)=>row,
        Err(error)=>{if !exists(db,"host_portable_identity")? {return Ok(None);}return Err(error.into());}
    };
    let Some((account,agent,key,owner_key,epoch,revision,current,phase,boot))=row else{return Ok(None)};
    let current:Placement=serde_json::from_str(&current)?;
    Ok(Some(Identity{account,agent,key,owner_key,epoch,revision,current,phase,boot}))
}
pub(crate) fn record_boot_in(tx:&Transaction<'_>,boot:&str)->Result<(),Error>{
    let enrolled=identity(tx)?;
    if let Some(id)=enrolled {
        if id.phase=="target_inert"{return Err(deny("inert target cannot boot before atomic paused activation"));}
        if id.phase!="released"{tx.execute("UPDATE host_portable_identity SET phase='held',boot=?1 WHERE singleton=1",[boot])?;}
    }Ok(())}
pub(crate) fn execution_allowed(db:&Connection)->Result<bool,Error>{let Some(id)=identity(db)? else{return Ok(true)};
    if !matches!(id.phase.as_str(),"owned"|"activated_paused"){return Ok(false);}
    let boot:String=db.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
    if id.boot!=boot||id.current.host_boot_id!=boot{return Ok(false);}
    let evidence:Option<(String,String)>=db.query_row("SELECT command,receipt FROM host_portable_boot_receipts WHERE boot=?1",[boot],|r|Ok((bounded(r,0)?,bounded(r,1)?))).optional()?;
    let Some((command,receipt))=evidence else{return Ok(false)};
    let command:Command=serde_json::from_str(&command)?;let receipt:SignedReceipt=serde_json::from_str(&receipt)?;
    let proof=valid(VerifiedReceipt::verify(receipt,&command,&id.key))?;let record=&proof.receipt().record;
    Ok(matches!(command.action,Action::Enroll|Action::Boot|Action::Commit)&&record.account_id==id.account&&record.agent_id==id.agent
        &&record.current==id.current&&record.epoch==id.epoch&&record.current.host_boot_id==id.boot
        &&matches!(record.phase,Phase::Owned|Phase::Committed|Phase::ActivatedPaused))}
pub(crate) fn require_execution(db:&Connection)->Result<(),Error>{if !execution_allowed(db)?{return Err(deny("fresh portable boot claim or unreleased source custody required"));}Ok(())}
pub(crate) fn require_enable(db:&Connection)->Result<(),Error>{require_execution(db)}
pub(crate) fn require_native_execution(db:&Connection)->Result<(),Error>{let Some(id)=identity(db)?else{return require_execution(db)};require_execution(db)?;
    let hosted=super::worker::approval_host().ok_or_else(||deny("portable execution requires native hosted Work"))?;
    require_hosted_work(db,&id,hosted.work())}
fn require_hosted_work(db:&Connection,id:&Identity,work:&ox_host_wire::host::Work)->Result<(),Error>{
    if work.boot!=id.boot||work.boot!=id.current.host_boot_id{return Err(deny("hosted Work does not match current portable boot"));}
    let path=db.path().filter(|p|!p.is_empty()).ok_or_else(||deny("portable work has no canonical database path"))?;
    let root=Path::new(&id.current.root_path);physical(root,&id.current)?;
    if Path::new(path).canonicalize()?!=crate::tape::path(root).canonicalize()?{return Err(deny("hosted Work belongs to another database root"));}
    let exact:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_dispatches d JOIN admissions a ON a.session_id=d.session_id AND a.id=d.operation_id
        JOIN host_incarnation h ON h.singleton=1 WHERE d.session_id=?1 AND d.operation_id=?2 AND h.boot=?3 AND a.state='running'
        AND a.execution_id IS NOT NULL AND EXISTS(SELECT 1 FROM operations o WHERE o.id=a.execution_id AND o.session_id=a.session_id AND o.state='admitted'))",
        params![work.session,work.operation,work.boot],|r|r.get(0))?;
    if !exact||!crate::journal::adoption::dispatch_matches(db,work)?||crate::journal::adoption::current_work(db,&work.session,&work.operation)?!=*work{
        return Err(deny("hosted Work differs from canonical dispatch and admission"));}Ok(())}

fn read_private(path:&Path)->Result<Vec<u8>,Error>{let mut f=OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(path)?;
    let mut out=Vec::new();Read::by_ref(&mut f).read_to_end(&mut out)?;Ok(out)}
fn key(root:&Path,create:bool)->Result<OwnerKey,Error>{let path=root.join("portable-owner.key");
    if create&&!path.try_exists()?{let mut secret=[0;32];File::open("/dev/urandom")?.read_exact(&mut secret)?;
        let mut f=OpenOptions::new().write(true).create_new(true).mode(0o600).custom_flags(ox_native::O_NOFOLLOW).open(&path)?;f.write_all(&secret)?;f.sync_all()?;secret.fill(0);ox_native::sync_folder(root)?;}
    let mut raw=read_private(&path)?;let mut secret:[u8;32]=raw.as_slice().try_into().map_err(|_|deny("invalid private owner key"))?;raw.fill(0);let result=OwnerKey::from_secret(&secret);secret.fill(0);Ok(result)}
fn physical(root:&Path,p:&Placement)->Result<(),Error>{super::remote_snapshot::private_root(root)?;let m=ox_native::symlink_metadata(root)?;
    if root.to_str()!=Some(p.root_path.as_str())||m.dev().to_string()!=p.root_device||m.ino().to_string()!=p.root_inode{return Err(deny("claim names another physical root"));}Ok(())}
fn marker(root:&Path,account:&str,agent:&str,authority:&str,owner:&str)->Result<(),Error>{let path=root.join("portable-enrollment.json");
    let bytes=serde_json::to_vec(&serde_json::json!({"schema":"ox.portable-root.v1","account_id":account,"agent_id":agent,"authority_key":authority,"owner_key":owner}))?;
    if path.try_exists()?{if read_private(&path)?!=bytes{return Err(deny("existing portable enrollment differs"));}return Ok(());}
    let mut f=super::remote_snapshot::create_file(&path)?;f.write_all(&bytes)?;f.sync_all()?;ox_native::sync_folder(root)?;Ok(())}
fn retain(tx:&Transaction<'_>,signed:&SignedCommand)->Result<SignedCommand,Error>{valid(signed.verify())?;let c=&signed.command;let digest=valid(c.digest())?;
    let old:Option<(String,String)>=tx.query_row("SELECT command_digest,signed_command FROM host_portable_operations WHERE operation_id=?1",[&c.operation_id],|r|Ok((bounded(r,0)?,bounded(r,1)?))).optional()?;
    if let Some((old,raw))=old {if old!=digest{return Err(deny("original placement intent changed"));}let prior:SignedCommand=serde_json::from_str(&raw)?;return Ok(prior);}
    tx.execute("INSERT INTO host_portable_operations VALUES(?1,?2,?3)",params![c.operation_id,digest,serde_json::to_string(signed)?])?;Ok(signed.clone())}
fn same_transfer_scope(a:&Command,b:&Command)->bool{a.account_id==b.account_id&&a.agent_id==b.agent_id&&a.source==b.source&&a.target==b.target
    &&a.transfer_id==b.transfer_id&&a.reservation_id==b.reservation_id&&a.snapshot_digest==b.snapshot_digest}
fn same_transfer(a:&Command,b:&Command)->bool{same_transfer_scope(a,b)&&a.expected_epoch==b.expected_epoch}
fn require_original(db:&Connection,c:&Command)->Result<(),Error>{let expected=valid(c.digest())?;
    let found:Option<String>=db.query_row("SELECT command_digest FROM host_portable_operations WHERE operation_id=?1",[&c.operation_id],|r|bounded(r,0)).optional()?;
    if found.as_deref()!=Some(expected.as_str()){return Err(deny("exact original native operation not retained"));}Ok(())}
fn native_receipt(c:&Command,kind:&str)->Result<String,Error>{Ok(serde_json::to_string(&serde_json::json!({"schema":"ox.native-placement.v1","kind":kind,
    "operation_id":c.operation_id,"account_id":c.account_id,"agent_id":c.agent_id,"source":c.source,"target":c.target,
    "transfer_id":c.transfer_id,"reservation_id":c.reservation_id,"snapshot_digest":c.snapshot_digest,"epoch":c.expected_epoch}))?)}
fn source_fence_in(tx:&Transaction<'_>,command:&Command,receipt:&str)->Result<(),Error>{
    let id=identity(tx)?.ok_or_else(||deny("source identity absent"))?;
    let transfer=command.transfer_id.as_ref().ok_or_else(||deny("transfer absent"))?;
    let prior:Option<(String,String)>=tx.query_row("SELECT state,request FROM host_portable_transfers WHERE transfer_id=?1",[transfer],|r|Ok((bounded(r,0)?,bounded(r,1)?))).optional()?;
    let (state,raw)=prior.ok_or_else(||deny("source transfer not prepared"))?;let prepared:Command=serde_json::from_str(&raw)?;
    if state!="prepared"||!same_transfer(&prepared,command)||id.phase!="prepared"||id.current!=command.source
        ||!matches!(command.action,Action::Release|Action::AbortSource){return Err(deny("source release and abort cannot both win"));}
    let state=if command.action==Action::Release{"released"}else{"aborting"};
    let changed=tx.execute("UPDATE host_portable_transfers SET state=?2,native_receipt=?3 WHERE transfer_id=?1 AND state='prepared'",params![transfer,state,receipt])?;
    if changed!=1{return Err(deny("native source transition lost CAS"));}
    if command.action==Action::Release{tx.execute("UPDATE host_portable_identity SET phase='released' WHERE singleton=1",[])?;}Ok(())}

pub(crate) struct NativeOwner{root:PathBuf,db:Connection,key:OwnerKey,_locks:Vec<File>}
impl NativeOwner {
    pub(crate) fn allocate_target(root:&Path,account:&str,agent:&str,device:&str,endpoint:&str,pinned_key:&str)->Result<Placement,Error>{
        if !wire::account(account)||!wire::uuid(agent)||!wire::hex(pinned_key,64){return Err(deny("explicit target identity and authority pin required"));}
        super::remote_snapshot::new_path(root)?;
        use ox_native::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(root)?;
        let host=super::remote_snapshot::create_file(&root.join("host.lock"))?;host.try_lock().map_err(|_|deny("new target root busy"))?;
        drop(super::remote_snapshot::create_file(&crate::tape::path(root))?);
        let journal=crate::journal::Journal::open(root)?;crate::session::init_canonical(root)?;
        let mut db=Connection::open(crate::tape::path(root))?;db.execute_batch("PRAGMA synchronous=FULL;PRAGMA busy_timeout=500;
            CREATE TABLE host_incarnation(singleton INTEGER PRIMARY KEY CHECK(singleton=1),boot TEXT NOT NULL);")?;
        super::residency::init(&db)?;init(&db)?;
        let key=key(root,true)?;let m=ox_native::symlink_metadata(root)?;let identity=crate::journal::remote::store_identity(&db)?;
        let binding=Placement{device_id:device.into(),endpoint_id:endpoint.into(),root_store_id:identity.root_store_id,
            root_path:root.to_string_lossy().into_owned(),root_device:m.dev().to_string(),root_inode:m.ino().to_string(),host_boot_id:uuid::Uuid::new_v4().to_string(),owner_key:key.public_key()};
        marker(root,account,agent,pinned_key,&key.public_key())?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("INSERT INTO host_incarnation VALUES(1,?1)",[&binding.host_boot_id])?;
        tx.execute("INSERT INTO host_portable_identity VALUES(1,1,?1,?2,?3,?4,'1','1',?5,'target_inert',?6,'')",params![account,agent,pinned_key,key.public_key(),serde_json::to_string(&binding)?,binding.host_boot_id])?;
        tx.commit()?;drop(db);drop(journal);ox_native::sync_folder(root)?;ox_native::sync_folder(root.parent().ok_or_else(||deny("target parent absent"))?)?;drop(host);Ok(binding)
    }
    pub(crate) fn open(root:&Path)->Result<Self,Error>{super::remote_snapshot::private_root(root)?;let mut locks=vec![super::remote_snapshot::existing_lock(&root.join("host.lock"))?];
        let directory=root.join("execution-locks");if directory.try_exists()? {super::remote_snapshot::private_root(&directory)?;
            for entry in fs::read_dir(&directory)?{let p=entry?.path();if p.extension().is_none_or(|e|e!="lock"){continue;}locks.push(super::remote_snapshot::existing_lock(&p)?);}}
        let db=Connection::open(crate::tape::path(root))?;db.execute_batch("PRAGMA synchronous=FULL;PRAGMA busy_timeout=500;")?;
        crate::journal::remote::store_identity(&db)?;init(&db)?;
        let signing=key(root,identity(&db)?.is_none())?;Ok(Self{root:root.to_owned(),db,key:signing,_locks:locks})}
    pub(crate) fn enroll(&mut self,account:&str,device:&str,endpoint:&str,agent:&str,pinned_key:&str,operation:&str)->Result<SignedCommand,Error>{
        if !wire::hex(pinned_key,64){return Err(deny("explicit authority key pin required"));}
        crate::journal::remote::store_identity(&self.db)?;
        super::remote_snapshot::settled(&self.db,super::remote_snapshot::now_ms()?)?;
        let profile=super::residency::validated_profile(&self.db)?.ok_or_else(||deny("resident must be explicitly enrolled first"))?;
        if profile.0!=agent{return Err(deny("wrong native resident"));}
        let source=self.binding(device,endpoint)?;
        let command=Command{schema:wire::SCHEMA.into(),action:Action::Enroll,operation_id:operation.into(),account_id:account.into(),agent_id:agent.into(),expected_epoch:"1".into(),expected_revision:"1".into(),source:source.clone(),target:None,transfer_id:None,reservation_id:None,snapshot_digest:None,native_receipt_digest:None};
        let signed=valid(self.key.sign(command))?;
        marker(&self.root,account,agent,pinned_key,&self.key.public_key())?;
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old)=identity(&tx)?{if old.account!=account||old.agent!=agent||old.key!=pinned_key||old.owner_key!=self.key.public_key(){return Err(deny("portable enrollment differs"));}}
        else{tx.execute("INSERT INTO host_portable_identity VALUES(1,1,?1,?2,?3,?4,'1','1',?5,'held',?6,'')",params![account,agent,pinned_key,self.key.public_key(),serde_json::to_string(&source)?,source.host_boot_id])?;}
        let result=retain(&tx,&signed)?;tx.commit()?;Ok(result)}
    fn binding(&self,device:&str,endpoint:&str)->Result<Placement,Error>{let id=crate::journal::remote::store_identity(&self.db)?;let boot:String=self.db.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
        let m=ox_native::symlink_metadata(&self.root)?;let p=Placement{device_id:device.into(),endpoint_id:endpoint.into(),root_store_id:id.root_store_id,root_path:self.root.to_string_lossy().into_owned(),root_device:m.dev().to_string(),root_inode:m.ino().to_string(),host_boot_id:boot,owner_key:self.key.public_key()};Ok(p)}
    pub(crate) fn transition(&mut self,command:Command)->Result<SignedCommand,Error>{self.transition_inner(command,None)}
    pub(crate) fn transition_with_snapshot(&mut self,command:Command,snapshot:&Path)->Result<SignedCommand,Error>{self.transition_inner(command,Some(snapshot))}
    fn transition_inner(&mut self,mut command:Command,snapshot:Option<&Path>)->Result<SignedCommand,Error>{
        valid(command.validate())?;physical(&self.root,command.signer())?;
        let id=identity(&self.db)?.ok_or_else(||deny("portable enrollment required"))?;
        if id.account!=command.account_id||id.agent!=command.agent_id||id.owner_key!=self.key.public_key(){return Err(deny("command names another portable owner"));}
        if !matches!(command.action,Action::Prepare|Action::Release|Action::AbortSource|Action::Reserve|Action::AbortTarget|Action::Activate|Action::Commit){return Err(deny("unsupported native transition"));}
        let kind=match command.action{Action::Release=>"source_released",Action::AbortSource=>"abort_prepared",Action::Reserve=>"target_ready",Action::AbortTarget=>"target_aborted",Action::Activate=>"activated_paused",Action::Commit=>"commit_query",_=>"prepared"};
        let receipt=native_receipt(&command,kind)?;command.native_receipt_digest=Some(wire::hash(receipt.as_bytes()));
        let signed=valid(self.key.sign(command.clone()))?;
        if let Some(old)=self.original(&command.operation_id)?{if old.command!=command{return Err(deny("original placement intent changed"));}return Ok(old);}
        if command.signer()!=&id.current{return Err(deny("native command differs from exact current root binding"));}
        let mut final_source=None;
        if matches!(command.action,Action::Prepare|Action::Release|Action::Reserve){
            let snapshot=super::remote_snapshot::read(snapshot.ok_or_else(||deny("verified final snapshot file required"))?)?;
            let now=super::remote_snapshot::now_ms()?;
            if Some(snapshot.digest.as_str())!=command.snapshot_digest.as_deref()||snapshot.source.agent_id!=command.agent_id
                ||snapshot.source.root_store_id!=command.source.root_store_id||snapshot.source.boot!=command.source.host_boot_id
                ||snapshot.request.expires_at_ms<=now{return Err(deny("snapshot is not the exact final source manifest"));}
            if matches!(command.action,Action::Prepare|Action::Release){
                let current=crate::journal::remote::store_identity(&self.db)?;
                let profile=super::residency::validated_profile(&self.db)?.ok_or_else(||deny("source resident absent"))?;
                let journal:u64=self.db.query_row("SELECT COALESCE(MAX(seq),0) FROM journal_events",[],|r|r.get(0))?;
                let admissions:u64=self.db.query_row("SELECT COALESCE(MAX(seq),0) FROM admission_events",[],|r|r.get(0))?;
                if current.root_store_id!=snapshot.source.root_store_id||current.store_incarnation!=snapshot.source.store_incarnation
                    ||profile.0!=snapshot.source.agent_id||profile.1!=snapshot.source.resident_revision
                    ||journal!=snapshot.source.journal_event_highwater||admissions!=snapshot.source.admission_event_highwater{return Err(deny("source changed after final snapshot sealing"));}
                final_source=Some(snapshot.source);
            }
        }
        let transfer=command.transfer_id.clone().ok_or_else(||deny("transfer absent"))?;
        if matches!(command.action,Action::Prepare|Action::Release){super::remote_snapshot::settled(&self.db,super::remote_snapshot::now_ms()?)?;}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(snapshot)=&final_source {
            super::remote_snapshot::settled(&tx,super::remote_snapshot::now_ms()?)?;
            let current=crate::journal::remote::store_identity(&tx)?;
            let profile=super::residency::validated_profile(&tx)?.ok_or_else(||deny("source resident absent"))?;
            let journal:u64=tx.query_row("SELECT COALESCE(MAX(seq),0) FROM journal_events",[],|r|r.get(0))?;
            let admissions:u64=tx.query_row("SELECT COALESCE(MAX(seq),0) FROM admission_events",[],|r|r.get(0))?;
            if current.root_store_id!=snapshot.root_store_id||current.store_incarnation!=snapshot.store_incarnation||profile.0!=snapshot.agent_id
                ||profile.1!=snapshot.resident_revision||journal!=snapshot.journal_event_highwater||admissions!=snapshot.admission_event_highwater{return Err(deny("final source changed before native release transaction"));}
        }
        let prior:Option<(String,String)>=tx.query_row("SELECT state,request FROM host_portable_transfers WHERE transfer_id=?1",[&transfer],|r|Ok((bounded(r,0)?,bounded(r,1)?))).optional()?;
        let replay:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_portable_operations WHERE operation_id=?1)",[&command.operation_id],|r|r.get(0))?;
        if replay{let result=retain(&tx,&signed)?;tx.commit()?;return Ok(result);}
        match command.action {
            Action::Prepare=>{if id.phase!="owned"||command.source!=id.current||command.expected_epoch!=id.epoch||command.expected_revision!=id.revision||prior.is_some(){return Err(deny("source preparation differs from current placement"));}
                tx.execute("INSERT INTO host_portable_transfers VALUES(?1,?2,'prepared',?3)",params![transfer,serde_json::to_string(&command)?,receipt])?;
                tx.execute("UPDATE host_portable_identity SET phase='prepared' WHERE singleton=1",[])?;},
            Action::Release|Action::AbortSource=>source_fence_in(&tx,&command,&receipt)?,
            Action::Reserve=>{if id.phase!="target_inert"||prior.is_some(){return Err(deny("target reservation is not inert"));}
                tx.execute("INSERT INTO host_portable_transfers VALUES(?1,?2,'prepared',?3)",params![transfer,serde_json::to_string(&command)?,receipt])?;},
            Action::AbortTarget=>{if id.phase!="target_inert"{return Err(deny("target already activated"));}
                let (original,raw):(String,String)=tx.query_row("SELECT command,receipt FROM host_portable_latest WHERE singleton=1",[],|r|Ok((bounded(r,0)?,bounded(r,1)?)))?;
                let original:Command=serde_json::from_str(&original)?;let authority:SignedReceipt=serde_json::from_str(&raw)?;
                let proof=valid(VerifiedReceipt::verify(authority,&original,&id.key))?;
                if original.action!=Action::AbortSource||!same_transfer(&original,&command)||!proof.receipt().record.source_aborted||proof.receipt().record.source_release_digest.is_some(){return Err(deny("verified source AbortPrepared receipt required"));}
                let (state,raw)=prior.ok_or_else(||deny("target reservation absent"))?;let prepared:Command=serde_json::from_str(&raw)?;
                if state!="prepared"||!same_transfer(&prepared,&command){return Err(deny("target abort binding changed"));}
                tx.execute("UPDATE host_portable_transfers SET state='aborted',native_receipt=?2 WHERE transfer_id=?1 AND state='prepared'",params![transfer,receipt])?;},
            Action::Activate=>{if id.phase!="activated_paused"||command.expected_epoch!=id.epoch{return Err(deny("TX12 must commit paused before acknowledgement"));}
                let (state,raw)=prior.ok_or_else(||deny("activated reservation absent"))?;let reserved:Command=serde_json::from_str(&raw)?;
                if state!="activated_paused"||!same_transfer_scope(&reserved,&command){return Err(deny("activated reservation binding changed"));}},
            Action::Commit=>{if id.phase!="target_inert"{return Err(deny("commit requester must retain the inert target"));}
                let (state,raw)=prior.ok_or_else(||deny("target readiness receipt absent"))?;let reserved:Command=serde_json::from_str(&raw)?;
                if state!="prepared"||!same_transfer(&reserved,&command){return Err(deny("target commit differs from ready reservation"));}},
            _=>return Err(deny("unsupported transition")),
        }
        let result=retain(&tx,&signed)?;tx.commit()?;Ok(result)}
    pub(crate) fn accept(&mut self,command:&Command,signed:SignedReceipt)->Result<(),Error>{let id=identity(&self.db)?.ok_or_else(||deny("portable identity absent"))?;
        let verified=valid(VerifiedReceipt::verify(signed,command,&id.key))?;accept_in(&mut self.db,&self.root,command,&verified)}
    pub(crate) fn activate(&mut self,command:&Command,signed:SignedReceipt,snapshot:&Path,
        import:impl FnOnce(&Transaction<'_>,&ox_host_wire::remote_snapshot::Snapshot,&Command,&VerifiedReceipt)->Result<(),Error>)->Result<(),Error>{
        let id=identity(&self.db)?.ok_or_else(||deny("inert target absent"))?;
        let proof=valid(VerifiedReceipt::verify(signed,command,&id.key))?;
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        consume_activation_in(&tx,&self.root,command,&proof,snapshot,import)?;tx.commit()?;ox_native::sync_folder(&self.root)?;Ok(())}
    pub(crate) fn original(&self,operation:&str)->Result<Option<SignedCommand>,Error>{if !wire::uuid(operation){return Err(deny("invalid original operation"));}
        let raw:Option<String>=self.db.query_row("SELECT signed_command FROM host_portable_operations WHERE operation_id=?1",[operation],|r|bounded(r,0)).optional()?;
        raw.map(|raw|Ok(serde_json::from_str(&raw)?)).transpose()}
    pub(crate) fn query_command(&self,original:&Command)->Result<SignedCommand,Error>{let mut q=original.clone();q.action=Action::Query;q.target=None;q.transfer_id=None;q.reservation_id=None;q.snapshot_digest=None;q.native_receipt_digest=Some(valid(original.digest())?);
        q.source=original.signer().clone();valid(self.key.sign(q))}
}

fn accept_in(db:&mut Connection,root:&Path,c:&Command,proof:&VerifiedReceipt)->Result<(),Error>{let r=&proof.receipt().record;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let id=identity(&tx)?.ok_or_else(||deny("portable identity absent"))?;
    if r.account_id!=id.account||r.agent_id!=id.agent||proof.receipt().command_digest!=valid(c.digest())?{return Err(deny("placement observation scope differs"));}
    if id.phase=="released"{tx.commit()?;return Ok(());}
    let raw=serde_json::to_string(proof.signed())?;
    tx.execute("INSERT INTO host_portable_latest VALUES(1,?1,?2) ON CONFLICT(singleton) DO UPDATE SET command=excluded.command,receipt=excluded.receipt",params![serde_json::to_string(c)?,raw])?;
    if matches!(c.action,Action::Enroll|Action::Boot){physical(root,&r.current)?;
        require_original(&tx,c)?;
        let boot:String=tx.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
        if r.current.owner_key!=id.owner_key||r.current.host_boot_id!=boot||r.current!=c.target.as_ref().unwrap_or(&c.source).clone()
            ||r.phase!=Phase::Owned||r.transfer_id.is_some(){return Err(deny("fresh boot claim differs from this root and boot"));}
        tx.execute("UPDATE host_portable_identity SET epoch=?1,revision=?2,current=?3,phase='owned',boot=?4,authority_receipt=?5 WHERE singleton=1",params![r.epoch,r.revision,serde_json::to_string(&r.current)?,boot,raw])?;
        tx.execute("INSERT INTO host_portable_boot_receipts VALUES(?1,?2,?3) ON CONFLICT(boot) DO UPDATE SET command=excluded.command,receipt=excluded.receipt",params![boot,serde_json::to_string(c)?,raw])?;
    }else{
        if id.phase=="target_inert" {
            if c.target.as_ref()!=Some(&id.current){return Err(deny("target observation names another reservation root"));}
            tx.execute("UPDATE host_portable_identity SET epoch=?1,revision=?2,authority_receipt=?3 WHERE singleton=1",params![r.epoch,r.revision,raw])?;
        }else{
            if r.epoch!=id.epoch||r.current!=id.current{return Err(deny("placement observation changes source ownership"));}
            tx.execute("UPDATE host_portable_identity SET revision=?1,authority_receipt=?2 WHERE singleton=1",params![r.revision,raw])?;
        }
        if matches!(c.action,Action::AbortSource|Action::AbortTarget)&&r.phase==Phase::Owned&&r.transfer_id.is_none(){
            let transfer=c.transfer_id.as_ref().ok_or_else(||deny("abort transfer missing"))?;
            let state:Option<String>=tx.query_row("SELECT state FROM host_portable_transfers WHERE transfer_id=?1",[transfer],|r|r.get(0)).optional()?;
            if state.as_deref()==Some("aborting")&&id.current==r.current{
                tx.execute("UPDATE host_portable_transfers SET state='aborted' WHERE transfer_id=?1 AND state='aborting'",[transfer])?;
                tx.execute("UPDATE host_portable_identity SET phase='owned' WHERE singleton=1 AND phase='prepared'",[])?;
            }
        }
    }tx.commit()?;Ok(())}

pub(crate) fn boot_request(store:&super::store::Store,root:&Path,operation:&str)->Result<SignedCommand,Error>{let _pin=store.pin();
    if store.journal.database_path()?!=crate::tape::path(root){return Err(deny("host root differs from placement proof root"));}
    let db=store.db()?;let id=identity(&db)?.ok_or_else(||deny("portable enrollment absent"))?;
    if id.phase!="held"{return Err(deny("portable boot is not held"));}physical(root,&id.current)?;
    let mut locks=Vec::new();let directory=root.join("execution-locks");if directory.try_exists()?{super::remote_snapshot::private_root(&directory)?;
        for entry in fs::read_dir(directory)?{let path=entry?.path();if path.extension().is_none_or(|e|e!="lock"){continue;}locks.push(super::remote_snapshot::existing_lock(&path)?);}}
    let mut target=id.current.clone();target.host_boot_id=store.boot().into();
    let proof=wire::hash(serde_json::to_string(&serde_json::json!({"kind":"positive_native_absence","source":id.current,"target":target,"execution_locks":locks.len().to_string()}))?.as_bytes());
    let command=Command{schema:wire::SCHEMA.into(),action:Action::Boot,operation_id:operation.into(),account_id:id.account,agent_id:id.agent,expected_epoch:id.epoch,expected_revision:id.revision,
        source:id.current,target:Some(target),transfer_id:None,reservation_id:None,snapshot_digest:None,native_receipt_digest:Some(proof)};
    let signed=valid(key(root,false)?.sign(command))?;let mut db=store.db()?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;let result=retain(&tx,&signed)?;tx.commit()?;drop(locks);Ok(result)}
pub(crate) fn accept_boot_claim(store:&super::store::Store,root:&Path,command:&Command,signed:SignedReceipt)->Result<(),Error>{let _pin=store.pin();
    let id=identity(&*store.db()?)?.ok_or_else(||deny("portable identity absent"))?;
    if command.action!=Action::Boot{return Err(deny("fresh boot operation required"));}
    let proof=valid(VerifiedReceipt::verify(signed,command,&id.key))?;accept_in(&mut *store.db()?,root,command,&proof)}

pub(crate) fn consume_activation_in(tx:&Transaction<'_>,root:&Path,c:&Command,proof:&VerifiedReceipt,snapshot_path:&Path,
    import:impl FnOnce(&Transaction<'_>,&ox_host_wire::remote_snapshot::Snapshot,&Command,&VerifiedReceipt)->Result<(),Error>)->Result<(),Error>{
    let id=identity(tx)?.ok_or_else(||deny("target must be explicitly reserved inert"))?;let r=&proof.receipt().record;
    if proof.signed().authority_key!=id.key||proof.receipt().command_digest!=valid(c.digest())?||c.action!=Action::Commit||r.phase!=Phase::Committed||r.account_id!=id.account||r.agent_id!=id.agent
        ||r.current.owner_key!=id.owner_key||Some(&r.current)!=c.target.as_ref()||r.snapshot_digest!=c.snapshot_digest||r.reservation_id!=c.reservation_id{return Err(deny("activation differs from committed target"));}
    physical(root,&r.current)?;
    require_original(tx,c)?;
    let transfer=c.transfer_id.as_ref().ok_or_else(||deny("transfer absent"))?;
    let (state,request,retained):(String,String,String)=tx.query_row("SELECT state,request,native_receipt FROM host_portable_transfers WHERE transfer_id=?1",[transfer],|r|Ok((bounded(r,0)?,bounded(r,1)?,bounded(r,2)?)))?;
    let reserved:Command=serde_json::from_str(&request)?;
    if state=="activated_paused" {
        let retained:SignedReceipt=serde_json::from_str(&retained)?;
        if !same_transfer(&reserved,c)||&retained!=proof.signed(){return Err(deny("activation replay changed original committed proof"));}
        let resident=super::residency::validated_profile(tx)?.ok_or_else(||deny("activated resident missing"))?;
        if resident.0!=id.agent{return Err(deny("activation replay names another resident"));}
        return Ok(());
    }
    if !same_transfer(&reserved,c)||state!="prepared"||id.phase!="target_inert"{return Err(deny("reservation already consumed or changed"));}
    let snapshot=super::remote_snapshot::read(snapshot_path)?;
    if Some(snapshot.digest.as_str())!=c.snapshot_digest.as_deref()||snapshot.source.agent_id!=c.agent_id
        ||snapshot.source.root_store_id!=c.source.root_store_id||snapshot.source.boot!=c.source.host_boot_id{return Err(deny("activation archive differs from final committed snapshot"));}
    import(tx,&snapshot,c,proof)?;let resident=super::residency::validated_profile(tx)?.ok_or_else(||deny("target resident not imported"))?;
    if resident.0!=id.agent||resident.2!=ox_core::ResidentMode::Paused{return Err(deny("target activation must remain paused"));}
    let raw=serde_json::to_string(proof.signed())?;
    tx.execute("UPDATE host_portable_transfers SET state='activated_paused',native_receipt=?2 WHERE transfer_id=?1 AND state='prepared'",params![transfer,raw])?;
    tx.execute("UPDATE host_portable_identity SET epoch=?1,revision=?2,current=?3,phase='activated_paused',boot=?4,authority_receipt=?5 WHERE singleton=1 AND phase='target_inert'",params![r.epoch,r.revision,serde_json::to_string(&r.current)?,r.current.host_boot_id,raw])?;
    tx.execute("INSERT INTO host_portable_boot_receipts VALUES(?1,?2,?3)",params![r.current.host_boot_id,serde_json::to_string(c)?,raw])?;Ok(())}

