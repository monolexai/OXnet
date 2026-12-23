use super::remote_snapshot::{self,denied};
use crate::Error;
use oxv1_wire::remote_artifact::{self as wire,Offer,Status};
use rusqlite::{Connection,OptionalExtension,params,TransactionBehavior};
use sha2::{Digest,Sha256};
use std::{fs::{self,File,OpenOptions},io::{Read,Write},os::unix::fs::{DirBuilderExt,OpenOptionsExt,MetadataExt,PermissionsExt},path::{Path,PathBuf}};
pub(crate) const DEFAULT_QUOTA:u64=512*1024*1024;
pub(crate) struct Store {root:PathBuf,quota:u64,readonly:bool}
fn dir(path:&Path)->Result<(),Error> {match fs::DirBuilder::new().mode(0o700).create(path){Ok(())=>{},Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>{},Err(e)=>return Err(e.into())};remote_snapshot::private_root(path)}
fn object_name(digest:&str)->Result<&str,Error> {if !oxv1_wire::remote::valid_digest(digest){return Err(denied("invalid artifact address"));}Ok(&digest[7..])}
fn regular(path:&Path,limit:u64)->Result<File,Error> {
    let file=OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(path)?;let m=file.metadata()?;
    if !m.is_file() || m.len()>limit {return Err(denied("artifact file type, ownership or size invalid"));}Ok(file)
}
fn verify(path:&Path,bytes:u64,digest:&str)->Result<File,Error> {
    let mut file=regular(path,bytes)?;if file.metadata()?.len()!=bytes{return Err(denied("artifact size mismatch"));}
    let mut hash=Sha256::new();let mut count=0u64;let mut buffer=[0u8;65536];loop{let n=file.read(&mut buffer)?;if n==0{break;}count+=n as u64;if count>bytes{return Err(denied("artifact grew while verifying"));}hash.update(&buffer[..n]);}
    if count!=bytes || format!("sha256:{:x}",hash.finalize())!=digest{return Err(denied("artifact content digest mismatch"));}
    use std::io::Seek;file.rewind()?;Ok(file)
}
impl Store {
    pub(crate) fn open(root:&Path,quota:u64)->Result<Self,Error> {
        remote_snapshot::new_path(root)?;
        if root.try_exists()?{let mut existing=Self::read(root)?;remote_snapshot::private_root(&root.join("chunks"))?;
            existing.readonly=false;return Ok(existing);}
        dir(root)?;dir(&root.join("chunks"))?;dir(&root.join("objects"))?;
        let lock=root.join("store.lock");if !lock.try_exists()? {drop(remote_snapshot::create_file(&lock)?);}
        let _guard=remote_snapshot::existing_lock(&lock)?;
        let path=root.join("index.db");if !path.try_exists()? {drop(remote_snapshot::create_file(&path)?);}
        let db=Connection::open(&path)?;db.execute_batch("PRAGMA synchronous=FULL;PRAGMA busy_timeout=500;
            CREATE TABLE IF NOT EXISTS artifact_store(singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,quota INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS artifact_offers(operation_id TEXT PRIMARY KEY,offer TEXT NOT NULL,bytes INTEGER NOT NULL,state TEXT NOT NULL CHECK(state IN('offered','sealed')));
            CREATE TABLE IF NOT EXISTS artifact_chunks(operation_id TEXT NOT NULL,idx INTEGER NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(operation_id,idx));")?;
        let old:Option<u64>=db.query_row("SELECT quota FROM artifact_store WHERE singleton=1",[],|r|r.get(0)).optional()?;
        if old.is_none(){db.execute("INSERT INTO artifact_store VALUES(1,1,?1)",[quota])?;}
        File::open(root)?.sync_all()?;File::open(root.parent().unwrap())?.sync_all()?;Ok(Self{root:root.into(),quota,readonly:false})
    }
    pub(crate) fn read(root:&Path)->Result<Self,Error> {
        remote_snapshot::private_root(root)?;remote_snapshot::private_root(&root.join("objects"))?;
        let db=remote_snapshot::reader(&root.join("index.db"))?;
        let q:u64=db.query_row("SELECT quota FROM artifact_store WHERE singleton=1",[],|r|r.get(0))?;
        Ok(Self{root:root.into(),quota:q,readonly:true})
    }
    fn db(&self)->Result<Connection,Error> {if self.readonly{remote_snapshot::reader(&self.root.join("index.db"))}else{let db=Connection::open(self.root.join("index.db"))?;db.execute_batch("PRAGMA synchronous=FULL;PRAGMA busy_timeout=500;")?;Ok(db)}}
    fn guard(&self)->Result<File,Error>{if self.readonly{return Err(denied("artifact reader cannot mutate"));}remote_snapshot::existing_lock(&self.root.join("store.lock"))}
    fn offered(db:&Connection,operation:&str)->Result<(Offer,bool),Error> {
        if !oxv1_wire::remote::canonical_uuid(operation){return Err(denied("invalid artifact operation"));}
        let (raw,state):(String,String)=db.query_row("SELECT CASE WHEN length(CAST(offer AS BLOB))<=32768 THEN offer END,state FROM artifact_offers WHERE operation_id=?1",[operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let offer:Offer=serde_json::from_str(&raw)?;Ok((offer,state=="sealed"))
    }
    pub(crate) fn offer(&self,offer:&Offer)->Result<Status,Error> {
        let _guard=self.guard()?;let mut db=self.db()?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM artifact_offers WHERE operation_id=?1)",[&offer.operation_id],|r|r.get(0))?;
        if exists{if Self::offered(&tx,&offer.operation_id)?.0!=*offer{return Err(denied("artifact offer replay changed"));}}else{
            let held:u64=tx.query_row("SELECT COALESCE(SUM(bytes),0)*2+COUNT(*)*65536 FROM artifact_offers",[],|r|r.get(0))?;
            if held.checked_add(offer.bytes*2+wire::OFFER_RESERVE_BYTES).is_none_or(|n|n>self.quota){return Err(Error::Budget("artifact quota must be reserved before chunks".into()));}
            dir(&self.root.join("chunks").join(&offer.operation_id))?;
            tx.execute("INSERT INTO artifact_offers VALUES(?1,?2,?3,'offered')",params![offer.operation_id,serde_json::to_string(offer)?,offer.bytes])?;
        }tx.commit()?;self.query(&offer.operation_id)
    }
    pub(crate) fn write_chunk(&self,operation:&str,index:u32,bytes:&[u8])->Result<Status,Error> {
        if bytes.len()>wire::CHUNK_BYTES{return Err(denied("chunk exceeds file rail bound"));}
        let _guard=self.guard()?;let db=self.db()?;let (offer,_)=Self::offered(&db,operation)?;
        let chunk=offer.chunks.get(index as usize).ok_or_else(||denied("chunk index outside reserved manifest"))?;
        if bytes.len() as u64!=chunk.bytes || wire::digest(bytes)!=chunk.digest{return Err(denied("chunk differs from reserved manifest"));}
        let path=self.root.join("chunks").join(operation).join(index.to_string());
        if path.try_exists()?{
            let held=regular(&path,chunk.bytes).and_then(|mut existing|->Result<Vec<u8>,Error>{let mut prefix=Vec::new();existing.read_to_end(&mut prefix)?;Ok(prefix)})
                .ok().filter(|prefix|bytes.starts_with(prefix));
            match held {
                Some(prefix) if prefix.len()<bytes.len()=>{let mut out=OpenOptions::new().append(true).open(&path)?;out.write_all(&bytes[prefix.len()..])?;out.sync_all()?;},
                Some(_)=>{},
                None=>{fs::remove_file(&path)?;let mut out=remote_snapshot::create_file(&path)?;out.write_all(bytes)?;out.sync_all()?;File::open(path.parent().unwrap())?.sync_all()?;},
            }
            drop(verify(&path,chunk.bytes,&chunk.digest)?);
        }else{
            let mut file=remote_snapshot::create_file(&path)?;file.write_all(bytes)?;file.sync_all()?;File::open(path.parent().unwrap())?.sync_all()?;
        }
        db.execute("INSERT INTO artifact_chunks VALUES(?1,?2,?3) ON CONFLICT(operation_id,idx) DO NOTHING",params![operation,index,chunk.digest])?;
        self.query(operation)
    }
    pub(crate) fn query(&self,operation:&str)->Result<Status,Error> {
        let db=self.db()?;let (offer,sealed)=Self::offered(&db,operation)?;let mut received=Vec::new();
        let mut q=db.prepare("SELECT idx FROM artifact_chunks WHERE operation_id=?1 ORDER BY idx LIMIT 129")?;let mut rows=q.query([operation])?;
        while let Some(row)=rows.next()?{received.push(row.get(0)?);}
        Ok(Status{offer,received,sealed})
    }
    pub(crate) fn seal(&self,operation:&str)->Result<Status,Error> {
        let _guard=self.guard()?;let db=self.db()?;let (offer,sealed)=Self::offered(&db,operation)?;
        if sealed{return self.query(operation);}
        let status=self.query(operation)?;if status.received.len()!=offer.chunks.len(){return Err(denied("artifact has missing reserved chunks"));}
        let object=self.root.join("objects").join(object_name(&offer.artifact_digest)?);
        if object.try_exists()?{drop(verify(&object,offer.bytes,&offer.artifact_digest)?);}else{
            let staging=self.root.join("chunks").join(operation).join("complete");
            if !staging.try_exists()?{drop(remote_snapshot::create_file(&staging)?);}
            let assemble=|mut written:u64|->Result<bool,Error>{
                let mut prefix=OpenOptions::new().read(true).open(&staging)?;let mut out=OpenOptions::new().append(true).open(&staging)?;
                let mut offset=0u64;let mut scratch=[0u8;65536];let mut old=[0u8;65536];
                for chunk in &offer.chunks{let mut input=verify(&self.root.join("chunks").join(operation).join(chunk.index.to_string()),chunk.bytes,&chunk.digest)?;
                    loop{let n=input.read(&mut scratch)?;if n==0{break;}let retained=(written.saturating_sub(offset)).min(n as u64) as usize;
                        if retained>0{prefix.read_exact(&mut old[..retained])?;if old[..retained]!=scratch[..retained]{return Ok(false);}}
                        if retained<n{out.write_all(&scratch[retained..n])?;written+=n as u64-retained as u64;}offset+=n as u64;
                    }
                }out.sync_all()?;Ok(true)
            };
            let held=fs::metadata(&staging)?.len();
            if held>offer.bytes || !assemble(held)?{fs::remove_file(&staging)?;drop(remote_snapshot::create_file(&staging)?);assemble(0)?;}
            drop(verify(&staging,offer.bytes,&offer.artifact_digest)?);
            fs::hard_link(&staging,&object)?;fs::remove_file(&staging)?;fs::set_permissions(&object,fs::Permissions::from_mode(0o400))?;File::open(object.parent().unwrap())?.sync_all()?;
        }
        db.execute("UPDATE artifact_offers SET state='sealed' WHERE operation_id=?1 AND state='offered'",[operation])?;self.query(operation)
    }
    pub(crate) fn open_object(&self,digest:&str,bytes:u64)->Result<File,Error> {
        if bytes>wire::MAX_BYTES{return Err(denied("object size outside artifact profile"));}
        verify(&self.root.join("objects").join(object_name(digest)?),bytes,digest)
    }
}

pub(crate) fn sidecar(snapshot:&Path)->Result<PathBuf,Error>{let name=snapshot.file_name().and_then(|s|s.to_str()).ok_or_else(||denied("snapshot artifact sibling name invalid"))?;Ok(snapshot.with_file_name(format!("{name}.artifacts")))}
fn file_offer(path:&Path,operation:String)->Result<Offer,Error>{
    let mut file=regular(path,wire::MAX_BYTES)?;let mut full=Sha256::new();let mut chunks=Vec::new();let mut total=0;
    loop{let mut bytes=vec![0;wire::CHUNK_BYTES];let mut used=0;while used<bytes.len(){let n=file.read(&mut bytes[used..])?;if n==0{break;}used+=n;}if used==0{break;}bytes.truncate(used);full.update(&bytes);total+=used as u64;chunks.push(wire::Chunk{index:chunks.len() as u32,bytes:used as u64,digest:wire::digest(&bytes)});if total>wire::MAX_BYTES{return Err(denied("workspace file too large"));}}
    let offer=Offer{operation_id:operation,artifact_digest:format!("sha256:{:x}",full.finalize()),bytes:total,chunks};offer.validate().map_err(|_|denied("workspace file exceeds artifact profile"))?;Ok(offer)
}
pub(crate) fn capture_workspace(selection:&oxv1_wire::remote_snapshot::WorkspaceSelection,operation:&str,store:&Store)->Result<oxv1_wire::remote_snapshot::WorkspaceArchive,Error>{
    use oxv1_wire::remote_snapshot::{WorkspaceArchive,WorkspaceEntry,WorkspaceKind};
    let root=Path::new(&selection.path);let auth=crate::auth_context::host_value();
    if let Some(path)=auth["auth_path"].as_str(){let path=Path::new(path);if path.starts_with(root)||path.parent().is_some_and(|p|root.starts_with(p)){return Err(denied("selected workspace overlaps native credential owner"));}}
    let before=super::remote_workspace::inspect(root)?;let mut entries=Vec::new();let mut omitted=Vec::new();let mut pending=vec![root.to_path_buf()];let mut bytes=0u64;
    while let Some(directory)=pending.pop(){let mut children=fs::read_dir(&directory)?.map(|e|e.map(|e|e.path())).collect::<Result<Vec<_>,_>>()?;children.sort();
        for path in children{if entries.len()>=4096{return Err(denied("workspace entry bound exceeded"));}let relative=path.strip_prefix(root).map_err(|_|denied("workspace member escaped"))?.to_str().ok_or_else(||denied("non UTF8 member"))?.to_string();
            if !oxv1_wire::remote_snapshot::member_name(&relative){return Err(denied("unsafe workspace member"));}let m=fs::symlink_metadata(&path)?;
            if m.is_dir()&&!m.file_type().is_symlink(){pending.push(path);entries.push(WorkspaceEntry{path:relative,content:WorkspaceKind::Directory});}
            else if m.is_file()&&!m.file_type().is_symlink(){
                if m.len()>wire::MAX_BYTES{omitted.push(relative);continue;}
                let hash=Sha256::digest(format!("{operation}\0{}\0{relative}",selection.resource_id).as_bytes());let mut uuid=[0u8;16];uuid.copy_from_slice(&hash[..16]);uuid[6]=(uuid[6]&15)|64;uuid[8]=(uuid[8]&63)|128;
                let offer=file_offer(&path,uuid::Uuid::from_bytes(uuid).to_string())?;store.offer(&offer)?;let mut input=regular(&path,offer.bytes)?;
                for chunk in &offer.chunks{let mut raw=vec![0;chunk.bytes as usize];input.read_exact(&mut raw)?;store.write_chunk(&offer.operation_id,chunk.index,&raw)?;}
                store.seal(&offer.operation_id)?;bytes=bytes.checked_add(offer.bytes).filter(|n|*n<=wire::MAX_BYTES).ok_or_else(||denied("workspace aggregate byte bound exceeded"))?;
                entries.push(WorkspaceEntry{path:relative,content:WorkspaceKind::File{offer,executable:m.mode()&0o111!=0}});
            }else{return Err(denied("workspace symlink, hardlink or special member refused"));}
        }
    }entries.sort_by(|a,b|a.path.cmp(&b.path));
    #[derive(serde::Serialize)]struct Inspected<'a>{path:&'a str,kind:&'static str,bytes:u64,executable:bool,digest:Option<&'a str>}
    let inspected:Vec<_>=entries.iter().map(|e|match &e.content{WorkspaceKind::Directory=>Inspected{path:&e.path,kind:"directory",bytes:0,executable:false,digest:None},WorkspaceKind::File{offer,executable}=>Inspected{path:&e.path,kind:"file",bytes:offer.bytes,executable:*executable,digest:Some(&offer.artifact_digest)}}).collect();
    let mut hash=Sha256::new();hash.update(b"ox.remote.workspace-artifacts.ascii.v1");hash.update([0]);hash.update(serde_json::to_vec(&inspected)?);
    if !omitted.is_empty(){hash.update([0]);hash.update(serde_json::to_vec(&omitted)?);}
    let mut archive=WorkspaceArchive{selection:selection.clone(),source_binding_digest:before.binding_digest,inspection_digest:format!("sha256:{:x}",hash.finalize()),entries,bytes,digest:String::new(),omitted};
    archive.digest=archive.computed_digest().map_err(|_|denied("workspace manifest cannot be sealed"))?;archive.validate().map_err(|_|denied("workspace manifest invalid"))?;Ok(archive)
}
pub(crate) fn restore_workspace(store:&Store,archive:&oxv1_wire::remote_snapshot::WorkspaceArchive,destination:&Path)->Result<(),Error>{
    use oxv1_wire::remote_snapshot::WorkspaceKind;archive.validate().map_err(|_|denied("workspace manifest invalid before extraction"))?;
    remote_snapshot::new_path(destination)?;fs::DirBuilder::new().mode(0o700).create(destination)?;let identity=crate::execution_context::Identity::capture(destination)?;
    for entry in &archive.entries{let path=destination.join(&entry.path);let parent=path.parent().unwrap();crate::execution_context::Identity::capture_child(destination,&identity,parent)?;
        match &entry.content{WorkspaceKind::Directory=>{fs::DirBuilder::new().mode(0o700).create(&path)?;},WorkspaceKind::File{offer,executable}=>{
            let mut input=store.open_object(&offer.artifact_digest,offer.bytes)?;let mut output=remote_snapshot::create_file(&path)?;
            let mut copied=0u64;let mut hash=Sha256::new();let mut buffer=[0u8;65536];loop{let n=input.read(&mut buffer)?;if n==0{break;}copied+=n as u64;if copied>offer.bytes{return Err(denied("sealed workspace object grew while extracting"));}hash.update(&buffer[..n]);output.write_all(&buffer[..n])?;}
            if copied!=offer.bytes||format!("sha256:{:x}",hash.finalize())!=offer.artifact_digest{return Err(denied("sealed workspace object changed while extracting"));}output.sync_all()?;
            fs::set_permissions(&path,fs::Permissions::from_mode(if *executable{0o700}else{0o600}))?;
        }}File::open(parent)?.sync_all()?;
    }File::open(destination)?.sync_all()?;Ok(())
}

