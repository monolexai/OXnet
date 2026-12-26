use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub const ID_SCHEMA: &str = "monolex.runtime.identity.v0";
pub const KNW_SCHEMA: &str = "monolex.runtime.knw.v0";
pub const LOAD_SCHEMA: &str = "monolex.runtime.identity.load.v0";

#[derive(Debug)]
pub struct SurfaceError(pub String);

impl std::fmt::Display for SurfaceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

type Result<T> = std::result::Result<T, SurfaceError>;

fn io_err(e: std::io::Error) -> SurfaceError {
    SurfaceError(e.to_string())
}

fn usage(s: impl Into<String>) -> SurfaceError {
    SurfaceError(format!("usage: {}", s.into()))
}

fn custody(s: impl Into<String>) -> SurfaceError {
    SurfaceError(s.into())
}

fn identity_root() -> Result<PathBuf> {
    crate::runtime_root()
        .map(|root| root.join("identity"))
        .map_err(|error| custody(error.to_string()))
}

fn safe_id(id: &str, prefix: &str) -> Result<()> {
    if !id.starts_with(prefix)
        || id.len() < prefix.len() + 8
        || id.contains('/')
        || id.contains('\0')
        || id.contains("..")
    {
        return Err(custody(format!("bad id {id}")));
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(custody(format!("bad id {id}")));
    }
    Ok(())
}

#[cfg(windows)]
fn chmod(_: &Path, _: u32) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = fs::metadata(path).map_err(io_err)?.permissions();
    perms.set_mode(mode);
    fs::set_permissions(path, perms).map_err(io_err)?;
    Ok(())
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(io_err)?;
        chmod(dir, 0o700)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp).map_err(io_err)?;
        f.write_all(bytes).map_err(io_err)?;
        if !bytes.ends_with(b"\n") {
            f.write_all(b"\n").map_err(io_err)?;
        }
    }
    chmod(&tmp, 0o600)?;
    fs::rename(&tmp, path).map_err(io_err)?;
    chmod(path, 0o600)?;
    Ok(())
}

fn mint(prefix: &str) -> String {
    format!("{prefix}{}", uuid::Uuid::new_v4().simple())
}

#[derive(Serialize, Deserialize, Clone)]
pub struct IdMeta {
    pub schema: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default)]
    pub frozen: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub home_thread: String,
    pub created_at: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct KnwMeta {
    pub schema: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default)]
    pub sealed: bool,
    #[serde(default)]
    pub globalize: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub steward: String,
    pub created_at: String,
}

fn now_ms() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().to_string())
        .unwrap_or_else(|_| "0".into())
}

fn id_dir(id: &str) -> Result<PathBuf> {
    safe_id(id, "idt_")?;
    Ok(identity_root()?.join("identities").join(id))
}

fn knw_dir(id: &str) -> Result<PathBuf> {
    safe_id(id, "knw_")?;
    Ok(identity_root()?.join("knowledge").join(id))
}

pub fn id_create(name: &str) -> Result<IdMeta> {
    let id = mint("idt_");
    let meta = IdMeta {
        schema: ID_SCHEMA.into(),
        id: id.clone(),
        name: name.trim().chars().take(72).collect(),
        frozen: false,
        home_thread: String::new(),
        created_at: now_ms(),
    };
    let dir = id_dir(&id)?;
    fs::create_dir_all(dir.join("shard")).map_err(io_err)?;
    chmod(&dir, 0o700)?;
    chmod(&dir.join("shard"), 0o700)?;
    write_private(
        &dir.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    Ok(meta)
}

pub fn id_get(id: &str) -> Result<IdMeta> {
    id_get_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?,id)
}
pub fn id_get_at(root:&Path,id:&str)->Result<IdMeta> {
    safe_id(id,"idt_")?;
    read_metadata(&root.join("identity/identities").join(id).join("meta.json"),id)
}

pub fn id_list() -> Result<Vec<IdMeta>> {
    let root = identity_root()?.join("identities");
    let mut out:Vec<IdMeta> = metadata_catalog(&root,"idt_")?;
    out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Ok(out)
}

pub fn id_set_home(id: &str, thread_id: &str) -> Result<IdMeta> {
    let mut meta = id_get(id)?;
    meta.home_thread = thread_id.into();
    write_private(
        &id_dir(id)?.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    Ok(meta)
}

pub fn id_freeze(id: &str) -> Result<IdMeta> {
    let mut meta = id_get(id)?;
    meta.frozen = true;
    write_private(
        &id_dir(id)?.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    Ok(meta)
}

pub fn id_shard_path(id: &str) -> Result<PathBuf> {
    Ok(id_dir(id)?.join("shard").join("notes.jsonl"))
}

pub fn id_remember(id: &str, text: &str) -> Result<()> {
    let meta = id_get(id)?;
    if meta.frozen {
        return Err(usage("identity is frozen"));
    }
    let t = text.trim();
    if t.is_empty() {
        return Err(usage("empty remember"));
    }
    let path = id_shard_path(id)?;
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(io_err)?;
        chmod(dir, 0o700)?;
    }
    let line = json!({"ts": now_ms(), "text": t});
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(io_err)?;
    writeln!(f, "{line}").map_err(io_err)?;
    chmod(&path, 0o600)?;
    Ok(())
}

pub fn id_shard_slice(id: &str, limit: usize) -> Result<Vec<String>> {
    id_shard_slice_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?,id,limit)
}
fn id_shard_slice_at(root:&Path,id:&str,limit:usize)->Result<Vec<String>> {
    use ox_native::OpenOptionsExt;
    let _=id_get_at(root,id)?;
    let path = root.join("identity/identities").join(id).join("shard/notes.jsonl");
    let mut file=match fs::OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK).open(path) {
        Ok(file)=>file,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]),Err(e)=>return Err(io_err(e)),
    };
    let meta=file.metadata().map_err(io_err)?;
    if !meta.is_file(){return Err(custody("identity shard is not a regular file"));}
    read_shard_tail(&mut file,meta.len(),limit)
}

fn read_shard_tail(reader:&mut (impl std::io::Read+std::io::Seek),mut end:u64,count:usize)->Result<Vec<String>> {
    let mut out=Vec::new();if count==0{return Ok(out);}
    let mut reverse_line=Vec::new();let mut chunk=[0u8;4096];
    let accept=|line:&mut Vec<u8>,out:&mut Vec<String>| {
        line.reverse();
        if let Ok(value)=serde_json::from_slice::<serde_json::Value>(line) {
            if let Some(text)=value.get("text").and_then(|v|v.as_str()){out.push(text.to_string());}
        }
        line.clear();
    };
    while end>0 {
        let n=end.min(chunk.len() as u64) as usize;
        end-=n as u64;
        reader.seek(std::io::SeekFrom::Start(end)).map_err(io_err)?;
        reader.read_exact(&mut chunk[..n]).map_err(io_err)?;
        for &byte in chunk[..n].iter().rev() {
            if byte==b'\n' {
                accept(&mut reverse_line,&mut out);
                if out.len()==count {out.reverse();return Ok(out);}
            } else {
                if reverse_line.len()==reverse_line.capacity(){
                    let capacity=reverse_line.len().saturating_add(1).max(reverse_line.capacity().saturating_mul(2));
                    reverse_line.try_reserve_exact(capacity-reverse_line.len()).map_err(|_|custody("identity shard allocation unavailable"))?;
                }
                reverse_line.push(byte);
            }
        }
    }
    accept(&mut reverse_line,&mut out);out.reverse();Ok(out)
}

pub fn knw_create(name: &str, body: &str, steward: &str) -> Result<KnwMeta> {
    if !steward.is_empty() {
        let _ = id_get(steward)?;
    }
    let id = mint("knw_");
    let meta = KnwMeta {
        schema: KNW_SCHEMA.into(),
        id: id.clone(),
        name: name.trim().chars().take(72).collect(),
        sealed: false,
        globalize: false,
        steward: steward.trim().to_string(),
        created_at: now_ms(),
    };
    let dir = knw_dir(&id)?;
    fs::create_dir_all(&dir).map_err(io_err)?;
    chmod(&dir, 0o700)?;
    write_private(
        &dir.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    write_private(dir.join("body.md").as_path(), body.as_bytes())?;
    Ok(meta)
}

pub fn knw_get(id: &str) -> Result<KnwMeta> {
    knw_get_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?,id)
}
fn knw_get_at(root:&Path,id:&str)->Result<KnwMeta> {
    safe_id(id,"knw_")?;
    read_metadata(&root.join("identity/knowledge").join(id).join("meta.json"),id)
}

pub fn knw_body(id: &str) -> Result<String> {
    fs::read_to_string(knw_dir(id)?.join("body.md")).map_err(io_err)
}

pub fn knw_list() -> Result<Vec<KnwMeta>> {
    knw_list_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?)
}
fn knw_list_at(root:&Path)->Result<Vec<KnwMeta>> {
    let root = root.join("identity/knowledge");
    let mut out:Vec<KnwMeta> = metadata_catalog(&root,"knw_")?;
    out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Ok(out)
}

fn read_metadata<T:serde::de::DeserializeOwned>(path:&Path,id:&str)->Result<T> {
    let raw=crate::system_prompt::read_text(path).map_err(|e|custody(e.to_string()))?
        .ok_or_else(||custody(format!("missing metadata for {id}")))?;
    let value:serde_json::Value=serde_json::from_str(&raw).map_err(|e|custody(e.to_string()))?;
    if value["id"]!=id {return Err(custody("metadata identity/schema mismatch"));}
    serde_json::from_value(value).map_err(|e|custody(e.to_string()))
}
fn metadata_catalog<T:serde::de::DeserializeOwned>(root:&Path,prefix:&str)->Result<Vec<T>> {
    let entries=match fs::read_dir(root) {Ok(entries)=>entries,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]),Err(e)=>return Err(io_err(e))};
    let mut out=Vec::new();
    for entry in entries {
        let Ok(entry)=entry else {continue};let name=entry.file_name().to_string_lossy().into_owned();
        if safe_id(&name,prefix).is_err(){continue;}
        if let Ok(meta)=read_metadata(&entry.path().join("meta.json"),&name) {out.push(meta);}
    }
    Ok(out)
}

pub fn knw_slice(id: &str, budget: usize) -> Result<String> {
    knw_slice_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?,id,budget)
}
fn knw_slice_at(root:&Path,id:&str,budget:usize)->Result<String> {
    use ox_native::OpenOptionsExt;
    let _=knw_get_at(root,id)?;
    let file=fs::OpenOptions::new().read(true).custom_flags(ox_native::O_NONBLOCK)
        .open(root.join("identity/knowledge").join(id).join("body.md")).map_err(io_err)?;
    if !file.metadata().map_err(io_err)?.is_file(){return Err(custody("knowledge body is not a regular file"));}
    read_character_slice(std::io::BufReader::with_capacity(8192,file),budget)
}

fn read_character_slice(mut reader:impl std::io::Read,characters:usize)->Result<String> {
    let mut out=String::new();
    for index in 0..=characters {
        let mut encoded=[0u8;4];
        let count=loop {match reader.read(&mut encoded[..1]) {
            Err(e) if e.kind()==std::io::ErrorKind::Interrupted=>continue,
            result=>break result.map_err(io_err)?,
        }};
        if count==0{return Ok(out);}
        let width=match encoded[0] {0..=0x7f=>1,0xc2..=0xdf=>2,0xe0..=0xef=>3,0xf0..=0xf4=>4,_=>return Err(custody("invalid UTF-8 knowledge body"))};
        reader.read_exact(&mut encoded[1..width]).map_err(io_err)?;
        let character=std::str::from_utf8(&encoded[..width]).map_err(|_|custody("invalid UTF-8 knowledge body"))?;
        let fragment=if index==characters {"\n…"}else{character};
        let next=out.len()+fragment.len();
        if next>out.capacity(){
            let capacity=next.max(out.capacity().saturating_mul(2));
            out.try_reserve_exact(capacity-out.len()).map_err(|_|custody("knowledge slice allocation unavailable"))?;
        }
        out.push_str(fragment);
        if index==characters{return Ok(out);}
    }
    Ok(out)
}

pub fn knw_seal(id: &str) -> Result<KnwMeta> {
    let mut meta = knw_get(id)?;
    meta.sealed = true;
    write_private(
        &knw_dir(id)?.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    Ok(meta)
}

pub fn knw_write(id: &str, body: &str) -> Result<()> {
    let meta = knw_get(id)?;
    if meta.sealed {
        return Err(usage("knowledge is sealed"));
    }
    write_private(knw_dir(id)?.join("body.md").as_path(), body.as_bytes())?;
    Ok(())
}

pub fn knw_globalize(id: &str, on: bool) -> Result<KnwMeta> {
    let mut meta = knw_get(id)?;
    meta.globalize = on;
    write_private(
        &knw_dir(id)?.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap().as_bytes(),
    )?;
    Ok(meta)
}

#[derive(Clone)]
pub struct PatchBind {
    pub class: String,
    pub name: String,
    pub knw: Option<String>,
}

pub fn compose_load(
    thread_id: &str,
    callsign: &str,
    as_id: Option<&str>,
    patches: &[PatchBind],
    budget: usize,
) -> Result<serde_json::Value> {
    compose_load_at(&crate::runtime_root().map_err(|e|custody(e.to_string()))?,thread_id,callsign,as_id,patches,budget)
}
pub fn compose_load_at(root:&Path,thread_id:&str,callsign:&str,as_id:Option<&str>,patches:&[PatchBind],budget:usize)->Result<serde_json::Value> {
    let mut knowledge = Vec::new();
    let mut prefix = String::new();
    let mut seen = std::collections::BTreeSet::new();
    for meta in knw_list_at(root)? {
        if !meta.globalize {
            continue;
        }
        if !seen.insert(meta.id.clone()) {
            continue;
        }
        let Ok(slice) = knw_slice_at(root,&meta.id, budget) else {
            continue;
        };
        if !slice.trim().is_empty() {
            for fragment in ["# ",if meta.name.is_empty(){meta.id.as_str()}else{meta.name.as_str()}," (global)\n",slice.trim(),"\n\n"] {
                prefix.push_str(fragment);
            }
        }
        let entry=json!({
            "id": meta.id,
            "name": meta.name,
            "via": "globalize",
            "class": "qualification",
            "sealed": meta.sealed,
            "slice": slice,
        });knowledge.push(entry);
    }
    for p in patches {
        let Some(kid) = p.knw.as_deref() else {
            continue;
        };
        if !seen.insert(kid.to_string()) {
            continue;
        }
        let meta = knw_get_at(root,kid)?;
        let slice = knw_slice_at(root,kid, budget)?;
        if !slice.trim().is_empty() {
            for fragment in ["# ",if meta.name.is_empty(){kid}else{meta.name.as_str()}," (",p.class.as_str(),")\n",slice.trim(),"\n\n"] {
                prefix.push_str(fragment);
            }
        }
        let entry=json!({
            "id": kid,
            "name": meta.name,
            "via": p.name,
            "class": p.class,
            "sealed": meta.sealed,
            "slice": slice,
        });knowledge.push(entry);
    }
    let mut identity = json!(null);
    if let Some(idt) = as_id {
        let meta = id_get_at(root,idt)?;
        let notes = id_shard_slice_at(root,idt, 30)?;
        if !notes.is_empty() {
            prefix.push_str("# private shard\n");
            for n in &notes {
                prefix.push_str("- ");
                prefix.push_str(n);
                prefix.push_str("\n");
            }
            prefix.push_str("\n");
        }
        identity = json!({
            "id": meta.id,
            "name": meta.name,
            "frozen": meta.frozen,
            "shard": notes,
        });
    }
    let result=json!({
        "schema": LOAD_SCHEMA,
        "thread": thread_id,
        "callsign": callsign,
        "as": as_id,
        "identity": identity,
        "knowledge": knowledge,
        "prefix": prefix,
    });
    Ok(result)
}

#[derive(Serialize, Deserialize, Clone)]
pub struct BotItem {
    pub id: String,
    pub thread: String,
    pub as_id: String,
    pub from: String,
    pub body: String,
    pub ts: String,
}

fn bot_queue_path() -> Result<PathBuf> {
    Ok(identity_root()?.join("bot").join("queue.json"))
}

pub fn bot_list() -> Result<Vec<BotItem>> {
    let p = bot_queue_path()?;
    if !p.is_file() {
        return Ok(vec![]);
    }
    let raw = fs::read_to_string(&p).map_err(io_err)?;
    serde_json::from_str(&raw).map_err(|e| custody(e.to_string()))
}

fn bot_save(items: &[BotItem]) -> Result<()> {
    write_private(
        &bot_queue_path()?,
        serde_json::to_string_pretty(items).unwrap().as_bytes(),
    )
}

pub fn bot_enqueue(thread: &str, as_id: &str, from: &str, body: &str) -> Result<BotItem> {
    let _ = id_get(as_id)?;
    if body.trim().is_empty() {
        return Err(usage("empty bot body"));
    }
    let item = BotItem {
        id: mint("bot_"),
        thread: thread.into(),
        as_id: as_id.into(),
        from: from.into(),
        body: body.trim().into(),
        ts: now_ms(),
    };
    let mut q = bot_list()?;
    q.push(item.clone());
    bot_save(&q)?;
    Ok(item)
}

pub fn bot_pop() -> Result<Option<BotItem>> {
    let mut q = bot_list()?;
    if q.is_empty() {
        return Ok(None);
    }
    let item = q.remove(0);
    bot_save(&q)?;
    Ok(Some(item))
}

pub fn bot_lock(as_id: &str) -> Result<()> {
    let _ = id_get(as_id)?;
    let path = id_dir(as_id)?.join("wake.lock");
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
    {
        Ok(_) => {
            chmod(&path, 0o600)?;
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(usage(format!("{as_id} already running")))
        }
        Err(e) => Err(io_err(e)),
    }
}

pub fn bot_unlock(as_id: &str) -> Result<()> {
    let path = id_dir(as_id)?.join("wake.lock");
    let _ = fs::remove_file(path);
    Ok(())
}

#[derive(Serialize, Deserialize, Clone)]
pub struct JobItem {
    pub id: String,
    pub thread: String,
    pub as_id: String,
    pub every_secs: u64,
    pub text: String,
    #[serde(default)]
    pub last_run: String,
}

fn jobs_path() -> Result<PathBuf> {
    Ok(identity_root()?.join("bot").join("jobs.json"))
}

pub fn job_list() -> Result<Vec<JobItem>> {
    let p = jobs_path()?;
    if !p.is_file() {
        return Ok(vec![]);
    }
    serde_json::from_str(&fs::read_to_string(&p).map_err(io_err)?)
        .map_err(|e| custody(e.to_string()))
}

fn job_save(items: &[JobItem]) -> Result<()> {
    write_private(
        &jobs_path()?,
        serde_json::to_string_pretty(items).unwrap().as_bytes(),
    )
}

pub fn job_add(thread: &str, as_id: &str, every_secs: u64, text: &str) -> Result<JobItem> {
    let _ = id_get(as_id)?;
    if text.trim().is_empty() {
        return Err(usage("empty job text"));
    }
    let item = JobItem {
        id: mint("job_"),
        thread: thread.into(),
        as_id: as_id.into(),
        every_secs: every_secs.max(1),
        text: text.trim().into(),
        last_run: String::new(),
    };
    let mut j = job_list()?;
    j.push(item.clone());
    job_save(&j)?;
    Ok(item)
}

pub fn job_due(now_ms: u128) -> Result<Vec<JobItem>> {
    Ok(job_list()?
        .into_iter()
        .filter(|j| {
            if j.last_run.is_empty() {
                return true;
            }
            let last: u128 = j.last_run.parse().unwrap_or(0);
            now_ms.saturating_sub(last) >= (j.every_secs as u128) * 1000
        })
        .collect())
}

pub fn job_mark(id: &str, now_ms: u128) -> Result<()> {
    let mut j = job_list()?;
    for item in &mut j {
        if item.id == id {
            item.last_run = now_ms.to_string();
        }
    }
    job_save(&j)?;
    Ok(())
}

pub fn map_err(e: SurfaceError) -> super::Error {
    let s = e.0;
    if let Some(rest) = s.strip_prefix("usage: ") {
        super::Error::Usage(rest.to_string())
    } else {
        super::Error::Custody(s)
    }
}

