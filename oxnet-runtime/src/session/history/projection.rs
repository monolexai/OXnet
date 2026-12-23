use super::*;
use sha2::{Digest, Sha256};
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
struct Stamp {
    device: u64,
    inode: u64,
    bytes: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

#[derive(Serialize,Deserialize)]
struct SavedStamp {
    #[serde(flatten)]
    file: Stamp,
    #[serde(default,skip_serializing_if="Option::is_none")]
    rewrite: Option<[u8;16]>,
}

#[derive(Clone)]
pub(crate) struct FileCursor {
    seq: i64,
    header: [u8;32],
    stamp: Stamp,
    rewrite: [u8;16],
}

impl FileCursor {
    pub(crate) fn published_reply(&self, db:&Connection, path:&Path, token:&[u8;16], session:&str, event:&Value)->Option<(String,i64)> {
        let entry=(event["executionId"].as_str()?,event["historyEntryId"].as_str()?,event["historyRevision"].as_i64()?);
        self.publication_route(db,path,token,session,entry,false)
    }
    pub(crate) fn publication_route(&self, db:&Connection, path:&Path, token:&[u8;16], session:&str,
        entry:(&str,&str,i64), allow_append:bool)->Option<(String,i64)> {
        if self.rewrite!=*token {return None;}
        let tx=db.unchecked_transaction().ok()?;
        let (revision,head)=read_head(&tx,session).ok()??;
        let (execution,entry,wanted)=entry;
        let covers=if allow_append {revision>=wanted && head.count>=self.seq} else {revision==wanted && head.count==self.seq};
        if !covers || self.header!=<[u8;32]>::from(Sha256::digest(serde_json::to_vec(&head.header).ok()?)) {return None;}
        let result=tx.prepare_cached("SELECT a.id,n.seq-1 FROM admissions a
            JOIN completion_links c ON c.operation_id=a.execution_id AND c.session_id=a.session_id
            JOIN history_nodes n ON n.session_id=c.session_id AND n.id=c.entry_id
            JOIN history_range_rewrites r ON r.rowid=1 AND r.token=?5
            WHERE a.execution_id=?1 AND a.session_id=?2 AND a.state='completed' AND c.entry_id=?3
                AND c.history_revision=?4 AND n.seq BETWEEN 1 AND ?6 ORDER BY a.seq LIMIT 1").ok()?
            .query_row(params![execution,session,entry,wanted,token,self.seq],
                |row|Ok((row.get(0)?,row.get(1)?))).ok()?;
        (stamp(path).ok().flatten()==Some(self.stamp)).then_some(result)
    }
    pub(crate) fn persist(&self, tx: &Transaction<'_>, id: &str, path: &Path) -> Result<(),Error> {
        let key=path.as_os_str().as_bytes();
        let header:Option<String>=tx.prepare_cached("SELECT header FROM history_projections WHERE session_id=?1 AND path=?2 AND seq<?3")?
            .query_row(params![id,key,self.seq],|row|row.get(0)).optional()?;
        let Some(header)=header else {return Ok(())};
        if self.header != <[u8;32]>::from(Sha256::digest(header.as_bytes())) {return Ok(())}
        let saved=SavedStamp {file:self.stamp,rewrite:Some(self.rewrite)};
        tx.prepare_cached("UPDATE history_projections SET seq=?3,stamp=?4 WHERE session_id=?1 AND path=?2
            AND EXISTS(SELECT 1 FROM history_range_rewrites WHERE rowid=1 AND token=?5)")?
            .execute(params![id,key,self.seq,serde_json::to_string(&saved)?,self.rewrite])?;
        Ok(())
    }
}
impl Stamp {
    fn from(meta: &Metadata) -> Option<Self> {
        (meta.is_file() && meta.nlink() == 1).then(|| Self {
            device: meta.dev(),
            inode: meta.ino(),
            bytes: meta.len(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }
}
fn stamp(path: &Path) -> io::Result<Option<Stamp>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Stamp::from(&meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn append_rows(
    tx: &Transaction<'_>,
    id: &str,
    after: i64,
    out: &mut File,
) -> io::Result<u64> {
    let mut stmt = tx
        .prepare_cached(
            "SELECT seq,payload FROM history_nodes WHERE session_id=?1 AND seq>?2 ORDER BY seq",
        )
        .map_err(io::Error::other)?;
    let mut rows = stmt.query(params![id, after]).map_err(io::Error::other)?;
    let mut out = io::BufWriter::new(out);
    let mut appended=0u64;
    while let Some(row) = rows.next().map_err(io::Error::other)? {
        let value = row.get_ref(1).map_err(io::Error::other)?;
        let bytes = value.as_blob().map_err(io::Error::other)?;
        oxv1_json::validate_native(bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        out.write_all(bytes)?;
        out.write_all(b"\n")?;
        appended+=bytes.len() as u64+1;
    }
    out.flush()?;
    Ok(appended)
}

fn append_current(tx:&Transaction<'_>, id:&str, after:i64, path:&Path, prior:Stamp)->Result<Option<(File,Stamp)>,Error> {
    let mut file=match OpenOptions::new().append(true).custom_flags(libc::O_NOFOLLOW).open(path) {
        Ok(file)=>file,
        Err(error) if error.kind()==io::ErrorKind::NotFound || error.raw_os_error()==Some(libc::ELOOP)=>return Ok(None),
        Err(error)=>return Err(error.into()),
    };
    if Stamp::from(&file.metadata()?)!=Some(prior) {return Ok(None);}
    let appended=append_rows(tx,id,after,&mut file)?;
    let Some(written)=Stamp::from(&file.metadata()?) else{return Ok(None)};
    if prior.bytes.checked_add(appended)!=Some(written.bytes) || stamp(path)?!=Some(written) {return Ok(None);}
    Ok(Some((file,written)))
}

fn sync_append(file:&File)->io::Result<()> {
    #[cfg(target_os="macos")]
    {file.sync_all()}
    #[cfg(not(target_os="macos"))]
    {crate::atomic_file::sync(file)}
}

pub(crate) fn project(root: &Path, id: &str, path: &Path, mut cache: Option<&mut Option<FileCursor>>) -> Result<(), Error> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let path = fs::canonicalize(parent)?.join(
        path.file_name()
            .ok_or_else(|| Error::Custody("projection filename missing".into()))?,
    );
    let key = path.as_os_str().as_bytes();
    let mut conn = open(root)?;
    migration::ensure(&mut conn, id)?;
    let directory=crate::atomic_file::projection_lock(path.parent().ok_or_else(||Error::Custody("missing projection directory".into()))?)?;
    let tx=conn.transaction_with_behavior(if directory.is_some(){TransactionBehavior::Deferred}else{TransactionBehavior::Immediate})?;
    let (_,head) = read_head(&tx, id)?.ok_or_else(|| Error::Custody("history missing".into()))?;
    let header = serde_json::to_string(&head.header)?;
    let current = stamp(&path)?;
    let generation = cache.as_ref().and_then(|_| {
        let token = tx.query_row("SELECT token FROM history_range_rewrites WHERE rowid=1", [], |r| r.get::<_,[u8;16]>(0)).ok()?;
        Some((token, <[u8;32]>::from(Sha256::digest(header.as_bytes()))))
    });
    let old = cache.as_deref_mut().and_then(Option::take);
    let cached = old.filter(|cursor| {
        generation == Some((cursor.rewrite, cursor.header))
            && cursor.seq <= head.count && current == Some(cursor.stamp)
    });
    let rewrite = generation.map(|(token, _)| token);
    let base = if let Some(cursor) = cached {
        Some((cursor.seq, cursor.stamp, None))
    } else {
        let receipt: Option<(i64, String)> = tx.prepare_cached(
            "SELECT seq,stamp FROM history_projections
             WHERE session_id=?1 AND path=?2 AND header=?3 AND seq BETWEEN 0 AND ?4"
        )?.query_row(params![id, key, header, head.count], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
        receipt.and_then(|(seq, raw)| {
            let saved: SavedStamp = serde_json::from_str(&raw).ok()?;
            (current == Some(saved.file) && (rewrite.is_none() || saved.rewrite == rewrite))
                .then_some((seq, saved.file, Some(raw)))
        })
    };
    let append=match &base {
        Some((after,prior,_)) if *after<head.count=>append_current(&tx,id,*after,&path,*prior)?,
        _=>None,
    };
    let written = match (base,append) {
        (Some((after, stamp, _)),_) if after == head.count => stamp,
        (Some((after, _, previous)),Some((file,written))) => {
            tx.commit()?;
            sync_append(&file)?;
            if let Some(previous) = previous {
                let saved = serde_json::to_string(&SavedStamp { file: written, rewrite })?;
                conn.execute("UPDATE history_projections SET seq=?3,stamp=?4
                    WHERE session_id=?1 AND path=?2 AND seq=?5 AND header=?6 AND stamp=?7",
                    params![id, key, head.count, saved, after, header, previous])?;
            }
            written
        }
        _ => {
            let mut staged=None;
            crate::atomic_file::replace_projection(&path, |file| {
                file.write_all(header.as_bytes())?;
                file.write_all(b"\n")?;
                let size=header.len() as u64+1+append_rows(&tx,id,0,file)?;
                tx.commit().map_err(io::Error::other)?;
                let meta=file.metadata()?;
                staged=Some((meta.dev(),meta.ino(),size,(meta.mtime(),meta.mtime_nsec())));
                Ok(())
            })?;
            crate::atomic_file::flush(&path)?;
            let written = stamp(&path)?
                .filter(|s|staged==Some((s.device,s.inode,s.bytes,s.modified)))
                .ok_or_else(|| Error::Custody("projection replaced during regeneration".into()))?;
            let saved = serde_json::to_string(&SavedStamp { file: written, rewrite })?;
            conn.execute("INSERT INTO history_projections(session_id,path,seq,header,stamp) VALUES(?1,?2,?3,?4,?5)
                ON CONFLICT(session_id,path) DO UPDATE SET seq=excluded.seq,header=excluded.header,stamp=excluded.stamp",
                params![id, key, head.count, header, saved])?;
            written
        }
    };
    if let (Some(slot), Some((rewrite, header))) = (cache, generation) {
        *slot = Some(FileCursor { seq: head.count, header, stamp: written, rewrite });
    }
    Ok(())
}
