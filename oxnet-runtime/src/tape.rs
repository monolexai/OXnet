use super::{ChatMsg, EnvImage, EnvToolCall, Error};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::path::{Path, PathBuf};

const INIT: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA busy_timeout = 5000;
CREATE TABLE IF NOT EXISTS messages (
  thread_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  role TEXT NOT NULL,
  text TEXT NOT NULL,
  ts TEXT NOT NULL,
  thinking TEXT NOT NULL DEFAULT '',
  tool_call_id TEXT,
  tool_calls TEXT NOT NULL DEFAULT '[]',
  images TEXT NOT NULL DEFAULT '[]',
  provider_content TEXT,
  PRIMARY KEY (thread_id, seq)
);
CREATE TABLE IF NOT EXISTS session_heads (
  thread_id TEXT PRIMARY KEY, revision INTEGER NOT NULL CHECK(revision > 0),
  metadata TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_commits (
  thread_id TEXT NOT NULL, revision INTEGER NOT NULL, message_count INTEGER NOT NULL,
  PRIMARY KEY(thread_id,revision)
);
"#;

#[derive(Clone, Copy, Default)]
struct Prepared { tape: bool, history: bool, receipt_timeout: bool, publication: bool }

thread_local! {
    static KEPT: std::cell::RefCell<Option<(PathBuf, Option<(Connection, Prepared)>)>> = const { std::cell::RefCell::new(None) };
}

pub(crate) struct Kept {
    conn: Option<Connection>,
    home: Option<PathBuf>,
    prepared: Prepared,
}

impl Kept {
    pub(crate) fn history_prepared(&self) -> bool { self.prepared.history }
    pub(crate) fn prepared_history(&mut self) { self.prepared.history = true; }
}

impl std::ops::Deref for Kept {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("connection")
    }
}

impl std::ops::DerefMut for Kept {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().expect("connection")
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let (Some(conn), Some(home)) = (self.conn.take(), self.home.take()) else {
            return;
        };
        if !conn.is_autocommit() {
            return;
        }
        let _ = KEPT.try_with(|kept| {
            if let Some((path, idle)) = kept.borrow_mut().as_mut() {
                if *path == home && idle.is_none() {
                    *idle = Some((conn, self.prepared));
                }
            }
        });
    }
}

pub(crate) fn keep(root: Option<&Path>) {
    let target = root.map(path);
    KEPT.with(|kept| {
        let mut kept = kept.borrow_mut();
        if kept.as_ref().map(|(home, _)| home) != target.as_ref() {
            *kept = target.map(|home| (home, None));
        }
    });
}

pub(crate) fn kept(path: &Path) -> Result<Kept, Error> {
    checkout(path, false)
}

pub(crate) fn kept_for_receipt(path: &Path) -> Result<Kept, Error> {
    checkout(path, true)
}

pub(crate) fn kept_for_publication(path: &Path) -> Result<Kept, Error> {
    let mut db = kept(path)?;
    if !db.prepared.publication {
        db.prepared.publication = db.query_row("PRAGMA wal_autocheckpoint=896", [], |_| Ok(())).is_ok();
    }
    Ok(db)
}

fn checkout(path: &Path, receipt: bool) -> Result<Kept, Error> {
    let (home, idle) = KEPT.with(|kept| match kept.borrow_mut().as_mut() {
        Some((home, idle)) if home.as_path() == path => (Some(home.clone()), idle.take()),
        _ => (None, None),
    });
    let (conn, mut prepared) = match idle {
        Some(pair) => pair,
        None => {
            let flags = if receipt {
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
            } else {
                rusqlite::OpenFlags::default()
            };
            let conn = if home.is_some() {
                let conn = crate::journal::wal_io::open_with_flags(path, flags)?;
                conn.set_prepared_statement_cache_capacity(64);
                conn
            } else {
                Connection::open_with_flags(path, flags)?
            };
            (conn,Prepared::default())
        }
    };
    if prepared.receipt_timeout != receipt {
        conn.busy_timeout(std::time::Duration::from_secs(if receipt { 1 } else { 5 }))?;
        prepared.receipt_timeout = receipt;
    }
    Ok(Kept { conn: Some(conn), home, prepared })
}

fn open_at(path: &Path) -> Result<Kept, Error> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut conn = kept(path)?;
    if conn.prepared.tape { return Ok(conn); }
    conn.execute_batch(INIT)?;
    let _ = conn.execute(
        "ALTER TABLE messages ADD COLUMN images TEXT NOT NULL DEFAULT '[]'",
        [],
    );
    let (has_images, has_provider_content): (bool, bool) = conn.query_row(
        "SELECT count(*) FILTER(WHERE name='images')>0, count(*) FILTER(WHERE name='provider_content')>0 FROM pragma_table_info('messages')",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if !has_provider_content {conn.execute("ALTER TABLE messages ADD COLUMN provider_content TEXT",[])?;}
    conn.prepared.tape = has_images;
    Ok(conn)
}

pub(crate) fn conn(root: &Path) -> Result<Kept, Error> {
    open_at(&root.join("threads.db"))
}

fn row_to_msg(
    role: String,
    text: String,
    ts: String,
    thinking: String,
    tool_call_id: Option<String>,
    tool_calls: String,
    images: String,
    provider_content:Option<String>,
) -> Result<ChatMsg, Error> {
    let tool_calls: Vec<EnvToolCall> = serde_json::from_str(&tool_calls)?;
    let images: Vec<EnvImage> = serde_json::from_str(&images)?;
    Ok(ChatMsg {
        provider_content:provider_content.map(|raw|serde_json::from_str(&raw)).transpose()
            .map_err(|_|Error::Custody("invalid tape provider continuity payload".into()))?,
        role,
        text: text.into(),
        ts,
        thinking,
        tool_call_id,
        tool_calls,
        images,
    })
}

pub fn load(root: &Path, thread_id: &str) -> Result<Vec<ChatMsg>, Error> {
    let conn = conn(root)?;
    load_from(&conn, thread_id)
}

fn load_from(conn:&Connection,thread_id:&str)->Result<Vec<ChatMsg>,Error> {
    let mut stmt = conn.prepare(
        "SELECT role, text, ts, thinking, tool_call_id, tool_calls, images, provider_content
         FROM messages WHERE thread_id = ?1 ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![thread_id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, String>(6)?,
            r.get::<_, Option<String>>(7)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (role, text, ts, thinking, tool_call_id, tool_calls, images, provider_content) = row?;
        out.push(row_to_msg(
            role,
            text,
            ts,
            thinking,
            tool_call_id,
            tool_calls,
            images,
            provider_content,
        )?);
    }
    Ok(out)
}

fn count_rows(conn: &Connection, thread_id: &str) -> Result<usize, Error> {
    let n: i64 = conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE thread_id = ?1",
        params![thread_id],
        |r| r.get(0),
    )?;
    Ok(n as usize)
}

fn insert_from(
    conn: &Connection,
    thread_id: &str,
    msgs: &[ChatMsg],
    start_seq: usize,
) -> Result<(), Error> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO messages (thread_id, seq, role, text, ts, thinking, tool_call_id, tool_calls, images, provider_content)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(thread_id, seq) DO UPDATE SET
           role=excluded.role, text=excluded.text, ts=excluded.ts,
           thinking=excluded.thinking, tool_call_id=excluded.tool_call_id,
           tool_calls=excluded.tool_calls, images=excluded.images, provider_content=excluded.provider_content
         WHERE messages.role IS NOT excluded.role
            OR messages.text IS NOT excluded.text
            OR messages.ts IS NOT excluded.ts
            OR messages.thinking IS NOT excluded.thinking
            OR messages.tool_call_id IS NOT excluded.tool_call_id
            OR messages.tool_calls IS NOT excluded.tool_calls
            OR messages.images IS NOT excluded.images
            OR messages.provider_content IS NOT excluded.provider_content",
    )?;
    for (i, m) in msgs.iter().enumerate() {
        let seq = (start_seq + i) as i64;
        let calls = serde_json::to_string(&m.tool_calls)?;
        let images = serde_json::to_string(&m.images)?;
        let provider_content=m.provider_content.as_ref().map(serde_json::to_string).transpose()?;
        stmt.execute(params![
            thread_id,
            seq,
            m.role,
            m.text.as_str(),
            m.ts,
            m.thinking,
            m.tool_call_id,
            calls,
            images,
            provider_content,
        ])?;
    }
    Ok(())
}

pub struct Snapshot {
    pub revision: i64,
    pub metadata: String,
    pub messages: Vec<ChatMsg>,
}

pub fn load_snapshot(root: &Path, thread_id: &str) -> Result<Option<Snapshot>, Error> {
    load_snapshot_inner(root,thread_id,true)
}

pub fn load_snapshot_metadata(root: &Path, thread_id: &str) -> Result<Option<Snapshot>, Error> {
    load_snapshot_inner(root,thread_id,false)
}

#[derive(serde::Deserialize)]
pub(crate) struct ListingMetadata {
    pub id:String,pub created_at:String,
    #[serde(default)] pub updated_at:String,
    pub model:String,
    #[serde(default)] pub title:String,
    #[serde(default)] pub thinking:String,
}
pub(crate) fn listing_metadata(root:&Path,id:&str)->Result<Option<ListingMetadata>,Error> {
    let database=path(root);if !database.try_exists()? {return Ok(None);}
    let db=Connection::open_with_flags(database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_heads')",[],|r|r.get(0))?;
    if !exists {return Ok(None);}
    let row:Option<Option<String>>=db.query_row(
        "SELECT CASE WHEN typeof(metadata)='text' THEN metadata END FROM session_heads WHERE thread_id=?1",
        [id],|r|r.get(0)).optional()?;
    let Some(raw)=row else {return Ok(None);};
    let raw=raw.ok_or_else(||Error::Custody("catalog metadata must be text".into()))?;
    let meta:ListingMetadata=serde_json::from_str(&raw).map_err(|_|Error::Custody("invalid catalog metadata".into()))?;
    if meta.id!=id {return Err(Error::Custody("catalog identity/schema mismatch".into()));}
    Ok(Some(meta))
}

pub(crate) fn canonical_title(root:&Path,id:&str)->Result<Option<String>,Error> {
    let database=path(root);if !database.try_exists()? {return Ok(None);}
    let db=Connection::open_with_flags(database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_heads')",[],|r|r.get(0))?;
    if !exists {return Ok(None);}
    let row:Option<(Option<bool>,Option<String>,Option<String>)>=db.query_row(
        "WITH text AS (SELECT CASE WHEN typeof(metadata)='text' THEN metadata END AS metadata FROM session_heads WHERE thread_id=?1)
         SELECT json_extract(metadata,'$.id')=?1,
          json_type(metadata,'$.title'),CASE WHEN json_type(metadata,'$.title')='text'
            THEN json_extract(metadata,'$.title') END
         FROM text",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((valid,kind,title))=row else {return Ok(None);};
    if valid!=Some(true) {return Err(Error::Custody("canonical title identity/schema mismatch".into()));}
    match (kind.as_deref(),title) {
        (None,_)=>Ok(Some(String::new())),
        (Some("text"),Some(title))=>Ok(Some(title)),
        _=>Err(Error::Custody("canonical title type invalid".into())),
    }
}

pub(crate) fn canonical_revisions(root:&Path,id:&str)->Result<(Option<i64>,Option<i64>),Error> {
    let database=path(root);
    if !database.try_exists()? {return Ok((None,None));}
    let mut db=rusqlite::Connection::open_with_flags(database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let read=|table:&str,column:&str|->Result<Option<i64>,Error> {
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",[table],|r|r.get(0))?;
        if !exists {return Ok(None);}
        let revision:Option<i64>=tx.query_row(&format!("SELECT revision FROM {table} WHERE {column}=?1"),[id],|r|r.get(0)).optional()?;
        Ok(revision)
    };
    let result=(read("session_heads","thread_id")?,read("session_documents","session_id")?);
    tx.commit()?;Ok(result)
}

fn load_snapshot_inner(root: &Path, thread_id: &str, messages: bool) -> Result<Option<Snapshot>, Error> {
    let mut conn = conn(root)?;
    let tx = conn.transaction()?;
    let head: Option<(i64, Option<String>)> = tx
        .query_row(
            "SELECT revision,CASE WHEN typeof(metadata)='text' THEN metadata END FROM session_heads WHERE thread_id=?1",
            [thread_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let result = match head {
        Some((revision,metadata)) => {
            let metadata=metadata.ok_or_else(||Error::Custody("snapshot metadata must be text".into()))?;
            Some(Snapshot {
            revision,
            metadata,
            messages: if messages {load_from(&tx,thread_id)?} else {Vec::new()},
        })},
        None => None,
    };
    tx.commit()?;
    Ok(result)
}

pub fn save_snapshot(
    root: &Path,
    thread_id: &str,
    expected: Option<i64>,
    metadata: &str,
    msgs: &[ChatMsg],
) -> Result<i64, Error> {
    let mut conn = conn(root)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let revision = save_snapshot_in(&tx, thread_id, expected, metadata, msgs)?;
    tx.commit()?;
    Ok(revision)
}

pub(crate) fn update_snapshot_metadata(root:&Path,id:&str,metadata:&str)->Result<i64,Error> {
    let mut db=conn(root)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let next=update_snapshot_metadata_in(&tx,id,metadata)?;
    tx.commit()?;Ok(next)
}

pub(crate) fn update_snapshot_metadata_in(tx:&rusqlite::Transaction<'_>,id:&str,metadata:&str)->Result<i64,Error> {
    let current:Option<i64>=tx.query_row("SELECT revision FROM session_heads WHERE thread_id=?1",[id],|r|r.get(0)).optional()?;
    let current=current.ok_or_else(||Error::Custody("metadata update requires an existing revision".into()))?;
    let next=current.checked_add(1).ok_or_else(||Error::Custody("session revision exhausted".into()))?;
    tx.execute("UPDATE session_heads SET revision=?2,metadata=?3 WHERE thread_id=?1",params![id,next,metadata])?;
    tx.execute("INSERT INTO session_commits(thread_id,revision,message_count) SELECT ?1,?2,COUNT(*) FROM messages WHERE thread_id=?1",params![id,next])?;
    crate::completion::FilePublisher::record(tx,id,next,true)?;
    Ok(next)
}

pub(crate) fn save_snapshot_in(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    expected: Option<i64>,
    metadata: &str,
    msgs: &[ChatMsg],
) -> Result<i64, Error> {
    save_tail_in(tx, thread_id, expected, metadata, msgs, None)
}

pub(crate) fn save_tail_in(
    tx: &rusqlite::Transaction<'_>,
    thread_id: &str,
    expected: Option<i64>,
    metadata: &str,
    msgs: &[ChatMsg],
    previous: Option<(i64, usize)>,
) -> Result<i64, Error> {
    let current: Option<i64> = tx
        .query_row(
            "SELECT revision FROM session_heads WHERE thread_id=?1",
            [thread_id],
            |r| r.get(0),
        )
        .optional()?;
    if expected.is_none() && current.is_some() {
        return Err(Error::Conflict(format!(
            "session {thread_id} revision conflict: expected {expected:?}, current {current:?}"
        )));
    }
    let revision = current
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Custody("session revision exhausted".into()))?;
    let prefix = match previous {
        Some((head, count)) if Some(head) == current => count,
        _ => 0,
    };
    insert_from(tx, thread_id, &msgs[prefix..], prefix)?;
    tx.prepare_cached("DELETE FROM messages WHERE thread_id=?1 AND seq>=?2")?
        .execute(params![thread_id, msgs.len() as i64])?;
    tx.prepare_cached(
        "INSERT INTO session_heads(thread_id,revision,metadata) VALUES(?1,?2,?3)
        ON CONFLICT(thread_id) DO UPDATE SET revision=excluded.revision,metadata=excluded.metadata")?
        .execute(params![thread_id, revision, metadata])?;
    tx.prepare_cached("INSERT INTO session_commits(thread_id,revision,message_count) VALUES(?1,?2,?3)")?
        .execute(params![thread_id, revision, msgs.len() as i64])?;
    crate::completion::FilePublisher::record(tx,thread_id,revision,true)?;
    Ok(revision)
}

pub fn session_ids(root: &Path) -> Result<Vec<String>, Error> {
    let conn = conn(root)?;
    let mut stmt = conn.prepare("SELECT thread_id FROM session_heads ORDER BY thread_id")?;
    let mut rows=stmt.query([])?;let mut ids=Vec::new();
    while let Some(row)=rows.next()? {
        let id:String=row.get(0)?;
        if id.is_empty() {continue;}ids.push(id);
    }
    Ok(ids)
}

pub fn path(root: &Path) -> PathBuf {
    root.join("threads.db")
}

pub fn count(root: &Path, thread_id: &str) -> Result<usize, Error> {
    let conn = conn(root)?;
    count_rows(&conn, thread_id)
}

pub fn count_all(root: &Path) -> Result<usize, Error> {
    let conn = conn(root)?;
    let n: i64 = conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
    Ok(n as usize)
}

