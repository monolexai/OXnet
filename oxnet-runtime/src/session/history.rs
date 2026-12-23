use crate::Error;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

mod migration;
pub(super) use migration::ensure as migrate_session;
mod projection;
pub(crate) use projection::{project as project_committed_file, FileCursor};
mod selected;
pub(super) mod selection;
mod first_user;
pub(crate) mod side;
pub(crate) mod ui;
pub(crate) mod interchange;
pub(super) use first_user::read as first_user_text;
pub(crate) mod managed;
pub(super) use selected::load_selected;
pub(super) use selected::load_selected_in;
pub(crate) use selected::ContextStats;
pub(super) use selected::context_stats;
pub(super) use selected::last_assistant;

#[derive(Serialize, Deserialize)]
pub(super) struct Head {
    pub version: u32,
    pub header: Value,
    pub leaf_id: Option<String>,
    pub count: i64,
}

pub(super) fn open(root: &Path) -> Result<crate::tape::Kept, Error> {
    std::fs::create_dir_all(root)?;
    let mut conn = crate::tape::kept(&crate::tape::path(root))?;
    if conn.history_prepared() { return Ok(conn); }
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;
        PRAGMA cache_size=-2048;
        CREATE TABLE IF NOT EXISTS session_documents (
          session_id TEXT PRIMARY KEY, revision INTEGER NOT NULL CHECK(revision>0),
          document TEXT NOT NULL, format_version INTEGER NOT NULL DEFAULT 2);
        CREATE TABLE IF NOT EXISTS history_commits (
          session_id TEXT NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(session_id,revision)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS history_nodes (
          session_id TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL,
          parent_id TEXT, kind TEXT NOT NULL, payload BLOB NOT NULL,
          PRIMARY KEY(session_id,id), UNIQUE(session_id,seq));
        CREATE INDEX IF NOT EXISTS history_nodes_parent ON history_nodes(session_id,parent_id);
        CREATE TABLE IF NOT EXISTS history_projections (
          session_id TEXT NOT NULL,path BLOB NOT NULL,seq INTEGER NOT NULL,
          header TEXT NOT NULL,stamp TEXT NOT NULL,PRIMARY KEY(session_id,path));
        CREATE TABLE IF NOT EXISTS history_legacy_chunks (
          session_id TEXT NOT NULL, part INTEGER NOT NULL, bytes BLOB NOT NULL,
          PRIMARY KEY(session_id,part));",
    )?;
    let columns = conn
        .prepare("PRAGMA table_info(session_documents)")?
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?;
    if !columns.iter().any(|c| c == "format_version") {
        conn.execute_batch(
            "ALTER TABLE session_documents ADD COLUMN format_version INTEGER NOT NULL DEFAULT 1;",
        )?;
    }
    conn.prepared_history();
    Ok(conn)
}

pub(super) fn head(root: &Path, id: &str) -> Result<Option<(i64, Head)>, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, id)?;
    read_head(&conn, id)
}

pub(super) fn entry(root: &Path, session: &str, id: &str) -> Result<Option<Value>, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, session)?;
    let bytes: Option<Vec<u8>> = conn
        .query_row(
            "SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",
            params![session, id],
            |row| row.get(0),
        )
        .optional()?;
    bytes
        .map(|bytes| serde_json::from_slice(&bytes).map_err(Error::from))
        .transpose()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Page {
    pub revision: i64,
    pub entries: Vec<Value>,
    pub next_after: Option<i64>,
    pub leaf_id: Option<String>,
    #[serde(skip)]
    pub oversized: Option<i64>,
}

pub(super) fn page(
    root: &Path,
    session: &str,
    after: i64,
    limit: usize,
    byte_limit: usize,
) -> Result<Page, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, session)?;
    page_in(&mut conn,session,after,limit,byte_limit)
}

pub(super) fn page_in(conn:&mut Connection,session:&str,after:i64,limit:usize,byte_limit:usize)->Result<Page,Error> {
    let tx = conn.transaction()?;
    let mut page = page_tx(&tx,session,after,limit,byte_limit)?;
    fill_oversized(&tx,session,&mut page)?;
    Ok(page)
}

pub(super) fn page_tx(tx:&Transaction<'_>,session:&str,after:i64,limit:usize,byte_limit:usize)->Result<Page,Error> {
    let (after,limit,byte_limit)=(after.max(0),limit.clamp(1,256),byte_limit.clamp(1,super::HISTORY_PAGE_BYTES));
    let (revision, head) =
        read_head(&tx, session)?.ok_or_else(|| Error::Custody("history missing".into()))?;
    let after = after.min(head.count);
    let mut stmt = tx.prepare_cached("SELECT seq,length(payload),CASE WHEN length(payload)<=?4 THEN payload END,id,parent_id FROM history_nodes WHERE session_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?;
    let mut rows = stmt.query(params![session, after, limit as i64,byte_limit as i64])?;
    let mut entries = Vec::new();
    let mut used = 0usize;
    let mut last = after;
    let marker = |seq: i64, id: Option<String>, parent: Option<String>, why: &str| serde_json::json!({
        "type":"custom_message","customType":"unreadable_history_entry","display":true,
        "id":id.unwrap_or_else(|| format!("unreadable-{seq}")),"parentId":parent,
        "content":format!("[History entry {seq} could not be read: {why}]"),
    });
    let mut exhausted = true;
    let mut oversized = None;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let size: usize = row.get(1)?;
        let id: Option<String> = row.get(3).ok().flatten();
        let parent: Option<String> = row.get(4).ok().flatten();
        while last + 1 < seq && entries.len() < limit {
            last += 1;
            let previous = entries.last().and_then(|entry: &Value| entry["id"].as_str().map(str::to_owned));
            let (id, hung) = if last + 1 == seq && parent.is_some() && parent != previous { (parent.clone(), previous) } else { (None, None) };
            entries.push(marker(last, id, hung, "this entry is missing from the history"));
        }
        if last + 1 != seq || entries.len() >= limit { exhausted = false; break; }
        if size > byte_limit.saturating_sub(used) {
            if !entries.is_empty() { exhausted = false; break; }
            entries.push(marker(seq, id, parent, "it is larger than one history page"));
            last = seq;
            oversized = Some(seq);
            exhausted = false;
            break;
        }
        let payload: Option<Vec<u8>> = row.get(2).ok().flatten();
        match payload.as_deref().map(serde_json::from_slice::<Value>) {
            Some(Ok(entry)) => { entries.push(entry); used += size; },
            _ => entries.push(marker(seq, id, parent, "its record is malformed")),
        }
        last = seq;
    }
    if exhausted {
        while last < head.count && entries.len() < limit {
            last += 1;
            let previous = entries.last().and_then(|entry: &Value| entry["id"].as_str().map(str::to_owned));
            let (id, hung) = if last == head.count { (head.leaf_id.clone(), previous) } else { (None, None) };
            entries.push(marker(last, id, hung, "this entry is missing from the history"));
        }
    }
    if entries.is_empty() && last < head.count {
        return Err(Error::Custody("history head/node count mismatch".into()));
    }
    Ok(Page {
        revision,
        entries,
        next_after: (last < head.count).then_some(last),
        leaf_id: head.leaf_id,
        oversized,
    })
}

pub(super) fn project(root: &Path, id: &str, path: &Path) -> Result<(), Error> {
    project_with_cursor(root,id,path,None)
}

pub(super) fn project_with_cursor(root: &Path, id: &str, path: &Path, cursor: Option<&mut Option<FileCursor>>) -> Result<(), Error> {
    if let Some(prior)=crate::host::worker::publication_control().and_then(|c|c.publication(id)) {let _=prior.wait();}
    projection::project(root,id,path,cursor)
}

pub(super) fn fork(root:&Path,id:&str,at:&str,before:bool)->Result<Option<(i64,Option<String>)>,Error> {
    let mut conn=open(root)?;
    migration::ensure(&mut conn,id)?;
    let tx=conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (revision,head)=read_head(&tx,id)?.ok_or_else(||Error::Custody("history missing".into()))?;
    let Some(leaf)=stand(&tx,id,at,before)? else {return Ok(None);};
    let revision=finish_save(&tx,id,Some(revision),&head.header,head.count,leaf.as_deref())?;
    tx.commit()?;Ok(Some((revision,leaf)))
}

pub(super) fn stand(tx:&Transaction<'_>,id:&str,at:&str,before:bool)->Result<Option<Option<String>>,Error> {
    let parent:Option<Option<String>>=tx.query_row("SELECT parent_id FROM history_nodes WHERE session_id=?1 AND id=?2",
        params![id,at],|r|r.get(0)).optional()?;
    Ok(parent.map(|parent| if before {parent} else {Some(at.to_owned())}))
}

pub(super) fn entries_envelope(root:&Path,id:&str,since:Option<&str>)->Result<Option<Value>,Error> {
    Ok(whole_entries(root,id,since)?.map(|(_,entries)|entries))
}

pub(super) fn whole_entries(root:&Path,id:&str,since:Option<&str>)->Result<Option<(Value,Value)>,Error> {
    let path=crate::tape::path(root);if !path.try_exists()? {return Ok(None);}
    let mut db=Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_documents')",[],|r|r.get(0))?;
    if !exists {return Ok(None);}
    let current:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('session_documents') WHERE name='format_version')",[],|r|r.get(0))?;
    if !current {return Ok(None);}
    let version:Option<i64>=tx.query_row("SELECT format_version FROM session_documents WHERE session_id=?1",[id],|r|r.get(0)).optional()?;
    if version.is_none() || version==Some(1) {return Ok(None);}
    let (_,head)=read_head(&tx,id)?.ok_or_else(||Error::Custody("history missing".into()))?;
    let mut after=match since {
        Some(since)=>tx.query_row("SELECT seq FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,since],|r|r.get(0))
            .optional()?.ok_or_else(||Error::Usage(format!("Entry not found: {since}")))?,
        None=>0,
    };
    let mut entries=Vec::new();
    loop {
        let mut page=page_tx(&tx,id,after,256,super::HISTORY_PAGE_BYTES)?;
        fill_oversized(&tx,id,&mut page)?;
        entries.append(&mut page.entries);
        match page.next_after {Some(next)=>after=next,None=>break}
    }
    let result=serde_json::json!({"entries":entries,"leafId":head.leaf_id});
    tx.commit()?;Ok(Some((head.header,result)))
}
fn fill_oversized(tx:&Transaction<'_>,id:&str,page:&mut Page)->Result<(),Error> {
    let Some(seq)=page.oversized else {return Ok(());};
    let payload:Vec<u8>=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND seq=?2",params![id,seq],|r|r.get(0))?;
    if let (Ok(entry),Some(last))=(serde_json::from_slice(&payload),page.entries.last_mut()) {*last=entry;}
    Ok(())
}
pub(super) fn read_head(conn: &Connection, id: &str) -> Result<Option<(i64, Head)>, Error> {
    let row: Option<(i64, String, i64)> = conn
        .prepare_cached("SELECT revision,document,format_version FROM session_documents WHERE session_id=?1")?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    let Some((revision, raw, version)) = row else {
        return Ok(None);
    };
    if version < 2 {
        return Err(Error::Custody("history node migration required".into()));
    }
    let head: Head = serde_json::from_str(&raw)?;
    if head.header["id"] != id {
        return Err(Error::Custody("invalid canonical history head".into()));
    }
    Ok(Some((revision, head)))
}

pub(super) fn write_export_html(root:&Path,id:&str,out:&mut dyn std::io::Write)->Result<(),Error> {
    let mut db=Connection::open_with_flags(crate::tape::path(root),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let (_,head)=read_head(&tx,id)?.ok_or_else(||Error::Custody("export history missing".into()))?;
    let mut stmt = tx.prepare("SELECT payload FROM history_nodes WHERE session_id=?1 ORDER BY seq")?;
    crate::session_html::write_html(out, &head.header, head.leaf_id.as_deref(),
        Some(&Value::Null), Some(&Value::Null), |visit| -> Result<(), Error> {
            let mut rows = stmt.query([id])?;
            while let Some(row) = rows.next()? {
                let bytes: Vec<u8> = row.get(0)?;
                visit(&serde_json::from_slice(&bytes)?)?;
            }
            Ok(())
        })?;
    drop(stmt);
    tx.commit()?;
    Ok(())
}

pub(super) fn active_entries(root:&Path,id:&str)->Result<Option<(Value,Vec<Value>)>,Error> {
    let mut db=Connection::open_with_flags(crate::tape::path(root),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let Some((_,head))=read_head(&tx,id)? else {return Ok(None);};
    let mut entries=Vec::new();
    let mut seen=std::collections::HashSet::new();
    let mut cursor=head.leaf_id.clone();
    let mut stmt=tx.prepare("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2")?;
    while let Some(current)=cursor.filter(|current|seen.insert(current.clone())) {
        let Some(bytes)=stmt.query_row(params![id,current],|r|r.get::<_,Vec<u8>>(0)).optional()? else {break;};
        let entry:Value=serde_json::from_slice(&bytes)?;
        cursor=entry["parentId"].as_str().map(str::to_owned);
        entries.push(entry);
    }
    drop(stmt);
    tx.commit()?;
    entries.reverse();
    Ok(Some((head.header,entries)))
}

pub(super) fn commit_control_metadata(root:&Path,id:&str,metadata:&str,mut entry:Value)->Result<Option<(i64,i64)>,Error> {
    let mut db=open(root)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some((history_revision,head))=read_head(&tx,id)? else {return Ok(None);};
    let entry_id=uuid::Uuid::new_v4().to_string();
    entry["id"]=serde_json::json!(entry_id);entry["parentId"]=serde_json::json!(head.leaf_id);entry["timestamp"]=serde_json::json!(crate::session::iso_now());
    let metadata_revision=crate::tape::update_snapshot_metadata_in(&tx,id,metadata)?;
    let next_history=save_in(&tx,id,Some(history_revision),&head.header,&[entry],Some(&entry_id))?;
    tx.commit()?;Ok(Some((metadata_revision,next_history)))
}

pub(super) fn load(root: &Path, id: &str) -> Result<Option<(i64, Head, Vec<Value>)>, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, id)?;
    let tx = conn.transaction()?;
    let Some((revision, head)) = read_head(&tx, id)? else {
        return Ok(None);
    };
    let mut entries = vec![head.header.clone()];
    let mut stmt =
        tx.prepare("SELECT payload FROM history_nodes WHERE session_id=?1 ORDER BY seq")?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let bytes: Vec<u8> = row.get(0)?;
        entries.push(serde_json::from_slice(&bytes)?);
    }
    Ok(Some((revision, head, entries)))
}

pub(super) fn append_node(
    tx: &Transaction<'_>,
    session: &str,
    seq: i64,
    entry: &Value,
) -> Result<(), Error> {
    append_node_view(tx,session,seq,entry["id"].as_str(),entry["type"].as_str(),entry.get("parentId").and_then(Value::as_str),entry,None)
}

pub(super) fn append_node_view(
    tx:&Transaction<'_>,session:&str,seq:i64,id:Option<&str>,kind:Option<&str>,parent:Option<&str>,
    entry:&impl Serialize,owner:Option<std::sync::Arc<oxv1_memory::Quota>>,
)->Result<(),Error> {
    let id = id
        .filter(|s| !s.is_empty() && s.len() <= 256)
        .ok_or_else(|| Error::Custody("history node requires a bounded nonempty ID".into()))?;
    let kind = kind
        .ok_or_else(|| Error::Custody("invalid history node type".into()))?;
    let payload=crate::bounded_json::encode_exact(entry,owner)?;
    tx.prepare_cached("INSERT INTO history_nodes(session_id,id,seq,parent_id,kind,payload) VALUES(?1,?2,?3,?4,?5,?6)")?
        .execute(params![session,id,seq,parent,kind,payload.as_bytes()])?;
    Ok(())
}

pub(super) fn save(
    root: &Path,
    id: &str,
    expected: Option<i64>,
    header: &Value,
    entries: &[Value],
    leaf: Option<&str>,
) -> Result<i64, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, id)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let revision = save_in(&tx, id, expected, header, entries, leaf)?;
    tx.commit()?;
    Ok(revision)
}

pub(super) fn save_in(
    tx: &Transaction<'_>,
    id: &str,
    expected: Option<i64>,
    header: &Value,
    entries: &[Value],
    leaf: Option<&str>,
) -> Result<i64, Error> {
    let (revision,mut count)=begin_save(tx,id,expected,header)?;
    for entry in entries {
        count=next_count(count)?;
        append_node(tx,id,count,entry)?;
    }
    finish_save(tx,id,revision,header,count,leaf)
}

pub(super) fn next_count(count:i64)->Result<i64,Error> {
    count.checked_add(1).ok_or_else(||Error::Custody("history node count exhausted".into()))
}
pub(super) fn begin_save(tx:&Transaction<'_>,id:&str,expected:Option<i64>,header:&Value)
    ->Result<(Option<i64>,i64),Error> {
    let current = read_head(tx, id)?;
    let revision = current.as_ref().map(|(r, _)| *r);
    if expected.is_none() && revision.is_some() {
        return Err(Error::Conflict(format!(
            "history {id} revision conflict: expected {expected:?}, current {revision:?}"
        )));
    }
    if header["id"] != id {
        return Err(Error::Custody("history header identity mismatch".into()));
    }
    Ok((revision,current.as_ref().map(|(_,h)|h.count).unwrap_or(0)))
}

pub(super) fn finish_save(tx:&Transaction<'_>,id:&str,revision:Option<i64>,header:&Value,count:i64,leaf:Option<&str>)
    ->Result<i64,Error> {
    let revision = revision
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Custody("history revision exhausted".into()))?;
    let head = Head {
        version: 2,
        header: header.clone(),
        leaf_id: leaf.map(str::to_owned),
        count,
    };
    tx.prepare_cached("INSERT INTO session_documents(session_id,revision,document,format_version) VALUES(?1,?2,?3,2)
        ON CONFLICT(session_id) DO UPDATE SET revision=excluded.revision,document=excluded.document,format_version=2")?
        .execute(params![id,revision,serde_json::to_string(&head)?])?;
    tx.prepare_cached("INSERT INTO history_commits(session_id,revision) VALUES(?1,?2)")?
        .execute(params![id, revision])?;
    crate::completion::FilePublisher::record(tx,id,revision,false)?;
    Ok(revision)
}
