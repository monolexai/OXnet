use crate::Error;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS model_request_rows(
    id INTEGER PRIMARY KEY, operation_id TEXT NOT NULL, step_id TEXT NOT NULL, session TEXT NOT NULL,
    size INTEGER NOT NULL, raw TEXT, head TEXT, messages TEXT, middle TEXT, tools INTEGER, tail TEXT,
    UNIQUE(operation_id,step_id));
CREATE INDEX IF NOT EXISTS model_requests_session ON model_request_rows(session,id);
CREATE TABLE IF NOT EXISTS model_request_parts(
    id INTEGER PRIMARY KEY, session TEXT NOT NULL, digest BLOB NOT NULL,
    source INTEGER, offset INTEGER NOT NULL, size INTEGER NOT NULL, bytes TEXT);
CREATE INDEX IF NOT EXISTS model_parts_content ON model_request_parts(session,digest);
CREATE VIEW IF NOT EXISTS model_request_text AS
    SELECT p.id,p.session,p.digest,CASE WHEN p.source IS NULL THEN p.bytes
        ELSE CAST(substr(CAST(r.raw AS BLOB),p.offset+1,p.size) AS TEXT) END AS bytes
    FROM model_request_parts p LEFT JOIN model_request_rows r ON r.id=p.source;
CREATE VIEW IF NOT EXISTS model_steps AS
    SELECT r.operation_id,r.step_id,CASE WHEN r.raw IS NOT NULL THEN r.raw ELSE
        r.head || '[' || coalesce((SELECT group_concat(part,',') FROM (
            SELECT p.bytes AS part FROM json_each(r.messages) m
            JOIN model_request_text p ON p.id=m.value ORDER BY m.key)), '') || ']' ||
        r.middle || (SELECT bytes FROM model_request_text WHERE id=r.tools) || r.tail END AS request,
        r.id AS rowid FROM model_request_rows r;
CREATE TRIGGER IF NOT EXISTS model_steps_inline_insert INSTEAD OF INSERT ON model_steps BEGIN
    INSERT INTO model_request_rows(operation_id,step_id,session,size,raw) VALUES(
        NEW.operation_id,NEW.step_id,(SELECT session_id FROM operations WHERE id=NEW.operation_id),
        length(CAST(NEW.request AS BLOB)),NEW.request);
END;";

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='model_steps')", [], |r| r.get(0))?;
    if exists { return Ok(()); }
    let tx = Transaction::new_unchecked(db,rusqlite::TransactionBehavior::Immediate)?;
    let (initialized, populated): (bool,bool) = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='model_steps'),
                EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%')",
        [],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if !initialized {
        if populated {
            tx.execute_batch("CREATE TABLE model_steps(operation_id TEXT NOT NULL,step_id TEXT NOT NULL,
                request TEXT NOT NULL,PRIMARY KEY(operation_id,step_id))")?;
        } else {
            tx.execute_batch(SCHEMA)?;
            crate::host::family::index_roots(&tx)?;
        }
    }
    tx.commit()?;
    Ok(())
}

fn compact(db: &Connection) -> rusqlite::Result<bool> {
    db.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='model_request_rows')")?
        .query_row([], |r| r.get(0))
}

pub(crate) fn history_revision(db: &Connection, operation: &str, step: &str) -> Result<i64, Error> {
    if !compact(db)? {
        return Ok(db.prepare_cached("SELECT json_extract(request,'$.history_revision') FROM model_steps
            WHERE operation_id=?1 AND step_id=?2")?.query_row(params![operation,step], |r| r.get(0))?);
    }
    Ok(db.prepare_cached("SELECT json_extract(CASE WHEN r.raw IS NOT NULL THEN r.raw ELSE
        r.head || '[]' || r.middle || (SELECT bytes FROM model_request_text WHERE id=r.tools) || r.tail END,
        '$.history_revision') FROM model_request_rows r WHERE r.operation_id=?1 AND r.step_id=?2")?
        .query_row(params![operation,step], |r| r.get(0))?)
}

fn inline_revision(db: &Connection, id: i64) -> Option<i64> {
    use std::io::{BufRead, BufReader, Read};
    #[derive(Deserialize)]
    struct Header { history_revision: i64 }
    let blob = db.blob_open(rusqlite::DatabaseName::Main, "model_steps", "request", id, true).ok()?;
    let mut input = BufReader::new(blob);
    let bytes = input.fill_buf().ok()?;
    let messages = br#","messages":"#;
    let end = bytes.windows(messages.len()).position(|v| v == messages)?;
    let header: Header = serde_json::from_reader((&bytes[..end]).chain(&b"}"[..])).ok()?;
    Some(header.history_revision)
}

pub(crate) fn basis_step(
    db: &Connection, session: &str, cut: Option<&str>, revision: Option<i64>,
) -> rusqlite::Result<Option<i64>> {
    let linked: Option<i64> = db.query_row(
        "SELECT max(s.rowid) FROM completion_links l JOIN operations o ON o.id=l.operation_id
         JOIN model_steps s ON s.operation_id=o.id
         WHERE l.session_id=?1 AND o.session_id=?1 AND l.entry_id=?2",
        params![session,cut], |r| r.get(0))?;
    let Some(revision) = revision else { return Ok(linked); };
    let parts = compact(db)?;
    let mut query = db.prepare(
        "SELECT s.rowid FROM operations o JOIN model_steps s ON s.operation_id=o.id
         WHERE o.session_id=?1 AND (?2 IS NULL OR s.rowid>?2) ORDER BY s.rowid DESC")?;
    let mut steps = query.query(params![session,linked])?;
    let mut matches = db.prepare(if parts {
        "SELECT json_extract(CASE WHEN raw IS NOT NULL THEN raw ELSE
             head || '[]' || middle || '[]' || tail END,'$.history_revision') IS ?2
         FROM model_request_rows WHERE id=?1"
    } else {
        "SELECT json_extract(request,'$.history_revision') IS ?2 FROM model_steps WHERE rowid=?1"
    })?;
    while let Some(step) = steps.next()? {
        let id = step.get(0)?;
        let found = match (!parts).then(|| inline_revision(db,id)).flatten() {
            Some(value) => value == revision,
            None => matches.query_row(params![id,revision], |r| r.get(0))?,
        };
        if found { return Ok(Some(id)); }
    }
    Ok(linked)
}

#[derive(Deserialize)]
struct Fields<'a> {
    #[serde(borrow)]
    messages: &'a RawValue,
}

struct Split<'a> {
    head: &'a str,
    messages: Vec<&'a RawValue>,
    middle: &'a str,
    tools: &'a str,
    tail: &'a str,
}

fn offset(whole: &str, part: &str) -> usize {
    part.as_ptr() as usize - whole.as_ptr() as usize
}

fn split(raw: &str) -> Option<Split<'_>> {
    #[derive(Deserialize)]
    struct MessageFields<'a> {
        #[serde(borrow)]
        messages: Vec<&'a RawValue>,
        #[serde(borrow)]
        tools: &'a RawValue,
    }
    let fields:MessageFields<'_>=serde_json::from_str(raw).ok()?;
    let tools=fields.tools.get();
    let tools_at=offset(raw,tools);
    if let (Some(first),Some(last))=(fields.messages.first(),fields.messages.last()) {
        let start=offset(raw,first.get()).checked_sub(1)?;
        let end=offset(raw,last.get())+last.get().len()+1;
        let size=fields.messages.len()+1+fields.messages.iter().map(|m|m.get().len()).sum::<usize>();
        if end>tools_at || end-start!=size || raw.as_bytes().get(start)!=Some(&b'[') || raw.as_bytes().get(end-1)!=Some(&b']') {return None;}
        return Some(Split {head:&raw[..start],messages:fields.messages,middle:&raw[end..tools_at],tools,tail:&raw[tools_at+tools.len()..]});
    }
    let fields: Fields<'_> = serde_json::from_str(raw).ok()?;
    let array = fields.messages.get();
    let head_end = offset(raw, array);
    if array!="[]" || head_end+2>tools_at {return None;}
    Some(Split { head: &raw[..head_end], messages:Vec::new(), middle: &raw[head_end+2..tools_at],
        tools, tail: &raw[tools_at+tools.len()..] })
}

fn intern(db: &Connection, session: &str, value: &str, source: Option<(i64,usize)>)
    -> rusqlite::Result<i64>
{
    let digest = Sha256::digest(value.as_bytes());
    if let Some(id) = db.prepare_cached(
        "SELECT id FROM model_request_text WHERE session=?1 AND digest=?2 AND bytes=?3 LIMIT 1")?
        .query_row(params![session,&digest[..],value], |r| r.get(0)).optional()? {
        return Ok(id);
    }
    let (record, position, bytes) = match source {
        Some((id, at)) => (Some(id), at, None),
        None => (None, 0, Some(value)),
    };
    db.prepare_cached("INSERT INTO model_request_parts(session,digest,source,offset,size,bytes)
        VALUES(?1,?2,?3,?4,?5,?6)")?.execute(params![session,&digest[..],record,position,value.len(),bytes])?;
    Ok(db.last_insert_rowid())
}

fn inline(db: &Connection, op: &str, step: &str, raw: &str) -> rusqlite::Result<()> {
    db.prepare_cached("INSERT INTO model_steps(operation_id,step_id,request) VALUES(?1,?2,?3)")?
        .execute(params![op,step,raw])?;
    Ok(())
}

pub(super) fn insert(tx: &Transaction<'_>, op: &str, step: &str, raw: &str, reuse:Option<&mut crate::history_range::RequestReuse>) -> Result<(), Error> {
    if !compact(tx)? { return Ok(inline(tx,op,step,raw)?); }
    store(tx, op, step, raw, reuse, None)
}

#[derive(Default)]
struct ExportRow {
    id: i64,
    session: String,
    messages: Vec<(String, i64)>,
}

impl ExportRow {
    fn reuse_prefix(&mut self, session: &str, messages: &[&RawValue], ids: &mut Vec<i64>) {
        if self.session != session {
            self.messages.clear();
            session.clone_into(&mut self.session);
        }
        for ((text, id), message) in self.messages.iter().zip(messages) {
            if text != message.get() { break; }
            ids.push(*id);
        }
        self.messages.truncate(ids.len());
    }

    fn remember_suffix(&mut self, messages: &[&RawValue], ids: &[i64]) {
        let start = self.messages.len();
        self.messages.extend(messages[start..].iter().zip(&ids[start..]).map(|(m, id)| (m.get().to_owned(), *id)));
    }
}

fn store(
    tx: &Transaction<'_>, op: &str, step: &str, raw: &str,
    reuse: Option<&mut crate::history_range::RequestReuse>, mut export: Option<&mut ExportRow>,
) -> Result<(), Error> {
    let rowid = export.as_ref().map(|row| row.id);
    let (session, first): (String,Option<i64>) = tx.prepare_cached(
        "SELECT o.session_id,(SELECT r.id FROM model_request_rows r WHERE r.session=o.session_id ORDER BY id LIMIT 1)
         FROM operations o WHERE o.id=?1")?.query_row([op], |r| Ok((r.get(0)?,r.get(1)?)))?;
    let whole = || -> Result<(), Error> {
        tx.prepare_cached("INSERT INTO model_request_rows(id,operation_id,step_id,session,size,raw)
            VALUES(?1,?2,?3,?4,?5,?6)")?.execute(params![rowid,op,step,session,raw.len(),raw])?;
        Ok(())
    };
    let Some(first) = first else { return whole(); };
    let Some(parts) = split(raw) else { return whole(); };
    let seeded: bool = tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM model_request_parts WHERE session=?1)")?
        .query_row([&session], |r| r.get(0))?;
    if !seeded {
        let base: String = tx.query_row("SELECT raw FROM model_request_rows WHERE id=?1",[first],|r|r.get(0))?;
        if let Some(original) = split(&base) {
            for part in original.messages.iter().map(|v| v.get()).chain(std::iter::once(original.tools)) {
                intern(tx,&session,part,Some((first,offset(&base,part))))?;
            }
        }
    }
    let mut known = HashMap::new();
    let mut ids = Vec::with_capacity(parts.messages.len() + reuse.as_ref().map_or(0, |r|r.shared().len()));
    if let Some(row) = export.as_deref_mut() {
        row.reuse_prefix(&session, &parts.messages, &mut ids);
    }
    for message in &parts.messages[ids.len()..] {
        let value = message.get();
        let id = match known.get(value) {
            Some(&id) => id,
            None => {
                let id = intern(tx,&session,value,None)?;
                known.insert(value,id);
                id
            }
        };
        ids.push(id);
    }
    if let Some(row) = export {
        row.remember_suffix(&parts.messages, &ids);
    }
    let mut size = raw.len();
    if let Some(range) = reuse {
        let start = range.start;
        let shared = range.shared();
        let added = range.count - shared.len();
        let bytes = range.previous_bytes() + parts.messages[start..start+added].iter().map(|m|m.get().len()).sum::<usize>();
        ids.splice(start..start, shared.iter().copied());
        size += range.extra;
        range.staged = Some((ids[start..start+range.count].to_vec(),bytes));
    }
    let tools = intern(tx,&session,parts.tools,None)?;
    tx.prepare_cached("INSERT INTO model_request_rows(operation_id,step_id,session,size,head,messages,middle,tools,tail,id)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)")?
        .execute(params![op,step,session,size,parts.head,serde_json::to_string(&ids)?,parts.middle,tools,parts.tail,rowid])?;
    Ok(())
}

pub(crate) fn share_parts(db: &mut Connection) -> Result<(), Error> {
    use std::io::Read;
    if compact(db)? { return Ok(()); }
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch("ALTER TABLE model_steps RENAME TO model_steps_inline")?;
    tx.execute_batch(SCHEMA)?;
    {
        let mut query = tx.prepare("SELECT m.rowid,m.operation_id,m.step_id FROM model_steps_inline m
            LEFT JOIN operations o ON o.id=m.operation_id ORDER BY o.session_id,m.rowid")?;
        let mut rows = query.query([])?;
        let mut request = String::new();
        let mut cursor = ExportRow::default();
        while let Some(row) = rows.next()? {
            cursor.id = row.get(0)?;
            let mut blob = tx.blob_open(rusqlite::DatabaseName::Main, "model_steps_inline", "request", cursor.id, true)?;
            request.clear();
            request.reserve(blob.len());
            blob.read_to_string(&mut request)?;
            let operation: String = row.get(1)?;
            let step: String = row.get(2)?;
            store(&tx, &operation, &step, &request, None, Some(&mut cursor))?;
        }
    }
    tx.execute_batch("DROP TABLE model_steps_inline")?;
    tx.commit()?;
    let _ = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    Ok(())
}

pub(crate) fn export(root: &std::path::Path, output: &std::path::Path, compact_output: bool) -> Result<(), Error> {
    use std::fs::{self, OpenOptions};
    use ox_native::OpenOptionsExt;
    let source = Connection::open_with_flags(crate::tape::path(root),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let directory = output.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(std::path::Path::new("."));
    let temp = directory.join(format!(".ox-request-export-{}",uuid::Uuid::new_v4()));
    let file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&temp)?;
    let result = (|| -> Result<(),Error> {
        let mut copy = Connection::open(&temp)?;
        let snapshot = source.unchecked_transaction()?;
        let compact_input = compact(&snapshot)?;
        rusqlite::backup::Backup::new(&snapshot,&mut copy)?
            .run_to_completion(256,std::time::Duration::from_millis(1),None)?;
        snapshot.commit()?;
        copy.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL")?;
        if compact_output && !compact_input {
            share_parts(&mut copy)?;
            copy.execute_batch("VACUUM")?;
        } else if !compact_output && compact_input {
            let tx = copy.transaction()?;
            tx.execute_batch("CREATE TABLE model_steps_export(operation_id TEXT NOT NULL,step_id TEXT NOT NULL,
                request TEXT NOT NULL,PRIMARY KEY(operation_id,step_id));
                INSERT INTO model_steps_export(rowid,operation_id,step_id,request)
                    SELECT rowid,operation_id,step_id,request FROM model_steps;
                DROP VIEW model_steps; DROP VIEW model_request_text;
                DROP TABLE model_request_parts; DROP TABLE model_request_rows;
                ALTER TABLE model_steps_export RENAME TO model_steps")?;
            tx.commit()?;
        }
        drop(copy);
        file.sync_all()?;
        fs::hard_link(&temp,output)?;
        ox_native::sync_folder(directory)?;
        Ok(())
    })();
    drop(file);
    let _ = fs::remove_file(temp);
    result
}
