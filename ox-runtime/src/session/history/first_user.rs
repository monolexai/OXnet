use super::*;

pub(in crate::session) fn read(root: &Path, id: &str) -> Result<Option<String>, Error> {
    let path = crate::tape::path(root);
    if !path.try_exists()? { return Ok(None); }
    let mut db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx = db.transaction()?;
    let table: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_documents')", [], |r| r.get(0))?;
    if !table { return Ok(None); }
    let column: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('session_documents') WHERE name='format_version')", [], |r| r.get(0))?;
    if !column { return Ok(None); }
    let version: Option<i64> = tx.query_row("SELECT format_version FROM session_documents WHERE session_id=?1", [id], |r| r.get(0)).optional()?;
    if version.is_none() || version == Some(1) { return Ok(None); }
    let text = prefix(&tx, id)?;
    tx.commit()?;
    Ok(Some(text))
}

fn prefix(tx: &Transaction<'_>, id: &str) -> Result<String, Error> {
    let mut stmt = tx.prepare("SELECT seq FROM history_nodes WHERE session_id=?1 ORDER BY seq")?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let entry: Value = tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND seq=?2", params![id, seq], |r| {
            Ok(match r.get_ref(0)? {
                rusqlite::types::ValueRef::Blob(bytes) => serde_json::from_slice(bytes).map_err(|_| Error::Custody("invalid first-user entry JSON".into())),
                _ => Err(Error::Custody("first-user payload must be a blob".into())),
            })
        })??;
        if entry.pointer("/message/role").and_then(Value::as_str) == Some("user") {
            return Ok(crate::session::entry_user_text(&entry));
        }
    }
    Ok(String::new())
}

