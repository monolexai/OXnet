use super::*;

pub(in crate::session) fn load_selected(
    root: &Path,
    id: &str,
) -> Result<Option<(i64, Head, Vec<Value>)>, Error> {
    let mut conn = open(root)?;
    migration::ensure(&mut conn, id)?;
    let tx = conn.transaction()?;
    Ok(load_selected_in(&tx,id)?.map(|(revision,head,retained,_)|(revision,head,retained)))
}

pub(in crate::session) fn load_selected_in(tx:&Transaction<'_>,id:&str)
    ->Result<Option<(i64,Head,Vec<Value>,bool)>,Error> {
    let mut retained=Vec::new();
    let Some((revision,head,complete))=visit_selected(tx,id,|entry|{retained.push(entry);Ok(())})? else {return Ok(None);};
    retained.reverse();retained.insert(0,head.header.clone());
    Ok(Some((revision,head,retained,complete)))
}

fn visit_selected(tx:&Transaction<'_>,id:&str,mut visit:impl FnMut(Value)->Result<(),Error>)
    ->Result<Option<(i64,Head,bool)>,Error> {
    let Some((revision, head)) = read_head(&tx, id)? else {
        return Ok(None);
    };
    let mut cursor = head.leaf_id.clone();
    let mut upper = head
        .count
        .checked_add(1)
        .ok_or_else(|| Error::Custody("history count exhausted".into()))?;
    let mut complete = true;
    let mut first_kept: Option<String> = None;
    let mut found_compaction = false;
    while let Some(current) = cursor {
        let mut node = tx.prepare_cached(
            "SELECT seq,parent_id,kind,payload
             FROM history_nodes WHERE session_id=?1 AND id=?2")?;
        let mut rows = node.query(params![id,current])?;
        let Some(row) = rows.next()? else { complete=false; break; };
        let (seq,parent,kind):(i64,Option<String>,String) =
            (row.get(0)?,row.get(1)?,row.get(2)?);
        if seq <= 0 || seq >= upper {
            return Err(Error::Custody(
                "selected history has a cyclic or forward edge".into(),
            ));
        }
        upper = seq;
        let compaction = kind == "compaction" && !found_compaction;
        let entry: Value = serde_json::from_slice(row.get_ref(3)?.as_blob().map_err(|e|Error::Custody(e.to_string()))?)?;
        let reached = first_kept.as_deref() == Some(current.as_str());
        let mut boundary_lost = false;
        if compaction {
            found_compaction = true;
            first_kept = entry.get("firstKeptEntryId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && *s != current)
                .map(str::to_owned);
            boundary_lost = match first_kept.as_deref() {
                Some(target) => !on_ancestry(tx, id, parent.as_deref(), target)?,
                None => true,
            };
        }
        visit(entry)?;
        if reached || boundary_lost {
            break;
        }
        cursor = parent;
    }
    Ok(Some((revision, head, complete)))
}

fn on_ancestry(db: &rusqlite::Connection, id: &str, from: Option<&str>, target: &str) -> Result<bool, Error> {
    let mut cursor = from.map(str::to_owned);
    let mut upper = i64::MAX;
    while let Some(current) = cursor {
        if current == target {
            return Ok(true);
        }
        let Some((seq, parent)) = db.query_row(
            "SELECT seq,parent_id FROM history_nodes WHERE session_id=?1 AND id=?2",
            params![id, current],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
        ).optional()? else {
            return Ok(false);
        };
        if seq >= upper {
            return Ok(false);
        }
        upper = seq;
        cursor = parent;
    }
    Ok(false)
}

#[derive(Default)]
pub(crate) struct ContextStats {
    pub messages:usize,
    pub users:usize,
    pub assistants:usize,
    pub tool_calls:usize,
    pub tool_results:usize,
    pub chars:usize,
    pub output_chars:Option<usize>,
}
fn observe_selected(root:&Path,id:&str,visit:impl FnMut(Value)->Result<(),Error>)->Result<bool,Error> {
    let database=crate::tape::path(root);if !database.try_exists()? {return Ok(false);}
    let mut db=Connection::open_with_flags(database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_documents')",[],|r|r.get(0))?;
    if !exists {return Ok(false);}
    let version_column:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('session_documents') WHERE name='format_version')",[],|r|r.get(0))?;
    if !version_column {return Ok(false);}
    let version:Option<i64>=tx.query_row("SELECT format_version FROM session_documents WHERE session_id=?1",[id],|r|r.get(0)).optional()?;
    if version==Some(1) {return Ok(false);}
    let found=visit_selected(&tx,id,visit)?.is_some();
    tx.commit()?;Ok(found)
}

pub(in crate::session) fn context_stats(root:&Path,id:&str)->Result<Option<ContextStats>,Error> {
    let mut stats=ContextStats::default();
    let add=|slot:&mut usize,value:usize|->Result<(),Error> {
        *slot=slot.checked_add(value).ok_or_else(||Error::Budget("context statistics overflow".into()))?;Ok(())
    };
    let found=observe_selected(root,id,|entry| {
        let Some(chat)=crate::session::context_entry_to_chat(&entry) else {return Ok(());};
        let chars=chat.images.len().checked_mul(4800).and_then(|n|n.checked_add(chat.text.len()))
            .ok_or_else(||Error::Budget("context statistics overflow".into()))?;
        add(&mut stats.messages,1)?;add(&mut stats.chars,chars)?;
        add(&mut stats.tool_calls,chat.tool_calls.len())?;
        match chat.role.as_str() {
            "user"=>add(&mut stats.users,1)?,
            "assistant"=>{add(&mut stats.assistants,1)?;if stats.output_chars.is_none(){stats.output_chars=Some(chars);}},
            "tool"=>add(&mut stats.tool_results,1)?,_=>{},
        }
        Ok(())
    })?;
    Ok(found.then_some(stats))
}

pub(in crate::session) fn last_assistant(root:&Path,id:&str)->Result<Option<Option<String>>,Error> {
    let mut text=None;
    let found=observe_selected(root,id,|entry| {
        if text.is_none() && entry["type"]=="message" && entry["message"]["role"]=="assistant" {
            text=crate::session::context_entry_to_chat(&entry).map(|chat|chat.text);
        }
        Ok(())
    })?;
    Ok(found.then_some(text))
}
