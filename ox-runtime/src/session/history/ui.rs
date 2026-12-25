use super::*;

pub(crate) fn rewind(root:&Path,id:&str,turn:Option<usize>)->Result<Value,Error> {
    let mut db=open(root)?;
    migration::ensure(&mut db,id)?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (revision,head)=read_head(&tx,id)?.ok_or_else(||Error::Usage("history missing".into()))?;
    let mut cursor=head.leaf_id.clone();let mut users=Vec::new();let mut branch=Vec::new();let mut seen=std::collections::HashSet::new();
    while let Some(node)=cursor {
        if !seen.insert(node.clone()) {return Err(Error::Custody("history cycle or limit".into()));}
        let raw:Vec<u8>=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,node],|r|r.get(0))?;
        let entry:Value=serde_json::from_slice(&raw)?;
        cursor=entry["parentId"].as_str().map(str::to_owned);
        if entry["type"]=="message" && entry["message"]["role"]=="user" {users.push((node,cursor.clone()));}
        branch.push(entry);
    }
    users.reverse();
    let turn=turn.unwrap_or(users.len());
    if turn==0 || turn>users.len() {return Err(Error::Usage("rewind turn is outside active history".into()));}
    let target=&users[turn-1];
    let user_ids:Vec<String>=users[turn-1..].iter().map(|(id,_)|id.clone()).collect();
    branch.reverse();
    let mut active_user=None;
    let mut calls:std::collections::HashMap<String,Vec<String>>=std::collections::HashMap::new();
    for entry in &branch {
        if entry["type"]=="message" && entry["message"]["role"]=="user" {active_user=entry["id"].as_str();}
        let Some(user)=active_user.filter(|user|user_ids.iter().any(|id|id==user)) else {continue;};
        let content=entry["message"]["content"].as_array().into_iter().flatten();
        let legacy=entry["message"]["tool_calls"].as_array().into_iter().flatten();
        for call in content.chain(legacy) {
            let name=call["name"].as_str().or_else(||call["function"]["name"].as_str());
            if matches!(name,Some("write"|"edit")) {
                let id=call["id"].as_str().ok_or_else(||Error::Usage("rewind write/edit call has no identity".into()))?;
                calls.entry(user.into()).or_default().push(id.into());
            }
        }
    }
    let mut unrestored=Vec::new();
    for (user,calls) in calls {
        unrestored.extend(crate::rewind::uncovered(root,id,&user,&calls)?);
    }
    let (restored,skipped)=crate::rewind::restore(root,id,&user_ids)?;
    let changed=finish_save(&tx,id,Some(revision),&head.header,head.count,target.1.as_deref())?;
    tx.commit()?;
    Ok(serde_json::json!({"turn":turn,"restored_files":restored,"skipped_files":skipped,"unrestored_calls":unrestored,"leaf_id":target.1,"revision":changed,"scope":"tracked native write/edit only"}))
}

pub(crate) fn clone_session(root:&Path,id:&str,target:&str,at:Option<(&str,bool)>,share_cache:bool)->Result<Option<bool>,Error> {
    let mut db=open(root)?;
    migration::ensure(&mut db,id)?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let stood=match at {
        Some((at,before))=>match stand(&tx,id,at,before)? {
            Some(leaf)=>Some(leaf),
            None=>return Ok(None),
        },
        None=>None,
    };
    let target_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM session_documents WHERE session_id=?1)",[target],|r|r.get(0))?;
    if target_exists {return Err(Error::Conflict("clone target history exists".into()));}
    let (_,head)=read_head(&tx,id)?.ok_or_else(||Error::Usage("history missing".into()))?;
    let raw:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[id],|r|r.get(0))?;
    let mut metadata:Value=serde_json::from_str(&raw)?;
    let cut = stood.unwrap_or(head.leaf_id);
    let mut entries=path_copy(&tx,id,cut.as_deref())?;
    super::selection::recover(&tx,id,&mut entries);
    if let Some((anchor,before)) = at {
        let mut input = if before {
            tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,anchor],|row|row.get::<_,Vec<u8>>(0))
                .ok().and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
                .filter(|entry| entry["type"]=="message" && entry["message"]["role"]=="user")
        } else { None };
        if input.is_some() { super::selection::recover(&tx,id,input.as_mut_slice()); }
        if let Some((provider, model, thinking)) = super::selection::at(input.as_slice()).or_else(|| super::selection::at(&entries)) {
            metadata["provider"] = provider.into();
            metadata["model"] = model.into();
            metadata["thinking"] = thinking.into();
        }
    }
    let basis = if share_cache { super::side::Basis::at(&tx,&head.header,cut.as_deref(),None) } else {None};
    let route = if share_cache {
        metadata["provider"].as_str().zip(metadata["model"].as_str()).and_then(|(provider,model)|
            monolex_ai::prompt_cache::InheritedCacheRoute::capture_at(&head.header,provider,model,basis.as_ref().and_then(|b|b.binding.as_ref())))
    } else { None };
    let first=|entry:&Value|entry["type"]=="message" && entry["message"]["role"]=="user";
    let source_first:Option<Vec<u8>>=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND kind='message'
        AND CASE WHEN json_valid(CAST(payload AS TEXT)) THEN json_extract(CAST(payload AS TEXT),'$.message.role') END='user'
        ORDER BY seq LIMIT 1",[id],|r|r.get(0)).optional()?;
    let source_first=source_first.map(|raw|serde_json::from_slice::<Value>(&raw)).transpose()?
        .map(|entry|crate::title_of(&crate::session::entry_user_text(&entry)));
    let title=metadata["title"].as_str().unwrap_or("").to_owned();
    if !title.is_empty() && source_first.as_deref()==Some(title.as_str()) {
        metadata["title"]=Value::String(entries.iter().find(|entry|first(entry))
            .map(|entry|crate::title_of(&crate::session::entry_user_text(entry))).unwrap_or_default());
    }
    let timestamp=crate::session::iso_now();
    metadata["id"]=Value::String(target.into());
    metadata["created_at"]=Value::String(timestamp.clone());
    metadata["updated_at"]=Value::String(timestamp.clone());
    metadata["messages"]=serde_json::json!([]);
    crate::tape::save_snapshot_in(&tx,target,None,&metadata.to_string(),&[])?;
    let settings:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_ui_settings')",[],|r|r.get(0))?;
    if settings {
        tx.execute("INSERT INTO host_ui_settings(session,auto_retry,auto_compact,auto_thinking) SELECT ?2,auto_retry,auto_compact,auto_thinking FROM host_ui_settings WHERE session=?1",params![id,target])?;
    }
    for (table,copy) in [
        ("host_auth_policy","INSERT INTO host_auth_policy(session,policy) SELECT ?2,policy FROM host_auth_policy WHERE session=?1"),
        ("host_ui_transport","INSERT INTO host_ui_transport(session,transport,http_idle_timeout_ms) SELECT ?2,transport,http_idle_timeout_ms FROM host_ui_transport WHERE session=?1"),
        ("host_queue_modes","INSERT INTO host_queue_modes(session,steering) SELECT ?2,steering FROM host_queue_modes WHERE session=?1"),
        ("host_limits","INSERT INTO host_limits(session,limits) SELECT ?2,limits FROM host_limits WHERE session=?1"),
    ] {
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",[table],|r|r.get(0))?;
        if exists {tx.execute(copy,params![id,target])?;}
    }
    let mut header=head.header;
    header["id"]=Value::String(target.into());
    monolex_ai::prompt_cache::InheritedCacheRoute::write_header(&mut header, route.as_ref());
    if let Some(fields)=header.as_object_mut() {fields.remove("forkPromptBases");}
    super::side::Basis::save(&tx,target,basis.filter(|_|route.is_some()))?;
    header["timestamp"]=Value::String(timestamp);
    header["parentSession"]=Value::String(id.into());
    let leaf=entries.last().and_then(|entry|entry["id"].as_str()).map(str::to_owned);
    save_in(&tx,target,None,&header,&entries,leaf.as_deref())?;
    tx.commit()?;
    Ok(Some(route.is_some()))
}

fn path_copy(tx:&Transaction<'_>,id:&str,leaf:Option<&str>)->Result<Vec<Value>,Error> {
    let mut cursor=leaf.map(str::to_owned);let mut path=Vec::new();let mut seen=std::collections::HashSet::new();
    while let Some(node)=cursor {
        if !seen.insert(node.clone()) {return Err(Error::Custody("history cycle or limit".into()));}
        let raw:Vec<u8>=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,node],|r|r.get(0))?;
        let entry:Value=serde_json::from_slice(&raw)?;
        cursor=entry["parentId"].as_str().map(str::to_owned);
        path.push(entry);
    }
    path.reverse();
    let mut copy:Vec<Value>=Vec::with_capacity(path.len());let mut parent=Value::Null;
    let mut replaced=std::collections::HashMap::new();let mut pending=Vec::new();
    for mut entry in path {
        let node=entry["id"].as_str().ok_or_else(||Error::Custody("history node without identity".into()))?.to_owned();
        if entry["type"]=="label" {pending.push(node);continue;}
        for label in pending.drain(..) {replaced.insert(label,node.clone());}
        if entry["type"]=="compaction" {
            if let Some(kept)=entry["firstKeptEntryId"].as_str().and_then(|kept|replaced.get(kept)).cloned() {
                entry["firstKeptEntryId"]=Value::String(kept);
            }
        }
        entry["parentId"]=parent;parent=Value::String(node);
        copy.push(entry);
    }
    let mut names:Vec<(String,String,Value)>=Vec::new();
    let mut labels=tx.prepare("SELECT payload FROM history_nodes WHERE session_id=?1 AND kind='label' ORDER BY seq")?;
    let mut rows=labels.query([id])?;
    while let Some(row)=rows.next()? {
        let entry:Value=serde_json::from_slice(&row.get::<_,Vec<u8>>(0)?)?;
        let Some(named)=entry["targetId"].as_str() else {continue;};
        let at=names.iter().position(|(target,_,_)|target==named);
        match (entry["label"].as_str().filter(|label|!label.is_empty()),at) {
            (Some(label),Some(at))=>{names[at].1=label.to_owned();names[at].2=entry["timestamp"].clone();}
            (Some(label),None)=>names.push((named.to_owned(),label.to_owned(),entry["timestamp"].clone())),
            (None,Some(at))=>{names.remove(at);}
            (None,None)=>{}
        }
    }
    let held:std::collections::HashSet<&str>=copy.iter().filter_map(|entry|entry["id"].as_str()).collect();
    let names:Vec<_>=names.into_iter().filter(|(target,_,_)|held.contains(target.as_str())).collect();
    for (target,label,timestamp) in names {
        let node=uuid::Uuid::new_v4().to_string();
        copy.push(serde_json::json!({"type":"label","id":node,"parentId":parent,"timestamp":timestamp,"targetId":target,"label":label}));
        parent=Value::String(node);
    }
    Ok(copy)
}

pub(crate) fn name(root:&Path,id:&str,name:&str)->Result<(),Error> {
    if name.trim().is_empty() || name.chars().any(char::is_control) {
        return Err(Error::Usage("session name must be nonempty without controls".into()));
    }
    let mut db=open(root)?;
    migration::ensure(&mut db,id)?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (revision,head)=read_head(&tx,id)?.ok_or_else(||Error::Usage("history missing".into()))?;
    let raw:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[id],|r|r.get(0))?;
    let mut metadata:Value=serde_json::from_str(&raw)?;
    metadata["title"]=Value::String(name.trim().into());
    metadata["updated_at"]=Value::String(crate::session::iso_now());
    crate::tape::update_snapshot_metadata_in(&tx,id,&metadata.to_string())?;
    let mut header=head.header;
    header["name"]=Value::String(name.trim().into());
    finish_save(&tx,id,Some(revision),&header,head.count,head.leaf_id.as_deref())?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn archive(root:&Path,id:&str,mark:&Value)->Result<(),Error> {
    let mut db=open(root)?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let raw:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[id],|r|r.get(0))?;
    let mut metadata:Value=serde_json::from_str(&raw)?;
    metadata["catalogArchived"]=mark.clone();
    metadata["updated_at"]=mark["at"].clone();
    crate::tape::update_snapshot_metadata_in(&tx,id,&metadata.to_string())?;
    tx.commit()?;
    Ok(())
}
