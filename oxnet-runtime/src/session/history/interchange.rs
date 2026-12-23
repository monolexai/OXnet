use super::*;
use serde_json::json;
use std::io::{BufRead, BufReader};

struct SummaryInput {revision:i64,header:Value,leaf:Option<String>,messages:Vec<crate::compaction::CompactionMsg<'static>>,target_text:Result<String,&'static str>}

fn capture_summary_input(root:&Path,id:&str,at:&str)->Result<SummaryInput,Error> {
    let mut conn=open(root)?;migration::ensure(&mut conn,id)?;
    let tx=conn.transaction()?;
    let (revision,head)=read_head(&tx,id)?.ok_or_else(||Error::Usage("history missing".into()))?;
    let target:Option<String>=tx.query_row("SELECT kind FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,at],|r|r.get(0)).optional()?;
    if target.is_none_or(|kind|kind=="session") {return Err(Error::Usage("navigation target missing".into()));}
    let target_text=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,at],|r|r.get::<_,Vec<u8>>(0)).ok()
        .and_then(|payload|serde_json::from_slice::<Value>(&payload).ok())
        .ok_or("target_text_unreadable").map(|entry|editor_text(&entry));
    let mut cursor=head.leaf_id.clone();
    let mut upper=head.count.checked_add(1).ok_or_else(||Error::Custody("history count exhausted".into()))?;
    let mut messages=Vec::new();
    while let Some(current)=cursor {
        let Some((seq,parent,kind))=tx.query_row(
            "SELECT seq,parent_id,kind FROM history_nodes WHERE session_id=?1 AND id=?2",
            params![id,current],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,String>(2)?))).optional()? else {break;};
        if seq<=0 || seq>=upper {return Err(Error::Custody("summary history cycle".into()));}
        upper=seq;
        let payload:Vec<u8>=tx.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",params![id,current],|r|r.get(0))?;
        let entry:Value=serde_json::from_slice(&payload)?;
        if kind=="message" {
            let text=serde_json::to_string(&entry["message"])?;
            messages.push(crate::compaction::CompactionMsg{role:std::borrow::Cow::Owned(entry["message"]["role"].as_str().unwrap_or("user").into()),text:std::borrow::Cow::Owned(text)});
        }
        cursor=parent;
    }
    messages.reverse();
    Ok(SummaryInput{revision,header:head.header,leaf:head.leaf_id,messages,target_text})
}

fn editor_text(entry:&Value)->String {
    match &entry["message"]["content"] {
        Value::String(text)=>text.clone(),
        Value::Array(blocks)=>blocks.iter().filter_map(|block|block["text"].as_str()).collect(),
        _=>String::new(),
    }
}

pub(crate) fn summarize(root:&Path,id:&str,at:&str,provider:&str,model:&str,thinking:&str)->Result<Value,Error> {
    let input=capture_summary_input(root,id,at)?;
    let summary=if input.messages.is_empty(){None}else{Some(crate::compaction::generate_summary(id,&input.messages,None,Some("Summarize the branch being left, preserving decisions and unfinished work."),provider,model,Some(thinking))?)};
    let entry_id=uuid::Uuid::new_v4().to_string();
    let entries:Vec<Value>=summary.iter().map(|summary|json!({"id":entry_id,"type":"branch_summary","parentId":at,"fromId":input.leaf,"timestamp":crate::session::iso_now(),"summary":summary})).collect();
    let leaf=if entries.is_empty(){at}else{entry_id.as_str()};
    let gate=crate::host::ui_compaction::commit_gate();
    let mut guard=gate.as_ref().map(|gate|gate.lock()).transpose()?;
    if crate::compact_abort_requested(){return Err(Error::Deny("branch summary aborted".into()));}
    let next=save(root,id,Some(input.revision),&input.header,&entries,Some(leaf))?;
    if let Some(guard)=guard.as_mut(){guard.committed();}
    let mut result=json!({"accepted":true,"revision":next,"leaf":leaf,"summary":summary});
    match input.target_text {
        Ok(text)=>{result["targetEditorText"]=json!(text);result["editorPrefillComplete"]=json!(true);},
        Err(code)=>{result["editorPrefillComplete"]=json!(false);result["editorPrefillCode"]=json!(code);},
    }
    Ok(result)
}

pub(crate) fn import(root:&Path,target:&str,path:&Path,cwd:Option<&str>,defaults:&Value)->Result<Value,Error> {
    let mut lines=BufReader::new(std::fs::File::open(path)?).lines()
        .filter(|line| !matches!(line,Ok(text) if text.trim().is_empty()));
    let mut header:Value=serde_json::from_str(&lines.next().ok_or_else(||Error::Usage("archive is empty".into()))??)?;
    if header["type"]!="session" || !header["childContext"].is_null() {
        return Err(Error::Usage("unsupported session archive header or child custody".into()));
    }
    let archive=header.as_object_mut().ok_or_else(||Error::Usage("archive header must be object".into()))?.remove("oxv1Archive");
    let mut records=lines.map(|line| -> Result<Value,Error> {
        let entry:Value=serde_json::from_str(&line?)?;
        if entry["type"]=="session" || !entry.is_object() {return Err(Error::Usage("archive contains invalid node".into()));}
        let kind=entry["type"].as_str().unwrap_or("");
        if !matches!(kind,"message"|"model_change"|"thinking_level_change"|"compaction"|"branch_summary"|"label"|"session_info"|"custom") {
            return Err(Error::Usage(format!("unsupported archive entry kind: {kind}")));
        }
        Ok(entry)
    });
    let entries=if archive.is_none() {
        records.by_ref().collect::<Result<Vec<_>,_>>()?
    } else { Vec::new() };
    let leaf=if let Some(archive)=&archive {
        match &archive["leafId"] {Value::Null=>None,Value::String(id)=>Some(id.clone()),_=>return Err(Error::Usage("invalid archive leaf".into()))}
    }else{entries.last().and_then(|entry|entry["id"].as_str()).map(str::to_owned)};
    let cwd=cwd.or_else(||header["cwd"].as_str()).ok_or_else(||Error::Usage("archive CWD missing".into()))?;
    let cwd=std::fs::canonicalize(cwd)?;if !cwd.is_dir(){return Err(Error::Usage("archive CWD is not a directory".into()));}
    let stamp=crate::session::iso_now();
    let mut metadata=json!({"schema":crate::SCHEMA,"id":target,"created_at":stamp,"updated_at":stamp,"messages":[],"title":"","provider":defaults["provider"],"model":defaults["model"],"thinking":defaults["thinking"]});
    if let Some(archive)=&archive {
        for field in ["title","provider","model","thinking"] {
            if let Some(value)=archive["metadata"][field].as_str() {metadata[field]=json!(value);}
        }
    } else {
        let by_id:std::collections::HashMap<&str,&Value>=entries.iter().filter_map(|e|Some((e["id"].as_str()?,e))).collect();
        let mut cursor=leaf.as_deref();let mut chain=Vec::new();let mut seen=std::collections::HashSet::new();
        while let Some(id)=cursor {if !seen.insert(id){return Err(Error::Usage("archive history cycle".into()));}let Some(entry)=by_id.get(id) else {break;};chain.push(*entry);cursor=entry["parentId"].as_str();}
        for entry in chain.into_iter().rev() {
            if entry["type"]=="model_change" {if let (Some(provider),Some(model))=(entry["provider"].as_str(),entry["modelId"].as_str()){metadata["provider"]=json!(provider);metadata["model"]=json!(model);}}
            if entry["type"]=="thinking_level_change" {if let Some(level)=entry["thinkingLevel"].as_str(){metadata["thinking"]=json!(level);}}
        }
    }
    if metadata["thinking"].as_str().is_some_and(|level|crate::rpc::parse_thinking_level(level).is_err()) {
        metadata["thinking"]=defaults["thinking"].clone();
    }
    header["id"]=json!(target);header["cwd"]=json!(cwd);header["timestamp"]=json!(stamp);
    monolex_ai::prompt_cache::InheritedCacheRoute::write_header(&mut header, None);
    if let Some(fields)=header.as_object_mut() {fields.remove("forkPromptBases");}
    let mut db=open(root)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    crate::tape::save_snapshot_in(&tx,target,None,&metadata.to_string(),&[])?;
    let (revision,mut count)=begin_save(&tx,target,None,&header)?;
    for entry in entries.into_iter().map(Ok).chain(records) {
        count=next_count(count)?;
        append_node(&tx,target,count,&entry?)?;
    }
    finish_save(&tx,target,revision,&header,count,leaf.as_deref())?;
    tx.commit()?;Ok(json!({"session":target,"imported":count,"archive":true}))
}

pub(crate) fn label(root:&Path,id:&str,target:&str,label:&str)->Result<Value,Error> {
    if label.chars().any(char::is_control) {return Err(Error::Usage("label contains control characters".into()));}
    let mut db=open(root)?;migration::ensure(&mut db,id)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (revision,head)=read_head(&tx,id)?.ok_or_else(||Error::Usage("history missing".into()))?;
    let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM history_nodes WHERE session_id=?1 AND id=?2)",params![id,target],|r|r.get(0))?;
    if !exists{return Err(Error::Usage("label target missing".into()));}
    let entry=json!({"id":uuid::Uuid::new_v4().to_string(),"type":"label","parentId":head.leaf_id,"timestamp":crate::session::iso_now(),"targetId":target,"label":label});
    let next=save_in(&tx,id,Some(revision),&head.header,&[entry],head.leaf_id.as_deref())?;
    tx.commit()?;Ok(json!({"revision":next,"entryId":target,"label":label}))
}

