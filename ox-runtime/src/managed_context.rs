use crate::{Error,model_request::MessageList,session::managed};
use monolex_ai::{InputText,InputToolCall,LlmMsg,ImageBlock};
use ox_json::View;
use ox_memory::{ChargedText,OwnedBuffer,OwnedList,Quota};
use std::sync::Arc;
fn memory(e:ox_memory::Error)->Error {Error::Budget(e.to_string())}
fn text<'a>(v:View<'a>,key:&str)->Option<&'a str> {v.get(key).and_then(View::as_str)}
pub(crate) fn owned(q:Arc<Quota>,s:&str)->Result<InputText,Error> {
    ChargedText::new(q,s,s.len().max(1)).map(Into::into).map_err(memory)
}
fn join<'a>(parts:impl Iterator<Item=&'a str>+Clone,q:Arc<Quota>)->Result<InputText,Error> {
    let bytes=parts.clone().try_fold(0usize,|n,s|n.checked_add(s.len()))
        .ok_or_else(||Error::Budget("context joined text size overflow".into()))?;
    let mut b=OwnedBuffer::new(q,bytes.max(1)).map_err(memory)?;b.try_reserve_capacity(bytes).map_err(memory)?;
    for s in parts {b.try_append(s.as_bytes()).map_err(memory)?;}
    ChargedText::from_buffer(b).map(Into::into).map_err(memory)
}
fn content(v:Option<View<'_>>,q:Arc<Quota>)->Result<(InputText,Vec<ImageBlock>,Vec<InputToolCall>),Error> {
    if let Some(s)=v.and_then(View::charged_text) {return Ok((s.into(),vec![],vec![]));}
    let blocks=v.and_then(View::array);
    let strings=blocks.clone().into_iter().flatten().filter(|v|text(*v,"type")==Some("text"))
        .filter_map(|v|v.get("text")).filter(|v|v.as_str().is_some());
    let mut texts=strings.clone();
    let first=texts.next();
    let value=if first.is_some() && texts.next().is_none() {first.unwrap().charged_text().unwrap().into()}
        else {join(strings.filter_map(View::as_str),q.clone())?};
    let mut images=Vec::new();let mut calls=Vec::new();
    for block in blocks.into_iter().flatten() {match text(block,"type") {
        Some("image")=>{
            let data=block.get("data").and_then(View::charged_text);
            let mime=text(block,"mimeType").or_else(||text(block,"mime_type")).unwrap_or("");
            if let Some(data)=data.filter(|v|!v.is_empty() && !mime.is_empty()) {
                images.try_reserve(1).map_err(|_|Error::Budget("context image metadata allocation".into()))?;
                images.push(ImageBlock {data:data.into(),mime_type:mime.into()});
            }
        },
        Some("toolCall")=>{
            let id=match block.get("id").and_then(View::charged_text) {Some(s)=>s.into(),None=>owned(q.clone(),"")?};
            let name=match block.get("name").and_then(View::charged_text) {Some(s)=>s.into(),None=>owned(q.clone(),"")?};
            let args=match block.get("arguments") {
                Some(v) if v.as_str().is_some()=>v.charged_text().unwrap().into(),
                Some(v)=>{let length=crate::bounded_json::measure(&v,usize::MAX)?;
                    crate::bounded_json::encode_charged(&v,q.clone(),length.max(1))?.into()},
                None=>owned(q.clone(),"{}")?,
            };
            calls.try_reserve(1).map_err(|_|Error::Budget("context tool metadata allocation".into()))?;
            calls.push(InputToolCall {id,name,arguments:args});
        },_=>{},
    }}
    Ok((value,images,calls))
}
pub(crate) fn message(role:&str,text:InputText)->LlmMsg {LlmMsg {role:role.into(),text,thinking:"".into(),ordered_content:None,tool_result_is_error:false,provider_content:None,tool_call_id:None,tool_calls:vec![],images:vec![]}}
fn summary(v:View<'_>,branch:bool,q:Arc<Quota>)->Result<InputText,Error> {
    let s=text(v,"summary").unwrap_or("");
    let (prefix,suffix)=if branch {(crate::session::BRANCH_SUMMARY_PREFIX,crate::session::BRANCH_SUMMARY_SUFFIX)}
        else {(crate::session::COMPACTION_SUMMARY_PREFIX,crate::session::COMPACTION_SUMMARY_SUFFIX)};
    join([prefix,s,suffix].into_iter(),q)
}
pub(crate) fn entry(v:View<'_>,q:Arc<Quota>)->Result<Option<LlmMsg>,Error> {
    match text(v,"type") {
        Some("compaction")=>return Ok(Some(message("user",summary(v,false,q)?))),
        Some("branch_summary") if text(v,"summary").is_some_and(|s|!s.is_empty())=>return Ok(Some(message("user",summary(v,true,q)?))),
        Some("custom_message")=>{
            let (value,_,_)=content(v.get("content"),q)?;
            return Ok((!value.is_empty()).then(||message("user",value)));
        },
        Some("message")=>{},_=>return Ok(None),
    }
    let Some(v)=v.get("message") else {return Ok(None);};
    let Some(role)=text(v,"role") else {return Ok(None);};
    match role {
        "compactionSummary"|"branchSummary"=>Ok(Some(message("user",summary(v,role=="branchSummary",q)?))),
        "bashExecution"=>{
            if v.get("excludeFromContext").and_then(View::as_bool)==Some(true) {return Ok(None);}
            let command=text(v,"command").unwrap_or("");let output=text(v,"output").unwrap_or("");
            let cancelled=v.get("cancelled").and_then(View::as_bool)==Some(true);
            let code=v.get("exitCode").and_then(View::number).and_then(|n|n.as_i64());
            let footer=if cancelled {"\n\n(command cancelled)".into()}else{code.filter(|c|*c!=0).map(|c|format!("\n\nCommand exited with code {c}")).unwrap_or_default()};
            let path=text(v,"fullOutputPath").filter(|_|v.get("truncated").and_then(View::as_bool)==Some(true));
            let parts=["Ran `",command,"`\n",if output.is_empty(){"(no output)"}else{"```\n"},output,
                if output.is_empty(){""}else{"\n```"},&footer,if path.is_some(){"\n\n[Output truncated. Full output: "}else{""},path.unwrap_or(""),if path.is_some(){"]"}else{""}];
            Ok(Some(message("user",join(parts.into_iter(),q)?)))
        },
        "assistant" if ox_wire::aborted::excluded(role,text(v,"stopReason"))=>Ok(None),
        "user"|"assistant"|"toolResult"|"tool"=>{
            let (value,images,calls)=content(v.get("content"),q.clone())?;
            let mut result=message(if role=="toolResult" {"tool"}else{role},value);result.images=images;
            if role=="assistant" {
                let parts=v.get("content").and_then(View::array).into_iter().flatten()
                    .filter(|block|text(*block,"type")==Some("thinking"))
                    .filter_map(|block|text(block,"thinking"));
                result.thinking=join(parts,q)?;
            }
            if matches!(role,"user"|"assistant") {
                result.tool_calls=calls;
                result.provider_content=v.get("providerContent").filter(|v|v.kind()!=ox_json::Kind::Null)
                    .map(|v|serde_json::from_str(v.raw())).transpose().map_err(|_|Error::Custody("invalid canonical provider continuity payload".into()))?;
            }else {result.tool_call_id=text(v,"toolCallId").or_else(||text(v,"tool_call_id")).map(str::to_owned);}
            Ok(Some(result))
        },_=>Ok(None),
    }
}
fn history(tx:rusqlite::Transaction<'_>,id:&str,q:Arc<Quota>,mut view:Option<&mut crate::history_range::Projection>,extra:usize)
    ->Result<(i64,OwnedList<LlmMsg>,Option<ox_memory::Grant>),Error> {
    if let Some(cache)=view.as_deref_mut() {cache.observe(&tx);}
    if let Some(cache) = view.as_deref_mut().filter(|v| v.ready()) {
        if let Some(head) = managed::read_head(&tx,id,q.clone())? {
            let delta=cache.delta(&tx,id,&head,|raw,key,parent,kind| {
                let doc=managed::decode(q.clone(),raw)?;
                let root=doc.root();
                if text(root,"id")!=Some(key) || text(root,"parentId")!=parent || text(root,"type")!=Some(kind) {
                    return Ok(None);
                }
                Ok(Some(doc))
            });
            if let Ok(Some((cursor,added))) = delta {
                if let Some((mut history,grant)) = cache.models(&tx,id,q.clone(),added.len()+extra)? {
                    tx.commit()?;
                    cache.updating();
                    for doc in added {
                        if let Some(msg) = entry(doc.root(),q.clone())? {
                            cache.remember_model(&msg,doc.root());
                            history.try_push(msg).map_err(memory)?;
                        }
                    }
                    cache.finish(cursor);
                    return Ok((head.revision,history,Some(grant)));
                }
            }
        }
    }
    if let Some(cache)=view.as_deref_mut() { cache.clear(); }
    let selected=managed::load(&tx,id,q.clone())?.ok_or_else(||Error::Custody("managed canonical history unavailable after execution start".into()))?;
    tx.commit()?;
    let mut history=OwnedList::new(q.clone(),selected.entries.len()+extra).map_err(memory)?;
    for doc in selected.entries.iter() {if let Some(m)=entry(doc.root(),q.clone())? {
        if let Some(cache)=view.as_deref_mut() { cache.remember_model(&m,doc.root()); }
        history.try_push(m).map_err(memory)?;
    }}
    if let Some(cache)=view {
        if let Some(cursor)=selected.cursor {cache.finish(cursor);} else {cache.clear();}
    }
    Ok((selected.revision,history,None))
}

pub(crate) fn build(tx:rusqlite::Transaction<'_>,id:&str,q:Arc<Quota>,prefix:Vec<LlmMsg>,room:bool,notice:Option<&str>,view:Option<&mut crate::history_range::Projection>)
    ->Result<(Option<i64>,MessageList,Vec<usize>),Error> {
    let extra=prefix.len()+usize::from(notice.is_some());
    let (revision,mut history,grant)=history(tx,id,q.clone(),view,if room {0}else{extra})?;
    let skip=if room {history.len().saturating_sub(24)}else{0};
    let before=history[skip..].iter().rposition(|m|m.role=="user" && !crate::hooks::said_this(&m.text)).filter(|i|*i>0).map(|i|i+skip);
    let prefix_len=prefix.len();
    let mut out=if room {
        let mut out=OwnedList::new(q.clone(),history.len()-skip+extra).map_err(memory)?;
        history.reverse();
        for _ in 0..skip {history.pop();}
        while let Some(m)=history.pop() {out.try_push(m).map_err(memory)?;}
        out
    }else{history};
    for mut m in prefix {m.text=owned(q.clone(),m.text.as_str())?;out.try_push(m).map_err(memory)?;}
    out.rotate_right(prefix_len);
    let mut boundaries=Vec::new();
    if let (Some(index),Some(notice))=(before,notice) {
        let position=prefix_len+index-skip;
        out.try_push(message("assistant",owned(q,notice)?)).map_err(memory)?;
        out[position..].rotate_right(1);
        boundaries.push(position);
    }
    Ok((Some(revision),MessageList::Managed {items:out,_shared:grant},boundaries))
}

