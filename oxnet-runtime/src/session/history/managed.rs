use crate::Error;
use oxv1_json::{Document,Limits,View};
use oxv1_memory::{OwnedList,Quota};
use rusqlite::{params,Connection,Transaction};
use std::{path::Path,sync::Arc};
pub(crate) fn json_error(error:oxv1_json::Error)->Error {match error {
    oxv1_json::Error::Resource(_)|oxv1_json::Error::Limit(_)=>Error::Budget(error.to_string()),
    _=>Error::Custody(error.to_string()),
}}
fn string<'a>(view:View<'a>,key:&str)->Option<&'a str> {view.get(key).and_then(View::as_str)}
pub(crate) fn decode(quota:Arc<Quota>,bytes:&[u8])->Result<Document,Error> {
    Document::parse(quota,bytes,Limits {raw_bytes:bytes.len(),tokens:bytes.len().max(1),decoded_bytes:bytes.len(),depth:128}).map_err(json_error)
}
pub(crate) struct Selected {pub revision:i64,pub entries:OwnedList<Document>,pub cursor:Option<crate::history_range::Cursor>}
pub(crate) fn load(tx:&Transaction<'_>,id:&str,quota:Arc<Quota>)->Result<Option<Selected>,Error> {
    load_in(tx,id,None,quota,&mut ||Ok(()))
}
pub(crate) fn load_checked(root:&Path,id:&str,quota:Arc<Quota>,mut check:impl FnMut()->Result<(),Error>)->Result<Option<Selected>,Error> {
    check()?;
    let path=crate::tape::path(root);if !path.try_exists()? {return Ok(None);}
    let mut db=Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx=db.transaction()?;
    let selected=load_in(&tx,id,None,quota,&mut check)?;
    tx.commit()?;Ok(selected)
}
pub(crate) fn load_at_in(tx:&Transaction<'_>,id:&str,cut_leaf:Option<&str>,
    quota:Arc<Quota>,mut check:impl FnMut()->Result<(),Error>)->Result<Option<Selected>,Error> {
    load_in(tx,id,Some(cut_leaf),quota,&mut check)
}
pub(crate) fn read_head(tx:&Transaction<'_>,id:&str,quota:Arc<Quota>)
    ->Result<Option<crate::history_range::Head>,Error> {
    let current:bool=tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='session_documents')
        AND EXISTS(SELECT 1 FROM pragma_table_info('session_documents') WHERE name='format_version')")?.query_row([],|r|r.get(0))?;
    if !current {return Ok(None);}
    let mut stmt=tx.prepare_cached("SELECT revision,format_version,document FROM session_documents WHERE session_id=?1")?;
    let mut rows=stmt.query([id])?;let Some(row)=rows.next()? else {return Ok(None);};
    let revision:i64=row.get(0)?;let version:i64=row.get(1)?;
    if version==1 {return Ok(None);}
    let header=decode(quota.clone(),row.get_ref(2)?.as_str().map_err(|e|Error::Custody(e.to_string()))?.as_bytes())?;
    let h=header.root();
    for field in ["version","header","leaf_id","count"] {h.get_unique(field).map_err(json_error)?;}
    if h.get("header").and_then(|v|string(v,"id"))!=Some(id) {return Err(Error::Custody("managed history header mismatch".into()));}
    let count=h.get("count").and_then(View::number).and_then(|n|n.as_i64()).filter(|n|*n>=0)
        .ok_or_else(||Error::Custody("invalid history count".into()))?;
    let head_leaf=string(h,"leaf_id").map(str::to_owned);
    if h.get("leaf_id").is_some_and(|v|v.kind()!=oxv1_json::Kind::Null && v.kind()!=oxv1_json::Kind::String) {
        return Err(Error::Custody("invalid history leaf".into()));
    }
    Ok(Some(crate::history_range::Head {revision,count,leaf:head_leaf}))
}
fn load_in(tx:&Transaction<'_>,id:&str,cut:Option<Option<&str>>,
    quota:Arc<Quota>,check:&mut impl FnMut()->Result<(),Error>)->Result<Option<Selected>,Error> {
    check()?;
    let Some(head)=read_head(tx,id,quota.clone())? else {return Ok(None);};
    let count=head.count;
    let mut upper=count.checked_add(1).ok_or_else(||Error::Custody("history count exhausted".into()))?;
    let mut cursor=match cut {Some(leaf)=>leaf.map(str::to_owned),None=>head.leaf.clone()};
    if cut.is_some() && cursor.as_ref().is_some_and(|s|s.is_empty() || s.len()>4096) {
        return Err(Error::Custody("invalid exact history cut".into()));
    }
    let mut complete=true;
    let mut entries=OwnedList::new(quota.clone(),count as usize).map_err(|e|Error::Budget(e.to_string()))?;
    let mut first_kept:Option<String>=None;let mut found_compaction=false;let mut pushed=0usize;let mut compaction_at:Option<usize>=None;
    while let Some(current)=cursor {
        check()?;
        let mut node = tx.prepare_cached(
            "SELECT seq,parent_id,kind,payload FROM history_nodes WHERE session_id=?1 AND id=?2")?;
        let mut rows = node.query(params![id,current])?;
        let Some(row) = rows.next()? else { complete=false; break; };
        let (seq,parent,kind):(i64,Option<String>,String) =
            (row.get(0)?,row.get(1)?,row.get(2)?);
        if seq<=0 || seq>=upper {return Err(Error::Custody("selected history has a cyclic or forward edge".into()));}upper=seq;
        let doc=decode(quota.clone(),row.get_ref(3)?.as_blob().map_err(|e|Error::Custody(e.to_string()))?)?;
        let reached=first_kept.as_deref()==Some(current.as_str());
        let mut boundary_lost=false;
        if kind=="compaction" && !found_compaction {
            found_compaction=true;compaction_at=Some(pushed);
            first_kept=string(doc.root(),"firstKeptEntryId").filter(|s|!s.is_empty() && *s!=current && s.len()<=4096).map(str::to_owned);
            boundary_lost=first_kept.is_none();
        }
        entries.try_push(doc).map_err(|e|Error::Budget(e.to_string()))?;pushed+=1;
        if reached || boundary_lost {first_kept=None;break;}cursor=parent;
    }
    if first_kept.is_some() {
        if let Some(at)=compaction_at {while pushed>at+1 {entries.pop();pushed-=1;}}
    }
    entries.reverse();
    if let Some(index)=entries.iter().rposition(|doc|string(doc.root(),"type")==Some("compaction")) {entries[..=index].rotate_right(1);}
    let cursor=(complete && cut.is_none()).then_some(crate::history_range::Cursor {count,leaf:head.leaf});
    check()?;Ok(Some(Selected {revision:head.revision,entries,cursor}))
}
