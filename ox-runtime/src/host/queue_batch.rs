use crate::{Error,journal::AdmissionRef};
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::Value;
pub(crate) const MAX_MEMBERS:usize=16;
pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_admission_batch(session TEXT NOT NULL,leader TEXT NOT NULL,member TEXT NOT NULL,ordinal INTEGER NOT NULL,PRIMARY KEY(session,member),UNIQUE(session,leader,ordinal))")?;Ok(())
}
pub(super) fn mode(db:&Connection,session:&str)->Result<String,Error> {
    Ok(db.query_row("SELECT follow_up FROM host_queue_modes WHERE session=?1",[session],|r|r.get(0)).optional()?
        .unwrap_or_else(||ox_queue::QueueMode::default().as_str().into()))
}
fn policy(payload:&Value)->Value {
    let mut value=payload.clone();if let Some(object)=value.as_object_mut() {for field in ["text","prompt_images","prompt_origin"] {object.remove(field);}}value
}
fn resources(db:&Connection,session:&str,id:&str)->Result<Value,Error> {
    let stamp=super::context::load(db,session,id)?;
    let frozen=super::resources::load(db,session,id)?;
    let mut frozen=serde_json::to_value(frozen)?;
    if let Some(object)=frozen.as_object_mut(){object.remove("expanded");object.remove("binding_digest");object.remove("original_digest");}
    Ok(serde_json::json!({"stamp":stamp,"resources":frozen}))
}
pub(super) fn select(db:&Connection,session:&str,leader:&str,seq:i64,kind:&str)->Result<Vec<String>,Error> {
    let mut ids=vec![leader.to_owned()];
    if kind!="follow_up" || mode(db,session)?!="all" {return Ok(ids);}
    let raw:String=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",params![session,leader],|r|r.get(0))?;
    let first:Value=serde_json::from_str(&raw)?;
    if first.get("human_bash").is_some() || first.get("remote_inbox_selection").is_some() {return Ok(ids);}
    let mut bytes=raw.len();let expected=policy(&first);
    let mut image_count=first["prompt_images"].as_array().map_or(0,Vec::len);
    let expected_resources=resources(db,session,leader)?;
    let mut expanded=super::resources::load(db,session,leader)?.expanded;
    let mut payloads=vec![first.clone()];
    let mut stmt=db.prepare("SELECT id,mode,payload,
        EXISTS(SELECT 1 FROM host_dispatches d WHERE d.session_id=a.session_id AND d.operation_id=a.id)
        FROM admissions a WHERE session_id=?1 AND seq>?2 AND state='queued' ORDER BY seq LIMIT 15")?;
    let rows=stmt.query_map(params![session,seq],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,bool>(3)?)))?;
    for row in rows {
        let (id,kind,raw,dispatched)=row?;
        if dispatched || kind!="follow_up" {break;}
        let payload:Value=serde_json::from_str(&raw)?;
        if payload.get("remote_inbox_selection").is_some() {break;}
        if policy(&payload)!=expected {break;}
        if resources(db,session,&id)?!=expected_resources {break;}
        let next=super::resources::load(db,session,&id)?.expanded;
        let candidate=format!("{expanded}\n\n{next}");
        payloads.push(payload.clone());
        if crate::session::check_input_history_size(&candidate,&payloads).is_err(){break;}
        expanded=candidate;
        image_count+=payload["prompt_images"].as_array().map_or(0,Vec::len);
        if image_count>16 {break;}
        bytes=bytes.checked_add(raw.len()).ok_or(Error::Limited)?;
        if bytes>ox_host_wire::DEFAULT_MAX_FRAME_BYTES {break;}
        ids.push(id);
    }
    Ok(ids)
}
pub(crate) fn inputs(db:&Connection,session:&str,leader:&str)->Result<Vec<AdmissionRef>,Error> {
    let mut stmt=db.prepare("SELECT member FROM host_admission_batch WHERE session=?1 AND leader=?2 ORDER BY ordinal LIMIT 17")?;
    let ids=stmt.query_map(params![session,leader],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
    if ids.len()>MAX_MEMBERS {return Err(Error::Custody("invalid admission batch".into()));}
    Ok(if ids.is_empty(){vec![leader.to_owned()]}else{ids}.into_iter().map(|id|AdmissionRef{session_id:session.to_owned(),id}).collect())
}
pub(super) fn leader(db:&Connection,session:&str,member:&str)->Result<String,Error> {
    let grouped:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_admission_batch WHERE session=?1 AND member=?2)",params![session,member],|r|r.get(0))?;
    if !grouped {return Ok(member.to_owned());}
    let execution:Option<String>=db.query_row("SELECT execution_id FROM admissions WHERE session_id=?1 AND id=?2",params![session,member],|r|r.get(0))?;
    Ok(membership(db,session,member,execution.as_deref())?.map_or_else(||member.to_owned(),|(leader,_)|leader))
}
pub(crate) fn membership(db:&Connection,session:&str,member:&str,execution:Option<&str>)->Result<Option<(String,Vec<String>)>,Error> {
    if execution.is_some_and(|id|!super::runtime::identity(id)) {return Err(Error::Custody("invalid batch execution identity".into()));}
    let mut lookup=match db.prepare_cached("SELECT leader FROM host_admission_batch WHERE session=?1 AND member=?2") {
        Ok(statement)=>statement,
        Err(error)=>{
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='host_admission_batch')",[],|r|r.get(0))?;
            if exists {return Err(error.into());}
            return Ok(None);
        }
    };
    let leader:Option<String>=lookup.query_row(params![session,member],|r|r.get(0)).optional()?;
    let Some(leader)=leader else{return Ok(None);};
    let mut stmt=db.prepare("SELECT b.member,a.execution_id
        FROM host_admission_batch b LEFT JOIN admissions a ON a.session_id=b.session AND a.id=b.member
        WHERE b.session=?1 AND b.leader=?2 ORDER BY b.ordinal LIMIT 17")?;
    let rows=stmt.query_map(params![session,leader],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?.collect::<Result<Vec<_>,_>>()?;
    if rows.len()>MAX_MEMBERS || !super::runtime::identity(&leader) {
        return Err(Error::Custody("invalid batch membership leader or bounds".into()));
    }
    let mut members=Vec::new();
    for row in &rows {
        if !super::runtime::identity(&row.0) || row.1.as_deref()!=execution {
            return Err(Error::Custody("batch membership execution or dispatch mismatch".into()));
        }
        members.push(row.0.clone());
    }
    if !members.iter().any(|id|id==member) {return Err(Error::Custody("selected admission absent from batch".into()));}
    Ok(Some((leader,members)))
}

