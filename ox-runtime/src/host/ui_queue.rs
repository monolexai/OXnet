use crate::Error;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value,json};

pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_queue_modes(session TEXT PRIMARY KEY,steering TEXT NOT NULL)")?;
    let columns=db.prepare("PRAGMA table_info(host_queue_modes)")?.query_map([],|r|r.get::<_,String>(1))?.collect::<Result<Vec<_>,_>>()?;
    if !columns.iter().any(|v|v=="follow_up") {db.execute_batch("ALTER TABLE host_queue_modes ADD COLUMN follow_up TEXT NOT NULL DEFAULT 'one-at-a-time'")?;}
    super::queue_batch::init(db)?;
    Ok(())
}
pub(super) fn steering_mode(db:&Connection,session:&str)->Result<String,Error> {
    Ok(db.prepare_cached("SELECT steering FROM host_queue_modes WHERE session=?1")?.query_row([session],|r|r.get(0)).optional()?
        .unwrap_or_else(||ox_queue::QueueMode::default().as_str().into()))
}
pub(super) fn set_mode(db:&Connection,session:&str,queue:&str,mode:&str)->Result<(),Error> {
    if ox_queue::QueueMode::parse(mode).is_none() {return Err(Error::Usage("invalid queue mode".into()));}
    let default=ox_queue::QueueMode::default().as_str();
    match queue {
        "steering"=>{db.execute("INSERT INTO host_queue_modes(session,steering) VALUES(?1,?2) ON CONFLICT(session) DO UPDATE SET steering=excluded.steering",params![session,mode])?;},
        "follow_up"=>{db.execute("INSERT INTO host_queue_modes(session,steering,follow_up) VALUES(?1,?3,?2) ON CONFLICT(session) DO UPDATE SET follow_up=excluded.follow_up",params![session,mode,default])?;},
        _=>return Err(Error::Usage("invalid queue selector".into())),
    }
    Ok(())
}
pub(super) fn queued(db:&Connection,session:&str)->Result<Vec<String>,Error> {
    let mut stmt=db.prepare("SELECT id FROM admissions a WHERE session_id=?1 AND state='queued' AND NOT EXISTS(SELECT 1 FROM host_dispatches d WHERE d.session_id=a.session_id AND d.operation_id=a.id) ORDER BY seq")?;
    let rows=stmt.query_map([session],|r|r.get(0))?.collect::<Result<Vec<_>,_>>()?;
    Ok(rows)
}
pub(super) fn clear_steers(db:&Connection,session:&str)->Result<usize,Error> {
    Ok(db.execute("UPDATE host_steers SET cancelled=1 WHERE session_id=?1 AND delivered=0 AND cancelled=0",[session])?)
}
pub(super) fn restore_candidates(db:&Connection,session:&str)->Result<Value,Error> {
    let budget=(ox_host_wire::DEFAULT_MAX_FRAME_BYTES-2*1024*1024)/2;
    let mut used=0usize;let mut more=false;
    let mut steering=Vec::new();
    let mut stmt=db.prepare("SELECT seq,steer_id,text,images FROM host_steers WHERE session_id=?1 AND delivered=0 AND cancelled=0 ORDER BY seq")?;
    for row in stmt.query_map([session],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?)))? {
        let (seq,id,text,images)=row?;
        let size=text.len()+images.len()+512;
        if used>0 && used+size>budget {more=true;break;}
        used+=size;
        steering.push(json!({"seq":seq,"id":id,"text":text,"images":serde_json::from_str::<Value>(&images)?}));
    }
    let mut follow=Vec::new();
    if !more {
        for id in queued(db,session)? {
            let raw:String=db.query_row("SELECT payload FROM admissions WHERE session_id=?1 AND id=?2",params![session,id],|r|r.get(0))?;
            let receipt=crate::journal::intake::receipt(db,&crate::journal::AdmissionRef{session_id:session.to_owned(),id:id.clone()})?;
            let size=raw.len()+serde_json::to_vec(&receipt)?.len()+512;
            if used>0 && used+size>budget {more=true;break;}
            used+=size;
            let payload:Value=serde_json::from_str(&raw)?;
            follow.push(json!({"id":id,"text":payload["text"],"images":payload.get("prompt_images").cloned().unwrap_or_else(||json!([]))}));
        }
    }
    Ok(json!({"steering":steering,"followUp":follow,"more":more}))
}
pub(super) fn clear_selected_steers(db:&mut Connection,session:&str,rows:&[Value])->Result<Vec<Value>,Error> {
    let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;let mut cleared=Vec::new();
    for row in rows {
        let seq=row["seq"].as_i64().ok_or_else(||Error::Custody("steer restore identity missing".into()))?;
        if tx.execute("UPDATE host_steers SET cancelled=1 WHERE session_id=?1 AND seq=?2 AND steer_id=?3 AND delivered=0 AND cancelled=0",params![session,seq,row["id"].as_str()])?==1 {cleared.push(row.clone());}
    }
    tx.commit()?;Ok(cleared)
}
pub(super) fn snapshot(db:&Connection,session:&str)->Result<Value,Error> {
    let mut stmt=db.prepare("SELECT steer_id,substr(text,1,4096),length(text)>4096 FROM host_steers WHERE session_id=?1 AND delivered=0 AND cancelled=0 ORDER BY seq LIMIT 65")?;
    let mut steering=stmt.query_map([session],|r|Ok(json!({"id":r.get::<_,String>(0)?,"text":r.get::<_,String>(1)?,"textTruncated":r.get::<_,bool>(2)?})))?.collect::<Result<Vec<_>,_>>()?;
    let mut stmt=db.prepare("SELECT id,substr(json_extract(payload,'$.text'),1,4096),length(json_extract(payload,'$.text'))>4096 FROM admissions WHERE session_id=?1 AND state='queued' ORDER BY seq LIMIT 65")?;
    let mut follow=stmt.query_map([session],|r|Ok(json!({"id":r.get::<_,String>(0)?,"text":r.get::<_,String>(1)?,"textTruncated":r.get::<_,bool>(2)?})))?.collect::<Result<Vec<_>,_>>()?;
    let more=steering.len()>64 || follow.len()>64;steering.truncate(64);follow.truncate(64);
    Ok(json!({"steering":steering.iter().map(|v|v["text"].clone()).collect::<Vec<_>>(),
        "followUp":follow.iter().map(|v|v["text"].clone()).collect::<Vec<_>>(),
        "steeringEntries":steering,"followUpEntries":follow,"steeringMode":steering_mode(db,session)?,
        "followUpMode":super::queue_batch::mode(db,session)?,"alreadyAdmitted":true,"queueSource":"canonical","queueHasMore":more}))
}

