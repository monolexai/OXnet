use crate::Error;
use ox_host_wire::host::{ChildMailKind,Writer};
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use crate::journal::transaction::{run,Outcome};

pub(crate) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_child_mail(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,source TEXT NOT NULL,message_id TEXT NOT NULL,
        target TEXT NOT NULL,request TEXT NOT NULL,receipt TEXT NOT NULL,UNIQUE(source,message_id));")?;Ok(())
}
fn parent(db:&Connection,child:&str)->Result<(String,String),Error> {
    if let Some(edge)=db.query_row("SELECT parent,parent_operation FROM host_user_children WHERE child=?1",[child],|r|Ok((r.get(0)?,r.get(1)?))).optional()? {return Ok(edge);}
    let edge:Option<(String,String)>=db.query_row("SELECT a.session_id,a.id FROM execution_children c
        JOIN admissions a ON a.execution_id=c.parent_execution
        JOIN effects e ON e.operation_id=c.parent_execution AND e.call_id=c.call_id
        WHERE c.child_session=?1 AND json_extract(e.intent,'$.effect_kind')='internal_child'
        AND json_extract(e.intent,'$.child_session')=c.child_session",[child],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    edge.ok_or_else(||Error::Deny("typed upward mail requires an exact native child edge".into()))
}
pub(crate) fn post(db:&mut Connection,writer:&Writer,kind:ChildMailKind,id:&str,text:&str,mut clock:impl FnMut()->u64)->Result<Value,Error> {
    if !super::runtime::identity(id) || text.trim().is_empty() {return Err(Error::Usage("invalid typed child message".into()));}
    run(db,|tx| {
        super::store::check_writer(tx,writer,clock())?;
        let (target,operation)=parent(tx,&writer.session)?;
        let request=json!({"kind":kind,"text":text,"to":{"session":target,"operation":operation}});
        let edited=format!("{id}.{:x}",Sha256::digest(request.to_string()));
        let prior:Option<String>=tx.query_row("SELECT receipt FROM host_child_mail WHERE source=?1 AND message_id IN (?2,?3) AND request=?4",
            params![writer.session,id,edited,request.to_string()],|r|r.get(0)).optional()?;
        if let Some(receipt)=prior {
            let mut receipt:Value=serde_json::from_str(&receipt)?;receipt["replayed"]=json!(true);
            super::store::check_writer(tx,writer,clock())?;
            return Ok(Outcome::Rollback(receipt));
        }
        let taken:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_child_mail WHERE source=?1 AND message_id=?2)",params![writer.session,id],|r|r.get(0))?;
        let id=if taken {edited.as_str()} else {id};
        let work=crate::journal::adoption::current_work(tx,&writer.session,"child")?;
        tx.execute("INSERT INTO host_child_mail(source,message_id,target,request,receipt) VALUES(?1,?2,?3,?4,'{}')",params![writer.session,id,target,request.to_string()])?;
        let sequence=tx.last_insert_rowid();
        let receipt=json!({"schema":"oxv1.child-mail.v1","id":id,"message_id":id,"kind":kind,"text":text,
            "from":{"session":writer.session,"operation":"child"},"to":{"session":target,"operation":operation},
            "sequence":sequence,"writer_boot":writer.boot,"work":work,"delivery":"recorded","effect":"message_only","replayed":false});
        tx.execute("UPDATE host_child_mail SET receipt=?2 WHERE seq=?1",params![sequence,receipt.to_string()])?;
        tx.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'child_mail',?2)",params![target,receipt.to_string()])?;
        super::store::check_writer(tx,writer,clock())?;
        Ok(Outcome::Commit(receipt))
    })
}
pub(crate) fn read(db:&Connection,writer:&Writer,after:u64,limit:u16,now:u64)->Result<Value,Error> {
    super::store::check_writer(db,writer,now)?;
    let after=after.min(i64::MAX as u64);let limit=limit.clamp(1,32);
    let mut query=db.prepare("SELECT seq,receipt FROM host_child_mail WHERE target=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?;
    let rows=query.query_map(params![writer.session,after,u32::from(limit)+1],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,String>(1)?)))?.collect::<Result<Vec<_>,_>>()?;
    let more=rows.len()>usize::from(limit);let mut next=after;let mut messages=Vec::new();
    for (sequence,raw) in rows.into_iter().take(usize::from(limit)) {
        let receipt:Value=serde_json::from_str(&raw)?;
        next=sequence;messages.push(receipt);
    }
    Ok(json!({"messages":messages,"next_after":next,"more":more,"delivery":"recorded_only","acknowledged":false}))
}

