use crate::Error;
use rusqlite::{params, Connection, OptionalExtension, Transaction};


pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS host_steers(
            seq INTEGER PRIMARY KEY AUTOINCREMENT,session_id TEXT NOT NULL,operation_id TEXT NOT NULL,
            steer_id TEXT NOT NULL,text TEXT NOT NULL,
            delivered INTEGER NOT NULL DEFAULT 0 CHECK(delivered IN (0,1)),
            UNIQUE(session_id,steer_id));
        CREATE INDEX IF NOT EXISTS host_steers_operation ON host_steers(session_id,operation_id,delivered,seq);",
    )?;
    let has_origin=db.prepare("PRAGMA table_info(host_steers)")?.query_map([],|r|r.get::<_,String>(1))?
        .collect::<Result<Vec<_>,_>>()?.iter().any(|name|name=="prompt_origin");
    if !has_origin {db.execute_batch("ALTER TABLE host_steers ADD COLUMN prompt_origin TEXT;")?;}
    let has_cancelled=db.prepare("PRAGMA table_info(host_steers)")?.query_map([],|r|r.get::<_,String>(1))?
        .collect::<Result<Vec<_>,_>>()?.iter().any(|name|name=="cancelled");
    if !has_cancelled {db.execute_batch("ALTER TABLE host_steers ADD COLUMN cancelled INTEGER NOT NULL DEFAULT 0;")?;}
    let has_images=db.prepare("PRAGMA table_info(host_steers)")?.query_map([],|r|r.get::<_,String>(1))?
        .collect::<Result<Vec<_>,_>>()?.iter().any(|name|name=="images");
    if !has_images {db.execute_batch("ALTER TABLE host_steers ADD COLUMN images TEXT NOT NULL DEFAULT '[]';")?;}
    super::ui_queue::init(db)?;
    Ok(())
}

pub(crate) fn queue_with_origin(tx:&Transaction<'_>,session:&str,operation:&str,steer:&str,text:&str,origin:Option<&ox_host_wire::host::PromptOrigin>)->Result<(i64,i64,bool),Error> {
    queue_with_images(tx,session,operation,steer,text,origin,&[])
}

pub(crate) fn queue_with_images(tx:&Transaction<'_>,session:&str,operation:&str,steer:&str,text:&str,origin:Option<&ox_host_wire::host::PromptOrigin>,images:&[ox_host_wire::host::PromptImage])->Result<(i64,i64,bool),Error> {
    let queued=queue(tx,session,operation,steer,text)?;
    let raw=origin.map(serde_json::to_string).transpose()?;
    let encoded_images=serde_json::to_string(images)?;
    if queued.2 {
        tx.execute("UPDATE host_steers SET prompt_origin=?1,images=?3 WHERE seq=?2",params![raw,queued.0,encoded_images])?;
    }else{
        let prior:Option<String>=tx.query_row("SELECT prompt_origin FROM host_steers WHERE seq=?1",[queued.0],|r|r.get(0))?;
        if prior!=raw {return Err(Error::Conflict("steer origin changed".into()));}
        let prior_images:String=tx.query_row("SELECT images FROM host_steers WHERE seq=?1",[queued.0],|r|r.get(0))?;
        if prior_images!=encoded_images {return Err(Error::Conflict("steer images changed".into()));}
    }
    Ok(queued)
}

pub(crate) fn depth(conn: &Connection, session: &str, operation: &str) -> Result<i64, Error> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM host_steers WHERE session_id=?1 AND operation_id=?2 AND delivered=0 AND cancelled=0",
        params![session, operation],
        |r| r.get(0),
    )?)
}

pub(crate) fn queue(
    tx: &Transaction<'_>,
    session: &str,
    operation: &str,
    steer: &str,
    text: &str,
) -> Result<(i64, i64, bool), Error> {
    let prior: Option<(i64, String, String)> = tx
        .query_row(
            "SELECT seq,operation_id,text FROM host_steers WHERE session_id=?1 AND steer_id=?2",
            params![session, steer],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((seq, prior_operation, prior_text)) = prior {
        if prior_operation != operation || prior_text != text {
            return Err(Error::Conflict(
                "steer id conflicts with a steer already queued".into(),
            ));
        }
        return Ok((seq, depth(tx, session, operation)?, false));
    }
    tx.execute(
        "INSERT INTO host_steers(session_id,operation_id,steer_id,text) VALUES(?1,?2,?3,?4)",
        params![session, operation, steer, text],
    )?;
    let seq = tx.last_insert_rowid();
    Ok((seq, depth(tx, session, operation)?, true))
}

pub(crate) fn pending(
    conn: &Connection,
    session: &str,
    operation: &str,
) -> Result<Vec<(i64, String)>, Error> {
    let mut statement = conn.prepare_cached(
        "SELECT seq,text FROM host_steers WHERE session_id=?1 AND (operation_id=?2 OR operation_id='') AND delivered=0 AND cancelled=0
        ORDER BY seq LIMIT ?3",
    )?;
    let mode=ox_queue::QueueMode::parse(&super::ui_queue::steering_mode(conn,session)?).unwrap_or_default();
    let limit=i64::try_from(mode.take(usize::MAX)).unwrap_or(i64::MAX);
    let rows = statement.query_map(params![session, operation, limit], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?;
    let mut pending = Vec::new();
    for row in rows {
        pending.try_reserve(1).map_err(|_| Error::Budget("steer queue allocation".into()))?;
        pending.push(row?);
    }
    Ok(pending)
}

pub(crate) fn pending_images(conn:&Connection,session:&str,operation:&str)->Result<Vec<(i64,String,Vec<ox_host_wire::host::PromptImage>)>,Error> {
    pending(conn,session,operation)?.into_iter().map(|(seq,text)| {
        let raw:String=conn.query_row("SELECT images FROM host_steers WHERE seq=?1 AND session_id=?2",params![seq,session],|r|r.get(0))?;
        Ok((seq,text,serde_json::from_str(&raw)?))
    }).collect()
}

pub(crate) fn deliver(tx: &Transaction<'_>, session: &str, seq: i64) -> Result<(), Error> {
    let updated = tx.execute(
        "UPDATE host_steers SET delivered=1 WHERE seq=?1 AND session_id=?2 AND delivered=0 AND cancelled=0",
        params![seq, session],
    )?;
    if updated != 1 {
        return Err(Error::Conflict(
            "steer was already delivered or is not this session's".into(),
        ));
    }
    Ok(())
}

pub(crate) fn carry_undelivered(
    conn: &Connection,
    session: &str,
    operation: &str,
) -> Result<usize, Error> {
    Ok(conn.execute(
        "UPDATE host_steers SET operation_id='' WHERE session_id=?1 AND operation_id=?2 AND delivered=0 AND cancelled=0",
        params![session, operation],
    )?)
}

