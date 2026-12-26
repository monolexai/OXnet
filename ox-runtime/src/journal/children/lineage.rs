use crate::Error;
use rusqlite::Connection;
pub(super) fn ensure_open(db:&Connection,session:&str,admission:&str,depth:u32)->Result<(),Error> {
    let mut current=(session.to_owned(),admission.to_owned());
    for remaining in (0..=depth).rev() {
        crate::host::lifecycle::ensure_open(db,&current.0)?;
        if remaining==0 {return Ok(());}
        current=db.query_row("SELECT a.session_id,a.id FROM execution_children c JOIN admissions a ON a.execution_id=c.parent_execution
            WHERE c.child_session=?1 AND length(a.session_id)<=128 AND length(a.id)<=128",[&current.0],|r|Ok((r.get(0)?,r.get(1)?)))?;
    }
    Ok(())
}
