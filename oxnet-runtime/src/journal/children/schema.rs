use crate::Error;
use rusqlite::{Connection,Transaction,TransactionBehavior};
const CREATE:&str="CREATE TABLE IF NOT EXISTS execution_children(
    parent_execution TEXT NOT NULL,parent_revision INTEGER NOT NULL,call_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,ordinal INTEGER NOT NULL,child_session TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,input_digest TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('waiting','joined')),
    outcome TEXT,PRIMARY KEY(parent_execution,call_id));";
pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch(CREATE)?;
    let old=|db:&Connection|->Result<bool,Error> {
        let names:Vec<String>=db.prepare("SELECT name FROM pragma_index_list('execution_children') WHERE \"unique\"=1")?
            .query_map([],|r|r.get(0))?.collect::<Result<_,_>>()?;
        for name in names {
            let columns:Vec<String>=db.prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")?
                .query_map([name],|r|r.get(0))?.collect::<Result<_,_>>()?;
            if columns==["parent_execution","parent_revision"] {return Ok(true);}
        }
        Ok(false)
    };
    if !old(db)? {return Ok(());}
    let tx=Transaction::new_unchecked(db,TransactionBehavior::Immediate)?;
    if old(&tx)? {
        tx.execute_batch("ALTER TABLE execution_children RENAME TO execution_children_serial_preserved;")?;
        tx.execute_batch(CREATE)?;
        tx.execute_batch("INSERT INTO execution_children(parent_execution,parent_revision,call_id,attempt_id,ordinal,child_session,kind,input_digest,state,outcome)
            SELECT parent_execution,parent_revision,call_id,attempt_id,ordinal,child_session,kind,input_digest,state,outcome FROM execution_children_serial_preserved;")?;
        tx.execute_batch("DROP TABLE execution_children_serial_preserved;")?;
    }
    tx.commit()?;Ok(())
}

