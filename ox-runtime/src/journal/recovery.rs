use super::*;
use serde_json::{json,Value};

impl Journal {
    pub(super) fn cancel_pending_plans(&mut self, op: &str) -> Result<(), Error> {
        let pending:bool=self.0.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans WHERE operation_id=?1 AND state='planned')",[op],|r|r.get(0))?;
        if !pending { return Ok(()); }
        let session: String =
            self.0
                .query_row("SELECT session_id FROM operations WHERE id=?1", [op], |r| {
                    r.get(0)
                })?;
        let root = self
            .database_path()?
            .parent()
            .ok_or_else(|| Error::Custody("journal root missing".into()))?
            .to_path_buf();
        let outcome = json!({"status":"cancelled","exitCode":null,
            "content":[{"type":"text","text":"Not executed: execution ended before dispatch"}]});
        loop {
            let next:Option<(String,String)>=self.0.query_row(
                "SELECT call_id,name FROM tool_plans WHERE operation_id=?1 AND state='planned' ORDER BY ordinal LIMIT 1",
                [op],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let Some((call,name))=next else { break; };
            crate::session::Session::record_nonexecution(&root,&session,self,op,&call,&name,&outcome)?;
        }
        Ok(())
    }

    pub(crate) fn unknown_effects(&self,session:&str)->Result<Vec<(String,String,Option<String>)>,Error> {
        let mut stmt=self.0.prepare("SELECT e.operation_id,e.call_id,json_extract(e.intent,'$.name')
            FROM effects e JOIN operations o ON o.id=e.operation_id
            WHERE o.session_id=?1 AND e.outcome IS NULL ORDER BY e.rowid")?;
        let rows=stmt.query_map([session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?
            .collect::<Result<Vec<_>,_>>()?;
        Ok(rows)
    }
    pub(crate) fn close_unknown_effect<F>(&mut self,op:&str,call:&str,outcome:&Value,session:&str,history:Option<F>)->Result<Option<i64>,Error>
    where F:FnOnce(&rusqlite::Transaction<'_>)->Result<(i64,String),Error> {
        let encoded=super::effect_json::EncodedEffect::new(call,&crate::tools::OutcomeView::Legacy(outcome),false)?;
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("UPDATE effects SET outcome=?3 WHERE operation_id=?1 AND call_id=?2 AND outcome IS NULL",params![op,call,encoded.payload()])?;
        Self::event(&tx,op,"effect_result",encoded.event.as_str())?;
        let mut written=None;
        if let Some(write)=history {
            let (revision,entry_id)=write(&tx)?;
            tx.execute("INSERT INTO effect_history_links(operation_id,call_id,session_id,history_revision,entry_id) VALUES(?1,?2,?3,?4,?5)",
                params![op,call,session,revision,entry_id])?;
            written=Some(revision);
        }
        tx.execute("UPDATE tool_plans SET state='settled' WHERE operation_id=?1 AND call_id=?2 AND state='dispatched'",params![op,call])?;
        tx.commit()?;Ok(written)
    }

    pub(crate) fn next_recovery(db: &Connection, session: &str, after: i64)
        -> Result<Option<(i64, String, String)>, Error> {
        Ok(db.prepare_cached("SELECT rowid,id,state FROM operations WHERE state='admitted' AND session_id=?1 AND rowid>?2
            UNION ALL SELECT o.rowid,o.id,o.state FROM tool_plans p CROSS JOIN operations o
                WHERE p.state='planned' AND o.id=p.operation_id AND o.session_id=?1 AND o.rowid>?2
            UNION ALL SELECT o.rowid,o.id,o.state FROM model_attempts a CROSS JOIN operations o
                WHERE a.outcome IS NULL AND o.id=a.operation_id AND o.session_id=?1 AND o.rowid>?2
            ORDER BY 1 LIMIT 1")?.query_row(params![session,after],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?)
    }

    pub(crate) fn cancel_recorded(db: &Connection, op: &str) -> Result<bool, Error> {
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM execution_segments WHERE operation_id=?1 AND cancel_revision!=0)
             OR EXISTS(SELECT 1 FROM admissions a JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
                JOIN execution_families e ON e.id=f.family WHERE a.execution_id=?1 AND e.cancelled!=0)",
            [op],
            |r| r.get(0),
        )?)
    }
    pub(crate) fn recover_session(
        &mut self,
        lease: &crate::execution_lease::ExecutionLease,
    ) -> Result<(), Error> {
        let mut after=0i64;
        loop {
        let next = Self::next_recovery(&self.0, &lease.session, after)?;
            let Some((cursor,op,state))=next else { break; };
            after=cursor;
            self.replay_execution(&op)?;
            self.cancel_pending_plans(&op)?;
            let tx = self
                .0
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let attempts: Vec<String> = tx
                .prepare("SELECT id FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL")?
                .query_map([&op], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            for attempt in attempts {
                let outcome = json!({"status":"abandoned","reason":"executor_lost","epoch":lease.epoch,
                    "remote_outcome":"unknown"});
                tx.execute(
                    "UPDATE model_attempts SET outcome=?2 WHERE id=?1",
                    params![attempt, outcome.to_string()],
                )?;
                Self::event(
                    &tx,
                    &op,
                    "model_attempt_abandoned",
                    &json!({"attempt_id":attempt,"outcome":outcome}).to_string(),
                )?;
            }
            Self::event(
                &tx,
                &op,
                "execution_recovered",
                &json!({"epoch":lease.epoch,"policy":"no_external_replay"}).to_string(),
            )?;
            tx.commit()?;
            if state == "admitted" {
                let cancelled = Self::cancel_recorded(&self.0, &op)?;
                self.finish_with(&op, if cancelled { execution::Kind::Cancelled } else { execution::Kind::Interrupted }, |_| Ok(()))?;
            }
            self.checkpoint_execution(&op)?;
        }
        Ok(())
    }
}

