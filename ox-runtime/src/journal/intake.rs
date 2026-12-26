use super::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRef {
    pub session_id: String,
    pub id: String,
}

pub(crate) fn admission_page_ids(conn: &Connection, session: &str, after: Option<&str>, limit: u16)
    -> Result<Vec<String>, Error> {
    if session.is_empty() || session.len() > 128 || after.is_some_and(|id| id.is_empty() || id.len() > 128)
        || limit == 0 || limit > 128 {
        return Err(Error::Usage("invalid admission page bounds".into()));
    }
    let mut query = conn.prepare("SELECT id
        FROM admissions WHERE session_id=?1 AND id>?2 ORDER BY id LIMIT ?3")?;
    let ids = query.query_map(params![session, after.unwrap_or_default(), u32::from(limit) + 1],
        |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

pub(crate) fn receipt_summary(conn: &Connection, input: &AdmissionRef) -> Result<Value, Error> {
    let (seq, mode, state, execution): (u64, String, String, Option<String>) = conn.query_row(
        "SELECT seq,mode,state,execution_id FROM admissions WHERE session_id=?1 AND id=?2", params![input.session_id, input.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?;
    let mut result = json!({"sessionId":input.session_id,"operationId":input.id,
        "admissionSeq":seq,"mode":mode,"state":state,"executionId":execution});
    let outcome: Option<(String, String)> = conn.query_row(
        "SELECT kind,cause FROM execution_outcomes WHERE operation_id=?1",
        [&execution], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    if let Some((kind, cause)) = outcome {
        result["executionOutcome"] = json!({"kind":kind,"cause":cause});
    }
    let continuation: Option<(u64, String, String)> = conn.query_row(
        "SELECT revision,boot,state FROM execution_segments WHERE operation_id=?1",
        [&execution], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).optional()?;
    if let Some((revision, boot, state)) = continuation {
        result["continuation"] = json!({"revision":revision,"boot":boot,"state":state,"observation_only":true});
    }
    if let Some((leader, members)) = crate::host::queue_batch::membership(conn, &input.session_id, &input.id, execution.as_deref())? {
        result["batchLeader"] = json!(leader);
        result["batchMembers"] = json!(members);
    }
    Ok(result)
}

fn event(
    tx: &Transaction<'_>,
    input: &AdmissionRef,
    kind: &str,
    payload: &str,
) -> Result<(), Error> {
    tx.prepare_cached("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,?3,?4)")?
        .execute(params![input.session_id, input.id, kind, payload])?;
    Ok(())
}

const ATTEMPT_FAILURE: &str = "SELECT CASE WHEN typeof(outcome)='text' AND json_valid(outcome) THEN
    CASE WHEN json_extract(outcome,'$.status')='failed' AND json_type(outcome,'$.error')='text'
        AND length(CAST(json_extract(outcome,'$.error') AS BLOB))>0
    THEN json_extract(outcome,'$.error') END END
    FROM model_attempts WHERE operation_id=?1 ORDER BY rowid DESC LIMIT 1";

pub(crate) fn receipt(conn: &Connection, input: &AdmissionRef) -> Result<Value, Error> {
    let (mut result, state, execution, role, parameters) = conn.prepare_cached(
        "SELECT a.seq,a.mode,a.state,a.execution_id,
           json_extract(a.payload,'$.role'),
           CASE WHEN json_type(a.payload,'$.config')='object' THEN COALESCE(json_extract(a.payload,'$.config.executor'),'in_process') END,
           x.operation_id IS NOT NULL,x.kind,x.cause,
           CASE WHEN o.id IS NOT NULL THEN json_object('model',json_extract(o.payload,'$.model'),'provider',json_extract(o.payload,'$.provider'),
               'eventBufferBytes',json_extract(o.payload,'$.event_buffer_bytes'),
               'workerExecution',json_extract(o.payload,'$.worker_execution')) END,
           COALESCE(json_extract(o.payload,'$.nativeService')='history_search',0),
           s.operation_id IS NOT NULL,s.revision,s.boot,s.state
         FROM admissions a
         LEFT JOIN execution_outcomes x ON x.operation_id=a.execution_id
         LEFT JOIN operations o ON o.id=a.execution_id
         LEFT JOIN execution_segments s ON s.operation_id=a.execution_id AND length(s.boot)<=128 AND length(s.state)<=32
         WHERE a.session_id=?1 AND a.id=?2"
    )?.query_row(params![input.session_id, input.id], |row| {
        let state: String = row.get(2)?;
        let execution: Option<String> = row.get(3)?;
        let mut value = json!({"sessionId":input.session_id,"operationId":input.id,
            "admissionSeq":row.get::<_,i64>(0)?,"mode":row.get::<_,String>(1)?,"state":state,"executionId":execution});
        if let Some(executor) = row.get::<_,Option<String>>(5)? {
            value["admittedExecutor"] = json!(executor);
        }
        if row.get::<_,bool>(6)? {
            value["executionOutcome"] = json!({"kind":row.get::<_,String>(7)?,"cause":row.get::<_,String>(8)?});
        }
        if row.get::<_,bool>(10)? {
            value["executionKind"]=json!("native_service");
            value["serviceAdapter"]=json!("history_search");
        }
        if row.get::<_,bool>(11)? {
            value["continuation"]=json!({"revision":row.get::<_,u64>(12)?,"boot":row.get::<_,String>(13)?,
                "state":row.get::<_,String>(14)?,"observation_only":true});
        }
        Ok((value,state,execution,row.get::<_,Option<String>>(4)?,row.get::<_,Option<String>>(9)?))
    })?;
    if let Some((leader,members))=crate::host::queue_batch::membership(conn,&input.session_id,&input.id,execution.as_deref())? {
        result["batchLeader"]=json!(leader);result["batchMembers"]=json!(members);
    }
    if let Some(role)=role {
        result["role"]=serde_json::from_str(&role)?;
        let applied:Option<String>=conn.query_row("SELECT reference FROM host_events WHERE session_id=?1 AND kind='role_applied' AND json_extract(reference,'$.operation')=?2 ORDER BY seq DESC LIMIT 1",params![input.session_id,input.id],|r|r.get(0)).optional()?;
        if let Some(applied)=applied {result["roleApplied"]=serde_json::from_str(&applied)?;}
    }
    if result["executionOutcome"]["kind"].as_str().is_some_and(|kind| kind!="completed") {
        let error: Option<Option<String>> = conn.query_row(ATTEMPT_FAILURE, [&execution], |r| r.get(0)).optional()?;
        let refused = || super::plan::hook_answer_in(conn, execution.as_deref()?, "prompt").ok()??["refused"].as_str().map(str::to_owned);
        if let Some(error) = error.flatten().or_else(refused) {
            result["executionOutcome"]["error"] = json!(error);
        }
    }
    if state=="stopped" && execution.is_none() {
        let reason:Option<String>=conn.query_row("SELECT substr(json_extract(payload,'$.reason'),1,129)
            FROM admission_events WHERE session_id=?1 AND admission_id=?2 AND kind='rejected_before_claim' ORDER BY seq DESC LIMIT 1",
            params![input.session_id,input.id],|r|r.get(0)).optional()?;
        if let Some(reason)=reason {
            if reason.len()>128 {return Err(Error::Custody("invalid admission rejection reason".into()));}
            result["rejectionReason"]=json!(reason);
        }
    }
    if let Some(parameters)=parameters {result["executionParameters"]=serde_json::from_str(&parameters)?;}
    Ok(result)
}

pub(crate) fn batch_membership(conn:&Connection,input:&AdmissionRef,execution:&str)->Result<Option<(String,Vec<String>)>,Error> {
    crate::host::queue_batch::membership(conn,&input.session_id,&input.id,Some(execution))
}

impl Journal {
    pub fn enqueue_bounded(&mut self,input:&AdmissionRef,mode:&str,payload:&Value)->Result<(Value,bool),Error> {
        self.enqueue_checked(input,mode,&payload.to_string(),|_|Ok(()))
    }

    pub(crate) fn enqueue_checked(&mut self,input:&AdmissionRef,mode:&str,encoded:&str,
        authorize:impl FnOnce(&Transaction<'_>)->Result<(),Error>)->Result<(Value,bool),Error> {
        self.enqueue_after_new_checked(input,mode,encoded,authorize,|_|Ok(()))
    }

    pub(crate) fn enqueue_after_new_checked(&mut self,input:&AdmissionRef,mode:&str,encoded:&str,
        authorize:impl FnOnce(&Transaction<'_>)->Result<(),Error>,
        after_new:impl FnOnce(&Transaction<'_>)->Result<(),Error>)->Result<(Value,bool),Error> {
        super::transaction::run(&mut self.0, |tx| {
            authorize(tx)?;
            let result=Self::enqueue_encoded_in(tx,input,mode,encoded)?;
            if result.1 {after_new(tx)?;}
            Ok(if result.1 {super::transaction::Outcome::Commit(result)}
                else {super::transaction::Outcome::Rollback(result)})
        })
    }

    pub(crate) fn enqueue_captured<A,T>(&mut self,input:&AdmissionRef,mode:&str,encoded:&str,quota:Option<std::sync::Arc<ox_memory::Quota>>,
        mut capture:impl FnMut(&Transaction<'_>)->Result<A,Error>,
        start:impl FnOnce(&Transaction<'_>,A)->Result<T,Error>)->Result<(Value,bool,Option<T>),Error> {
        use super::transaction::{self,Outcome};
        let first=transaction::run_start(&mut self.0,self.2,quota.clone(),|tx| {
            let accepted=capture(tx)?;
            if !Self::insert_encoded_in(tx,input,mode,encoded)? {
                return Ok(Outcome::Rollback(Some((receipt(tx,input)?,false,None))));
            }
            match start(tx,accepted) {
                Ok(started)=>Ok(Outcome::Commit(Some((receipt(tx,input)?,true,Some(started))))),
                Err(_)=>Ok(Outcome::Rollback(None)),
            }
        })?;
        if let Some(result)=first {return Ok(result);}
        transaction::run_start(&mut self.0,self.2,quota,|tx| {
            capture(tx)?;
            let (receipt,new)=Self::enqueue_encoded_in(tx,input,mode,encoded)?;
            let result=(receipt,new,None);
            Ok(if new {Outcome::Commit(result)} else {Outcome::Rollback(result)})
        })
    }

    pub(crate) fn enqueue_in(tx:&Transaction<'_>,input:&AdmissionRef,mode:&str,payload:&Value)->Result<(Value,bool),Error> {
        Self::enqueue_encoded_in(tx,input,mode,&payload.to_string())
    }

    fn enqueue_encoded_in(tx:&Transaction<'_>,input:&AdmissionRef,mode:&str,encoded:&str)->Result<(Value,bool),Error> {
        let new=Self::insert_encoded_in(tx,input,mode,encoded)?;
        Ok((receipt(tx,input)?,new))
    }

    fn insert_encoded_in(tx:&Transaction<'_>,input:&AdmissionRef,mode:&str,encoded:&str)->Result<bool,Error> {
        if input.id.is_empty() || input.id.len()>128 || input.session_id.is_empty()
            || !matches!(mode,"prompt"|"steer"|"follow_up") {
            return Err(Error::Usage("invalid admission identity or mode".into()));
        }
        let prior: Option<(String, String)> = tx
            .prepare_cached("SELECT mode,payload FROM admissions WHERE session_id=?1 AND id=?2")?.query_row(
                params![input.session_id, input.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((old_mode, old_payload)) = prior {
            if old_mode != mode || old_payload != encoded {
                return Err(Error::Conflict(
                    "operationId conflicts with admitted input".into(),
                ));
            }
            return Ok(false);
        }
        tx.prepare_cached("INSERT INTO admissions(session_id,id,mode,payload,state) VALUES(?1,?2,?3,?4,'queued')")?
            .execute(params![input.session_id, input.id, mode, encoded])?;
        event(tx, input, "queued", "{}")?;
        Ok(true)
    }

    pub fn get_admission(&self, input: &AdmissionRef) -> Result<Value, Error> {
        let tx = self.0.unchecked_transaction()?;
        let result = receipt(&tx, input)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn cancel_inputs(&mut self, inputs: &[AdmissionRef]) -> Result<(), Error> {
        self.cancel_inputs_checked(inputs,|_|Ok(()))
    }
    pub(crate) fn cancel_inputs_checked(&mut self, inputs:&[AdmissionRef],
        authorize:impl FnOnce(&Transaction<'_>)->Result<(),Error>)->Result<(),Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        authorize(&tx)?;
        for input in inputs {
            let n = tx.execute(
                "UPDATE admissions SET state='cancelled' WHERE session_id=?1 AND id=?2 AND state='queued'",
                params![input.session_id, input.id],
            )?;
            if n != 1 {
                continue;
            }
            event(&tx, input, "cancelled", "{}")?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn reject_unclaimed(&mut self, inputs: &[AdmissionRef], reason: &str) -> Result<(), Error> {
        if reason.is_empty() || reason.len()>128 {
            return Err(Error::Usage("invalid pre-claim reason code".into()));
        }
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for input in inputs {
            let state:Option<(String,Option<String>)>=tx.query_row(
                "SELECT state,execution_id FROM admissions WHERE session_id=?1 AND id=?2",
                params![input.session_id,input.id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let Some((state,execution))=state else {continue;};
            if state!="queued" || execution.is_some() {continue;}
            tx.execute("UPDATE admissions SET state='stopped' WHERE session_id=?1 AND id=?2 AND state='queued' AND execution_id IS NULL",
                params![input.session_id,input.id])?;
            event(&tx,input,"rejected_before_claim",&json!({"reason":reason}).to_string())?;
        }
        tx.commit()?;Ok(())
    }
}

pub(super) fn claim(
    tx: &Transaction<'_>,
    session: &str,
    execution: &str,
    inputs: &[AdmissionRef],
) -> Result<(), Error> {
    for input in inputs {
        if input.session_id != session {
            return Err(Error::Custody(
                "admission belongs to another session".into(),
            ));
        }
        let n = tx.prepare_cached("UPDATE admissions SET state='running',execution_id=?3
             WHERE session_id=?1 AND id=?2 AND state='queued'")?.execute(params![session, input.id, execution])?;
        if n != 1 {
            return Err(Error::Custody(
                "admission is missing or already claimed".into(),
            ));
        }
        event(tx, input, "running", &json!({"executionId":execution}).to_string())?;
    }
    Ok(())
}

pub(super) fn finish(tx: &Transaction<'_>, execution: &str, state: &str) -> Result<(), Error> {
    let inputs = tx
        .prepare_cached("SELECT session_id,id FROM admissions WHERE execution_id=?1 AND state='running'")?
        .query_map([execution], |r| {
            Ok(AdmissionRef {
                session_id: r.get(0)?,
                id: r.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for input in inputs {
        tx.prepare_cached("UPDATE admissions SET state=?3 WHERE session_id=?1 AND id=?2")?
            .execute(params![input.session_id, input.id, state])?;
        event(tx, &input, state, &json!({"executionId":execution}).to_string())?;
    }
    Ok(())
}

