use super::*;
use ox_wire::management::{Response, ResponseForm};
use oxv1_wire::host::{Work, Writer};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS human_questions(
        id TEXT PRIMARY KEY,operation_id TEXT NOT NULL,call_id TEXT NOT NULL,
        writer TEXT NOT NULL,work TEXT NOT NULL,form TEXT NOT NULL,intent_digest TEXT NOT NULL,
        issued_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','answered','consumed','expired','cancelled','stale')),
        response TEXT,receipt TEXT,operator TEXT,UNIQUE(operation_id,call_id));")?;
    let bound:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('human_questions') WHERE name='operator')",[],|row|row.get(0))?;
    if !bound {db.execute_batch("ALTER TABLE human_questions ADD COLUMN operator TEXT;")?;}
    Ok(())
}

pub(crate) fn wall_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis().min(u64::MAX as u128) as u64)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Operator {
    pub session: String,
    pub admission: String,
    pub family: Option<String>,
    pub depth: u32,
    pub generation: u64,
}
impl Operator {
    pub(crate) fn delegated(&self) -> bool {self.depth>0}
}

pub(crate) fn operator(db: &Connection, work: &Work) -> Result<Operator, Error> {
    let member:Option<(String,u32)>=db.query_row("SELECT family,depth FROM admission_families
        WHERE session_id=?1 AND admission_id=?2 AND length(family)<=128",params![work.session,work.operation],
        |row|Ok((row.get(0)?,row.get(1)?))).optional()?;
    let edge:Option<String>=db.query_row("SELECT state FROM execution_children WHERE child_session=?1",[&work.session],|row|row.get(0)).optional()?;
    let root=|family|Operator {session:work.session.clone(),admission:work.operation.clone(),family,depth:0,generation:work.generation};
    let Some((family,depth))=member else {
        return Ok(root(None));
    };
    if depth==0 {
        return Ok(root(Some(family)));
    }
    if edge.as_deref()!=Some("waiting") {return Err(Error::Deny("delegated child is no longer awaited by its parent".into()));}
    let (_,session,admission)=crate::host::family::graph_policy(db,&family)?;
    let running:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions a JOIN operations o ON o.id=a.execution_id AND o.session_id=a.session_id
        WHERE a.session_id=?1 AND a.id=?2 AND a.state='running' AND o.state='admitted')",params![session,admission],|row|row.get(0))?;
    if !running {return Err(Error::Deny("root operator admission is no longer running".into()));}
    let generation:Option<u64>=db.query_row("SELECT generation FROM host_dispatches WHERE session_id=?1 AND operation_id=?2 AND boot=?3",
        params![session,admission,work.boot],|row|row.get(0)).optional()?;
    let generation=generation.ok_or_else(||Error::Deny("root operator admission has no dispatch in this host boot".into()))?;
    Ok(Operator {session,admission,family:Some(family),depth,generation})
}

struct Saved {
    id: String, writer: Writer, work: Work, form: ResponseForm, digest: String, operator: Option<Operator>,
    issued: u64, expires: u64, state: String, response: Option<String>, receipt: Option<Value>,
}

fn read(db: &Connection, execution: &str, call: &str) -> Result<Option<Saved>, Error> {
    let row: Option<(String,String,String,String,String,u64,u64,String,Option<String>,Option<String>,Option<String>)> = db.query_row(
        "SELECT id,writer,work,form,intent_digest,issued_ms,expires_ms,state,response,receipt,operator FROM human_questions
        WHERE operation_id=?1 AND call_id=?2", params![execution,call],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?,row.get(9)?,row.get(10)?))).optional()?;
    row.map(|(id,writer,work,form,digest,issued,expires,state,response,receipt,operator)| {
        let form: ResponseForm = serde_json::from_str(&form)?;
        let writer:Writer=serde_json::from_str(&writer)?;
        let operator:Option<Operator>=operator.map(|value|serde_json::from_str(&value)).transpose()?;
        Ok(Saved {id,writer,work:serde_json::from_str(&work)?,form,digest,operator,
            issued,expires,state,response,receipt:receipt.map(|value|serde_json::from_str(&value)).transpose()?})
    }).transpose()
}

impl Saved {
    fn operator_session(&self) -> &str {self.operator.as_ref().map_or(self.work.session.as_str(),|operator|operator.session.as_str())}
    fn operator_generation(&self) -> u64 {self.operator.as_ref().map_or(self.work.generation,|operator|operator.generation)}
}

fn identity(execution: &str, call: &str) -> Result<(), Error> {
    if !crate::host::runtime::identity(execution) || call.is_empty() || call.len()>oxv1_kernel::MAX_REPLAY_ID_BYTES {
        return Err(Error::Usage("invalid human question execution or call".into()));
    }
    Ok(())
}

fn scope(db: &Connection, writer: &Writer, work: &Work, execution: &str, call: &str, now: u64) -> Result<(String,Operator), Error> {
    crate::host::store::check_writer(db,writer,now)?;
    let operator=operator(db,work)?;
    if writer.session!=operator.session {
        return Err(Error::Custody("human question belongs to another native Work".into()));
    }
    let raw: Option<String> = db.query_row("SELECT p.arguments FROM tool_plans p JOIN operations o ON o.id=p.operation_id
        JOIN admissions a ON a.execution_id=o.id WHERE p.operation_id=?1 AND p.call_id=?2
        AND o.session_id=?3 AND a.id=?4 AND a.state='running' AND o.state='admitted'
        AND p.state='dispatched' AND p.name='request_user_input'",
        params![execution,call,work.session,work.operation],|row|row.get(0)).optional()?;
    let raw=raw.ok_or_else(||Error::Custody("human question has no active dispatched tool".into()))?;
    let args: Value=serde_json::from_str(&raw)?;
    Ok((format!("{:x}",Sha256::digest(serde_json::to_vec(&args)?)),operator))
}

fn publish(db:&Connection,saved:&Saved,execution:&str,call:&str,state:&str)->Result<(),Error> {
    let reference=json!({"request":saved.id,"execution":execution,"call":call,"kind":state});
    let reference=serde_json::to_string(&reference)?;
    if reference.len()>4096 {return Err(Error::Budget("human question reference exceeds bound".into()));}
    db.execute("INSERT INTO host_events(session_id,kind,reference) VALUES(?1,'human_input',?2)",params![saved.writer.session,reference])?;
    Ok(())
}

fn transition(db:&Connection,saved:&Saved,execution:&str,call:&str,state:&str)->Result<(),Error> {
    let changed=db.execute("UPDATE human_questions SET state=?2 WHERE id=?1 AND state=?3",params![saved.id,state,saved.state])?;
    if changed!=1 {return Err(Error::Conflict("human question state changed".into()));}
    publish(db,saved,execution,call,state)
}

pub(crate) enum Poll { Pending, Answer(Value), Finished(String) }

impl Journal {
    pub(crate) fn question_operator(&self,work:&Work)->Result<Operator,Error> {operator(&self.0,work)}

    pub(crate) fn request_question(&mut self,writer:&Writer,work:&Work,execution:&str,call:&str,
        questions:Vec<ox_wire::management::Question>,ttl:u64,clock:impl FnOnce()->u64)->Result<String,Error> {
        identity(execution,call)?;
        if ttl==0 || ttl>120_000 {return Err(Error::Usage("human question lifetime exceeds bound".into()));}
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now=clock();let (digest,operator)=scope(&tx,writer,work,execution,call,now)?;
        if let Some(saved)=read(&tx,execution,call)? {
            if saved.digest!=digest || saved.form.questions!=questions {
                return Err(Error::Conflict("human question request changed".into()));
            }
            return Ok(saved.id);
        }
        let lease:u64=tx.query_row("SELECT expires FROM host_writers WHERE session_id=?1",[&writer.session],|row|row.get(0))?;
        let expires=now.checked_add(ttl).ok_or_else(||Error::Usage("human question deadline overflow".into()))?.min(lease);
        if expires<=now {return Err(Error::Deny("human question writer lease expired".into()));}
        let form=ResponseForm {schema:ox_wire::management::response_form::FORM_SCHEMA.into(),request_id:uuid::Uuid::new_v4().to_string(),
            expires_at_ms:wall_now().checked_add(expires-now).ok_or_else(||Error::Usage("human question wall clock overflow".into()))?,questions};
        form.validate().map_err(|error|Error::Usage(error.into()))?;
        let encoded=serde_json::to_string(&form)?;
        let bound=serde_json::to_string(&operator)?;
        if bound.len()>1024 {return Err(Error::Budget("human question operator binding exceeds bound".into()));}
        let saved=Saved {id:form.request_id.clone(),writer:writer.clone(),work:work.clone(),form,digest,operator:Some(operator),
            issued:now,expires,state:"pending".into(),response:None,receipt:None};
        tx.execute("INSERT INTO human_questions(id,operation_id,call_id,writer,work,form,intent_digest,issued_ms,expires_ms,state,operator)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'pending',?10)",params![saved.id,execution,call,serde_json::to_string(writer)?,
            serde_json::to_string(work)?,encoded,saved.digest,now,expires,bound])?;
        publish(&tx,&saved,execution,call,"requested")?;
        tx.commit()?;Ok(saved.id)
    }

    pub(crate) fn reply_question_checked(&mut self,connection:u64,writer:&Writer,execution:&str,call:&str,request:&str,
        raw:&str,clock:impl FnOnce()->u64,check:impl FnOnce(&Work,&str,u64)->Result<(),Error>)->Result<Value,Error> {
        identity(execution,call)?;
        if connection!=writer.connection {return Err(Error::Deny("human reply connection mismatch".into()));}
        let response=Response::decode(raw).map_err(|error|Error::Usage(error.into()))?;
        let canonical=response.encode().map_err(|error|Error::Usage(error.into()))?;
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now=clock();crate::host::store::check_writer(&tx,writer,now)?;
        let saved=read(&tx,execution,call)?.ok_or_else(||Error::Conflict("human question missing".into()))?;
        if saved.id!=request || response.request_id!=request {
            return Err(Error::Deny("foreign human reply binding".into()));
        }
        if saved.response.is_some() {
            return saved.receipt.ok_or_else(||Error::Custody("human reply durable receipt missing".into()));
        }
        if saved.state!="pending" || now<saved.issued || now>=saved.expires {
            return Err(Error::Deny("human question expired, cancelled or resolved".into()));
        }
        if scope(&tx,writer,&saved.work,execution,call,now)?.0!=saved.digest {
            return Err(Error::Deny("human question tool intent changed".into()));
        }
        check(&saved.work,saved.operator_session(),saved.operator_generation())?;
        saved.form.validate_response(&response,wall_now()).map_err(|error|Error::Usage(error.into()))?;
        let receipt=json!({"request":request,"response":response.response_id,"execution":execution,"call":call,
            "state":"accepted","durable":true,"consumed":false});
        tx.execute("UPDATE human_questions SET response=?2,receipt=?3 WHERE id=?1 AND response IS NULL",
            params![request,canonical,serde_json::to_string(&receipt)?])?;
        transition(&tx,&saved,execution,call,"answered")?;
        tx.commit()?;Ok(receipt)
    }

    pub(crate) fn poll_question(&mut self,work:&Work,execution:&str,call:&str,
        clock:impl FnOnce()->u64,cancelled:impl FnOnce()->bool)->Result<Poll,Error> {
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now=clock();let cancelled=cancelled();
        let saved=read(&tx,execution,call)?.ok_or_else(||Error::Custody("human question disappeared".into()))?;
        if !matches!(saved.state.as_str(),"pending"|"answered") {return Ok(Poll::Finished(saved.state));}
        let terminal=if cancelled {Some("cancelled")}else if now<saved.issued {Some("stale")}
            else if now>=saved.expires || wall_now()>=saved.form.expires_at_ms {Some("expired")}
            else {match scope(&tx,&saved.writer,work,execution,call,now) {
                Ok((digest,_)) if digest==saved.digest=>None,
                Ok(_)|Err(Error::Custody(_))|Err(Error::Conflict(_))|Err(Error::Deny(_))=>Some("stale"),
                Err(error)=>return Err(error),
            }};
        if let Some(state)=terminal {
            transition(&tx,&saved,execution,call,state)?;tx.commit()?;
            return Ok(Poll::Finished(state.into()));
        }
        if saved.state=="answered" {
            let response=Response::decode(saved.response.as_deref().ok_or_else(||Error::Custody("human answer absent".into()))?)
                .map_err(|error|Error::Custody(error.into()))?;
            let value=serde_json::to_value(response.decision)?;
            transition(&tx,&saved,execution,call,"consumed")?;tx.commit()?;
            return Ok(Poll::Answer(value));
        }
        tx.commit()?;Ok(Poll::Pending)
    }
}

pub(crate) fn observation(db:&Connection,session:&str,execution:&str,call:&str,now:u64)->Result<Value,Error> {
    identity(execution,call)?;
    let tx=db.unchecked_transaction()?;
    let owner:Option<String>=tx.query_row("SELECT session_id FROM operations WHERE id=?1",[execution],|row|row.get(0)).optional()?;
    let owner=owner.ok_or_else(||Error::Deny("human question is outside selected session".into()))?;
    let saved=read(&tx,execution,call)?;
    if owner!=session && saved.as_ref().is_none_or(|saved|saved.operator_session()!=session) {
        return Err(Error::Deny("human question is outside selected session".into()));
    }
    let Some(saved)=saved else {return Ok(json!({"question":null,"observation_only":true}));};
    let result=json!({"question":{"id":saved.id,"session":owner,"execution":execution,"call":call,"writer":saved.writer,
        "work":saved.work,"operator":saved.operator,"form":saved.form,"state":saved.state,"expires_ms":saved.expires,"receipt":saved.receipt},
        "observed_ms":now,"observation_only":true});
    tx.commit()?;Ok(result)
}

pub(crate) fn attention(db:&Connection,session:&str)->Result<Vec<Value>,Error> {
    let mut query=db.prepare("SELECT q.operation_id,q.call_id,o.session_id FROM human_questions q JOIN operations o ON o.id=q.operation_id
        JOIN admissions a ON a.execution_id=o.id AND a.session_id=o.session_id JOIN host_incarnation h ON h.singleton=1
        WHERE (o.session_id=?1 OR (q.operator IS NOT NULL AND json_valid(q.operator) AND json_extract(q.operator,'$.session')=?1))
        AND o.state='admitted' AND a.state='running' AND q.state='pending'
        AND json_extract(q.writer,'$.boot')=h.boot ORDER BY q.issued_ms")?;
    let keys=query.query_map([session],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?)))?.collect::<Result<Vec<_>,_>>()?;
    let mut rows=Vec::new();
    for (execution,call,owner) in keys {
        let Some(saved)=read(db,&execution,&call)? else {continue;};
        if wall_now()>=saved.form.expires_at_ms {continue;}
        rows.push(json!({"kind":"human_input","request":saved.id,"session":owner,"execution":execution,"call":call,
            "operator_admission":saved.operator.as_ref().map(|operator|&operator.admission),
            "connection":format!("{}:{}:{}",saved.writer.boot,saved.writer.connection,saved.writer.epoch),
            "expires_ms":saved.expires,"response_form":saved.form}));
    }
    Ok(rows)
}

