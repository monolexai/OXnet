use crate::{Error,journal::{AdmissionRef,Journal}};
use ox_host_wire::host::Writer;
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use crate::journal::transaction::{run,Outcome};

pub(crate) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_user_children(
        child TEXT PRIMARY KEY,parent TEXT NOT NULL,parent_operation TEXT NOT NULL,
        request_key TEXT NOT NULL,request TEXT NOT NULL,open INTEGER NOT NULL DEFAULT 1,
        revision INTEGER NOT NULL DEFAULT 1,UNIQUE(parent,request_key));")?;Ok(())
}
pub(crate) fn child_id(parent:&str,key:&str)->String {
    format!("user-child-{:x}",Sha256::digest(format!("oxv1.user-child.v1\0{parent}\0{key}")))
}
pub(crate) fn authorize(db:&Connection,writer:&Writer,child:&str,now:u64)->Result<(),Error> {
    super::store::check_writer(db,writer,now)?;
    let owned:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_user_children WHERE child=?1 AND parent=?2)",params![child,writer.session],|r|r.get(0))?;
    if !owned {return Err(Error::Deny("child is not owned by this parent".into()));}Ok(())
}
pub(crate) fn ensure_open(db:&Connection,child:&str)->Result<(),Error> {
    let open:bool=db.query_row("SELECT open FROM host_user_children WHERE child=?1",[child],|r|r.get(0))?;
    if !open {return Err(Error::Deny("user child is closed".into()));}Ok(())
}
pub(crate) fn input(journal:&mut Journal,writer:&Writer,operation:&str,text:&str,submitted:&Value,mut clock:impl FnMut()->u64)->Result<Option<(Value,bool)>,Error> {
    let child=writer.session.as_str();
    let mut db=Connection::open(journal.database_path()?)?;
    db.busy_timeout(crate::tape::PATIENCE)?;
    db.execute_batch("PRAGMA synchronous=FULL;")?;
    let user_child:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_user_children WHERE child=?1)",[child],|r|r.get(0))?;
    if !user_child {return Ok(None);}
    run(&mut db,|tx| {
    super::store::check_writer(&tx,writer,clock())?;
    tx.execute("UPDATE host_user_children SET open=1,revision=revision+1 WHERE child=?1 AND open=0",[child])?;
    let mut payload=super::resources::copy_user_child_admission(&tx,child,operation,text)?;
    for key in ["prompt_origin","prompt_images","human_bash"] {if let Some(value)=submitted.get(key) {payload[key]=value.clone();}}
    let result=Journal::enqueue_in(&tx,&AdmissionRef{session_id:child.into(),id:operation.into()},"follow_up",&payload)?;
    Ok(if result.1 {Outcome::Commit(result)}else{Outcome::Rollback(result)})
    }).map(Some)
}
pub(crate) fn spawn(journal:&mut Journal,writer:&Writer,parent_operation:&str,key:&str,task:Value,current:Result<super::worker::Config,Error>,mut clock:impl FnMut()->u64)->Result<(Value,bool),Error> {
    if !super::runtime::identity(key) || !super::runtime::identity(parent_operation) {
        return Err(Error::Usage("invalid child request identity".into()));
    }
    if task.get("context").is_some() || task.get("parallel").is_some() || task.get("kind").is_some() || task.get("adapter").is_some() {
        return Err(Error::Usage("user child requires fresh model context".into()));
    }
    crate::tools::validate_arguments("Task",&task.to_string()).map_err(|_|Error::Usage("invalid child task".into()))?;
    let prompt=task["prompt"].as_str().filter(|p|!p.trim().is_empty()).ok_or_else(||Error::Usage("child prompt is empty".into()))?;
    let request=json!({"parent_operation":parent_operation,"task":task});
    let edited=format!("{key}.{:x}",Sha256::digest(request.to_string()));
    let mut db=Connection::open(journal.database_path()?)?;
    db.busy_timeout(crate::tape::PATIENCE)?;
    db.execute_batch("PRAGMA synchronous=FULL;")?;
    run(&mut db,|tx| {
    super::store::check_writer(&tx,writer,clock())?;
    super::lifecycle::ensure_open(&tx,&writer.session)?;
    let same:Option<String>=tx.query_row("SELECT child FROM host_user_children WHERE parent=?1 AND request_key IN (?2,?3) AND request=?4",
        params![writer.session,key,edited,request.to_string()],|r|r.get(0)).optional()?;
    if let Some(child)=same {
        let result=crate::journal::intake::receipt(&tx,&AdmissionRef{session_id:child,id:"child".into()})?;
        return Ok(Outcome::Rollback((result,false)));
    }
    let taken:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_user_children WHERE parent=?1 AND request_key=?2)",params![writer.session,key],|r|r.get(0))?;
    let key=if taken {edited.as_str()} else {key};
    let child=child_id(&writer.session,key);
    let accepted:Option<String>=tx.query_row("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",params![writer.session,parent_operation],|r|r.get(0)).optional()?;
    let mut config:super::worker::Config=match &accepted {Some(raw)=>serde_json::from_str(raw)?,None=>current?};
    if config.graph.remote_leaf.is_some(){
        return Err(Error::Deny("remote receiver work cannot create independent user children".into()));
    }
    config.approval=None;config.auto_compact=false;
    if let Some(model)=task.get("model").and_then(Value::as_str) {config.model=model.into();}
    if let Some(thinking)=task.get("thinking").and_then(Value::as_str) {config.thinking=crate::rpc::parse_thinking_level(thinking).map_err(Error::Usage)?;}
    if let Some(executor)=task.get("executor") {config.executor=serde_json::from_value(executor.clone())?;}
    let selected=crate::journal::children::user_options(&task,&mut config)?;
    let role=super::roles::child(&tx,&writer.session,parent_operation,&task,&config)?;
    let role=if let Some((effective,role))=role {config=effective;Some(role)}else{None};
    config.validate()?;
    if !crate::model_runtime::permits_model(&config,&config.provider,&config.model) {return Err(Error::Deny("child model unavailable".into()));}
    let stamp=match &accepted {
        Some(_)=>super::context::load(&tx,&writer.session,parent_operation)?,
        None=>super::context::Stamp::capture(&tx,&writer.session)?,
    }.child_cwd(task.get("cwd").and_then(Value::as_str))?;
    let metadata:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[&writer.session],|r|r.get(0))?;
    let mut env:crate::Envelope=serde_json::from_str(&metadata)?;
    env.id=child.clone();env.messages.clear();env.parent_id=writer.session.clone();env.room=false;
    env.title=crate::journal::children::title(&task["name"],prompt);
    env.created_at=crate::session::iso_now();env.updated_at=env.created_at.clone();
    env.model=config.model.clone();env.thinking=config.thinking.clone();env.provider=Some(config.provider.clone());
    crate::session::bootstrap_child_in(&tx,&child,&writer.session,&serde_json::to_string(&env)?,&stamp.cwd.to_string_lossy())?;
    let mut payload=json!({"text":prompt,"config":config});
    if accepted.is_some() {
        let parent=crate::journal::adoption::current_work(&tx,&writer.session,parent_operation)?;
        super::resources::inherit_child_selected_at(&tx,&parent,&child,prompt,&config,"Task",&stamp,selected.as_deref())?;
    } else {
        super::resources::record_child(&tx,&child,&payload,&config,&stamp,selected.as_deref())?;
    }
    if let Some(role)=role {super::resources::bind_child_role(&tx,&child,&config,&stamp,role.clone())?;payload["role"]=serde_json::to_value(role)?;}
    tx.execute("INSERT INTO host_user_children(child,parent,parent_operation,request_key,request) VALUES(?1,?2,?3,?4,?5)",params![child,writer.session,parent_operation,key,request.to_string()])?;
    super::store::check_writer(&tx,writer,clock())?;
    let result=Journal::enqueue_in(&tx,&AdmissionRef{session_id:child,id:"child".into()},"prompt",&payload)?;
    super::store::check_writer(tx,writer,clock())?;
    Ok(Outcome::Commit(result))
    })
}

pub(crate) fn send(journal:&mut Journal,writer:&Writer,child:&str,operation:&str,text:&str,mut clock:impl FnMut()->u64)->Result<(Value,bool),Error> {
    if !super::runtime::identity(operation) || text.trim().is_empty() {return Err(Error::Usage("invalid child input".into()));}
    let mut db=Connection::open(journal.database_path()?)?;
    db.busy_timeout(crate::tape::PATIENCE)?;
    db.execute_batch("PRAGMA synchronous=FULL;")?;
    run(&mut db,|tx| {
    authorize(&tx,writer,child,clock())?;
    tx.execute("UPDATE host_user_children SET open=1,revision=revision+1 WHERE child=?1 AND open=0",[child])?;
    let payload=super::resources::copy_user_child_admission(&tx,child,operation,text)?;
    authorize(&tx,writer,child,clock())?;
    let result=Journal::enqueue_in(&tx,&AdmissionRef{session_id:child.into(),id:operation.into()},"follow_up",&payload)?;
    authorize(tx,writer,child,clock())?;
    Ok(if result.1 {Outcome::Commit(result)}else{Outcome::Rollback(result)})
    })
}
pub(crate) fn cancel_queued(journal:&mut Journal,writer:&Writer,child:&str,operation:&str,mut clock:impl FnMut()->u64)->Result<(),Error> {
    let mut db=Connection::open(journal.database_path()?)?;
    db.busy_timeout(crate::tape::PATIENCE)?;
    db.execute_batch("PRAGMA synchronous=FULL;")?;
    run(&mut db,|tx| {
        authorize(tx,writer,child,clock())?;
        let changed=tx.execute("UPDATE admissions SET state='cancelled' WHERE session_id=?1 AND id=?2 AND state='queued'",params![child,operation])?;
        if changed!=1 {return Err(Error::Custody("only queued admissions can be cancelled".into()));}
        tx.execute("INSERT INTO admission_events(session_id,admission_id,kind,payload) VALUES(?1,?2,'cancelled','{}')",params![child,operation])?;
        authorize(tx,writer,child,clock())?;
        Ok(Outcome::Commit(()))
    })
}
pub(crate) fn gate(db:&mut Connection,writer:&Writer,child:&str,open:bool,mut clock:impl FnMut()->u64)->Result<Value,Error> {
    run(db,|tx| {authorize(&tx,writer,child,clock())?;
    let (prior,revision):(bool,u64)=tx.query_row("SELECT open,revision FROM host_user_children WHERE child=?1",[child],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let replay=prior==open;
    let next=if replay {revision} else {revision+1};
    if !replay {
        tx.execute("UPDATE host_user_children SET open=?2,revision=?3 WHERE child=?1",params![child,open,next])?;
    }
    authorize(tx,writer,child,clock())?;
    Ok(Outcome::Commit(json!({"session":child,"open":open,"revision":next,"replayed":replay})))
    })
}
pub(crate) const PAGE:usize=32;

pub(crate) fn read(db:&Connection,writer:&Writer,child:&str,now:u64,cursor:Option<&str>,limit:usize)->Result<Value,Error> {
    authorize(db,writer,child,now)?;
    let (open,revision,parent_operation,task):(bool,u64,String,String)=db.query_row("SELECT open,revision,parent_operation,json_extract(request,'$.task.prompt') FROM host_user_children WHERE child=?1",[child],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    let task:String=task.trim().lines().next().unwrap_or_default().chars().take(200).collect();
    let has_active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",[child],|r|r.get(0))?;
    let has_uncertain:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions a JOIN execution_outcomes o ON o.operation_id=a.execution_id WHERE a.session_id=?1 AND o.kind='uncertain') OR EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1) OR EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1)",[child],|r|r.get(0))?;
    let (rank,seq)=cursor.and_then(|cursor|cursor.split_once(':')).and_then(|(rank,seq)|Some((rank.parse::<i64>().ok()?,seq.parse::<i64>().ok()?))).unwrap_or((-1,0));
    let mut query=db.prepare("SELECT id,CASE WHEN state IN ('queued','running') THEN 0 ELSE 1 END AS rank,seq FROM admissions
        WHERE session_id=?1 AND (CASE WHEN state IN ('queued','running') THEN 0 ELSE 1 END>?2
            OR (CASE WHEN state IN ('queued','running') THEN 0 ELSE 1 END=?2 AND seq<?3))
        ORDER BY rank,seq DESC LIMIT ?4")?;
    let mut rows=query.query_map(params![child,rank,seq,limit+1],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?)))?.collect::<Result<Vec<_>,_>>()?;
    let next=(rows.len()>limit).then(||format!("{}:{}",rows[limit-1].1,rows[limit-1].2));
    rows.truncate(limit);
    let operations=rows.into_iter().filter_map(|(id,..)|{
        let mut receipt=crate::journal::intake::receipt(db,&AdmissionRef{session_id:child.into(),id}).ok()?;
        if let Some(object)=receipt.as_object_mut(){object.remove("role");object.remove("roleApplied");}
        Some(receipt)
    }).collect::<Vec<_>>();
    Ok(json!({"session":child,"parent":writer.session,"parent_operation":parent_operation,"task":task,"open":open,"revision":revision,"operations":operations,"has_active":has_active,"has_uncertain":has_uncertain,"next_cursor":next}))
}

pub(crate) fn list(db:&Connection,writer:&Writer,now:u64,cursor:Option<&str>)->Result<Value,Error> {
    super::store::check_writer(db,writer,now)?;
    let mut query=db.prepare("SELECT child FROM host_user_children WHERE parent=?1 AND child>?2 ORDER BY child LIMIT ?3")?;
    let mut ids=query.query_map(params![writer.session,cursor.unwrap_or_default(),PAGE+1],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
    let next=(ids.len()>PAGE).then(||ids[PAGE-1].clone());
    ids.truncate(PAGE);
    let children=ids.into_iter().filter_map(|child|read(db,writer,&child,now,None,1).ok()).collect::<Vec<_>>();
    Ok(json!({"parent":writer.session,"children":children,"next_cursor":next}))
}

pub(crate) fn role_evidence(db:&Connection,writer:&Writer,child:&str,now:u64)->Result<Value,Error> {
    authorize(db,writer,child,now)?;
    let (sequence,execution,raw):(u64,Option<String>,String)=db.query_row(
        "SELECT seq,execution_id,payload FROM admissions WHERE session_id=?1 AND id='child'",[child],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let payload:Value=serde_json::from_str(&raw)?;
    let admission=json!({"session_id":child,"admission_id":"child","admission_sequence":sequence,"execution_id":execution});
    let mut result=json!({"native_admission":admission,"role":payload["role"],"source":null,"applied":null});
    let Some(execution)=execution else {return Ok(result);};
    let event:Option<(u64,String)>=db.query_row("SELECT seq,reference FROM host_events WHERE session_id=?1 AND kind='role_applied' AND json_extract(reference,'$.operation')='child' ORDER BY seq DESC LIMIT 1",[child],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((record_sequence,raw))=event {
        let applied:Value=serde_json::from_str(&raw)?;
        let config:super::worker::Config=serde_json::from_value(payload["config"].clone())?;
        let frozen:super::roles::Frozen=serde_json::from_value(payload["role"].clone())?;
        result["source"]=json!({"kind":"native_durable_receipt_v1","session_id":child,"admission_id":"child",
            "admission_sequence":sequence,"execution_id":execution,"record_sequence":record_sequence,
            "record_digest":format!("sha256:{:x}",Sha256::digest(raw.as_bytes())),"stage":"worker_bound_before_model"});
        let requested:String=db.query_row("SELECT request FROM host_user_children WHERE child=?1",[child],|r|r.get(0))?;
        let requested:Value=serde_json::from_str(&requested)?;
        let policy=serde_json::to_value(&frozen.settings.tools)?.as_str().unwrap_or("inherit").to_owned();
        let limits=json!({"schema":"ox.native-child-limits.v1","max_turns":u32::MAX,
            "request_bytes":u64::MAX,"response_bytes":u64::MAX,
            "http_requests":u32::MAX,"http_elapsed_ms":u64::MAX,
            "thinking":config.thinking,"tools":policy,"selected_tools":requested["task"]["tools"]});
        result["accepted_limits"]=limits.clone();result["applied_limits"]=limits;
        result["applied_limits"]["selected_tools"]=applied["tools"].clone();
        result["applied"]=applied;
    }
    Ok(result)
}

