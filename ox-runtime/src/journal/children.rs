mod text;
mod lineage;
mod schema;
mod batch;
pub(super) mod mixed;
mod options;
pub(super) use batch::create_batch;
pub(crate) use options::apply as user_options;
use super::segment::Lease;
use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
pub(crate) struct Yield {
    pub policy: ox_core::LoopPolicy,
    pub task: Option<monolex_ai::ToolCall>,
}
pub(crate) struct Ended {
    pub call: String,
    pub tool: String,
    pub outcome: Value,
    pub receipt: Option<HistoryReceipt>,
}
pub(crate) fn title(name:&Value,prompt:&str)->String {
    let name=name.as_str().map(str::trim).filter(|name|!name.is_empty());
    let line=name.or_else(||prompt.lines().map(str::trim).find(|line|!line.is_empty())).unwrap_or_default();
    let end=[". ","? ","! ","。"].iter().filter_map(|stop|line.find(stop)).min().filter(|_|name.is_none()).unwrap_or(line.len());
    crate::title_of(line[..end].trim_end_matches('.'))
}
pub(crate) fn preview_role(db:&Connection,session:&str,operation:&str,id:&str,args:Value)->Result<Value,Error> {
    if args.get("role").is_some() || args.get("remote").is_some() || args.get("kind").and_then(Value::as_str)==Some("service") || args.get("adapter").and_then(Value::as_str)==Some("history_search") {
        return Err(Error::Usage("child preview requires an ordinary model Task without role".into()));
    }
    crate::tools::validate_arguments("Task",&args.to_string()).map_err(|_|Error::Usage("invalid Task preview".into()))?;
    if args.get("prompt").and_then(Value::as_str).is_none_or(|p|p.trim().is_empty()) {return Err(Error::Usage("child prompt is empty".into()));}
    let raw:String=db.query_row("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",params![session,operation],|r|r.get(0))?;
    let mut config:crate::host::worker::Config=serde_json::from_str(&raw)?;
    config.approval=None;config.auto_compact=false;
    if let Some(executor)=args.get("executor") {config.executor=serde_json::from_value(executor.clone())?;}
    let mut overrides=json!({});
    if let Some(model)=args.get("model").and_then(Value::as_str) {config.model=model.into();overrides["model"]=json!(format!("{}/{}",config.provider,model));}
    if let Some(thinking)=args.get("thinking").and_then(Value::as_str) {config.thinking=crate::rpc::parse_thinking_level(thinking).map_err(Error::Usage)?;overrides["reasoning_effort"]=json!(thinking);}
    let selected=options::apply(&args,&mut config)?;
    let stamp=crate::host::context::load(db,session,operation)?.child_cwd(args.get("cwd").and_then(Value::as_str))?;
    let (config,mut role)=crate::host::roles::preview_child(db,session,operation,&config,id,overrides,selected.as_deref())?;
    crate::host::roles::bind_task(db,session,operation,&mut role,&args)?;
    Ok(json!({"placement":"native_task_child","parent":{"session":session,"operation":operation},"selection":role.requested,"accepted":role.accepted,"config":config,"settings":role.settings,"cwd":stamp.cwd,"task":args,"selected_tools":selected,"admission":"published native Task only; no direct UI spawn"}))
}
pub(super) fn init(db: &Connection) -> Result<(), Error> {
    schema::init(db)?;
    crate::host::services::init(db)?;Ok(())
}
pub(super) fn create(
    tx: &Transaction<'_>,
    lease: &Lease,
    call: &monolex_ai::ToolCall,
) -> Result<(), Error> {
    if !matches!(call.name.as_str(),"Task"|"Service") {
        return Err(Error::Deny("internal child requires delegation plan".into()));
    }
    let args: Value = serde_json::from_str(&call.arguments)?;
    let accepted=crate::host::context::load(tx,&lease.work.session,&lease.work.operation)?;
    if accepted.descendant_node(){
        return Err(Error::Deny("remote descendant work can delegate only through native remote TX06".into()));
    }
    if args.get("remote").is_some() {
        return Err(Error::Deny("remote Task must use the native remote TX06 owner".into()));
    }
    crate::tools::validate_arguments(&call.name, &call.arguments)
        .map_err(|_| Error::Deny("invalid delegation arguments".into()))?;
    let prompt = args[if call.name=="Service" {"query"}else{"prompt"}]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| Error::Budget("child prompt is empty".into()))?;
    let kind = if call.name=="Service" {"service"}else{args["kind"].as_str().unwrap_or("task")};
    let native=call.name=="Service" || args["adapter"].as_str()==Some("history_search");
    if native && kind!="service" {return Err(Error::Deny("history_search requires kind=service".into()));}
    if native && args.get("executor").is_some(){return Err(Error::Deny("native history service has no agent-loop executor".into()));}
    if kind=="service" && args["parallel"]==true {return Err(Error::Deny("service delegation is not a parallel model Task".into()));}
    if kind=="service" && ["context","cwd","model","thinking","tools","limits","max_turns","role"].iter().any(|key|args.get(*key).is_some()) {
        return Err(Error::Deny("service delegation does not accept model child bootstrap options".into()));
    }
    if !matches!(kind, "task" | "service") {
        return Err(Error::Deny("invalid child kind".into()));
    }
    let checksum = format!("{:x}", Sha256::digest(args.to_string().as_bytes()));
    let previous:Option<String>=tx.query_row("SELECT input_digest FROM execution_children WHERE parent_execution=?1 AND call_id=?2",params![lease.execution,call.id],|r|r.get(0)).optional()?;
    if let Some(old) = previous {
        return if old == checksum {
            Ok(())
        } else {
            Err(Error::Conflict("changed child creation replay".into()))
        };
    }
    let (attempt,ordinal):(String,i64)=tx.query_row("SELECT attempt_id,ordinal FROM tool_plans WHERE operation_id=?1 AND call_id=?2 AND name=?4 AND arguments=?3 AND state='planned'",
        params![lease.execution,call.id,args.to_string(),call.name],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let prefix_pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans p WHERE operation_id=?1 AND (attempt_id!=?2 OR ordinal<?3) AND state IN ('planned','dispatched')
        AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.call_id=p.call_id
            AND c.parent_revision=?4 AND c.attempt_id=?2 AND p.state='dispatched'
            AND json_extract(p.arguments,'$.parallel')=1))",params![lease.execution,attempt,ordinal,lease.revision],|r|r.get(0))?;
    if accepted.batches_remote() {mixed::prefix(tx,lease,&attempt,ordinal)?;}
    else if prefix_pending {
        return Err(Error::Custody(
            "child requires settled earlier tool frontier".into(),
        ));
    }
    let (family, depth): (String, u32) = tx.query_row(
        "SELECT family,depth FROM admission_families WHERE session_id=?1 AND admission_id=?2",
        params![lease.work.session, lease.work.operation],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let active:i64=tx.query_row("SELECT COUNT(*) FROM execution_children c JOIN admission_families f ON f.session_id=c.child_session WHERE f.family=?1 AND c.state='waiting'",[&family],|r|r.get(0))?;
    let (graph,_,_)=crate::host::family::graph_policy(tx,&family)?;
    lineage::ensure_open(tx,&lease.work.session,&lease.work.operation,depth)?;
    if accepted.mixed() {mixed::capacity(tx,&family)?;}
    let retained:i64=tx.query_row("SELECT COUNT(*) FROM execution_children c JOIN admission_families f
        ON f.session_id=c.child_session AND f.admission_id='child' WHERE f.family=?1",[&family],|r|r.get(0))?;
    if graph.max_depth.is_some_and(|most|depth >= most) || graph.max_pending_children.is_some_and(|most|active >= i64::from(most))
        || graph.max_retained_children.is_some_and(|most|retained >= i64::from(most)) {
        return Err(Error::Budget("child depth or family task limit".into()));
    }
    if kind == "service" {
        let services:i64=tx.query_row("SELECT COUNT(*) FROM execution_children c JOIN admission_families f ON f.session_id=c.child_session WHERE f.family=?1 AND c.kind='service' AND c.state='waiting'",[&family],|r|r.get(0))?;
        if graph.max_services.is_some_and(|most|services >= i64::from(most)) {
            return Err(Error::Budget("family service limit".into()));
        }
    }
    let cancel: bool = tx.query_row(
        "SELECT cancelled FROM execution_families WHERE id=?1",
        [&family],
        |r| r.get(0),
    )?;
    if cancel {
        return Err(Error::Cancelled("child family cancelled"));
    }
    let child = format!(
        "child-{:x}",
        Sha256::digest(format!("{}:{}:{}", lease.execution, call.id, ordinal).as_bytes())
    );
    let mut config: crate::host::worker::Config =
        serde_json::from_str(&tx.query_row::<String, _, _>(
            "SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",
            params![lease.work.session, lease.work.operation],
            |r| r.get(0),
        )?)?;
    let required = config
        .approval
        .as_ref()
        .is_some_and(|p| p.tools.iter().any(|n| n == &call.name));
    config.approval = None;
    config.auto_compact = false;
    if let Some(requested)=args.get("executor") {
        config.executor=serde_json::from_value(requested.clone())?;
    }
    if let Some(model)=args.get("model").and_then(Value::as_str) {
        if !crate::model_runtime::permits_model(&config,&config.provider,model) {return Err(Error::Deny("child model is not available in the accepted provider".into()));}
        config.model=model.into();
    }
    if let Some(thinking)=args.get("thinking").and_then(Value::as_str) {
        config.thinking=crate::rpc::parse_thinking_level(thinking).map_err(Error::Usage)?;
    }
    let selected_tools=options::apply(&args,&mut config)?;
    let role=crate::host::roles::child(tx,&lease.work.session,&lease.work.operation,&args,&config)?;
    let role=if let Some((effective,role))=role {config=effective;Some(role)}else{None};
    config.validate()?;
    let raw:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",[&lease.work.session],|r|r.get(0))?;
    let mut env: crate::Envelope = serde_json::from_str(&raw)?;
    env.id = child.clone();
    env.messages.clear();
    env.parent_id = lease.work.session.clone();
    env.room = false;
    env.title = title(&args["name"],prompt);
    env.created_at = crate::session::iso_now();
    env.updated_at = env.created_at.clone();
    env.model=config.model.clone();env.thinking=config.thinking.clone();env.provider=Some(config.provider.clone());
    let stamp = crate::host::context::load(tx, &lease.work.session, &lease.work.operation)?.child_cwd(args.get("cwd").and_then(Value::as_str))?;
    let metadata=serde_json::to_string(&env)?;
    let seed=if kind=="task" {
        let mode:crate::session::child_context::Mode=args.get("context").map_or(Ok(Default::default()),|value|serde_json::from_value(value.clone()))?;
        let quota=crate::host::worker::context_memory().ok_or_else(||Error::Custody("child capture context owner missing".into()))?;
        let seed=crate::session::child_context::capture_in(tx,lease,call,mode,quota.clone())?;
        let inherit_cache=role.is_none() && args.get("cwd").is_none();
        Some(crate::session::child_context::bootstrap_in(tx,&child,&lease.work.session,&metadata,&stamp.cwd.to_string_lossy(),seed,quota,inherit_cache)?)
    }else{
        crate::session::bootstrap_child_in(tx,&child,&lease.work.session,&metadata,&stamp.cwd.to_string_lossy())?;
        None
    };
    crate::host::resources::inherit_child_selected_at(tx, &lease.work, &child, prompt, &config,&call.name,&stamp,selected_tools.as_deref())?;
    let mut payload=json!({"text":prompt,"config":config});
    if let Some(role)=role {
        crate::host::resources::bind_child_role(tx,&child,&config,&stamp,role.clone())?;
        payload["role"]=serde_json::to_value(role)?;
    }
    if let Some(seed)=seed {payload["child_context"]=serde_json::to_value(seed)?;}
    crate::host::continuity::capture_child_admission(tx,lease,&child,&config)?;
    Journal::enqueue_in(
        tx,
        &AdmissionRef {
            session_id: child.clone(),
            id: "child".into(),
        },
        "prompt",
        &payload,
    )?;
    tx.execute(
        "INSERT INTO admission_families VALUES(?1,'child',?2,?3)",
        params![child, family, depth + 1],
    )?;
    tx.execute("INSERT INTO execution_children(parent_execution,parent_revision,call_id,attempt_id,ordinal,child_session,kind,input_digest,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'waiting')",
        params![lease.execution,lease.revision,call.id,attempt,ordinal,child,kind,checksum])?;
    if required {
        let host = crate::host::worker::approval_host()
            .ok_or_else(|| Error::Custody("child host authority absent".into()))?;
        let clock = || host.clock_ms();
        super::approval::consume(tx, &lease.execution, &call.id, Some(&clock))?;
    } else {
        super::approval::consume(tx, &lease.execution, &call.id, None)?;
    }
    let intent = json!({"name":call.name,"arguments":args,"dispatch":"started","effect_kind":"internal_child","child_session":child});
    tx.execute(
        "INSERT INTO effects(operation_id,call_id,intent) VALUES(?1,?2,?3)",
        params![lease.execution, call.id, intent.to_string()],
    )?;
    tx.execute(
        "UPDATE tool_plans SET state='dispatched' WHERE operation_id=?1 AND call_id=?2",
        params![lease.execution, call.id],
    )?;
    Journal::event(
        tx,
        &lease.execution,
        "effect_intent",
        &json!({"call_id":call.id,"intent":intent}).to_string(),
    )?;
    if native {crate::host::services::create(tx,lease,&call.id,&child,prompt)?;}
    Ok(())
}
pub(super) fn record_join(
    tx: &Transaction<'_>,
    op: &str,
    call: &str,
    encoded_outcome: &str,
    checkpoint: Option<std::sync::Arc<ox_memory::Quota>>,
) -> Result<Option<crate::bounded_json::ReservedJson>, Error> {
    if super::remote_children::relation(tx,op,call)?.is_some() {
        return super::remote_children::record_join_in(tx,op,call,checkpoint);
    }
    let row:Option<(u64,String)>=tx.query_row("SELECT parent_revision,child_session FROM execution_children WHERE parent_execution=?1 AND call_id=?2 AND state='waiting'",params![op,call],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((revision, child)) = row else {
        return Ok(None);
    };
    tx.execute("UPDATE execution_children SET state='joined',outcome=?3 WHERE parent_execution=?1 AND call_id=?2",params![op,call,encoded_outcome])?;
    crate::host::services::joined(tx,&child)?;
    super::segment::refresh_join(tx, op, revision,checkpoint).map(Some)
}
pub(crate) fn ended_text(db:&Connection,execution:&str,kind:&str)->Result<String,Error> {
    let reason:Option<String>=db.query_row("SELECT json_extract(outcome,'$.error') FROM model_attempts
        WHERE operation_id=?1 AND outcome IS NOT NULL ORDER BY rowid DESC LIMIT 1",[execution],|row|row.get(0)).optional()?.flatten();
    Ok(match reason {
        Some(reason)=>format!("Child execution ended: {kind}. {reason}"),
        None=>format!("Child execution ended: {kind}"),
    })
}
fn outcome_for(db: &Connection, child: &str, service: bool) -> Result<Option<Value>, Error> {
    let row: Option<(Option<String>, Option<String>)> = db.prepare_cached(
        "SELECT o.id,x.kind FROM admissions a
         LEFT JOIN operations o ON o.id=a.execution_id
         LEFT JOIN execution_outcomes x ON x.operation_id=o.id
         WHERE a.session_id=?1 AND a.id='child'
           AND ((a.execution_id IS NULL AND a.state IN ('cancelled','stopped')) OR x.kind!='uncertain')
           AND NOT EXISTS(SELECT 1 FROM host_verification_pending WHERE session_id=?1)
           AND NOT EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1)"
    )?.query_row([child], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let Some((execution, kind)) = row else { return Ok(None) };
    let (Some(execution), Some(kind)) = (execution, kind) else {
        let receipt=super::intake::receipt(db,&AdmissionRef {session_id:child.into(),id:"child".into()})?;
        let message=if receipt["state"]=="cancelled" {"Child cancelled before execution".to_owned()}else{
            format!("Child refused before execution: {}",receipt["rejectionReason"].as_str().unwrap_or("stopped without a recorded reason"))
        };
        return Ok(Some(
            crate::tools::ToolOutput::failed(message).into_record(),
        ));
    };
    let text = if kind == "completed" {
        if service {
            if let Some(outcome)=crate::host::services::outcome(db,child,&execution)? {return Ok(Some(outcome));}
        }
        let text:String=db.query_row("SELECT CAST(n.payload AS TEXT) FROM completion_links c JOIN history_nodes n ON n.session_id=c.session_id AND n.id=c.entry_id
            WHERE c.operation_id=?1",[execution],|r|Ok(match r.get_ref(0)? {
                rusqlite::types::ValueRef::Text(raw)=>text::extract(raw),
                _=>Err(Error::Custody("child completion payload is not text".into())),
            }))??;
        text
    } else {
        ended_text(db,&execution,&kind)?
    };
    let out = if kind == "completed" {
        crate::tools::ToolOutput::text(text)
    } else {
        crate::tools::ToolOutput::failed(text)
    };
    Ok(Some(out.into_record()))
}
impl Journal {
    pub(crate) fn cancel_child_family(
        &mut self,
        lease: &Lease,
    ) -> Result<Vec<(String, bool)>, Error> {
        let family: Option<String> = self
            .0
            .query_row(
                "SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
                params![lease.work.session, lease.work.operation],
                |r| r.get(0),
            )
            .optional()?;
        let Some(family)=family else {return Ok(Vec::new());};
        let depth:u32=self.0.query_row("SELECT depth FROM admission_families WHERE session_id=?1 AND admission_id=?2",
            params![lease.work.session,lease.work.operation],|r|r.get(0))?;
        {
            let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::remote_children::request_cancel_in(&tx,lease)?;
            tx.commit()?;
        }
        if depth==0 {self.0.execute("UPDATE execution_families SET cancelled=1 WHERE id=?1",[&family])?;}
        let children:Vec<String>=self.0.prepare("WITH RECURSIVE descendants(session_id) AS (
            SELECT child_session FROM execution_children WHERE parent_execution=?1 AND state='waiting'
            UNION SELECT c.child_session FROM execution_children c JOIN operations o ON o.id=c.parent_execution
            JOIN descendants d ON d.session_id=o.session_id WHERE c.state='waiting')
            SELECT d.session_id FROM descendants d JOIN admission_families f ON f.session_id=d.session_id AND f.admission_id='child'
            WHERE f.family=?2 ORDER BY f.depth DESC")?
            .query_map(params![lease.execution,family],|r|r.get(0))?.collect::<Result<_,_>>()?;
        let mut results = Vec::new();
        for child in children {
            let queued:bool=self.0.query_row("SELECT EXISTS(SELECT 1 FROM admissions a WHERE session_id=?1 AND id='child' AND state='queued' AND NOT EXISTS(SELECT 1 FROM host_dispatches WHERE session_id=?1))",[&child],|r|r.get(0))?;
            if queued {
                self.cancel_inputs(&[AdmissionRef {
                    session_id: child.clone(),
                    id: "child".into(),
                }])?;
            }
            results.push((child, queued));
        }
        Ok(results)
    }
    pub(crate) fn response_cycle(
        &self,
        op: &str,
        calls: &[monolex_ai::ToolCall],
    ) -> Result<ox_core::ModelCycle, Error> {
        let first = calls
            .first()
            .ok_or_else(|| Error::Custody("empty tool frontier".into()))?;
        let (attempt,step):(String,String)=self.0.query_row("SELECT p.attempt_id,m.step_id
            FROM tool_plans p JOIN model_attempts a ON a.id=p.attempt_id JOIN model_steps m ON m.operation_id=a.operation_id AND m.step_id=a.step_id
            WHERE p.operation_id=?1 AND p.call_id=?2 AND a.operation_id=p.operation_id AND json_extract(a.outcome,'$.status')='response' AND json_extract(a.outcome,'$.stop_reason')!='length'",params![op,first.id],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let revision=request_store::history_revision(&self.0,op,&step)?;
        let mut cycle = ox_core::ModelCycle::default();
        cycle
            .context_ready(&step, revision)
            .and_then(|_| cycle.attempt_started(&step, revision, &attempt))
            .and_then(|_| cycle.response_recorded(&attempt))
            .map_err(|e| Error::Custody(e.to_string()))?;
        Ok(cycle)
    }
    pub(crate) fn join_child(&mut self, lease: &Lease) -> Result<bool, Error> {
        self.join_child_with_checkpoint(lease,None,&mut Vec::new())
    }
    pub(crate) fn ended_child(&self,child:&str)->Result<Option<(String,Ended)>,Error> {
        let row:Option<(String,String,bool,String)>=self.0.prepare_cached(
            "SELECT c.parent_execution,c.call_id,c.kind='service',p.name FROM execution_children c
             JOIN tool_plans p ON p.operation_id=c.parent_execution AND p.call_id=c.call_id
             WHERE c.child_session=?1 AND c.state='waiting'"
        )?.query_row([child],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional()?;
        let Some((execution,call,service,tool))=row else {return Ok(None);};
        Ok(outcome_for(&self.0,child,service)?.map(|outcome|(execution,Ended {call,tool,outcome,receipt:None})))
    }
    pub(crate) fn join_child_with_checkpoint(&mut self, lease:&Lease,checkpoint:Option<std::sync::Arc<ox_memory::Quota>>,ended:&mut Vec<Ended>)->Result<bool,Error> {
        let waiting = {
            let mut query = self.0.prepare_cached(
                "SELECT c.call_id,c.child_session,c.ordinal AS ordinal,c.kind='service',p.name FROM execution_children c
                 LEFT JOIN tool_plans p ON p.operation_id=c.parent_execution AND p.call_id=c.call_id
                 WHERE c.parent_execution=?1 AND c.parent_revision=?2 AND c.state='waiting'
                 UNION ALL
                 SELECT call_id,NULL,ordinal,0,'Task' FROM family_remote_child_relations
                 WHERE parent_execution=?1 AND parent_revision=?2 AND state='waiting'
                 ORDER BY ordinal"
            )?;
            let rows = query.query_map(params![lease.execution, lease.revision], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                    row.get::<_, bool>(3)?, row.get::<_, Option<String>>(4)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        let mut history = None;
        for (call, child, service, tool) in waiting {
            let outcome = if let Some(session) = child {
                outcome_for(&self.0, &session, service)?
            } else {
                super::remote_children::join_outcome(&self.0, &lease.execution, &call)?
            };
            let Some(outcome) = outcome else { return Ok(false) };
            let tool = tool.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let parent = match &mut history {
                Some(parent) => parent,
                None => {
                    let path = self.database_path()?;
                    let root = path.parent().ok_or_else(|| Error::Custody("child database root missing".into()))?;
                    let parent = crate::session::Session::open_execution_canonical(
                        root,
                        crate::session::jsonl_path(&root.join("sessions"), &lease.work.session),
                        &lease.work.session,
                    )?.ok_or_else(|| Error::Custody("parent history missing".into()))?;
                    history.insert(parent)
                }
            };
            let receipt = parent.commit_tool_result_with_checkpoint(self, &lease.execution, &call, &tool, &outcome, checkpoint.clone())?;
            ended.push(Ended { call, tool, outcome, receipt: Some(receipt) });
        }
        Ok(true)
    }
    pub(crate) fn child_tail(&self, prior: &Lease) -> Result<Vec<monolex_ai::ToolCall>, Error> {
        let mut stmt=self.0.prepare("SELECT p.call_id,p.name,p.arguments FROM tool_plans p WHERE p.operation_id=?1 AND p.state='planned'
            AND (EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.parent_revision=?2
                AND c.attempt_id=p.attempt_id AND c.state='joined' AND p.ordinal>c.ordinal)
                OR EXISTS(SELECT 1 FROM family_remote_child_relations r WHERE r.parent_execution=p.operation_id AND r.parent_revision=?2
                AND r.attempt_id=p.attempt_id AND r.state='joined' AND p.ordinal>r.ordinal)) ORDER BY p.ordinal")?;
        let rows = stmt
            .query_map(params![prior.execution, prior.revision], |r| {
                Ok(monolex_ai::ToolCall {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    arguments: r.get(2)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}
