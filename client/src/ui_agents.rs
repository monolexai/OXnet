use crate::{err, Client, Result, Sink};
use ox_wire::ui::{Intent, Signal};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct State {
    pending: BTreeMap<String, Pending>,
    noted: BTreeSet<String>,
    spawns: BTreeMap<String, Spawn>,
    role_children: BTreeMap<String, Value>,
    upward_cursor: u64,
    pub(crate) helpers: BTreeMap<String, (String, String)>,
}

impl State {
    pub(crate) fn renew(&mut self) {
        *self = Self { helpers: std::mem::take(&mut self.helpers), ..Self::default() };
    }

    fn asked(&mut self, receipt: &Value, words: &str) {
        if let (Some(child), Some(operation)) = (receipt["sessionId"].as_str(), receipt["operationId"].as_str()) {
            self.helpers.insert(child.to_owned(), (operation.to_owned(), first_line(words)));
        }
    }
}

fn first_line(words: &str) -> String {
    words.trim().lines().next().unwrap_or_default().chars().take(80).collect()
}

fn short(helper: &str) -> &str {
    helper.trim_start_matches("user-").trim_start_matches("child-")
}

#[derive(Clone)]
struct Spawn { parent_operation:String, task:Value, preview:Option<Value>, attempted:bool }

#[derive(Clone)]
struct Pending {
    execution: String,
    call: String,
    expires_ms: u64,
    tool: String,
    arguments: Value,
    why: String,
}

pub(crate) fn approval_available(info: &Value) -> bool { info["approval_ui_v1"] == true }

pub(crate) fn operations() -> &'static [&'static str] {
    &["list", "status", "wait", "network", "role_catalog", "role_preview", "spawn", "send", "cancel", "close", "resume", "receive", "ack", "post"]
}

pub(crate) fn operations_for(info:&Value)->Vec<&'static str> {
    let mut supported=operations().iter().copied().filter(|operation|
        info["ui_children_v1"]==true || !matches!(*operation,"role_preview"|"spawn"|"send"|"cancel"|"close"|"resume")
    ).collect::<Vec<_>>();
    if info["ui_child_mail_v1"]==true {supported.extend(["report","ask_parent","escalate"]);}
    supported
}

fn identity(value: &Value, field: &str) -> Result<String> {
    value[field].as_str().filter(|value| crate::identity(value)).map(str::to_owned)
        .ok_or_else(|| err(format!("exact {field} identity required")))
}

fn text(value: &Value, field: &str, max: usize) -> Result<String> {
    value[field].as_str().filter(|value| !value.is_empty() && value.len() <= max && !value.chars().any(char::is_control))
        .map(str::to_owned).ok_or_else(|| err(format!("invalid {field}")))
}

fn emit(sink: &mut Sink, signal: Signal) -> Result<()> {
    match signal {
        Signal::ApprovalRequested(value) | Signal::ApprovalResolved(value) => sink.emit(&value),
        _ => Err(err("not a shared approval signal")),
    }
}

fn resolved(sink: &mut Sink, id: &str, allowed: bool, uncertain: bool, reason: &str) -> Result<()> {
    emit(sink, Signal::ApprovalResolved(json!({"type":"execution_approval_resolved","id":id,
        "allowed":allowed,"uncertain":uncertain,"reason":reason,"scope":"native V1 approval decision; tool completion is separate"})))
}

fn review(value: &Value, execution: &str, call: &str) -> Option<Pending> {
    let approval = value.get("approval").filter(|approval| !approval.is_null())?;
    let expires = approval["expires_ms"].as_u64().unwrap_or(u64::MAX);
    if approval["recorded_decision"] != "pending" || approval["consumed"] != false
        || value["observed_ms"].as_u64().is_some_and(|observed| observed >= expires) {
        return None;
    }
    let intent = &approval["intent"];
    let asked = &approval["asked"];
    let limits = &approval["limits"];
    let why = match (asked["hook"].as_str(), limits["approval"].as_str(), limits["sandbox"].as_str()) {
        (Some(hook), ..) => format!("hook {hook}: {}", asked["text"].as_str().unwrap_or_default()),
        (None, Some("ask_writes"), Some(sandbox)) if sandbox != "off" => sandbox.to_owned(),
        (None, Some("ask_writes"), _) => "ask_writes".to_owned(),
        _ => "native V1 execution policy".to_owned(),
    };
    Some(Pending { execution:execution.into(), call:call.into(), expires_ms:expires, why,
        tool:intent["tool"].as_str().unwrap_or_default().into(), arguments:intent["arguments"].clone() })
}

fn native_decision(value: &Value) -> (bool, &'static str) {
    let approval = &value["approval"];
    let expired = value["observed_ms"].as_u64().zip(approval["expires_ms"].as_u64())
        .is_some_and(|(now, expires)| now >= expires) && approval["consumed"] != true;
    if expired { return (false,"Native approval expired"); }
    match approval["recorded_decision"].as_str() {
        Some("approved") => (true,"Native approval decision recorded; effect completion is separate"),
        Some("denied") => (false,"Native approval denied"),
        Some("expired") => (false,"Native approval expired"),
        Some("cancelled" | "stale") => (false,"Native approval invalidated"),
        _ => (false,"Native approval is no longer actionable"),
    }
}

fn wait_snapshot<T>(timeout_ms:u64,mut read:impl FnMut()->Result<(T,bool)>,
    mut elapsed:impl FnMut()->Duration,mut pause:impl FnMut(Duration)->Result<()>) -> Result<(T,bool)> {
    let bound=Duration::from_millis(timeout_ms);
    loop {
        let (value,terminal)=read()?;
        if terminal {return Ok((value,false));}
        let spent=elapsed();
        if spent>=bound {return Ok((value,true));}
        pause((bound-spent).min(Duration::from_millis(100)))?;
    }
}

impl Client {
    pub(crate) fn ui_legacy_approval(&mut self,id:&str,allow:bool)->Result<Value> {
        let result=self.ui_execution_decision(&json!({"type":"execution_decision","request_id":id,"allow":allow}),&mut Sink::detached())?;
        Ok(json!({"text":format!("Native approval decision recorded: {result}; tool completion remains separate")}))
    }
    pub(crate) fn ui_execution_decision(&mut self, request: &Value, sink: &mut Sink) -> Result<Value> {
        let Some(Intent::ExecutionDecision { request_id, allow }) = Intent::parse(request).map_err(|error|err(error.to_string()))? else {
            return Err(err("invalid execution decision"));
        };
        if !crate::identity(&request_id) { return Err(err("invalid approval request identity")); }
        let retained = self.ui_agents.pending.get(&request_id).cloned()
            .ok_or_else(|| err("approval was not observed by this controller"))?;
        let writer = self.writer.clone().ok_or_else(|| err("approval requires the current controller writer"))?;
        let result = self.wire.call(json!({"type":"reply_approval","writer":writer,
            "execution":retained.execution,"call":retained.call,"approval":request_id,"approve":allow}))?;
        let allowed = result["recorded_decision"] == "approved";
        self.ui_agents.pending.remove(&request_id);
        self.approvals.remove(&request_id);
        resolved(sink,&request_id,allowed,false,"")?;
        Ok(result)
    }

    pub(crate) fn note_once(&mut self, sink: &mut Sink, note: String) -> Result<()> {
        if self.ui_agents.noted.len() >= 64 { self.ui_agents.noted.clear(); }
        if self.ui_agents.noted.insert(note.clone()) { sink.note(note)?; }
        Ok(())
    }

    pub(crate) fn ui_approval_event(&mut self, event: &Value, sink: &mut Sink) -> Result<()> {
        if event["kind"] != "approval" || !approval_available(&self.info) { return Ok(()); }
        let reference = &event["reference"];
        if reference.is_null() { return Ok(()); }
        match (reference["approval"].as_str(),reference["execution"].as_str(),reference["call"].as_str()) {
            (Some(id),Some(execution),Some(call)) => self.ui_approval_observe(id,execution,call,sink),
            _ => self.note_once(sink,format!("An approval event at {} is unreadable; it is not offered here",event["event_seq"])),
        }
    }

    fn ui_approval_observe(&mut self, id: &str, execution: &str, call: &str, sink: &mut Sink) -> Result<()> {
        if sink.peer.is_none() || self.writer.is_none() { return Ok(()); }
        let value = match self.wire.call(json!({"type":"get_approval","session":self.session,"execution":execution,"call":call})) {
            Ok(value) => value,
            Err(e) if crate::wire::lost(e.as_ref()) => return Err(e),
            Err(e) => return self.note_once(sink,format!("Approval {id} observation unavailable: {e}; it stays unanswered until the next read")),
        };
        if !value["approval"].is_null() && value["approval"]["id"]!=id {
            if self.ui_agents.pending.remove(id).is_some() {
                self.approvals.remove(id);
                resolved(sink,id,false,true,"Native approval identity changed; refresh the original request")?;
            }
            return Ok(());
        }
        match review(&value,execution,call) {
            Some(pending) if std::env::var_os("OX_ONCE").is_some() => {
                let refused = self.wire.call(json!({"type":"reply_approval","writer":self.writer,
                    "execution":execution,"call":call,"approval":id,"approve":false}));
                self.note_once(sink,match refused {
                    Ok(_) => format!("{} was not run: it needs your permission ({}), and --once cannot ask you", pending.tool, pending.why),
                    Err(error) => format!("Approval {id} could not be refused yet: {error}; trying again"),
                })?;
            }
            Some(pending) => {
                if !self.ui_agents.pending.contains_key(id) {
                    emit(sink,Signal::ApprovalRequested(json!({"type":"execution_approval_requested","schema":"ox.execution.v1",
                        "id":id,"tool":pending.tool,"arguments":pending.arguments,"cwd":self.cwd,
                        "sandbox":pending.why,"approval_path":[],
                        "session_id":self.session,"execution_id":execution,"call_id":call,"expires_ms":pending.expires_ms})))?;
                    self.approvals.insert(id.into(),(execution.into(),call.into()));
                }
                self.ui_agents.pending.insert(id.into(),pending);
            }
            None => {
                if self.ui_agents.pending.remove(id).is_some() {
                    self.approvals.remove(id);
                    let (allowed,reason)=native_decision(&value);
                    resolved(sink,id,allowed,false,reason)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn ui_approval_sync(&mut self, sink: &mut Sink) -> Result<()> {
        if !approval_available(&self.info) { return Ok(()); }
        if sink.peer.is_none() || self.writer.is_none() {
            self.ui_agents = State::default();
            return Ok(());
        }
        let mut present = BTreeSet::new();
        let mut cursor: Option<String> = None;
        loop {
            let summary = match self.management_page(&self.session.clone(),cursor.as_deref(),true) {
                Ok(summary) => summary,
                Err(e) if crate::wire::lost(e.as_ref()) => return Err(e),
                Err(e) => return self.note_once(sink,format!("Native approval list unavailable: {e}; pending requests stay as shown")),
            };
            let rows = summary["attention"].as_array().map(Vec::as_slice).unwrap_or_default();
            self.ui_agents.noted.retain(|note| !note.starts_with("Native approval list"));
            for row in rows {
                if row.get("kind").is_some_and(|kind|kind!="approval") {continue;}
                match (row["request"].as_str(),row["execution"].as_str(),row["call"].as_str()) {
                    (Some(id),Some(execution),Some(call)) => {
                        present.insert(id.to_owned());
                        self.ui_approval_observe(id,execution,call,sink)?;
                    }
                    _ => self.note_once(sink,"One native approval row is unreadable; it is not offered here".into())?,
                }
            }
            cursor = summary["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() { break; }
        }
        let disappeared = self.ui_agents.pending.iter().filter(|(id,_)|!present.contains(*id))
            .map(|(id,pending)|(id.clone(),pending.execution.clone(),pending.call.clone())).collect::<Vec<_>>();
        for (id,execution,call) in disappeared { self.ui_approval_observe(&id,&execution,&call,sink)?; }
        Ok(())
    }

    fn ui_agent_summary(&mut self, session: &str, cursor: Option<&str>) -> Result<Value> {
        self.management_page(session,cursor,false)
    }

    fn management_page(&mut self, session: &str, cursor: Option<&str>, approvals_only: bool) -> Result<Value> {
        let mut request=json!({"type":"get_management","session":session,"cursor":cursor});
        if approvals_only {request["approvals_only"]=json!(true);}
        self.wire.call(request)
    }

    pub(crate) fn ui_agent_command(&mut self, request: &Value, sink: &mut Sink) -> Result<Value> {
        let operation=request["operation"].as_str().ok_or_else(||err("agent operation required"))?;
        match operation {
            "list" => {
                let cursor=request["cursor"].as_str();
                let mut children=Map::new();
                let mut issues=Vec::new();
                let mut next=None;
                if !cursor.is_some_and(|cursor|cursor.starts_with("u:")) {
                    let summary=self.ui_agent_summary(&self.session.clone(),cursor.and_then(|cursor|cursor.strip_prefix("n:")))?;
                    let rows=summary["children"].as_array().map(Vec::as_slice).unwrap_or_default();
                    for row in rows {
                        let Some(id)=row["session"].as_str() else {issues.push(json!({"reason":"a native child row names no session"}));continue;};
                        children.insert(id.into(),child(row));
                    }
                    if summary["attention"].as_array().is_none_or(Vec::is_empty) && summary["queued_admissions"].as_array().is_none_or(Vec::is_empty) {
                        next=summary["next_cursor"].as_str().map(|next|format!("n:{next}"));
                    }
                }
                if next.is_none() && self.info["ui_children_v1"]==true && self.writer.is_some() {
                    match self.wire.call(json!({"type":"user_child_list","writer":self.writer,"cursor":cursor.and_then(|cursor|cursor.strip_prefix("u:"))})) {
                        Ok(page)=>{
                            for row in page["children"].as_array().into_iter().flatten() {
                                let Some(id)=row["session"].as_str() else {issues.push(json!({"reason":"a native user child row names no session"}));continue;};
                                children.insert(id.into(),native_child(row,&self.session));
                            }
                            next=page["next_cursor"].as_str().map(|next|format!("u:{next}"));
                        }
                        Err(e)=>issues.push(json!({"reason":format!("user children unavailable: {e}")})),
                    }
                }
                let mut listed=json!({"children":children,
                    "scope":"native direct children; read-only snapshot; process liveness not checked"});
                if !issues.is_empty() {listed["issues"]=json!(issues);listed["scope"]=json!("native direct children; partial: some rows left out (issues); read-only snapshot; process liveness not checked");}
                if let Some(next)=next {listed["next_cursor"]=json!(next);}
                Ok(listed)
            }
            "status"|"wait" => {
                let id=self.ui_helper(request,sink)?;
                let timeout_ms=if operation=="status" {0}else{request["timeout_ms"].as_u64().unwrap_or(10000).min(10000)};
                let start=Instant::now();
                let (view,timed_out)=wait_snapshot(timeout_ms,|| {
                    self.stream.drain(sink)?;
                    if id.starts_with("user-child-") {
                        let native=self.ui_user_child_read(&id)?;
                        let view=native_child(&native,&self.session);
                        let terminal=native["has_active"]==false;
                        return Ok((view,terminal));
                    }
                    let summary=self.ui_agent_summary(&id,None)?;
                    Ok((child(&summary),summary["idle"]==true))
                },||start.elapsed(),|delay|{std::thread::sleep(delay);Ok(())})?;
                let view=match self.ui_child_role_view(&id,view.clone()) {
                    Ok(view)=>view,
                    Err(e)=>{let mut view=view;view["role_evidence"]=json!({"state":"unavailable","reason":e.to_string()});view},
                };
                if operation=="wait" && timed_out {Ok(json!({"timed_out":true,"waited_ms":start.elapsed().as_millis(),"child":view}))}
                else {Ok(view)}
            }
            "network" => {
                let offset=request.get("offset").map_or(Some(0),Value::as_i64).filter(|value|*value>=0)
                    .ok_or_else(||err("network offset must be a nonnegative integer"))?;
                let summary=self.ui_agent_summary(&self.session.clone(),None)?;
                let graph=match parent_operation(&summary) {
                    Ok(operation)=>self.wire.call(json!({"type":"get_graph","session":self.session,"operation":operation,"after":offset,"limit":32}))?,
                    Err(_)=>Value::Null,
                };
                let mut peers=graph["nodes"].as_array().into_iter().flatten().filter(|node|node["admission"]["session"]!=self.session).map(|node|json!({
                    "address":format!("{}/{}",node["admission"]["session"].as_str().unwrap_or_default(),node["admission"]["operation"].as_str().unwrap_or_default()),
                    "depth":node["depth"],"state":node["state"]})).collect::<Vec<_>>();
                let mut cursor=(offset==0 && self.info["ui_children_v1"]==true && self.writer.is_some()).then_some(Value::Null);
                while let Some(after)=cursor.take() {
                    let page=self.wire.call(json!({"type":"user_child_list","writer":self.writer,"cursor":after}))?;
                    peers.extend(page["children"].as_array().into_iter().flatten().map(|row| {
                        let helper=native_child(row,&self.session);
                        json!({"address":helper["child_id"],"depth":1,"state":helper["state"]["status"]})
                    }));
                    cursor=Some(page["next_cursor"].clone()).filter(Value::is_string);
                }
                Ok(json!({"peers":peers,"next_offset":if graph["has_more"]==true {graph["next"].clone()} else {Value::Null}}))
            }
            "post" if request["to"].as_str().is_some_and(|to|!to.contains('/')) =>
                self.ui_agent_command(&json!({"operation":"send","child_id":request["to"],"delivery_id":request["message_id"],"text":request["text"]}),sink),
            "role_catalog" => {
                let writer=self.writer.clone().ok_or_else(||err("role catalog requires an existing native writer"))?;
                self.wire.call(json!({"type":"role_catalog","writer":writer}))
            }
            "role_preview" => {
                let writer=self.ui_user_child_writer()?;
                let spawn=&request["spawn"];
                let key=identity(spawn,"request_id")?;
                let task=spawn_task(spawn)?;
                let summary=self.ui_agent_summary(&self.session.clone(),None)?;
                let parent_operation=parent_operation(&summary)?;
                let role_id=text(request,"role_id",128)?;
                let native=self.wire.call(json!({"type":"child_role_preview","writer":writer,
                    "operation":parent_operation,"role_id":role_id,"task":task}))?;
                let preview=native_preview(&native,&parent_operation);
                let attempted=self.ui_agents.spawns.get(&key).is_some_and(|prior|prior.attempted);
                self.ui_agents.spawns.insert(key,Spawn{parent_operation,task,preview:Some(preview.clone()),attempted});
                Ok(preview)
            }
            "spawn" => {
                let writer=self.ui_user_child_writer()?;
                let key=identity(request,"request_id")?;
                let task=spawn_task(request)?;
                let saved=self.ui_agents.spawns.get(&key).cloned();
                let mut prepared=match saved {
                    Some(saved) if saved.task==task=>saved,
                    _=>{
                        let summary=self.ui_agent_summary(&self.session.clone(),None)?;
                        Spawn{parent_operation:parent_operation(&summary).unwrap_or_else(|_|key.clone()),task:task.clone(),preview:None,attempted:false}
                    }
                };
                let preview=match request.get("role") {
                    Some(role)=>{
                        prepared.task["role"]=role.clone();
                        prepared.preview.clone().filter(|preview|preview["selection"]==*role)
                    }
                    None=>None,
                };
                let mut retained=prepared.clone();retained.task=task;retained.attempted=true;
                self.ui_agents.spawns.insert(key.clone(),retained);
                let receipt=self.wire.call(json!({"type":"user_child_spawn","writer":writer,
                    "parent_operation":prepared.parent_operation,"key":key,"task":prepared.task}))?;
                self.ui_agents.asked(&receipt,prepared.task["prompt"].as_str().unwrap_or_default());
                let mut view=child_admission(&receipt,&self.session,&key,preview.as_ref());
                view["task"]=json!(first_line(prepared.task["prompt"].as_str().unwrap_or_default()));
                if preview.is_some() {
                    if let Some(child)=view["child_id"].as_str() {
                        self.ui_agents.role_children.insert(child.into(),view.clone());
                    }
                }
                Ok(view)
            }
            "send"|"cancel"|"close"|"resume" => {
                let writer=self.ui_user_child_writer()?;
                let id=self.ui_helper(request,sink)?;
                let native=self.ui_user_child_read(&id).map_err(|error|if crate::wire::refusal(error.as_ref())==Some("unauthorized") {
                    err(format!("There is no helper {id} here. /agents lists them"))}else{error})?;
                match operation {
                    "cancel"=>{
                        let rows=native["operations"].as_array().map(Vec::as_slice).unwrap_or_default();
                        let active=rows.iter().find(|row|row["state"]=="running")
                            .or_else(||rows.iter().find(|row|row["state"]=="queued"))
                            .ok_or_else(||err("child has no running or queued native admission"))?;
                        let operation=identity(active,"operationId")?;
                        let receipt=self.wire.call(json!({"type":"user_child_cancel","writer":writer,"child":id,"operation":operation}))?;
                        Ok(json!({"child_id":id,"parent_id":self.session,"task":native["task"],"state":{"status":"cancellation_requested"},"receipt":receipt}))
                    },
                    "close"=>{
                        let receipt=self.wire.call(json!({"type":"user_child_gate","writer":writer,"child":id,"open":false,"expected_revision":native["revision"]}))?;
                        Ok(json!({"child_id":id,"parent_id":self.session,"task":native["task"],"state":{"status":"closed_for_new_input","closed":true},"receipt":receipt}))
                    },
                    _=>{
                        let key=identity(request,if operation=="send" {"delivery_id"}else{"request_id"})?;
                        let input=request[if operation=="send" {"text"}else{"task"}].as_str()
                            .filter(|text|!text.trim().is_empty()).ok_or_else(||err("child input must not be empty"))?;
                        if operation=="resume" && native["open"]==false {
                            self.wire.call(json!({"type":"user_child_gate","writer":writer,"child":id,"open":true,"expected_revision":native["revision"]}))?;
                        }
                        let receipt=self.wire.call(json!({"type":"user_child_send","writer":writer,"child":id,"operation":key,"text":input}))
                            .map_err(|error|err(format!("child input admission unconfirmed; inspect operation {key} before retry; child gate may already be open: {error}")))?;
                        self.ui_agents.asked(&receipt,input);
                        let mut value=child_admission(&receipt,&self.session,&key,None);
                        value["task"]=json!(first_line(input));
                        value["semantics"]=json!("new native child admission; prior effects were not replayed");Ok(value)
                    },
                }
            }
            "receive"|"ack"|"post" => {
                let writer=self.writer.clone().ok_or_else(||err("current native writer required for peer mail"))?;
                let summary=self.ui_agent_summary(&self.session.clone(),None)?;
                let operation_id=match parent_operation(&summary) {
                    Err(_) if operation=="receive"=>None,
                    id=>Some(id?),
                };
                let native=match operation {
                    "receive"=>json!({"operation":"receive"}),
                    "ack"=>{
                        let keys=request["delivery_keys"].as_array().filter(|keys|!keys.is_empty())
                            .ok_or_else(||err("ack requires exact delivery keys"))?;
                        if keys.iter().any(|key|key.as_str().is_none_or(|key|key.is_empty() || key.chars().any(char::is_control))) {
                            return Err(err("invalid native peer delivery key"));
                        }
                        json!({"operation":"ack","keys":keys})
                    },
                    _=>{
                        let address=request["to"].as_str().ok_or_else(||err("native peer address must be SESSION/ADMISSION"))?;
                        let (session,operation)=address.split_once('/').ok_or_else(||err("native peer address must be SESSION/ADMISSION"))?;
                        let target=ox_host_wire::host::PeerRef{session:session.into(),operation:operation.into()};
                        target.validate().map_err(|_|err("invalid exact native peer address"))?;
                        let id=identity(request,"message_id")?;
                        let text=request["text"].as_str().filter(|text|!text.is_empty())
                            .ok_or_else(||err("native peer message must not be empty"))?;
                        json!({"operation":"post","id":id,"to":target,"text":text})
                    },
                };
                let result=match operation_id {
                    Some(id)=>self.wire.call(json!({"type":"peer","writer":writer,"operation":id,"request":native})),
                    None=>Ok(json!({"messages":[],"has_more":false})),
                };
                if operation=="receive" && self.info["ui_child_mail_v1"]==true {
                    let peers=match result {
                        Err(error) if crate::wire::refusal(error.as_ref())!=Some("unauthorized")=>return Err(error),
                        peers=>peers.unwrap_or_default(),
                    };
                    let after=request.get("after").map_or(Ok(self.ui_agents.upward_cursor),|value|value.as_u64().ok_or_else(||err("invalid upward mail cursor")))?;
                    let upward=self.wire.call(json!({"type":"child_mail_read","writer":writer,"after":after,"limit":16}))?;
                    self.ui_agents.upward_cursor=upward["next_after"].as_u64().unwrap_or(after);
                    let mut messages=peers["messages"].as_array().cloned().unwrap_or_default();
                    messages.extend(upward["messages"].as_array().cloned().unwrap_or_default());
                    return Ok(json!({"messages":messages,"has_more":peers["has_more"]==true || upward["more"]==true}));
                }
                let mut result=result?;
                if operation=="ack" {result["acked"]=result["acknowledged"].clone();}
                Ok(result)
            }
            "report"|"ask_parent"|"escalate" => {
                let writer=self.writer.clone().ok_or_else(||err("current native writer required for upward mail"))?;
                let message_id=identity(request,"message_id")?;
                let input=request["text"].as_str().filter(|text|!text.trim().is_empty())
                    .ok_or_else(||err("upward message must not be empty"))?;
                let mut receipt=self.wire.call(json!({"type":"child_mail_post","writer":writer,
                    "kind":operation,"message_id":message_id,"text":input}))?;
                receipt["id"]=json!(message_id);
                receipt["scope"]=json!("typed upward message recorded; no approval, tool completion or parent consumption inferred");
                Ok(receipt)
            },
            _=>Err(err("unsupported V1 agent operation")),
        }
    }

    pub(crate) fn ui_helper_answers(&mut self,sink:&mut Sink)->Result<()> {
        for (child,(operation,asked)) in self.ui_agents.helpers.clone() {
            let receipt=match self.wire.call(json!({"type":"get_operation","session":child,"operation":operation,"include_completion_message":true})) {
                Ok(receipt)=>receipt,
                Err(error) if crate::wire::refusal(error.as_ref()).is_some()=>continue,
                Err(error)=>return Err(error),
            };
            if matches!(receipt["state"].as_str(),Some("queued"|"running")) {continue;}
            self.ui_agents.helpers.remove(&child);
            let answer=crate::entry_text(&receipt["completionEntry"]);
            sink.note(format!("{asked}\n{}",if answer.trim().is_empty() {crate::ended(&receipt)} else {answer}))?;
        }
        Ok(())
    }

    fn ui_helper(&mut self,request:&Value,sink:&mut Sink)->Result<String> {
        let named=identity(request,"child_id")?;
        if named.starts_with("user-child-") && short(&named).len()==64 {return Ok(named);}
        let mut known=BTreeSet::new();
        let mut cursor=Value::Null;
        loop {
            let mut page=self.ui_agent_command(&json!({"operation":"list","cursor":cursor}),sink)?;
            known.extend(page["children"].as_object().into_iter().flat_map(Map::keys).cloned());
            cursor=page["next_cursor"].take();
            if cursor.is_null() {break;}
        }
        let mut fits=known.into_iter().filter(|id|short(id).starts_with(short(&named)));
        match (fits.next(),fits.next()) {
            (Some(only),None)=>Ok(only),
            (Some(_),Some(_))=>Err(err(format!("Several helpers begin with {named}. /agents lists them"))),
            _=>Ok(named),
        }
    }

    fn ui_user_child_writer(&self)->Result<Value> {
        self.writer.clone().ok_or_else(||err("current parent writer required"))
    }

    fn ui_user_child_read(&mut self,id:&str)->Result<Value> {
        let writer=self.ui_user_child_writer()?;
        self.wire.call(json!({"type":"user_child_read","writer":writer,"child":id}))
    }

    fn ui_child_role_view(&mut self,id:&str,mut view:Value)->Result<Value> {
        let Some(retained)=self.ui_agents.role_children.get(id).cloned() else {return Ok(view);};
        let writer=self.ui_user_child_writer()?;
        let evidence=self.wire.call(json!({"type":"user_child_role_evidence","writer":writer,"child":id}))?;
        let captured=&retained["native_admission"];
        let observed=&evidence["native_admission"];
        if ["session_id","admission_id","admission_sequence"].iter().any(|field|captured[*field]!=observed[*field]) {
            view["role_evidence"]=evidence;
            return Ok(view);
        }
        if ["session_id","admission_id","admission_sequence"].iter()
            .any(|field|view["native_admission"][*field]!=captured[*field]) {
            view["initial_role_evidence"]=evidence;
            return Ok(view);
        }
        view["attempt_id"]=observed["execution_id"].clone();
        view["native_admission"]=observed.clone();
        view["state"]["request_id"]=retained["state"]["request_id"].clone();
        view["role"]=retained["role"].clone();
        if !evidence["source"].is_null() || !evidence["applied"].is_null() {
            view["role"]["applied"]=json!({"schema":"ox.role-applied-native-observation.v1",
                "parent_id":self.session,"child_id":id,"attempt_id":observed["execution_id"],
                "role":evidence["role"]["accepted"],"accepted_limits":evidence["accepted_limits"],
                "applied_limits":evidence["applied_limits"],"source":evidence["source"]});
        }
        let mut updated=retained;updated["attempt_id"]=view["attempt_id"].clone();
        updated["native_admission"]=view["native_admission"].clone();
        self.ui_agents.role_children.insert(id.into(),updated);
        Ok(view)
    }
}

fn parent_operation(summary:&Value)->Result<String> {
    summary["operation"].as_str().or(summary["latest_admission"].as_str())
        .map(str::to_owned).ok_or_else(||err("nothing was asked in this conversation yet"))
}

fn spawn_task(request:&Value)->Result<Value> {
    if request["operation"]!="spawn" {return Err(err("child preview requires an exact spawn request"));}
    let prompt=request["task"].as_str().filter(|text|!text.trim().is_empty())
        .ok_or_else(||err("child task must not be empty"))?;
    Ok(json!({"prompt":prompt}))
}

fn native_preview(value:&Value,operation:&str)->Value {
    let config=&value["config"];
    let limits=json!({"schema":"ox.native-child-limits.v1","max_turns":u32::MAX,
        "request_bytes":u64::MAX,"response_bytes":u64::MAX,
        "http_requests":u32::MAX,"http_elapsed_ms":u64::MAX,
        "thinking":config["thinking"],"tools":value["settings"]["tools"],"selected_tools":value["selected_tools"]});
    json!({"selection":value["selection"],"accepted":value["accepted"],
        "model":{"provider":config["provider"],"id":config["model"]},"limits":limits,
        "cwd":value["cwd"],"executor":config["executor"].as_str().unwrap_or("in_process"),
        "native_parent_admission":operation,"scope":"native V1 budgets; no token or total elapsed ceiling inferred"})
}

fn child_admission(receipt:&Value,parent:&str,key:&str,preview:Option<&Value>)->Value {
    let id=&receipt["sessionId"];
    let operation=&receipt["operationId"];
    let sequence=&receipt["admissionSeq"];
    let role=preview.map(|preview|json!({"requested":preview["selection"],"accepted":preview["accepted"],
        "accepted_model":preview["model"],"accepted_limits":preview["limits"],"applied":"read_child_attempt"}));
    json!({"child_id":id,"parent_id":parent,"attempt_id":receipt["executionId"],
        "state":{"request_id":key,"status":receipt["state"]},"role":role,
        "native_admission":{"session_id":id,"admission_id":operation,"admission_sequence":sequence,"execution_id":receipt["executionId"]},
        "receipt":receipt,"observation_only":false})
}

fn native_child(value:&Value,parent:&str)->Value {
    let id=&value["session"];
    let operations=value["operations"].as_array().map(Vec::as_slice).unwrap_or_default();
    let current=operations.iter().find(|operation|operation["state"]=="running").or_else(||operations.first());
    let status=match current.and_then(|op|op["state"].as_str()) {
        Some(state) if value["has_active"]==true || value["has_uncertain"]!=true=>state,
        Some(_)=>"uncertain",
        None=>"idle",
    };
    json!({"child_id":id,"parent_id":parent,"task":value["task"],"attempt_id":current.map(|op|&op["executionId"]),
        "state":{"status":status,"closed":value["open"]==false},"native":value,
        "native_admission":current.map(|op|json!({"session_id":id,"admission_id":op["operationId"],"admission_sequence":op["admissionSeq"],"execution_id":op["executionId"]})),
        "physical_liveness":"not_checked"})
}

fn child(summary: &Value) -> Value {
    let status = if summary["integrity_unknown"]==true {"uncertain"}
        else if summary["operation"].is_string() {"running"}
        else if summary["admission_state"]=="completed" {"completed"}
        else if summary["admission_state"]=="cancelled" {"interrupted"}
        else if summary["idle"]==true {"idle"} else {"unknown"};
    json!({"child_id":summary["session"],"parent_id":summary["parent_session"],
        "task":summary["first_message"].as_str().or(summary["title"].as_str()).map(first_line),
        "root_id":null,"depth":null,"address":summary["session"],"depth_label":null,
        "attempt_id":null,"executor":null,"pid":null,"execution_pid":null,
        "custody_uncertain":summary["integrity_unknown"],"native_execution":summary["execution"],
        "state":{"status":status,"closed":summary["gate"]["open"].as_bool().map(|open|!open),"outcome":summary["result"]},
        "observation_only":true,"physical_liveness":"not_checked"})
}

