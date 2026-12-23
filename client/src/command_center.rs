use crate::{Client, Result, err};
use ox_wire::management::{self as m, ActionKind, Capability, Freshness, Status, Target, Task, Snapshot, Query, Action, Receipt, Outcome};
use serde_json::{Value,json};
fn owner(client:&Client)->String {format!("oxv1:{}",client.profile.parent().unwrap_or(&client.profile).display())}
fn target(client:&Client,session:&str)->Target {Target {owner:owner(client),provider:"ox".into(),flavor:"v1".into(),session_id:session.into()}}
fn check(client:&Client,t:&Target)->Result<()> {
    if *t!=target(client,&t.session_id) || !crate::identity(&t.session_id) {return Err(err("foreign management target"));}Ok(())
}
fn text(v:&Value)->Option<String> {v.as_str().map(m::preview)}
fn generation(s:&Value)->String {format!("{}:{}:{}",s["boot"].as_str().unwrap_or(""),s["revision"],s["gate"]["revision"])}
fn now()->Option<u64> {std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok().map(|d|d.as_millis().min(u64::MAX as u128) as u64)}
fn project(client:&Client,s:&Value,writable:bool,issues:&mut Vec<String>)->Result<Task> {
    let session=s["session"].as_str().ok_or_else(||err("invalid management summary identity"))?;
    let owned=writable && session==client.session && client.writer.is_some();
    let open=s["gate"]["open"]==true;
    let idle=s["idle"]==true;
    let uncertain=s["integrity_unknown"]==true;
    let target=target(client,session);
    let mut attention=Vec::new();
    for a in s["attention"].as_array().into_iter().flatten() {
        let row=if a["kind"]=="human_input" {crate::ui_questions::attention(&target,a)} else {Ok(m::Attention {
            target:target.clone(),request_id:a["request"].as_str().unwrap_or("").into(),
            connection_id:a["connection"].as_str().unwrap_or("").into(),turn_id:text(&a["execution"]),
            kind:"approval".into(),preview:format!("Approval pending: {}",m::preview(a["call"].as_str().unwrap_or(""))),
            response_form:None,
        })};
        match row {Ok(row)=>attention.push(row),Err(e)=>issues.push(format!("{session}: one attention request is unreadable and not offered: {e}"))}
    }
    let status=match s["status"].as_str() {Some("needs_you")=>Status::NeedsYou,Some("working")=>Status::Working,_ if idle && owned && open=>Status::Ready,_=>Status::Unknown};
    let mut capabilities=Vec::new();
    for action in [ActionKind::Open,ActionKind::Send,ActionKind::Steer,ActionKind::Interrupt,ActionKind::CancelQueued,ActionKind::Resume,ActionKind::Close,ActionKind::Respond] {
        let available=action==ActionKind::Open || owned && match action {
            ActionKind::Send=>open && !uncertain,
            ActionKind::Steer=>open && !uncertain && s["operation"].is_string(),
            ActionKind::Interrupt=>s["operation"].is_string(),
            ActionKind::CancelQueued=>s["queued_count"].as_u64().map_or_else(||s["queued_admissions"].as_array().is_some_and(|q|!q.is_empty()),|count|count>0),
            ActionKind::Close=>open,
            ActionKind::Respond=>s["attention_count"].as_u64().map_or(!attention.is_empty(),|count|count>0),
            ActionKind::Resume=>open && s["continuation"]["eligible"]==true,
            _=>false,
        };
        capabilities.push(Capability {action,available,reason:(!available).then(||if !owned {"This connection does not hold the target operator lease"}else if action==ActionKind::Resume {s["continuation"]["reason"].as_str().unwrap_or("Open detail for an exact continuation receipt")}else {"Current canonical state does not allow this action"}.into())});
    }
    let mut task=Task {target,parent:s["parent_session"].as_str().map(|id|target_for(client,id)),title:text(&s["title"]).filter(|s|!s.is_empty()).unwrap_or_else(||session.into()),status,raw_status:if s["operation"].is_string() {Some("running".into())}else{text(&s["admission_state"])},freshness:Freshness::Snapshot,observed_at_ms:now(),loaded:owned.then_some(true),current:writable && session==client.session,cwd:text(&s["cwd"]),model:text(&s["model"]),prompt:text(&s["prompt"]),preview:text(&s["result"]),capabilities,attention,generation:Some(generation(s)),turn_id:text(&s["operation"]),..Task::default()};
    task.source_updated_at=text(&s["updated_at"]);
    let displayed=s["operation"].as_str().or(s["latest_admission"].as_str());
    if let Some(usage)=s.get("usage").filter(|v|!v.is_null()) {
        let projected=if displayed.is_none() || usage["admission_id"].as_str()!=displayed
            || s["execution"].as_str().is_none() || usage["execution_id"].as_str()!=s["execution"].as_str() {
            Err("usage observation does not identify the displayed execution attempt".to_owned())
        } else {serde_json::from_value::<m::Usage>(usage.clone()).map_err(|e|format!("usage observation unreadable: {e}"))};
        match projected {
            Ok(mut projected)=>{projected.source=m::preview(&projected.source);task.usage=Some(projected);},
            Err(issue)=>issues.push(format!("{session}: {issue}; usage left out")),
        }
    }
    task.model_observation=Some(if let Some(observed)=s.get("model_observation") {
        let value=serde_json::from_value::<m::ModelObservation>(json!({"source":observed["source"],"admissionId":observed["admission_id"],"selected":observed["selected"],"configured":observed["configured"]}))
            .map_err(|e|format!("model observation unreadable: {e}"))
            .and_then(|value|if matches!(value.source,m::ModelSource::Admission|m::ModelSource::Unavailable)
                && value.admission_id.as_deref()!=displayed {Err("model observation does not identify the displayed admission".to_owned())} else {Ok(value)});
        value.unwrap_or_else(|issue| {
            issues.push(format!("{session}: {issue}; model shown as unavailable"));
            m::ModelObservation {source:m::ModelSource::Unavailable,admission_id:displayed.map(str::to_owned),selected:None,configured:None}
        })
    } else {
        let selected=m::ModelConfiguration {provider:text(&s["provider"]),model:text(&s["model"]),thinking:text(&s["thinking"])};
        m::ModelObservation {source:m::ModelSource::SessionPreference,admission_id:None,selected:Some(selected.clone()),configured:Some(selected)}
    });
    if let Some(role)=s.get("role_observation").filter(|v|!v.is_null()) {
        match serde_json::from_value::<m::RoleObservation>(role.clone()).map_err(|e|format!("role observation unreadable: {e}")) {
            Ok(role)=>task.role_observation=Some(role),
            Err(issue)=>issues.push(format!("{session}: {issue}; role left out")),
        }
    }
    if let (Some(operation_id),Some(execution_id),Some(revision),Some(boot),Some(state))=(text(&s["continuation"]["operation_id"]),text(&s["continuation"]["execution_id"]),s["continuation"]["revision"].as_u64(),text(&s["continuation"]["boot"]),text(&s["continuation"]["state"])) {
        task.continuation=Some(m::Continuation {operation_id,execution_id,revision,boot,state,eligible:s["continuation"]["eligible"]==true,reason:text(&s["continuation"]["reason"])});
    }
    task.active_operation=text(&s["operation"]).map(|id|m::Operation {id,kind:Some("admission".into()),status:Some("running".into())});
    task.queued_admissions=s["queued_admissions"].as_array().into_iter().flatten().filter_map(|q|Some(m::Admission {id:text(&q["id"])? ,preview:text(&q["preview"])})).collect();
    if uncertain {task.attention.push(m::Attention {target:task.target.clone(),kind:"integrity_unknown".into(),preview:"Canonical outcome requires recovery review".into(),..m::Attention::default()});}
    if s["child_attention"]==true {task.attention.push(m::Attention {target:task.target.clone(),kind:"child_attention".into(),preview:"A descendant needs approval; open its detail for the original request".into(),..m::Attention::default()});}
    task.bound();Ok(task)
}
fn target_for(c:&Client,s:&str)->Target {target(c,s)}
impl Client {
    pub(crate) fn management_observe(&mut self,request:&Value,writable:bool)->Result<Value> {
        let query:Query=serde_json::from_value(request["query"].clone())?;
        let mut result=Snapshot {scope:"OXv1 canonical root sessions on this host; one bounded page; descendants on detail".into(),freshness:Freshness::Snapshot,observed_at_ms:now(),..Snapshot::default()};
        match query {
            Query::List {cursor,limit}=>{
                let limit=limit.clamp(1,100);
                let page=self.wire.call(json!({"type":"session_list","after":cursor,"limit":limit}))?;
                let rows=page["sessions"].as_array().map(Vec::as_slice).unwrap_or_default();
                let mut omitted=0;
                for row in rows {match project(self,&row["summary"],writable,&mut result.warnings) {
                    Ok(task)=>result.tasks.push(task),
                    Err(e)=>{omitted+=1;result.warnings.push(format!("One listed session is left out: {e}"));},
                }}
                result.next_cursor=text(&page["next_cursor"]);
                if writable {
                    let current=self.wire.call(json!({"type":"get_management","session":self.session}))
                        .and_then(|own| project(self,&own,true,&mut result.warnings));
                    match current {
                        Ok(current)=>if let Some(row)=result.tasks.iter_mut().find(|row|row.target==current.target) {
                            *row=current;
                        } else {
                            result.tasks.push(current);
                            result.scope.push_str("; plus exact current owner outside this page (at most 101 rows)");
                        },
                        Err(e)=>{
                            result.warnings.push(format!("Current owner record unavailable: {e}; this session is shown read-only until the owner answers"));
                            let own=target(self,&self.session);
                            if let Some(row)=rows.iter().find(|row|row["summary"]["session"].as_str()==Some(self.session.as_str())) {
                                let observed=project(self,&row["summary"],false,&mut Vec::new());
                                if let Some(index)=result.tasks.iter().position(|task|task.target==own) {
                                    match observed {Ok(observed)=>result.tasks[index]=observed,Err(_)=>{result.tasks.remove(index);}}
                                }
                            }
                        },
                    }
                }
                if omitted>0 {result.scope.push_str(&format!("; partial: {omitted} row(s) left out"));}
                for task in &mut result.tasks {task.attention.clear();task.queued_admissions.clear();}
            },
            Query::Detail {target,cursor}=>{
                check(self,&target)?;
                let summary=self.wire.call(json!({"type":"get_management","session":target.session_id,"cursor":cursor}))?;
                let mut task=project(self,&summary,writable,&mut result.warnings)?;
                if cursor.is_some() {task.attention.retain(|a|!matches!(a.kind.as_str(),"integrity_unknown"|"child_attention"));}
                result.tasks.push(task);
                for child in summary["children"].as_array().into_iter().flatten() {
                    match project(self,child,writable,&mut result.warnings) {
                        Ok(task)=>result.tasks.push(task),
                        Err(e)=>result.warnings.push(format!("One direct child is left out: {e}")),
                    }
                }
                result.next_cursor=text(&summary["next_cursor"]);
                result.scope="Selected OXv1 session and its direct children; deeper graph is separate".into();
            }
            Query::RoleCatalog {..}|Query::RolePreview {..}=>{
                return Err(err("role catalog and preview are served by the painter role entry for this owner, not the management center"));
            }
            Query::DetailMore {..}=>return Err(err("this owner has no bounded detail continuation")),
        }
        result.warnings.push("Usage, when reported, covers only the latest canonical attempt of the displayed execution; residency unavailable and snapshot status does not prove process liveness".into());
        serde_json::to_value(result).map_err(Into::into)
    }
    pub(crate) fn management_action(&mut self,request:&Value)->Result<Value> {
        let action:Action=serde_json::from_value(request["action"].clone())?;
        check(self,&action.target)?;
        if action.target.session_id!=self.session {return Err(err("target operator lease is not held by this client"));}
        let writer=self.writer()?;
        if action.action==ActionKind::Respond && action.attention.as_ref().is_some_and(|attention|attention.kind=="human_input") {
            return self.ui_question_response(&action);
        }
        let summary=self.wire.call(json!({"type":"get_management","session":self.session}))?;
        let mut pending=None;
        let mut queued_input=None;
        let native=match action.action {
            ActionKind::Send | ActionKind::Steer=>{
                let text=action.text.as_deref().filter(|s|!s.trim().is_empty()).ok_or_else(||err("input text required"))?;
                let id=action.request_id.clone();
                if !crate::identity(&id) {return Err(err("a stable request_id is required for input"));}
                let mode=if action.action==ActionKind::Steer {"steer"}else if summary["idle"]==true {"prompt"}else{"follow_up"};
                let prompt=self.human_prompt(writer.clone(),&id,text,mode)["prompt"].clone();
                if mode=="prompt" {self.save_pending(Some(id.clone()))?;pending=Some(id.clone());}
                queued_input=Some((mode.to_string(),id,text.to_owned()));
                json!({"kind":"input","prompt":prompt,"mode":mode})
            },
            ActionKind::Interrupt=>json!({"kind":"cancel"}),
            ActionKind::CancelQueued=>{
                let id=action.target_operation_id.as_deref().ok_or_else(||err("queued admission target required"))?;
                json!({"kind":"cancel_queued","operation":id})
            },
            ActionKind::Resume=>{
                let captured=action.continuation.as_ref().ok_or_else(||err("exact continuation receipt required"))?;
                json!({"kind":"resume","execution":captured.execution_id,"revision":captured.revision})
            },
            ActionKind::Close=>json!({"kind":"close","gate_revision":summary["gate"]["revision"]}),
            ActionKind::Respond=>{
                let attention=action.attention.as_ref().ok_or_else(||err("original approval binding required"))?;
                let record=self.management_find(summary.clone(),"attention",|a|a["request"]==attention.request_id && a["execution"].as_str()==attention.turn_id.as_deref())?.ok_or_else(||err("approval no longer pending"))?;
                let approve=match action.text.as_deref() {Some("yes")=>true,Some("no")=>false,_=>return Err(err("approval answer must be yes or no"))};
                json!({"kind":"approval","execution":record["execution"],"call":record["call"],"approval":record["request"],"approve":approve})
            },_=>return Err(err("action requires its dedicated owner route")),
        };
        let expected_operation=if action.action==ActionKind::Interrupt {json!(action.target_operation_id.as_deref().or(summary["operation"].as_str()))} else {summary["operation"].clone()};
        let response=self.wire.call(json!({"type":"manage","writer":writer,"expected_revision":summary["revision"],"expected_operation":expected_operation,"action":native}));
        if let Err(e)=&response {if pending.is_some() && crate::wire::refusal(e.as_ref()).is_some() {self.restore_refused(None);}}
        let response=response?;
        let rejected=response["accepted"]==false || response["cancellation"]["ok"]==false;
        if !rejected {if let Some((mode,id,text))=queued_input {
            if mode=="steer" {self.steering.push((id,text));self.queue_moved();}
            else if mode=="follow_up" {self.follow_ups.push_back((id,text));self.queue_moved();}
        }}
        let receipt=Receipt {target:action.target,action:action.action,outcome:if rejected {Outcome::Rejected}else {Outcome::Accepted},message:if rejected {"Owner refused all or part of the request"}else{"Owner accepted request; refresh for eventual outcome"}.into(),owner_receipt:Some(response.to_string())};
        serde_json::to_value(receipt).map_err(Into::into)
    }
    fn management_find(&mut self,mut page:Value,list:&str,found:impl Fn(&Value)->bool)->Result<Option<Value>> {
        loop {
            if let Some(row)=page[list].as_array().and_then(|rows|rows.iter().find(|row|found(row))) {return Ok(Some(row.clone()));}
            let Some(cursor)=page["next_cursor"].as_str().map(str::to_owned) else {return Ok(None);};
            page=self.wire.call(json!({"type":"get_management","session":self.session,"cursor":cursor}))?;
        }
    }
}

