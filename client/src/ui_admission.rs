use crate::{err, Client, OutboundSignal, Result, SignalField, Sink};
use serde_json::{json, Value};

fn native_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id != "." && id != ".."
        && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn selected(q: &Value) -> Result<&str> {
    q["admissionId"].as_str().filter(|id| native_id(id))
        .ok_or_else(|| err("V1 admissionId must be 1..128 ASCII letters, digits, '-', '_' or '.'"))
}

fn candidate(receipt: &Value) -> bool {
    receipt["state"] == "running" && receipt["hostRecovery"]["reason"] == "prior_boot_dispatch"
        && receipt["executionOutcome"].is_null() && receipt["executionId"].is_string()
        && receipt["continuation"]["revision"].as_u64().is_some_and(|revision| revision > 0)
        && receipt["continuation"]["boot"].is_string()
        && matches!(receipt["continuation"]["state"].as_str(), Some("yielded" | "returned"))
}

fn continuation_operation(receipt: &Value) -> &str {
    receipt["batchLeader"].as_str().or(receipt["operationId"].as_str()).unwrap_or_default()
}

fn exact_continuation(observation: Option<&Value>, operation: &str) -> bool {
    observation.is_some_and(|proof| proof["eligible"] == true && proof["operation_id"] == operation)
}

fn project(receipt: &Value, session: &str, id: &str, continuation: Option<&Value>) -> Value {
    let leader = continuation_operation(receipt);
    let sequence = &receipt["admissionSeq"];
    let state = receipt["state"].as_str().unwrap_or_default();
    let execution = receipt["executionId"].as_str();
    let outcome = receipt.get("executionOutcome").filter(|value| !value.is_null());
    let kind = outcome.and_then(|outcome| outcome["kind"].as_str());
    let cause = outcome.and_then(|outcome| outcome["cause"].as_str());
    let paused = candidate(receipt) && exact_continuation(continuation, leader);
    let unknown = kind == Some("uncertain")
        || (!receipt["hostRecovery"].is_null() && !paused)
        || (matches!(state, "completed" | "stopped") && execution.is_some() && outcome.is_none());
    let ended_with_worker = receipt["endedWithWorker"] == true;
    let common_state = if unknown && !ended_with_worker { "uncertain" } else if paused { "paused" } else { state };
    let terminal = matches!(common_state, "completed" | "stopped" | "cancelled");
    let retry = if unknown && ended_with_worker { "effects_unknown_not_run_again" } else { match common_state {
        "uncertain" => "reconcile_native_effects_before_new_admission",
        "paused" => "explicit_resume_uses_verified_native_continuation",
        "queued" => "already_queued_query_same_admission",
        "running" => "query_same_admission",
        _ => "no_retry_needed",
    } };
    let mut value = json!({"admissionId":id,"operationId":id,"sessionId":session,"executionId":execution,
        "state":common_state,"nativeState":state,"disposition":common_state,
        "durability":if terminal {"durable_completion"}else{"recoverable_intent"},
        "effectUncertain":unknown,"retryAdvice":retry,
        "cursor":{"sessionId":session,"sequence":sequence,"source":"admissions"}});
    if receipt.get("batchLeader").is_some() {
        value["batchLeader"] = json!(leader);
        value["batchMembers"] = receipt["batchMembers"].clone();
    }
    if let Some(kind) = kind {
        value["outcome"] = json!({"reason":kind,"error":if kind == "completed" {None}else{cause},
            "effectsReconciled":!unknown});
    } else if let Some(reason) = receipt["hostRecovery"]["reason"].as_str() {
        value["outcome"] = json!({"reason":reason,"effectsReconciled":!unknown});
    } else if let Some(reason) = receipt["rejectionReason"].as_str() {
        value["outcome"] = json!({"reason":reason,"effectsReconciled":!unknown});
    }
    if paused {
        let proof = continuation.expect("eligible continuation checked");
        value["continuation"] = json!({"operationId":proof["operation_id"],"selectedAdmissionId":id,
            "executionId":proof["execution_id"],"revision":proof["revision"],
            "boot":proof["boot"],"state":proof["state"],"eligible":true,"exclusiveCustody":"checked_at_action"});
    }
    value
}

impl Client {
    fn forget_cancelled_admission(&mut self, id: &str, sink: &mut Sink) -> Result<()> {
        let before = self.steering.len() + self.follow_ups.len();
        self.steering.retain(|(operation, _)| operation != id);
        self.follow_ups.retain(|(operation, _)| operation != id);
        if self.steering.len() + self.follow_ups.len() != before {
            self.queue_moved();
            sink.signal(&OutboundSignal::QueueUpdate { revision:SignalField::Present(self.queue_revision),
                steering:self.steering.iter().map(|(_, text)| text.clone()).collect(),
                follow_up:self.follow_ups.iter().map(|(_, text)| text.clone()).collect() })?;
        }
        Ok(())
    }

    fn admission_management(&mut self, session: &str) -> Result<Value> {
        self.wire.call(json!({"type":"get_management","session":session}))
    }

    fn read_admission(&mut self, session: &str, id: &str) -> Result<(Value, Value)> {
        let native = self.wire.call(json!({"type":"get_operation","session":session,"operation":id}))?;
        let proof = if candidate(&native) { self.admission_management(session)?["continuation"].clone() } else { Value::Null };
        let common = project(&native, session, id, Some(&proof));
        Ok((native, common))
    }

    pub(crate) fn admission_command(&mut self, q: &Value, sink: &mut Sink) -> Result<Value> {
        let kind = q["type"].as_str().ok_or_else(|| err("admission command required"))?;
        let named = q["sessionId"].as_str().unwrap_or(&self.session).to_owned();
        if kind == "list_admissions" {
            let limit = q["limit"].as_u64().unwrap_or(32).min(u64::from(u16::MAX));
            let page = self.wire.call(json!({"type":"list_operations","session":named,"after":q["after"].as_str(),"limit":limit}))?;
            let operations = page["operations"].as_array().map(Vec::as_slice).unwrap_or_default();
            let proof = if operations.iter().any(candidate) { self.admission_management(&named)?["continuation"].clone() } else { Value::Null };
            let admissions = operations.iter()
                .filter_map(|operation| operation["operationId"].as_str().map(|id| project(operation, &named, id, Some(&proof))))
                .collect::<Vec<_>>();
            return Ok(json!({"sessionId":named,"admissions":admissions,"next":page["next"].as_str()}));
        }
        let id = selected(q)?.to_owned();
        if !matches!(kind, "get_admission" | "resume_admission" | "cancel_admission") {
            return Err(err("unsupported common admission command"));
        }
        let session = if kind == "get_admission" { named } else { self.session.clone() };
        let (native, observed) = self.read_admission(&session, &id)?;
        match kind {
            "get_admission" => Ok(observed),
            "resume_admission" => {
                if matches!(observed["state"].as_str(), Some("queued" | "running" | "completed" | "stopped" | "cancelled")) {
                    return Ok(observed);
                }
                let observing = continuation_operation(&native).to_owned();
                if self.pending.as_deref().is_some_and(|pending| pending != id && pending != observing
                    && !native["batchMembers"].as_array().is_some_and(|members| members.iter().any(|member| member == pending))) {
                    self.held.push_back(q.clone());
                    return Ok(json!({"held":true}));
                }
                let writer = self.writer()?;
                let previous = self.pending.clone();
                if previous.as_deref() != Some(observing.as_str()) { self.save_pending(Some(observing))?; }
                let result = self.wire.call(json!({"type":"resume_operation","writer":writer,"operation":id,
                    "execution":native["executionId"],"revision":native["continuation"]["revision"]}));
                let result = match result {
                    Ok(result) => result,
                    Err(error) => {
                        if matches!(crate::wire::refusal(error.as_ref()), Some("invalid" | "unauthorized" | "stale" | "busy" | "storage")) {
                            if self.pending != previous { self.restore_refused(previous); }
                        }
                        return Err(error);
                    }
                };
                if result["accepted"] == false {
                    if self.pending != previous { self.restore_refused(previous); }
                    let reason = result["reason"].as_str().unwrap_or("native continuation refused");
                    return Err(err(reason.chars().take(1024).collect::<String>()));
                }
                if previous.is_none() { sink.signal(&OutboundSignal::AgentStart)?; }
                self.read_admission(&session, &id).map(|(_, receipt)| receipt)
            }
            "cancel_admission" => {
                if matches!(observed["state"].as_str(), Some("cancelled" | "completed" | "stopped")) {
                    self.forget_cancelled_admission(&id, sink)?;
                    return Ok(observed);
                }
                if observed["state"] != "queued" || observed["effectUncertain"] != false {
                    let writer = self.writer()?;
                    self.wire.call(json!({"type":"cancel","writer":writer,"operation":id}))?;
                    return self.read_admission(&session, &id).map(|(_, receipt)| receipt);
                }
                let summary = self.admission_management(&session)?;
                let writer = self.writer()?;
                let result = self.wire.call(json!({"type":"manage","writer":writer,
                    "expected_revision":summary["revision"],"expected_operation":summary["operation"],
                    "action":{"kind":"cancel_queued","operation":id}}))?;
                if result["accepted"] == false { return Err(err("native queued cancellation refused")); }
                let receipt = project(&result, &session, &id, None);
                if receipt["state"] == "cancelled" { self.forget_cancelled_admission(&id, sink)?; }
                Ok(receipt)
            }
            _ => unreachable!("checked shared admission kind"),
        }
    }
}

