use super::*;
use serde_json::json;
use std::sync::{Arc, Mutex};

pub(crate) struct SampledTurn {
    pub turn: monolex_ai::AssistantTurn,
    pub attempt_id: String,
}
pub(crate) struct CommittedReply {
    pub step: String,
    pub revision: i64,
    pub sampled: SampledTurn,
}

enum AttemptStart {
    Recorded(String, String),
    Started(String),
    Pending(Arc<PendingAttempt>),
}

pub(super) struct FinalReply {
    operation: String,
    id: String,
    pending: Option<Arc<PendingAttempt>>,
    outcome: String,
}

impl FinalReply {
    pub(super) fn write_in(&self, tx: &Transaction<'_>) -> Result<(), Error> {
        Journal::settle_attempt_in(tx, &self.operation, &self.id,
            &self.outcome, None, self.pending.as_deref())
    }

    pub(super) fn store(&self, journal: &mut Journal) -> Result<(), Error> {
        journal.store_attempt(&self.operation, &self.id, &self.outcome, None, self.pending.as_deref())
    }
}

pub(crate) struct PendingAttempt {
    pub(super) journal_page_size: usize,
    operation: String,
    step: String,
    id: String,
    ordinal: i64,
    request: Mutex<Option<(crate::bounded_json::ReservedJson, Option<crate::history_range::RequestReuse>)>>,
    new_step: bool,
    local_policy: Option<oxv1_kernel::PolicySnapshot>,
}

impl PendingAttempt {
    pub(crate) fn persist_for_send(&self, tx: &Transaction<'_>) -> Result<(), Error> {
        self.persist(tx, self.local_policy).map(|_| ())
    }

    pub(crate) fn committed(&self) {
        if let Some((_,Some(reuse))) = self.request.lock().unwrap_or_else(|error| error.into_inner()).take() {
            reuse.committed();
        }
    }

    pub(crate) fn release_request_memory(&self, root: &std::path::Path) -> Result<bool, Error> {
        let mut db = crate::tape::kept(&crate::tape::path(root))?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !self.persist(&tx, self.local_policy)? {
            return Ok(false);
        }
        tx.commit()?;
        self.committed();
        Ok(true)
    }

    fn persist(&self, tx: &Transaction<'_>, policy: Option<oxv1_kernel::PolicySnapshot>) -> Result<bool, Error> {
        let mut request = self.request.lock().unwrap_or_else(|error| error.into_inner());
        let Some((request,reuse)) = request.as_mut() else {
            return Ok(false);
        };
        let op = &self.operation;
        let step = &self.step;
        let id = &self.id;
        if self.new_step {
            super::request_store::insert(tx,op,step,request.as_str(),reuse.as_mut())?;
        }
        if let Some(policy) = policy {
            let policy = oxv1_kernel::LoopPolicy::restore(policy);
            match super::local_retry::Checkpoint::capture(tx, op, id, &policy) {
                Ok(Some(checkpoint)) => checkpoint.record(tx)?,
                Ok(None) => {}
                Err(error) => eprintln!("Local model recovery checkpoint unavailable: {error}"),
            }
        }
        crate::host::remote_target::before_model_encoded_in(tx, op, step, request.as_str())?;
        tx.prepare_cached("INSERT INTO model_attempts(id,operation_id,step_id,ordinal) VALUES(?1,?2,?3,?4)")?
            .execute(params![id,op,step,self.ordinal])?;
        Journal::event(
            tx,
            op,
            "model_attempt_started",
            &json!({"attempt_id":id,"step_id":step,"ordinal":self.ordinal}).to_string(),
        )?;
        if self.local_policy.is_none() {
            super::committed::report(super::committed::asked(tx, op));
        }
        Ok(true)
    }
}

fn recorded_turn(raw: &str) -> Result<monolex_ai::AssistantTurn, Error> {
    #[derive(serde::Deserialize)]
    struct Call { arguments: String, id: String, name: String }
    #[derive(serde::Deserialize)]
    struct Stored {
        status: String,
        #[serde(default)] provider_content: Option<monolex_ai::ProviderContent>,
        #[serde(default)] stop_reason: String,
        #[serde(default)] text: String,
        #[serde(default)] thinking: String,
        #[serde(default)] tool_calls: Vec<Call>,
        #[serde(default)] usage_evidence: Value,
    }
    let stored: Stored = serde_json::from_str(raw)?;
    if stored.status != "response" {
        return Err(Error::Cancelled("model step was cancelled"));
    }
    let evidence = &stored.usage_evidence;
    let usage = || -> Option<monolex_ai::Usage> {
        let counts = &evidence["usage"];
        Some(monolex_ai::Usage {
            input: counts["input"].as_u64()?,
            output: counts["output"].as_u64()?,
            cache_read: counts["cacheRead"].as_u64()?,
            cache_write: counts["cacheWrite"].as_u64()?,
            reasoning: counts["reasoning"].as_u64()?,
            total_tokens: counts["totalTokens"].as_u64()?,
            cache_write_1h: counts["cacheWrite1h"].as_u64(),
        })
    };
    Ok(monolex_ai::AssistantTurn {
        cache_routing: evidence.get("cache_routing").filter(|value| !value.is_null()).cloned(),
        provider_content: stored.provider_content.map(std::sync::Arc::new),
        text: stored.text,
        thinking: stored.thinking,
        stop_reason: stored.stop_reason,
        tool_calls: stored.tool_calls.into_iter().map(|c| monolex_ai::ToolCall { id: c.id, name: c.name, arguments: c.arguments }).collect(),
        usage: usage(),
        response_id: evidence["response_id"].as_str().map(str::to_owned),
        response_model: evidence["response_model"].as_str().map(str::to_owned),
        raw_stop_reason: evidence["raw_stop_reason"].as_str().map(str::to_owned),
        provider_usage: evidence.get("provider_usage").filter(|value| !value.is_null()).cloned(),
        ..Default::default()
    })
}

pub(super) fn init(conn: &Connection) -> Result<(), Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS model_attempts (
        id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, step_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL CHECK(ordinal>0), outcome TEXT,
        UNIQUE(operation_id,step_id,ordinal));
        CREATE INDEX IF NOT EXISTS model_attempts_operation ON model_attempts(operation_id);
        CREATE UNIQUE INDEX IF NOT EXISTS one_active_model_attempt
        ON model_attempts(operation_id) WHERE outcome IS NULL;",
    )?;
    Ok(())
}

impl Journal {
    pub(crate) fn remote_child(&self, execution: &str) -> Result<bool, Error> {
        crate::host::remote_target::remote_child(&self.0, execution)
    }
    pub(crate) fn session_usage(db:&Connection,session:&str,after:Option<i64>)->Result<Value,Error> {
        #[derive(serde::Deserialize)]
        struct Outcome {
            #[serde(default)]
            status: Value,
            #[serde(default)]
            usage_evidence: Value,
        }
        fn decode(raw:&str)->Option<Outcome> {
            if raw.trim_start().starts_with('{') {
                if let Ok(outcome)=serde_json::from_str(raw) {return Some(outcome);}
            }
            let value:Value=serde_json::from_str(raw).ok()?;
            Some(Outcome {status:value["status"].clone(),usage_evidence:value["usage_evidence"].clone()})
        }
        const LIMIT:usize=10_000;
        let mut statement=db.prepare_cached("SELECT a.operation_id,a.step_id,
            CASE WHEN typeof(outcome)='text' THEN outcome END,a.rowid
            FROM model_attempts a WHERE a.rowid IN (
                SELECT b.rowid FROM operations o JOIN model_attempts b ON b.operation_id=o.id
                WHERE o.session_id=?1
            ) AND a.outcome IS NOT NULL AND a.rowid>?3 ORDER BY a.rowid LIMIT ?2")?;
        let mut request_provider = db.prepare_cached(
            "SELECT CASE WHEN json_valid(request) THEN json_extract(request,'$.provider') = 'openrouter' END
             FROM model_steps WHERE operation_id=?1 AND step_id=?2",
        )?;
        let mut rows=statement.query(params![session,LIMIT+1,after.unwrap_or(0)])?;
        let (mut records,mut truncated,mut last)=(Vec::new(),false,None::<i64>);
        for index in 0.. {
            let Some(row)=rows.next()? else {break;};
            if index>=LIMIT {truncated=true;break;}
            last=Some(row.get(3)?);
            let raw=row.get_ref(2)?.as_str_or_null().map_err(rusqlite::Error::from)?;
            let outcome=raw.and_then(decode);
            let Some(outcome)=outcome else {records.push(json!({}));continue;};
            if outcome.status!="response" {continue;}
            let evidence = &outcome.usage_evidence;
            let counts = &evidence["usage"];
            let mut record = json!({"input":counts["input"],"output":counts["output"],"cacheRead":counts["cacheRead"],
                "cacheWrite":counts["cacheWrite"],"totalTokens":counts["totalTokens"]});
            if let Some(cost) = evidence["provider_usage"]["cost"].as_f64().filter(|cost| cost.is_finite() && *cost >= 0.0) {
                let operation=row.get::<_,String>(0)?;
                let step=row.get::<_,String>(1)?;
                let openrouter = request_provider.query_row(params![operation, step], |row| row.get::<_, Option<bool>>(0))
                    .optional()?.flatten();
                if openrouter == Some(true) {
                    record["cost"] = json!({"total":cost});
                }
            }
            records.push(record);
        }
        let mut response=json!({"sessionId":session,"truncated":truncated});
        if truncated {response["more"]=json!(true);response["after"]=json!(last);}
        response["records"]=Value::Array(records);
        Ok(response)
    }
    pub(crate) fn management_attempt_usage(db:&Connection,session:&str,admission:&str,execution:Option<&str>)
        ->Result<(Value,Option<&'static str>),Error> {
        let Some(execution)=execution else {return Ok((Value::Null,Some("displayed admission has no execution")));};
        let row:Option<(Option<String>,Option<String>,bool)>=db.query_row(LATEST_USAGE_ATTEMPT,
            params![execution,session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((id,raw,pending))=row else {return Ok((Value::Null,Some("displayed execution has no recorded attempt")));};
        if pending {return Ok((Value::Null,Some("latest attempt has no confirmed outcome")));}
        let (Some(id),Some(raw))=(id,raw) else {return Ok((Value::Null,Some("latest attempt outcome is not text")));};
        let Ok(outcome)=serde_json::from_str::<Value>(&raw) else {return Ok((Value::Null,Some("latest attempt outcome is invalid")));};
        if outcome["status"]!="response" {return Ok((Value::Null,Some("latest attempt has no confirmed response usage")));}
        let evidence=&outcome["usage_evidence"];
        if evidence.is_null() {return Ok((Value::Null,Some("latest attempt has no recorded usage evidence")));}
        let counts=&evidence["usage"];
        if counts.is_null() {return Ok((Value::Null,Some("provider did not report normalized usage")));}
        if ["input","output","cacheRead","cacheWrite","reasoning","totalTokens"].iter().any(|key|counts[key].as_u64().is_none())
            || counts.get("cacheWrite1h").is_some_and(|v|v.as_u64().is_none()) {
            return Ok((Value::Null,Some("latest attempt contains invalid normalized counts")));
        }
        Ok((json!({"version":1,"admission_id":admission,"execution_id":execution,"attempt_id":id,
            "tokens":counts["totalTokens"],"input":counts["input"],"output":counts["output"],
            "cacheRead":counts["cacheRead"],"cacheWrite":counts["cacheWrite"],"reasoning":counts["reasoning"],
            "includesDescendants":false,"complete":false,
            "source":format!("Latest canonical attempt {id} of displayed execution {execution}; input excludes cache; reasoning is included in output; partial, not execution/session total")}),None))
    }

    fn start_attempt(&mut self, op: &str, step: &str, mut request: crate::model_request::SnapshotView<'_>,
        local_policy: Option<&oxv1_kernel::LoopPolicy>, defer_send: bool, reuse:Option<crate::history_range::RequestReuse>) -> Result<AttemptStart, Error> {
        crate::host::portable::require_native_execution(&self.0)?;
        if step.is_empty() || step.len()>oxv1_kernel::MAX_REPLAY_ID_BYTES {
            return Err(Error::Custody("model step ID exceeds replay contract".into()));
        }
        let behavior = if defer_send { TransactionBehavior::Deferred } else { TransactionBehavior::Immediate };
        let tx = self.0.transaction_with_behavior(behavior)?;
        let (active, previous_row, has_attempts): (bool, Option<i64>, bool) =
            tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM operations o JOIN execution_starts s ON s.operation_id=o.id
                    WHERE o.id=?1 AND o.state='admitted'), m.rowid,
                    EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1 AND step_id=?2)
                FROM (SELECT 1) LEFT JOIN model_steps m ON m.operation_id=?1 AND m.step_id=?2")?
                .query_row(params![op,step], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if !active {
            return Err(Error::Custody(
                "model attempt requires a started active execution and step".into(),
            ));
        }
        let reuse = reuse.filter(|_| previous_row.is_none());
        if let Some(parts) = &reuse {
            request.omit_history(parts.start, parts.shared().len());
        }
        let request = if defer_send {
            let owner = crate::host::worker::request_memory().map(|memory| memory.quota());
            crate::bounded_json::encode_exact(&request, owner)?
        } else {
            crate::bounded_json::encode_request(&request)?
        };
        let ordinal: i64 = if has_attempts {
            let recorded: Option<(String, String)> = tx.query_row(
                "SELECT id,outcome FROM model_attempts WHERE operation_id=?1 AND step_id=?2
                    AND json_extract(outcome,'$.status')!='failed' ORDER BY ordinal DESC LIMIT 1",
                params![op, step], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            if let Some((id, outcome)) = recorded { return Ok(AttemptStart::Recorded(id, outcome)); }
            tx.query_row("SELECT COALESCE(MAX(ordinal),0)+1 FROM model_attempts WHERE operation_id=?1 AND step_id=?2",
                params![op,step], |r|r.get(0))?
        } else { 1 };
        let pending = PendingAttempt {
            journal_page_size: self.2,
            operation: op.into(),
            step: step.into(),
            id: uuid::Uuid::new_v4().to_string(),
            ordinal,
            request: Mutex::new(Some((request,reuse))),
            new_step: previous_row.is_none(),
            local_policy: local_policy.map(oxv1_kernel::LoopPolicy::snapshot),
        };
        if defer_send {
            return Ok(AttemptStart::Pending(Arc::new(pending)));
        }
        pending.persist(&tx, pending.local_policy)?;
        tx.commit()?;
        pending.committed();
        Ok(AttemptStart::Started(pending.id))
    }

    fn settle_attempt_in(tx: &Transaction<'_>, op: &str, id: &str, encoded: &str,
        checkpoint: Option<&oxv1_kernel::LoopPolicy>, pending: Option<&PendingAttempt>) -> Result<(), Error> {
        if let Some(pending) = pending {
            pending.persist(tx, None)?;
        }
        let changed = tx.prepare_cached(
            "UPDATE model_attempts SET outcome=?3 WHERE id=?1 AND operation_id=?2 AND outcome IS NULL"
        )?.execute(params![id, op, encoded])?;
        if changed == 0 {
            let previous = tx.query_row(
                "SELECT outcome FROM model_attempts WHERE id=?1 AND operation_id=?2",
                params![id,op],|row| row.get::<_,Option<String>>(0),
            ).optional()?;
            return match previous {
                Some(Some(_)) => Ok(()),
                _ => Err(Error::Custody("model attempt not found for execution".into())),
            };
        }
        crate::host::remote_target::model_settled_in(tx, op)?;
        let event=format!("{{\"attempt_id\":{},\"outcome\":{encoded}}}",serde_json::to_string(id)?);
        Self::event(
            tx,
            op,
            "model_attempt_settled",
            &event,
        )?;
        if let Some(policy) = checkpoint {
            super::committed::report(super::committed::response(tx, op, id, policy));
        }
        Ok(())
    }

    pub(crate) fn persist_final_reply(&mut self) -> Result<(), Error> {
        if let Some(reply) = self.1.take() {
            if let Err(error) = reply.store(self) {
                self.1=Some(reply);
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) fn sample_scoped(
        &mut self,
        op: &str,
        step: &str,
        request: crate::model_request::SnapshotView<'_>,
        local_policy: Option<&oxv1_kernel::LoopPolicy>,
        defer_send: bool,
        reuse: Option<crate::history_range::RequestReuse>,
        call: impl FnOnce(&str, Option<Arc<PendingAttempt>>) -> Result<monolex_ai::AssistantTurn, Error>,
    ) -> Result<SampledTurn, Error> {
        let attempt = self.start_attempt(op, step, request, local_policy, defer_send, reuse).map_err(|e| match e {
            Error::Budget(_)=>e,
            other=>Error::Custody(format!(
                "model attempt admission failed before adapter call: {other}"
            ))
        })?;
        let (id, pending) = match attempt {
            AttemptStart::Recorded(id, raw) => return recorded_turn(&raw).map(|turn| SampledTurn { turn, attempt_id: id }),
            AttemptStart::Started(id) => (id, None),
            AttemptStart::Pending(pending) => (pending.id.clone(), Some(pending)),
        };
        let result = call(&id, pending.clone());
        let outcome=serde_json::to_string(&super::attempt_outcome::Outcome::capture(&result))?;
        let checkpoint = local_policy.filter(|_| result.as_ref().is_ok_and(|turn| turn.stop_reason != "length"));
        let final_reply = local_policy.is_none()
            && result.as_ref().is_ok_and(|turn| if turn.tool_calls.is_empty() {turn.stop_reason == "stop"} else {turn.stop_reason != "length"});
        if final_reply {
            self.1 = Some(FinalReply { operation: op.to_owned(), id: id.clone(), pending: pending.clone(), outcome });
        } else {
            self.store_attempt(op, &id, &outcome, checkpoint, pending.as_deref())
                .map_err(|e| Error::Custody(format!(
                    "adapter call {id} returned but result persistence failed: {e}"
                )))?;
        }
        result.map(|turn| SampledTurn {
            turn,
            attempt_id: id,
        })
    }

    fn store_attempt(&mut self, op: &str, id: &str, outcome: &str,
        checkpoint: Option<&oxv1_kernel::LoopPolicy>, pending: Option<&PendingAttempt>) -> Result<(),Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::settle_attempt_in(&tx,op,id,outcome,checkpoint,pending)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn committed_reply(&self, operation: &str, attempt: &str) -> Result<CommittedReply, Error> {
        let (step, revision, raw): (String, i64, String) = self.0.query_row(
            "SELECT a.step_id,json_extract(s.request,'$.history_revision'),a.outcome
             FROM model_attempts a JOIN model_steps s USING(operation_id,step_id)
             WHERE a.operation_id=?1 AND a.id=?2",
            params![operation, attempt], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        Ok(CommittedReply {
            step,
            revision,
            sampled: SampledTurn { turn: recorded_turn(&raw)?, attempt_id: attempt.to_owned() },
        })
    }
}

const LATEST_USAGE_ATTEMPT:&str="SELECT
    id,
    CASE WHEN typeof(outcome)='text' THEN outcome END,
    outcome IS NULL
    FROM model_attempts WHERE operation_id=?1
    AND EXISTS(SELECT 1 FROM operations WHERE id=?1 AND session_id=?2)
    ORDER BY rowid DESC LIMIT 1";

