use super::worker::Config;
use crate::{session::side, Error};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

struct Job {
    observed: bool,
    cancel: Arc<AtomicBool>,
    outcome: Arc<Mutex<Option<Result<Value, String>>>>,
}

#[derive(Default)]
pub(super) struct Jobs(BTreeMap<(String, String), Job>,BTreeMap<String,String>);

pub(super) fn database(config: &Config) -> Result<Connection, Error> {
    let db = Connection::open(crate::tape::path(&config.root))?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS auxiliary_model_attempts(
        id TEXT PRIMARY KEY, session_id TEXT NOT NULL, auxiliary_id TEXT NOT NULL, purpose TEXT NOT NULL,
        provider TEXT NOT NULL, model TEXT NOT NULL, state TEXT NOT NULL, usage TEXT);
        CREATE INDEX IF NOT EXISTS auxiliary_model_session ON auxiliary_model_attempts(session_id,auxiliary_id);
        CREATE TABLE IF NOT EXISTS auxiliary_auth_receipts(attempt_id TEXT NOT NULL,request_id TEXT NOT NULL,receipt TEXT NOT NULL);")?;
    Ok(db)
}

impl Jobs {
    pub(super) fn active(&self) -> bool {
        self.0.values().any(|job| {
            job.outcome
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none()
        })
    }

    pub(super) fn start(
        &mut self,
        config: Config,
        boot: String,
        session: String,
        id: String,
        question: String,
        control: super::control::Control,
    ) -> Result<Value, Error> {
        let key = (session.clone(), id.clone());
        if self.0.contains_key(&key) {
            return self.status(&config, &session, &id);
        }
        let prior = self.status(&config, &session, &id)?;
        if prior["state"] != "new" {
            return Ok(prior);
        }
        let cut = side::cut(&config.root, &session)?;
        self.0
            .retain(|(parent, _), job| parent != &session || !job.observed);
        let job = Job {
            observed: false,
            cancel: Arc::new(AtomicBool::new(false)),
            outcome: Arc::new(Mutex::new(None)),
        };
        let (cancel, outcome, operation) = (job.cancel.clone(), job.outcome.clone(), id.clone());
        std::thread::Builder::new()
            .name("ox-side-question".into())
            .spawn(move || {
                let _notify = super::wake::OnFinish(Some(control));
                let result =
                    super::worker::in_cancellable_maintenance(&config, cancel.clone(), || {
                        let input = side::capture(&config, &session, cut, &question)?;
                        run(
                            &config, &boot, &session, &operation, &question, input, cancel,
                        )
                    });
                *outcome.lock().unwrap_or_else(|p| p.into_inner()) =
                    Some(result.map_err(|e| e.to_string()));
            })?;
        self.1.insert(key.0.clone(),id.clone());
        self.0.insert(key, job);
        Ok(json!({"state":"running","sideSessionId":id}))
    }

    pub(super) fn status(
        &mut self,
        config: &Config,
        session: &str,
        id: &str,
    ) -> Result<Value, Error> {
        if id.is_empty() {
            let previous=self.1.get(session).cloned().or_else(|| database(config).ok()?.query_row(
                "SELECT auxiliary_id FROM auxiliary_model_attempts WHERE session_id=?1 AND purpose='side_question' ORDER BY rowid DESC LIMIT 1",
                [session],|row|row.get(0)).ok());
            return match previous {
                Some(id)=>self.status(config,session,&id),
                None=>Ok(json!({"state":"empty","journaled":false})),
            };
        }
        if let Some(job) = self.0.get_mut(&(session.to_owned(), id.to_owned())) {
            let outcome = job.outcome.lock().unwrap_or_else(|p| p.into_inner());
            job.observed = outcome.is_some();
            return Ok(match outcome.as_ref() {
                None => json!({"state":"running","sideSessionId":id}),
                Some(Ok(value)) => json!({"state":"completed","sideSessionId":id,"result":value}),
                Some(Err(error)) => json!({"state":"failed","sideSessionId":id,"error":error}),
            });
        }
        let last: Option<String> = database(config)?.query_row(
            "SELECT state FROM auxiliary_model_attempts WHERE session_id=?1 AND auxiliary_id=?2 ORDER BY rowid DESC LIMIT 1",
            params![session,id],|r|r.get(0)).optional()?;
        Ok(
            json!({"state":if last.is_some() {"unavailable"} else {"new"},"lastAttempt":last,"sideSessionId":id}),
        )
    }
}

impl Drop for Jobs {
    fn drop(&mut self) {
        for job in self.0.values() {
            job.cancel.store(true, Ordering::SeqCst);
        }
    }
}

fn run(
    config: &Config,
    boot: &str,
    parent: &str,
    id: &str,
    question: &str,
    mut input: side::Input,
    cancel: Arc<AtomicBool>,
) -> Result<Value, Error> {
    let mut turn = attempt(
        config,
        boot,
        parent,
        id,
        &input,
        cancel.clone(),
        "side_question",
    )?;
    if turn.text.trim().is_empty() && !turn.tool_calls.is_empty() && !input.tools.is_empty() {
        input.tools.clear();
        turn = attempt(config, boot, parent, id, &input, cancel, "side_question")?;
    }
    if turn.text.trim().is_empty() {
        return Err(Error::Model("The side question returned no text".into()));
    }
    Ok(
        json!({"question":question,"answer":turn.text,"sideSessionId":id,"journaled":false,
        "cacheRouting":turn.cache_routing,"cacheAttribution":turn.provider_usage.as_ref().and_then(monolex_ai::usage::cache_attribution),
        "usage":turn.usage.map(|usage|usage.to_json())}),
    )
}

pub(super) fn attempt(
    config: &Config,
    boot: &str,
    parent: &str,
    id: &str,
    input: &side::Input,
    cancel: Arc<AtomicBool>,
    purpose: &str,
) -> Result<monolex_ai::AssistantTurn, Error> {
    let attempt = uuid::Uuid::new_v4().to_string();
    let db = database(config)?;
    db.execute("INSERT INTO auxiliary_model_attempts(id,session_id,auxiliary_id,purpose,provider,model,state)
        VALUES(?1,?2,?3,?4,?5,?6,'started')",params![attempt,parent,id,purpose,config.provider,config.model])?;
    let _owner = crate::journal::auth_dispatch::auxiliary(parent, &attempt, boot);
    let result = (|| -> Result<monolex_ai::AssistantTurn, Error> {
        let context =
            monolex_ai::execution::ExecutionContext::new(Default::default(), cancel)
                .with_inherited_cache(input.route.clone())
                .with_codex_effort(crate::models::codex_effort(&config.provider, &config.model, input.thinking.as_deref()));
        if let Some(local) = &config.local_runtime {
            return crate::model_runtime::stream_local(
                crate::model_runtime::LocalDispatch::new(local),
                id,
                &input.messages,
                &input.tools,
                Some(&attempt),
                context,
                |_| {},
            );
        }
        let _auth = crate::journal::auth_dispatch::bind(&config.provider, Some(&attempt), None)?;
        let warm = purpose == "cache_warm";
        Ok(
            monolex_ai::runtime_turn::native_stream_turn_with_output_limit(
                &config.provider,
                &config.model,
                &input.messages,
                &input.tools,
                input.thinking.as_deref(),
                Some(if warm { parent } else { id }),
                warm.then_some(u64::from(monolex_ai::prompt_cache::REFRESH_OUTPUT_TOKENS)),
                context,
                |_| {},
            )?,
        )
    })();
    let usage = result.as_ref().ok().map(|turn| json!({"usage":turn.usage.map(|u|u.to_json()),"cacheRouting":turn.cache_routing,
        "cacheAttribution":turn.provider_usage.as_ref().and_then(monolex_ai::usage::cache_attribution)}).to_string());
    db.execute(
        "UPDATE auxiliary_model_attempts SET state=?2,usage=?3 WHERE id=?1",
        params![
            attempt,
            if result.is_ok() {
                "completed"
            } else {
                "unconfirmed"
            },
            usage
        ],
    )?;
    result
}
