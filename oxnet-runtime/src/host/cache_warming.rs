use super::worker::Config;
use crate::{session::side, Error};
use monolex_ai::prompt_cache::{now_ms, refresh_delay, Warming};
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::JoinHandle,
    time::Duration,
};

struct Refresh {
    cancel: Arc<AtomicBool>,
    worker: JoinHandle<Option<Duration>>,
}

struct Root {
    owner_connection: u64,
    policy: Warming,
    next: Option<u64>,
    latest: Option<String>,
    last_used: u64,
    origin: Option<(String, String, String)>,
    delay: Option<Duration>,
    refresh: Option<Refresh>,
}

impl Drop for Root {
    fn drop(&mut self) {
        if let Some(refresh) = &self.refresh {
            refresh.cancel.store(true, Ordering::SeqCst);
        }
    }
}

#[derive(Default)]
pub(super) struct Roots(BTreeMap<String, Root>);

struct Sample {
    attempt: String,
    step: String,
    time: u64,
    provider: String,
    model: String,
    thinking: Option<String>,
    raw: Value,
    usage: Value,
    account: String,
}

fn sample(db: &Connection, session: &str) -> Option<Sample> {
    let (attempt,step,provider,model,thinking,outcome):(_,_,_,_,_,String)=db.query_row(
        "WITH latest AS MATERIALIZED (
             SELECT a.id,a.step_id,s.request,a.outcome
             FROM model_attempts a JOIN model_steps s USING(operation_id,step_id)
             WHERE a.rowid=(
                 SELECT max(m.rowid) FROM operations o JOIN model_attempts m ON m.operation_id=o.id
                 JOIN model_steps t ON t.operation_id=o.id AND t.step_id=m.step_id
                 WHERE o.session_id=?1)
         )
         SELECT id,step_id,json_extract(request,'$.provider'),json_extract(request,'$.model'),
                json_extract(request,'$.thinking'),json_extract(outcome,'$.usage_evidence')
         FROM latest",
        [session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).ok()?;
    let account = db
        .query_row(
            "SELECT json_extract(receipt,'$.ticket.accountRef') FROM auth_dispatch_receipts
         WHERE attempt_id=?1 ORDER BY seq DESC LIMIT 1",
            [&attempt],
            |r| r.get(0),
        )
        .ok()?;
    let mut evidence: Value = serde_json::from_str(&outcome).ok()?;
    Some(Sample {
        attempt,
        step,
        provider,
        model,
        thinking,
        time: evidence["observed_at_ms"].as_u64()?,
        raw: evidence["provider_usage"].take(),
        usage: evidence["usage"].take(),
        account,
    })
}

impl Roots {
    pub(super) fn observation(&self, session:&str) -> Value {
        let Some(root)=self.0.get(session) else{return Warming::Off.observation();};
        let mut value=root.policy.observation();
        value["scheduled"]=Value::Bool(root.delay.is_some() && root.next.is_some());
        value["refreshing"]=Value::Bool(root.refresh.is_some());
        value
    }
    pub(super) fn set(&mut self, session: &str, owner_connection: u64, policy: Warming) -> Value {
        self.0.remove(session);
        if policy != Warming::Off {
            self.0.insert(
                session.into(),
                Root {
                    owner_connection,
                    policy,
                    next: Some(now_ms()),
                    latest: None,
                    last_used: 0,
                    origin: None,
                    delay: None,
                    refresh: None,
                },
            );
        }
        policy.observation()
    }

    pub(super) fn disconnect(&mut self, connection: u64) {
        self.0.retain(|_, root| root.owner_connection != connection);
    }
    pub(super) fn close(&mut self, session: &str) {
        self.0.remove(session);
    }

    pub(super) fn changed(&mut self, session: &str) {
        if let Some(root) = self.0.get_mut(session) {
            if let Some(refresh) = &root.refresh {
                refresh.cancel.store(true, Ordering::SeqCst);
            }
            root.next = Some(now_ms());
        }
    }

    pub(super) fn due(&mut self) -> Vec<String> {
        let now = now_ms();
        self.0
            .retain(|_, root| !matches!(root.policy,Warming::Until(end) if end<=now));
        self.0
            .iter()
            .filter(|(_, root)| {
                root.next.is_some_and(|at| at <= now)
                    || root
                        .refresh
                        .as_ref()
                        .is_some_and(|r| r.worker.is_finished())
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub(super) fn drive(
        &mut self,
        config: Config,
        boot: String,
        session: &str,
        busy: bool,
        wake: super::control::Control,
    ) {
        let Some(root) = self.0.get_mut(session) else {
            return;
        };
        let now = now_ms();
        if let Some(worker) = root.refresh.take() {
            if !worker.worker.is_finished() {
                root.refresh = Some(worker);
                root.next = None;
                return;
            }
            if !worker.cancel.load(Ordering::SeqCst) {
                root.delay = worker.worker.join().ok().flatten();
                root.last_used = now;
                root.next = root
                    .delay
                    .filter(|delay| root.policy.permits(busy, *delay))
                    .map(|delay| now.saturating_add(delay.as_millis() as u64));
                return;
            }
        }
        root.next = None;
        let Some(db) = super::side_questions::database(&config).ok() else {
            return;
        };
        let independent = db
            .query_row(
                "SELECT json_type(document,'$.header.childContext') IS NULL AND NOT EXISTS
                (SELECT 1 FROM json_each(document,'$.header.inheritedCacheRoutes') r WHERE r.key=?1)
                FROM session_documents WHERE session_id=?1",
                [session],
                |r| r.get::<_, bool>(0),
            )
            .optional()
            .ok()
            .flatten();
        if independent != Some(true) {
            return;
        }
        let Some(last) = sample(&db, session) else {
            if busy {
                root.next = Some(now.saturating_add(1000));
            }
            return;
        };
        if last.provider != config.provider
            || last.model != config.model
            || last.provider == "openai-codex"
        {
            return;
        }
        let Some(account) = monolex_auth::probe_observed_for_request(&last.provider)
            .ok()
            .flatten()
        else {
            return;
        };
        if account.observation.account_ref != last.account {
            return;
        }
        let origin = (
            last.provider.clone(),
            last.model.clone(),
            last.account.clone(),
        );
        if root.origin.as_ref().is_some_and(|old| old != &origin) {
            self.0.remove(session);
            return;
        }
        root.origin = Some(origin);
        let metered = account.auth.presentation().billing == monolex_auth::BillingKind::Metered;
        if root.latest.as_ref() != Some(&last.attempt) {
            root.latest = Some(last.attempt.clone());
            root.last_used = last.time;
            root.delay = refresh_delay(
                &last.provider,
                &last.model,
                &last.raw,
                &last.usage,
                metered,
                last.thinking.as_deref(),
            );
        }
        let Some(delay) = root.delay else {
            return;
        };
        let due = root.last_used.saturating_add(delay.as_millis() as u64);
        if due > now {
            if root.policy.permits(busy, Duration::from_millis(due - now)) {
                root.next = Some(due);
            }
            return;
        }
        if now >= due.saturating_add(delay.as_millis() as u64 / 4)
            || !root.policy.permits(busy, Duration::ZERO)
        {
            return;
        }
        let Some(input) = side::replay(&db, &last.step) else {
            return;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let stop = cancel.clone();
        let parent = session.to_owned();
        let mut config = config;
        config.auth_policy.account = super::ui_auth_policy::AccountPolicy::PinnedAccount {
            provider_id: last.provider,
            owner_scope: account.observation.owner_scope,
            account_ref: last.account,
        };
        config.auth_policy.dispatch = monolex_auth::AuthDispatchPolicy::SendTime;
        config.request_settings.transport = "sse".into();
        let worker = std::thread::Builder::new()
            .name("ox-cache-warm".into())
            .spawn(move || {
                let _wake = super::wake::OnFinish(Some(wake));
                super::worker::in_cancellable_maintenance(&config, stop.clone(), || {
                    let id = uuid::Uuid::new_v4().to_string();
                    let turn = super::side_questions::attempt(
                        &config,
                        &boot,
                        &parent,
                        &id,
                        &input,
                        stop,
                        "cache_warm",
                    )?;
                    Ok::<_, Error>(turn.usage.and_then(|u| {
                        refresh_delay(
                            &config.provider,
                            &config.model,
                            turn.provider_usage.as_ref().unwrap_or(&Value::Null),
                            &u.to_json(),
                            true,
                            input.thinking.as_deref(),
                        )
                    }))
                })
                .ok()
                .flatten()
            });
        if let Ok(worker) = worker {
            root.refresh = Some(Refresh { cancel, worker });
        }
    }
}
