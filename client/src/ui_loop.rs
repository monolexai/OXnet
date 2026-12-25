use crate::{err, Client, Result, Sink};
use ox_wire::ui::OutboundSignal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Config {
    pub(crate) count: Option<u32>,
    pub(crate) duration_seconds: Option<u64>,
    pub(crate) condition: Option<Condition>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Condition {
    pub(crate) mode: ConditionMode,
    pub(crate) command: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ConditionMode {
    While,
    Until,
}

struct ActiveJob {
    id: String,
    config: Config,
    started: Instant,
    not_before: Instant,
    active: bool,
    iterations: u32,
    reason: Option<String>,
    failed: bool,
}

#[derive(Default)]
pub(crate) struct LoopState {
    job: Option<ActiveJob>,
    revision: u64,
    dirty: bool,
}

impl LoopState {
    pub(crate) fn active(&self) -> bool {
        self.job.as_ref().is_some_and(|j| j.active)
    }

    pub(crate) fn snapshot(&self, generation: u64) -> Value {
        match &self.job {
            Some(job) => json!({
                "id": job.id,
                "active": job.active,
                "iterations": job.iterations,
                "count": job.config.count,
                "durationSeconds": job.config.duration_seconds,
                "elapsedSeconds": job.started.elapsed().as_secs(),
                "condition": job.config.condition,
                "reason": job.reason,
                "failed": job.failed,
                "checking": false,
                "sessionGeneration": generation,
                "revision": self.revision
            }),
            None => json!({
                "active": false,
                "sessionGeneration": generation,
                "revision": self.revision
            }),
        }
    }

    pub(crate) fn stop(&mut self, reason: &str, failed: bool) {
        if let Some(job) = self.job.as_mut().filter(|j| j.active) {
            job.active = false;
            job.reason = Some(reason.to_owned());
            job.failed = failed;
            self.revision = self.revision.wrapping_add(1);
            self.dirty = true;
        }
    }
}

fn check_limit(job: &ActiveJob) -> Option<&'static str> {
    if job.config.count.is_some_and(|c| job.iterations >= c) {
        Some("count limit reached")
    } else if job
        .config
        .duration_seconds
        .is_some_and(|s| job.started.elapsed() >= Duration::from_secs(s))
    {
        Some("duration limit reached")
    } else {
        None
    }
}

fn run_condition(cwd: &Path, terminal: &crate::Terminal, condition: &Condition) -> std::result::Result<bool, String> {
    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd.exe");
        c.args(["/D", "/S", "/C", &condition.command]);
        c
    } else {
        let mut c = Command::new("/bin/sh");
        c.args(["-c", &condition.command]);
        c
    };
    if let Some(environment) = &terminal.environment {
        cmd.env_clear().envs(environment);
    }
    cmd.current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_remove("ENV")
        .env_remove("BASH_ENV");
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("loop condition could not start: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return match status.code() {
                    Some(0) => Ok(matches!(condition.mode, ConditionMode::While)),
                    Some(1) => Ok(matches!(condition.mode, ConditionMode::Until)),
                    code => Err(format!("loop condition stopped with unexpected exit {code:?}")),
                };
            }
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("loop condition timed out".into());
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => return Err(format!("loop condition wait failed: {e}")),
        }
    }
}

impl Client {
    pub(crate) fn session_generation(&self) -> u64 {
        self.writer
            .as_ref()
            .and_then(|w| w["generation"].as_u64())
            .unwrap_or(0)
    }

    pub(crate) fn loop_command(&mut self, q: &Value, sink: &mut Sink) -> Result<Value> {
        let operation = q["action"].as_str().unwrap_or("status");
        let gen = self.session_generation();
        if operation == "status" {
            return Ok(self.looping.snapshot(gen));
        }
        if operation == "stop" {
            self.looping.stop("stopped by operator", false);
            let snap = self.looping.snapshot(gen);
            self.looping.dirty = false;
            let _ = sink.emit(&json!({ "type": "loop_state", "loop": snap }));
            return Ok(snap);
        }
        if operation != "start" {
            return Err(err("loop action must be start, stop or status"));
        }
        if self.looping.active() {
            return Err(err("a loop is already active; stop it before replacing it"));
        }
        let config: Config = serde_json::from_value(
            q.get("config")
                .cloned()
                .ok_or_else(|| err("loop configuration required"))?,
        )
        .map_err(|_| err("invalid loop configuration"))?;
        if config
            .condition
            .as_ref()
            .is_some_and(|c| c.command.trim().is_empty())
        {
            return Err(err("loop condition needs a command"));
        }
        let (entries, _) = self.history()?;
        if !entries
            .iter()
            .any(|e| e["type"] == "message" && e["message"]["role"] == "user")
        {
            return Err(err("start a task before enabling its continuation loop"));
        }
        self.looping.job = Some(ActiveJob {
            id: uuid::Uuid::new_v4().to_string(),
            config,
            started: Instant::now(),
            not_before: Instant::now(),
            active: true,
            iterations: 0,
            reason: None,
            failed: false,
        });
        self.looping.revision = self.looping.revision.wrapping_add(1);
        self.looping.dirty = true;
        Ok(self.looping.snapshot(gen))
    }

    pub(crate) fn tick_loop(&mut self, sink: &mut Sink) -> Result<()> {
        let gen = self.session_generation();
        let ready = self.looping.job.as_ref().is_some_and(|j| {
            j.active
                && self.pending.is_none()
                && self.pending_bash.is_none()
                && self.pending_compaction.is_none()
                && !self.plan.enabled
                && self.follow_ups.is_empty()
                && Instant::now() >= j.not_before
        });
        if ready {
            let limit_reason = self.looping.job.as_ref().and_then(check_limit);
            if let Some(reason) = limit_reason {
                self.looping.stop(reason, false);
            } else {
                let condition = self
                    .looping
                    .job
                    .as_ref()
                    .and_then(|j| j.config.condition.clone());
                let proceed = match condition {
                    Some(cond) => match run_condition(&self.cwd, &self.terminal, &cond) {
                        Ok(ok) => ok,
                        Err(reason) => {
                            self.looping.stop(&reason, true);
                            false
                        }
                    },
                    None => true,
                };
                if !proceed {
                    if self.looping.active() {
                        self.looping.stop("condition stopped the loop", false);
                    }
                } else {
                    let prompt = "Continue the current task, following its existing instructions and constraints.";
                    match self.start_with_images(prompt, "prompt", &[]) {
                        Ok(_) => {
                            if let Some(job) = self.looping.job.as_mut() {
                                job.iterations += 1;
                                job.not_before = Instant::now() + Duration::from_millis(250);
                            }
                            self.looping.revision = self.looping.revision.wrapping_add(1);
                            self.looping.dirty = true;
                            let _ = sink.signal(&OutboundSignal::AgentStart);
                        }
                        Err(error) => {
                            self.looping
                                .stop(&format!("continuation refused: {error}"), true);
                        }
                    }
                }
            }
        }
        if self.looping.dirty {
            self.looping.dirty = false;
            let mut snap = self.looping.snapshot(gen);
            if let Some(obj) = snap.as_object_mut() {
                obj.insert("type".into(), json!("loop_state"));
            }
            sink.emit(&snap)?;
        }
        Ok(())
    }
}
