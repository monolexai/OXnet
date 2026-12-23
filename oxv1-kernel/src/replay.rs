use crate::{Fault, TerminalKind};
use alloc::{collections::BTreeSet, string::String};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExecutionReplay {
    pub cursor: i64,
    pub admitted: bool,
    pub started: bool,
    pub attempt: Option<String>,
    pub effects: BTreeSet<String>,
    pub planned: u64,
    pub terminal: Option<TerminalKind>,
}

pub enum ExecutionEvent {
    Admitted,
    Started,
    AttemptStarted(String),
    AttemptSettled(String),
    Planned(u64),
    EffectStarted { id: String, nonexecution: bool },
    EffectSettled(String),
    EffectUncertain(String),
    Recovered,
    Terminal(TerminalKind),
}

impl ExecutionReplay {
    pub fn validate(&self)->Result<(),Fault> {
        if self.attempt.as_ref().is_some_and(|id|id.is_empty() || id.len()>crate::MAX_REPLAY_ID_BYTES)
            || self.effects.iter().any(|id|id.is_empty() || id.len()>crate::MAX_REPLAY_ID_BYTES) {
            return Err(Fault("invalid hydrated execution state"));
        }
        Ok(())
    }
    pub fn unresolved(&self) -> bool {
        self.attempt.is_some() || !self.effects.is_empty() || self.planned != 0
    }

    pub fn apply(&mut self, seq: i64, event: ExecutionEvent) -> Result<(), Fault> {
        if seq <= self.cursor { return Ok(()); }
        match event {
            ExecutionEvent::Admitted => {
                self.admitted = true;
            }
            ExecutionEvent::Started => {
                self.started = true;
            }
            ExecutionEvent::AttemptStarted(id) => {
                if id.is_empty() || id.len() > crate::MAX_REPLAY_ID_BYTES {
                    return Err(Fault("invalid replay model attempt"));
                }
                self.attempt = Some(id);
            }
            ExecutionEvent::AttemptSettled(id) => {
                if self.attempt.as_ref() == Some(&id) { self.attempt = None; }
            }
            ExecutionEvent::Planned(count) => {
                self.planned = self.planned.checked_add(count).ok_or(Fault("replay plan overflow"))?;
            }
            ExecutionEvent::EffectStarted { id, nonexecution: _ } => {
                if id.is_empty() || id.len() > crate::MAX_REPLAY_ID_BYTES {
                    return Err(Fault("invalid replay effect intent"));
                }
                self.effects.insert(id);
                self.planned = self.planned.saturating_sub(1);
            }
            ExecutionEvent::EffectSettled(id) => {
                self.effects.remove(&id);
            }
            ExecutionEvent::EffectUncertain(_) => {}
            ExecutionEvent::Recovered => {}
            ExecutionEvent::Terminal(kind) => {
                self.terminal = Some(kind);
            }
        }
        self.cursor = seq;
        Ok(())
    }
}

