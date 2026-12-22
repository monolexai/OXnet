use alloc::{
    collections::{BTreeSet, VecDeque},
    string::{String, ToString},
    vec::Vec,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fault(pub &'static str);
impl core::fmt::Display for Fault {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.0)
    }
}
impl core::error::Error for Fault {}

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    RecordIntent(String),
    Execute(String),
    RecordNonexecution(String),
    Finished,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Ready,
    RecordingIntent,
    Executing,
    RecordingNonexecution,
    RecordingResult,
    Uncertain,
}

pub struct ToolCycle {
    pending: VecDeque<String>,
    phase: Phase,
    cancelled: bool,
}
impl ToolCycle {
    pub fn is_finished(&self) -> bool {
        self.phase == Phase::Ready && self.pending.is_empty()
    }
    pub fn new(ids: Vec<String>) -> Result<Self, Fault> {
        let mut seen = BTreeSet::new();
        if ids
            .iter()
            .any(|id| id.is_empty() || id.len()>crate::MAX_REPLAY_ID_BYTES || !seen.insert(id.as_str()))
        {
            return Err(Fault("tool plan identities must be bounded, nonempty and unique"));
        }
        Ok(Self {
            pending: ids.into(),
            phase: Phase::Ready,
            cancelled: false,
        })
    }
    fn expect(&self, id: &str, phase: Phase) -> Result<(), Fault> {
        if self.phase != phase || self.pending.front().map(String::as_str) != Some(id) {
            return Err(Fault(
                "tool event does not match the current identity and phase",
            ));
        }
        Ok(())
    }
    pub fn next(&mut self, cancelled: bool) -> Result<Decision, Fault> {
        self.next_with_denial(cancelled,false)
    }
    pub fn next_with_denial(&mut self,cancelled:bool,denied:bool)->Result<Decision,Fault> {
        if self.phase != Phase::Ready {
            return Err(Fault("tool cycle is awaiting an outcome or commit"));
        }
        self.cancelled |= cancelled;
        let Some(id) = self.pending.front().cloned() else {
            return Ok(Decision::Finished);
        };
        if self.cancelled || denied {
            self.phase = Phase::RecordingNonexecution;
            Ok(Decision::RecordNonexecution(id))
        } else {
            self.phase = Phase::RecordingIntent;
            Ok(Decision::RecordIntent(id))
        }
    }
    pub fn intent_committed(&mut self, id: &str) -> Result<Decision, Fault> {
        self.expect(id, Phase::RecordingIntent)?;
        self.phase = Phase::Executing;
        Ok(Decision::Execute(id.to_string()))
    }
    pub fn intent_refused(&mut self,id:&str,cancelled:bool)->Result<Decision,Fault> {
        self.expect(id,Phase::RecordingIntent)?;
        self.cancelled |= cancelled;
        self.phase=Phase::RecordingNonexecution;
        Ok(Decision::RecordNonexecution(id.to_string()))
    }
    pub fn outcome_observed(&mut self, id: &str, uncertain: bool) -> Result<(), Fault> {
        self.expect(id, Phase::Executing)?;
        self.phase = if uncertain {
            Phase::Uncertain
        } else {
            Phase::RecordingResult
        };
        Ok(())
    }
    pub fn result_committed(&mut self, id: &str) -> Result<(), Fault> {
        if !matches!(
            self.phase,
            Phase::RecordingResult | Phase::RecordingNonexecution
        ) || self.pending.front().map(String::as_str) != Some(id)
        {
            return Err(Fault("tool result commit is not expected"));
        }
        self.pending.pop_front();
        self.phase = Phase::Ready;
        Ok(())
    }
}

