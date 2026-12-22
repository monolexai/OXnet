use crate::{Fault, ToolCycle};
use alloc::string::{String, ToString};
use alloc::vec::Vec;

#[derive(Debug, PartialEq, Eq)]
pub enum ModelDecision {
    BuildContext,
    Sample { step: String, revision: i64 },
    AwaitResponse,
    ProcessResponse,
    RunTools,
    Finalize,
}
#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Context,
    Prepared,
    Sampling,
    Response,
    Tools,
    Finalizing,
}

pub struct ModelCycle {
    phase: Phase,
    step: String,
    revision: i64,
    attempt: Option<String>,
    tools: Option<ToolCycle>,
}
impl Default for ModelCycle {
    fn default() -> Self {
        Self {
            phase: Phase::Context,
            step: String::new(),
            revision: 0,
            attempt: None,
            tools: None,
        }
    }
}
impl ModelCycle {
    pub fn next(&self) -> ModelDecision {
        match self.phase {
            Phase::Context => ModelDecision::BuildContext,
            Phase::Prepared => ModelDecision::Sample {
                step: self.step.clone(),
                revision: self.revision,
            },
            Phase::Sampling => ModelDecision::AwaitResponse,
            Phase::Response => ModelDecision::ProcessResponse,
            Phase::Tools => ModelDecision::RunTools,
            Phase::Finalizing => ModelDecision::Finalize,
        }
    }
    pub fn context_ready(&mut self, step: &str, revision: i64) -> Result<(), Fault> {
        if self.phase != Phase::Context || step.is_empty() || step.len()>crate::MAX_REPLAY_ID_BYTES {
            return Err(Fault(
                "model context is not expected or has invalid identity",
            ));
        }
        self.step = step.to_string();
        self.revision = revision;
        self.attempt = None;
        self.phase = Phase::Prepared;
        Ok(())
    }
    pub fn attempt_started(
        &mut self,
        step: &str,
        revision: i64,
        attempt: &str,
    ) -> Result<(), Fault> {
        if self.phase != Phase::Prepared
            || self.step != step
            || self.revision != revision
            || attempt.is_empty()
            || attempt.len()>crate::MAX_REPLAY_ID_BYTES
            || self.attempt.as_deref() == Some(attempt)
        {
            return Err(Fault(
                "model attempt does not match the frozen step and phase",
            ));
        }
        self.attempt = Some(attempt.to_string());
        self.phase = Phase::Sampling;
        Ok(())
    }
    fn acknowledge(&mut self, attempt: &str, next: Phase) -> Result<(), Fault> {
        if self.phase != Phase::Sampling || self.attempt.as_deref() != Some(attempt) {
            return Err(Fault("model result does not match the pending attempt"));
        }
        self.phase = next;
        Ok(())
    }
    pub fn response_recorded(&mut self, attempt: &str) -> Result<(), Fault> {
        self.acknowledge(attempt, Phase::Response)
    }
    pub fn failure_recorded(&mut self, attempt: &str) -> Result<(), Fault> {
        self.acknowledge(attempt, Phase::Prepared)
    }
    pub fn response_processed(&mut self) -> Result<(), Fault> {
        if self.phase != Phase::Tools || !self.tools.as_ref().is_some_and(ToolCycle::is_finished) {
            return Err(Fault("next context requires all tool result commits"));
        }
        self.reset();
        Ok(())
    }
    pub fn begin_tools(&mut self, ids: Vec<String>) -> Result<(), Fault> {
        if self.phase != Phase::Response {
            return Err(Fault("tool batch requires a recorded response and nonempty plan"));
        }
        let tools = ToolCycle::new(ids)?;
        self.tools = Some(tools);
        self.phase = Phase::Tools;
        Ok(())
    }
    pub fn tools_mut(&mut self) -> Result<&mut ToolCycle, Fault> {
        if self.phase != Phase::Tools { return Err(Fault("tool interpreter is not active")); }
        self.tools.as_mut().ok_or(Fault("tool cycle missing"))
    }
    pub fn final_response_ready(&mut self) -> Result<(), Fault> {
        if self.phase != Phase::Response { return Err(Fault("final response is not ready")); }
        self.phase = Phase::Finalizing;
        Ok(())
    }
    pub fn recover_context(&mut self) -> Result<(), Fault> {
        if !matches!(self.phase, Phase::Prepared | Phase::Response) {
            return Err(Fault("cannot recover an unresolved model attempt"));
        }
        self.reset();
        Ok(())
    }
    fn reset(&mut self) {
        self.phase = Phase::Context;
        self.step.clear();
        self.revision = 0;
        self.attempt = None;
        self.tools = None;
    }
}

