#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Sample,
    Cancelled,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Response {
    Complete,
    Tools,
    Truncated { recover: bool },
}
#[derive(Debug, PartialEq, Eq)]
pub enum Retry {
    Disabled,
    Exhausted { attempt: u32 },
    Wait { attempt: u32, delay_ms: u64 },
}

#[derive(Default)]
pub struct RetryState {
    attempt: u32,
}
impl RetryState {
    pub fn next(&mut self, enabled: bool, max: u32, base_ms: u64) -> Retry {
        if !enabled {
            return Retry::Disabled;
        }
        if self.attempt >= max {
            return Retry::Exhausted {
                attempt: self.attempt,
            };
        }
        let multiplier = 1u64.checked_shl(self.attempt).unwrap_or(u64::MAX);
        self.wait(base_ms.saturating_mul(multiplier))
    }
    pub fn wait(&mut self, delay_ms: u64) -> Retry {
        self.attempt = self.attempt.saturating_add(1);
        Retry::Wait { attempt: self.attempt, delay_ms }
    }
    pub fn reset(&mut self) -> u32 {
        core::mem::take(&mut self.attempt)
    }
}

pub struct LoopPolicy {
    recovery_used: bool,
    pub retry: RetryState,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct PolicySnapshot {pub recovery_used:bool,pub retry_attempt:u32}
impl LoopPolicy {
    pub fn snapshot(&self)->PolicySnapshot {PolicySnapshot {recovery_used:self.recovery_used,retry_attempt:self.retry.attempt}}
    pub fn restore(saved:PolicySnapshot)->Self {
        Self {recovery_used:saved.recovery_used,retry:RetryState {attempt:saved.retry_attempt}}
    }
    pub fn new() -> Self {
        Self {
            recovery_used: false,
            retry: RetryState::default(),
        }
    }
    pub fn next(&self, cancelled: bool) -> Next {
        if cancelled {
            Next::Cancelled
        } else {
            Next::Sample
        }
    }
    pub fn response_received(&mut self) -> u32 {
        self.retry.reset()
    }
    pub fn recover_overflow(&mut self, enabled: bool) -> bool {
        if !enabled || self.recovery_used {
            return false;
        }
        self.recovery_used = true;
        true
    }
    pub fn route_response(&mut self, truncated: bool, has_tools: bool, compact: bool) -> Response {
        if truncated {
            Response::Truncated {
                recover: self.recover_overflow(compact),
            }
        } else if has_tools {
            Response::Tools
        } else {
            Response::Complete
        }
    }
}

