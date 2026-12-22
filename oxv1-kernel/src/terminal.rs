use crate::Fault;
use alloc::string::String;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalKind {
    Completed,
    Failed,
    Cancelled,
    Limited,
    Panicked,
    Uncertain,
    Interrupted,
}
impl TerminalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Limited => "limited",
            Self::Panicked => "panicked",
            Self::Uncertain => "uncertain",
            Self::Interrupted => "interrupted",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalDecision {
    pub cause: TerminalKind,
    pub kind: TerminalKind,
}
impl TerminalDecision {
    pub fn operation_state(self) -> &'static str {
        if self.kind == TerminalKind::Completed { "completed" } else { "stopped" }
    }
    pub fn commit_completion(self) -> bool {
        self.kind == TerminalKind::Completed
    }
}

pub struct TerminalCycle {
    decision: TerminalDecision,
}
impl TerminalCycle {
    pub fn prepare(operation: String, cause: TerminalKind, unresolved: bool) -> Result<Self, Fault> {
        if operation.is_empty() { return Err(Fault("terminal operation identity is empty")); }
        Ok(Self {
            decision: TerminalDecision {
                cause,
                kind: if unresolved { TerminalKind::Uncertain } else { cause },
            },
        })
    }
    pub fn decision(&self) -> TerminalDecision { self.decision }
    pub fn outcome(&self) -> TerminalKind {
        self.decision.kind
    }
}

