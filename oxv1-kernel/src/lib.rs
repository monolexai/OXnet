#![forbid(unsafe_code)]
#![no_std]
extern crate alloc;
pub const CONTINUATION_POLICY_VERSION: u32 = 1;
pub const MAX_REPLAY_ID_BYTES:usize=1024;
mod model;
mod policy;
mod tools;
mod terminal;
mod replay;
mod approval;
mod adoption;
mod residency;
pub use adoption::{AdoptionEvidence,AdoptionRefusal};
pub use residency::{ResidentMode, ResidentModeParseError, ResidentTransitionRefusal};
pub use approval::{ApprovalBinding,ApprovalCycle,ApprovalVerdict};
pub use replay::{ExecutionEvent, ExecutionReplay};
pub use terminal::{TerminalCycle, TerminalDecision, TerminalKind};
pub use model::{ModelCycle, ModelDecision};
pub use policy::{LoopPolicy, PolicySnapshot, Next, Response, Retry, RetryState};
pub use tools::{Decision as ToolDecision, Fault, ToolCycle};
