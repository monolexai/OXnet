use crate::remote_admin::{ContinuationRequest, OperationRef};
use crate::{
    host::Writer,
    remote::{DecimalU64, EndpointRef, GrantSpec, MessageIntent, TargetScope},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Transport {
    Observe {},
    Open { request_id: String, endpoint: EndpointRef },
    CloseLink { peer: String },
    Renew { request_id: String, expected_generation: String },
    OpenPair { plan: crate::remote_pair::PairPlan, side: crate::remote_pair::PairSide },
    QueryOriginal { original: crate::remote_broker::OriginalOperationRef },
    TakeQuery { request_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Machine {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_name: Option<String>,
    pub endpoint: EndpointRef,
}

#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(tag="action",rename_all="snake_case")]
pub enum ChildManagement {
    Describe {},
    SetCatalog {expected_revision:crate::remote::DecimalU64,policy:Option<crate::remote_child::Policy>},
    Workspace {path:String},
    Grants {},
    PutGrant {grant:crate::remote_child_execution::Grant,workspace:String,thinking:String,system_prompt:String,proof_hash:String},
    RevokeGrant {grant_id:String,revision:crate::remote::DecimalU64},
}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(tag="action",rename_all="snake_case")]
pub enum PlacementManagement {
    BootRequest{operation_id:String},
    AcceptBoot{command:crate::remote_placement::Command,receipt:crate::remote_placement::SignedReceipt},
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Management {
    Observe {},
    RegisterEndpoint {
        endpoint: EndpointRef,
        expected_revision: DecimalU64,
        enabled: bool,
    },
    Machines {
        machines: Vec<Machine>,
    },
    BindConversation {
        conversation_id: String,
        source: EndpointRef,
        target: EndpointRef,
        target_scope: TargetScope,
        expected_revision: DecimalU64,
    },
    PutGrant {
        spec: GrantSpec,
        proof_hash: String,
        expected_revision: DecimalU64,
    },
    RevokeGrant {
        grant_id: String,
        expected_revision: DecimalU64,
        withdraw_pending: bool,
    },
    QueueMessage {
        writer: Writer,
        intent: MessageIntent,
    },
    Outbox {
        limit: u16,
    },
    Inbox {
        target_scope: TargetScope,
        limit: u16,
    },
    IssueContinuations {
        requests: Vec<ContinuationRequest>,
    },
    GetContinuation {
        authorization_id: String,
        original_intent_digest: String,
    },
    QueryDecision {
        intent: MessageIntent,
    },
    AcknowledgeTerminal {
        operation: OperationRef,
    },
    PlanCompaction {
        operations: Vec<OperationRef>,
        retention_ms: DecimalU64,
    },
    ApplyCompaction {
        plan: serde_json::Value,
    },
    DispatchKnowledge { operation: OperationRef },
    SourceArchives { limit: u16, #[serde(default)] after: Option<OperationRef> },
    PlanSourceExpiry { operations: Vec<OperationRef>, retention_ms: DecimalU64 },
    PlanSourcePayloadCompaction { operations: Vec<OperationRef>, retention_ms: DecimalU64 },
    ApplySourceMaintenance { plan: serde_json::Value },
    RetireNamespace {
        endpoint: EndpointRef,
    },
}

