use serde::{Deserialize, Serialize};
pub use ox_wire::prompt::{PromptSubmission,PromptOrigin,PromptMode,SenderKind,PromptValidationError};

pub const VERSION: u32 = 1;
pub const CAPABILITIES:&[&str]=&["management_observation","management_actions","agent_lifecycle","graph_observation","sessions","inactive_session_management_v1","writer_leases","submit","cancel","operation_receipts","admission_list_v1","snapshot",
    "committed_subscription","history_pages","reconcile_terminal","artifact_observation","approval_review","safe_boundary_resume","host_info","events_read","host_stop","session_model","submit_modes","manual_compaction","session_fork","peer_mail","native_roles_new_root_v1","native_roles_task_plan_v1","keyed_session_create_v1","resident_lifecycle_v1","resident_quiesce_v1","resident_continuity_v1","resident_export_v1","configurable_delegation_v1","tool_capabilities_v1","remote_inbox_context_v1","remote_management_v1","remote_transport_control_v1","remote_child_descriptor_v1"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResidentMode { Enabled, Paused, Retired }
impl ResidentMode {
    #[must_use]
    pub fn as_str(self) -> &'static str { match self {
        Self::Enabled => "enabled", Self::Paused => "paused", Self::Retired => "retired",
    } }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PeerRef {
    pub session: String,
    pub operation: String,
}
impl PeerRef {
    pub fn validate(&self) -> Result<(), Failure> {
        if [&self.session, &self.operation].iter().all(|s| {
            !s.is_empty() && s.len() <= 128 && s.as_str() != "." && s.as_str() != ".."
                && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        }) { Ok(()) } else { Err(Failure::Invalid) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PeerPolicy {
    pub max_peers: usize,
    pub max_message_bytes: usize,
    pub max_pending_messages: usize,
    pub max_pending_bytes: usize,
    pub max_sent_messages: usize,
    pub max_received_messages: usize,
    pub max_receive_messages: usize,
    pub max_ack_messages: usize,
}
impl Default for PeerPolicy {
    fn default() -> Self {
        Self { max_peers: 8, max_message_bytes: 4096, max_pending_messages: 32,
            max_pending_bytes: 65536, max_sent_messages: 128,
            max_received_messages: 128, max_receive_messages: 16, max_ack_messages: 32 }
    }
}
impl PeerPolicy {
    pub fn validate(&self) -> Result<(), Failure> {
        let counts = [self.max_peers, self.max_message_bytes, self.max_pending_messages,
            self.max_pending_bytes, self.max_sent_messages, self.max_received_messages,
            self.max_receive_messages, self.max_ack_messages];
        let frame = crate::DEFAULT_MAX_FRAME_BYTES;
        let page = self.max_message_bytes.checked_mul(6)
            .and_then(|n| n.checked_add(1024))
            .and_then(|n| n.checked_mul(self.max_receive_messages));
        if counts.iter().any(|n| *n == 0 || i64::try_from(*n).is_err())
            || self.max_peers > frame / 2048 || self.max_ack_messages > frame / 512
            || page.is_none_or(|n| n > frame.saturating_sub(4096))
            || self.max_sent_messages.checked_mul(self.max_message_bytes)
                .is_none_or(|n| i64::try_from(n).is_err())
            || self.max_received_messages.checked_mul(self.max_message_bytes)
                .is_none_or(|n| i64::try_from(n).is_err())
        { Err(Failure::Invalid) } else { Ok(()) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GraphPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_leaf: Option<crate::remote_child::LeafPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<crate::remote_child::Policy>,
    pub max_depth: u32,
    pub max_pending_children: u32,
    pub max_services: u32,
    pub max_retained_children: u32,
    pub sibling_mail: bool,
}
impl Default for GraphPolicy {
    fn default() -> Self {
        Self { remote_leaf: None, remote: None, max_depth: 8, max_pending_children: 16, max_services: 4,
            max_retained_children: 128, sibling_mail: false }
    }
}
impl GraphPolicy {
    pub fn validate(&self) -> Result<(), Failure> {
        if let Some(leaf)=&self.remote_leaf {
            leaf.validate().map_err(|_|Failure::Invalid)?;
            let node=self.remote.as_ref().is_some_and(|p|p.schema.descendant_depth().is_some() && p.ceiling.within(leaf.credit)==Ok(true)
                && !p.allow_local_overlap);
            if (!node && (self.remote.is_some() || self.max_depth!=0 || self.max_pending_children!=0))
                || (node && (self.max_depth!=1 || self.max_pending_children!=1))
                || self.max_services!=0 || self.sibling_mail {return Err(Failure::Invalid);}
        }
        if let Some(remote) = &self.remote {
            remote.validate().map_err(|_| Failure::Invalid)?;
            if serde_json::to_vec(self).map_err(|_|Failure::Invalid)?.len()>4096 {
                return Err(Failure::Invalid);
            }
            if remote.max_children.0 > u64::from(self.max_pending_children)
                || remote.max_children.0 > u64::from(self.max_retained_children)
                || self.max_depth == 0 { return Err(Failure::Invalid); }
        }
        let bound = (crate::DEFAULT_MAX_FRAME_BYTES / 1024) as u64;
        let counts = [self.max_depth, self.max_pending_children, self.max_services,
            self.max_retained_children];
        if self.max_retained_children == 0
            || counts.iter().any(|n| u64::from(*n) > bound)
            || self.max_depth > self.max_retained_children
            || self.max_pending_children > self.max_retained_children
            || self.max_services > self.max_pending_children
        { Err(Failure::Invalid) } else { Ok(()) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum PeerRequest {
    List {},
    Post { id: String, to: PeerRef, text: String },
    Status { id: String },
    Receive { #[serde(default, deserialize_with = "peer_page_limit", skip_serializing_if = "Option::is_none")] limit: Option<u16> },
    Ack { keys: Vec<String> },
}

fn peer_page_limit<'de,D:serde::Deserializer<'de>>(decoder:D)->Result<Option<u16>,D::Error> {
    Option::<serde_json::Number>::deserialize(decoder)?.map(|number| {
        let value=number.as_f64().filter(|n|n.is_finite() && *n>=0.0
            && *n<=u16::MAX as f64 && n.fract()==0.0)
            .ok_or_else(||serde::de::Error::custom("Peer limit must be an unsigned 16-bit integer"))?;
        Ok(value as u16)
    }).transpose()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Writer {
    pub boot: String,
    pub session: String,
    pub generation: u64,
    pub connection: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    pub boot: String,
    pub session: String,
    pub generation: u64,
    pub operation: String,
    pub dispatch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure { Invalid, Busy, Unauthorized, Stale, Storage, Uncertain }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmitMode {
    #[default]
    Prompt,
    Steer,
    FollowUp,
}
impl SubmitMode {
    #[must_use]
    pub fn as_str(self)->&'static str {match self {
        Self::Prompt=>"prompt",Self::Steer=>"steer",Self::FollowUp=>"follow_up",
    }}
    #[must_use]
    pub fn is_prompt(&self)->bool {matches!(self,Self::Prompt)}
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Request { pub version:u32, pub id:String, pub command:Command }

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct PromptImage { pub data:String, pub mime_type:String }

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub enum ChildMailKind { Report, AskParent, Escalate }

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag="kind",rename_all="snake_case")]
pub enum ManagementAction {
    Input { prompt:PromptSubmission, mode:SubmitMode },
    Cancel {},
    CancelQueued { operation:String },
    Resume { execution:String, revision:u64 },
    Close { gate_revision:u64 },
    Approval { execution:String, call:String, approval:String, approve:bool },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelGrantToken(pub String);
impl std::fmt::Debug for ModelGrantToken {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {f.write_str("ModelGrantToken([REDACTED])")}
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageCounts {
    pub total_messages: u64,
    pub user_messages: u64,
    pub assistant_messages: u64,
    pub tool_results: u64,
    pub tool_calls: u64,
}

impl MessageCounts {
    pub fn add(&mut self, role: &str, calls: u64) {
        self.total_messages += 1;
        match role {
            "user" => self.user_messages += 1,
            "assistant" => {
                self.assistant_messages += 1;
                self.tool_calls += calls;
            }
            "toolResult" => self.tool_results += 1,
            _ => {}
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag="type",rename_all="snake_case")]
pub enum Command {
    DelegateModels { writer:Writer },
    DelegatedModelSnapshot { token:ModelGrantToken },
    DelegatedModelSet { token:ModelGrantToken, operation:String, expected:serde_json::Value, provider:String, model:String },
    DelegatedModelOperation { token:ModelGrantToken, operation:String },

    RoleCatalog { writer:Writer },
    RolePreview { writer:Writer, operation:String, text:String, role_id:String, overrides:serde_json::Value },
    ChildRolePreview { writer:Writer, operation:String, role_id:String, task:serde_json::Value },
    SubmitRole { writer:Writer, operation:String, text:String, role:serde_json::Value, overrides:serde_json::Value },
    SubmitPrompt { writer:Writer, prompt:PromptSubmission, mode:SubmitMode },
    SubmitPromptImages { writer:Writer, prompt:PromptSubmission, images:Vec<PromptImage>, #[serde(default)] mode:SubmitMode },
    Hello {},
    StopHost {boot:String},
    GetResident {},
    GetResidentExport {},
    RemoteManage { boot:String, request:crate::remote_management::Management },
    RemoteTransport { boot:String, request:crate::remote_management::Transport },
    RemoteChildManage {boot:String,request:crate::remote_management::ChildManagement},
    PlacementManage {boot:String,request:crate::remote_management::PlacementManagement},
    SubmitRemoteInbox { writer:Writer, operation:String, text:String,
        selection:crate::remote_context::InboxSelection },
    QuiesceHost { boot:String, request_id:String, grace_ms:u64 },
    EnrollResident {boot:String},
    SetResidentMode {boot:String,agent_id:String,expected_revision:u64,mode:ResidentMode},
    GetHostInfo { #[serde(default,skip_serializing_if="std::ops::Not::not")] refresh_models:bool },
    GetEvents {session:String,after:u64},
    SessionCreate { cwd:String },
    SessionCreateKeyed { key:String,request_digest:String,flavor:String,cwd:String,settings:crate::fresh::Settings },
    SessionCreateQuery { key:String,request_digest:String },
    SessionList { after:Option<String>, limit:u16 },
    GetManagement { session:String, #[serde(default,skip_serializing_if="Option::is_none")] cursor:Option<String>,
        #[serde(default,skip_serializing_if="Option::is_none")] approvals_only:Option<bool> },
    Manage { writer:Writer, expected_revision:i64, expected_operation:Option<String>, action:ManagementAction },
    Attach { session:String },
    Detach { session:String },
    AcquireWriter { session:String, ttl_ms:u64 },
    RenewWriter { writer:Writer, ttl_ms:u64 },
    ReleaseWriter { writer:Writer },
    Submit { writer:Writer, operation:String, text:String,
        #[serde(default,skip_serializing_if="SubmitMode::is_prompt")] mode:SubmitMode },
    LinkPeers { left:Writer, left_operation:String, right:Writer, right_operation:String,
        linked:bool, expected_revision:u64 },
    Peer { writer:Writer, operation:String, request:PeerRequest },
    SetSessionModel { writer:Writer, session:String, model:String, thinking:String,
        #[serde(default,skip_serializing_if="Option::is_none")] provider:Option<String> },
    Compact { writer:Writer, session:String,
        #[serde(default,skip_serializing_if="Option::is_none")] instructions:Option<String> },
    Fork { writer:Writer, session:String, at:String, #[serde(default)] before:bool },
    CloneSession { writer:Writer, session:String, target:String,
        #[serde(default,skip_serializing_if="Option::is_none")] at:Option<String>,
        #[serde(default,rename="shareCache",skip_serializing_if="Option::is_none")] share_cache:Option<bool>,
        #[serde(default)] before:bool },
    ImportSession { writer:Writer, target:String, input_path:String, cwd:Option<String> },
    SetEntryLabel { writer:Writer, session:String, entry:String, label:String },
    NavigateSummary { writer:Writer, session:String, at:String },
    StartCompaction { writer:Writer, session:String,
        #[serde(default,skip_serializing_if="Option::is_none")] instructions:Option<String> },
    StartSideQuestion { writer:Writer, operation:String, question:String },
    GetSideQuestion { session:String, operation:String },
    SetCacheWarming { writer:Writer, mode:String, #[serde(default,rename="untilMs")] until_ms:Option<u64> },
    GetCompaction { session:String, compaction:String },
    AbortCompaction { writer:Writer, session:String, compaction:String },
    GetQuestion { session:String, execution:String, call:String },
    ReplyQuestion { writer:Writer, execution:String, call:String, request:String, response:String },
    RewindSession { writer:Writer, session:String, #[serde(default)] turn:Option<usize> },
    SetSessionName { writer:Writer, session:String, name:String },
    GetSessionSettings { session:String },
    SetSessionSettings { writer:Writer, session:String,
        #[serde(default,skip_serializing_if="Option::is_none")] auto_retry:Option<bool>,
        #[serde(default,skip_serializing_if="Option::is_none")] auto_compact:Option<bool> },
    ListOperations { session:String, #[serde(default)] after:Option<String>, limit:u16 },
    GetQueue { session:String },
    ClearQueue { writer:Writer },
    SubmitQueued { writer:Writer },
    SetQueueMode { writer:Writer, queue:String, mode:String },
    GetResources { session:String },
    SetProjectTrust { writer:Writer, choice:String },
    GetAuthPolicy { session:String },
    GetDelegationPolicy { session:String },
    SetDelegationPolicy { writer:Writer, session:String, policy:crate::delegation::Policy },
    GetToolCapabilities { session:String,
        #[serde(default,skip_serializing_if="Option::is_none")] operation:Option<String> },
    GetModelDefaults { session:String },
    SetModelDefaults { writer:Writer, change:serde_json::Value },
    SelectSessionModel { writer:Writer, session:String, provider:String, model:String },
    UserChildSpawn { writer:Writer, parent_operation:String, key:String, task:serde_json::Value },
    UserChildSend { writer:Writer, child:String, operation:String, text:String },
    UserChildList { writer:Writer, #[serde(default,skip_serializing_if="Option::is_none")] cursor:Option<String> },
    ChildMailPost { writer:Writer, kind:ChildMailKind, message_id:String, text:String },
    ChildMailRead { writer:Writer, after:u64, limit:u16 },
    RenameInactiveSession { writer:Writer, session:String, name:String },
    ArchiveInactiveSession { writer:Writer, session:String },
    UserChildRead { writer:Writer, child:String, #[serde(default,skip_serializing_if="Option::is_none")] cursor:Option<String> },
    UserChildRoleEvidence { writer:Writer, child:String },
    UserChildGate { writer:Writer, child:String, open:bool, expected_revision:u64 },
    UserChildCancel { writer:Writer, child:String, operation:String },
    SetSessionTransport { writer:Writer, transport:Option<String>, http_idle_timeout_ms:Option<u64> },
    SubmitBash { writer:Writer, operation:String, command:String, exclude_from_context:bool },
    CancelHumanBash { writer:Writer, operation:String },
    SetAuthPolicy { writer:Writer, account_policy:Option<serde_json::Value>, dispatch_policy:Option<String>, #[serde(default)] pin_current:bool },
    Cancel { writer:Writer, operation:String },
    StopAgent { writer:Writer },
    SetAgentOpen { writer:Writer, open:bool, expected_revision:u64 },
    GetGraph { session:String, operation:String, after:i64, limit:u16 },
    ReconcileTerminal { writer:Writer, operation:String },
    ResumeOperation {writer:Writer,operation:String,execution:String,revision:u64},
    GetOperation { session:String, operation:String, #[serde(default,skip_serializing_if="std::ops::Not::not")] include_completion_message:bool },
    GetArtifacts { session:String, operation:String, call:String },
    GetApproval { session:String, execution:String, call:String },
    ReplyApproval { writer:Writer, execution:String, call:String, approval:String, approve:bool },
    GetSnapshot { session:String, #[serde(default)] counts:bool },
    GetSessionUsage { session:String, #[serde(default,skip_serializing_if="Option::is_none")] after:Option<i64> },
    GetHistory { session:String, revision:i64, after:i64, limit:u16, #[serde(default, skip_serializing_if="Option::is_none")] offset:Option<u64>,
        #[serde(default,skip_serializing_if="std::ops::Not::not")] lz4:bool },
    Subscribe { session:String, after:u64 },
}
impl Request {
    pub fn decode(raw:&str)->Result<Self,Failure> {
        let request:Self=serde_json::from_str(raw).map_err(|_|Failure::Invalid)?;
        if matches!(&request.command, Command::RemoteManage {..}|Command::RemoteTransport {..}|Command::RemoteChildManage {..}|Command::PlacementManage {..}|Command::SubmitRemoteInbox {..}) {
            return crate::remote::decode_request::<Self>(raw.as_bytes())
                .map_err(|_|Failure::Invalid)
                .and_then(|strict| {
                    if strict.id.is_empty() || strict.id.len()>128 {Err(Failure::Invalid)}
                    else {Ok(strict)}
                });
        }
        if request.id.is_empty() || request.id.len()>128 { return Err(Failure::Invalid); }
        Ok(request)
    }
}

