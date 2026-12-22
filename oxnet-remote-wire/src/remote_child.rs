use crate::remote::{self, DecimalU64, EndpointRef, GrantBinding, ValidationError, WorkRef};
use serde::{Deserialize, Serialize};

pub const MAX_TOOLS: usize = 64;
pub const MAX_REMOTE_DEPTH: u64 = 1;
pub const MAX_DESCENDANT_DEPTH:u64=4;
pub const MAX_CONTRACT_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    pub schema: PolicySchema,
    pub ceiling: Credit,
    pub http_requests: DecimalU64,
    pub max_children: DecimalU64,
    pub targets: Vec<EndpointRef>,
    #[serde(default, skip_serializing_if = "disabled")]
    pub allow_local_overlap: bool,
    #[serde(default,skip_serializing_if="Vec::is_empty")]
    pub destinations:Vec<Destination>,
}
fn disabled(value: &bool) -> bool { !*value }
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Destination {
    pub name:String,
    pub placement:Placement,
    pub grant:GrantBinding,
    pub model:Model,
    pub tools:Vec<String>,
    pub role_digest:String,
    pub tool_contract_digest:String,
    pub max_credit:Credit,
    pub http_requests:DecimalU64,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub target_host_boot:Option<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub target_placement_epoch:Option<DecimalU64>,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Selection {pub destination:String,pub credit:Credit,pub http_requests:DecimalU64}
impl Selection {
    pub fn validate(&self)->Result<(),ValidationError> {
        text(&self.destination,64)?;self.credit.validate()?;
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicySchema {
    #[serde(rename = "ox.remote.child-policy.v1")] V1,
    #[serde(rename = "ox.remote.child-policy.v2")] V2(DescendantPolicy),
    #[serde(rename = "ox.remote.child-policy.v3")] V3(DescendantPolicy),
}
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub struct DescendantPolicy {pub max_remote_depth:DecimalU64}
impl PolicySchema {
    pub fn descendant_depth(&self)->Option<u64>{match self {Self::V1=>None,Self::V2(p)=>Some(p.max_remote_depth.0),Self::V3(p)=>(p.max_remote_depth.0>1).then_some(p.max_remote_depth.0)}}
    pub fn continuous(&self)->bool {matches!(self,Self::V3(_))}
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct LeafPolicy {
    pub child_id:String,
    pub contract_digest:String,
    pub credit:Credit,
    pub http_requests:DecimalU64,
}
impl LeafPolicy {
    pub fn validate(&self)->Result<(),ValidationError> {
        self.credit.validate()
    }
}
impl Policy {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.ceiling.validate()?;
        if matches!(self.schema,PolicySchema::V3(p) if !(1..=MAX_DESCENDANT_DEPTH).contains(&p.max_remote_depth.0)) {return Err(ValidationError::InvalidScope);}
        if self.schema.descendant_depth().is_some_and(|n|!(2..=MAX_DESCENDANT_DEPTH).contains(&n))
            || (self.schema.descendant_depth().is_some() && self.allow_local_overlap){return Err(ValidationError::InvalidScope);}
        if self.targets.len() > 16 {
            return Err(ValidationError::InvalidQuota);
        }
        for (index, target) in self.targets.iter().enumerate() {
            target.validate()?;
            if self.targets[..index].iter().any(|old| old.endpoint_id == target.endpoint_id
                || old.root_store_id == target.root_store_id) { return Err(ValidationError::InvalidScope); }
        }
        if self.destinations.len()>16 {return Err(ValidationError::InvalidQuota);}
        for (index,destination) in self.destinations.iter().enumerate() {
            if destination.target_placement_epoch.is_some_and(|n|n.0>i64::MAX as u64) {
                return Err(ValidationError::InvalidScope);
            }
            text(&destination.name,64)?;destination.placement.validate()?;
            destination.model.validate()?;destination.max_credit.validate()?;tool_set(&destination.tools)?;
            if self.destinations[..index].iter().any(|old|old.name==destination.name)
                || !self.targets.contains(&destination.placement.target)
                || destination.max_credit.within(self.ceiling)!=Ok(true) {return Err(ValidationError::InvalidScope);}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Schema {
    #[serde(rename = "ox.remote.child-contract.v1")] V1,
    #[serde(rename = "ox.remote.child-contract.v2")] V2(Box<Descendants>),
    #[serde(rename = "ox.remote.child-contract.v3")] V3(Box<ContinuousContract>),
    #[serde(rename = "ox.remote.child-contract.account.v1")] Account(AccountContract),
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct AccountContract {
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub cwd:Option<String>,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct ContinuousContract {
    pub hosts:crate::remote_child_scope::HostScope,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub descendants:Option<Descendants>,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Hop {
    pub child_id:String,pub contract_digest:String,pub parent:WorkRef,pub parent_execution:String,
    pub target_work:WorkRef,pub credit:Credit,pub http_requests:DecimalU64,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Descendants {
    pub origin:WorkRef,pub origin_execution:String,pub max_remote_depth:DecimalU64,pub ancestry:Vec<Hop>,
}
impl Schema {
    pub fn descendants(&self)->Option<&Descendants>{match self{Self::V1|Self::Account(_)=>None,Self::V2(value)=>Some(value),Self::V3(value)=>value.descendants.as_ref()}}
    pub fn account(&self)->Option<&AccountContract>{match self{Self::Account(value)=>Some(value),_=>None}}
    pub fn follows_registration(&self)->bool{matches!(self,Self::V3(_)|Self::Account(_))}
    pub fn hosts(&self)->Option<&crate::remote_child_scope::HostScope>{match self{Self::V3(v)=>Some(&v.hosts),_=>None}}
    pub fn unscoped(&self)->Self{self.descendants().cloned().map(|d|Self::V2(Box::new(d))).unwrap_or(Self::V1)}
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Executor { InProcess, Subprocess }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cancellation { ContinueBounded }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultSchema { #[serde(rename = "ox.remote.child-result.v1")] V1 }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TicketSchema { #[serde(rename = "ox.remote.child-credit.v1")] V1 }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PreviewSchema { #[serde(rename = "ox.remote.child-preview.v1")] V1 }

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credit {
    pub input_bytes: DecimalU64,
    pub context_bytes: DecimalU64,
    pub turns: DecimalU64,
    pub tool_calls: DecimalU64,
    pub output_bytes: DecimalU64,
    pub active_ms: DecimalU64,
}
impl Credit {
    fn values(self) -> [u64; 6] {
        [self.input_bytes.0, self.context_bytes.0, self.turns.0, self.tool_calls.0,
            self.output_bytes.0, self.active_ms.0]
    }
    fn from_values(v: [u64; 6]) -> Self {
        Self { input_bytes: v[0].into(), context_bytes: v[1].into(), turns: v[2].into(),
            tool_calls: v[3].into(), output_bytes: v[4].into(), active_ms: v[5].into() }
    }
    pub fn validate(self) -> Result<(), ValidationError> {
        if self.values().iter().any(|n| *n > i64::MAX as u64) {
            return Err(ValidationError::InvalidQuota);
        }
        Ok(())
    }
    pub fn within(self, ceiling: Self) -> Result<bool, ValidationError> {
        self.validate()?; ceiling.validate()?;
        Ok(self.turns.0 <= ceiling.turns.0 && self.tool_calls.0 <= ceiling.tool_calls.0)
    }
    pub fn checked_add(self, other: Self) -> Result<Self, ValidationError> {
        self.validate()?; other.validate()?;
        let mut sum = [0; 6];
        for (index, (a, b)) in self.values().into_iter().zip(other.values()).enumerate() {
            sum[index] = a.checked_add(b).filter(|n| *n <= i64::MAX as u64).ok_or(ValidationError::InvalidQuota)?;
        }
        Ok(Self::from_values(sum))
    }
    pub fn remaining(self, held: Self, spent: Self) -> Result<Self, ValidationError> {
        self.validate()?;
        let allocated = held.checked_add(spent)?;
        let left = |cap: DecimalU64, used: DecimalU64| cap.0.checked_sub(used.0).ok_or(ValidationError::InvalidQuota);
        Ok(Self {
            input_bytes: self.input_bytes.0.saturating_sub(allocated.input_bytes.0).into(),
            context_bytes: self.context_bytes.0.saturating_sub(allocated.context_bytes.0).into(),
            turns: left(self.turns, allocated.turns)?.into(),
            tool_calls: left(self.tool_calls, allocated.tool_calls)?.into(),
            output_bytes: self.output_bytes.0.saturating_sub(allocated.output_bytes.0).into(),
            active_ms: self.active_ms.0.saturating_sub(allocated.active_ms.0).into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Model {
    Cloud { provider: String, model: String, request_profile_digest: String },
    Local { runtime_digest: String, model_digest: String, tokenizer_digest: String,
        weights_digest: String, effect_profile_digest: String },
}
impl Model {
    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::Cloud { provider, model, .. } => {
                text(provider, 128)?; text(model, 256)
            }
            Self::Local { .. } => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placement {
    pub target: EndpointRef,
    pub workspace_binding_digest: String,
    pub artifact_manifest_digest: String,
    pub executor: Executor,
}
impl Placement {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.target.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
    pub schema: Schema,
    pub child_id: String,
    pub reservation_id: String,
    pub parent: WorkRef,
    pub parent_execution: String,
    pub parent_policy_digest: String,
    pub role_digest: String,
    pub tool_contract_digest: String,
    pub tools: Vec<String>,
    pub approval_exclusions: Vec<String>,
    pub placement: Placement,
    pub receiver_grant: GrantBinding,
    pub model: Model,
    pub thinking: String,
    pub prompt_digest: String,
    pub context_manifest_digest: String,
    pub credit: Credit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_requests: Option<DecimalU64>,
    pub remote_depth: DecimalU64,
    pub cancellation: Cancellation,
    pub result_schema: ResultSchema,
}
impl Contract {
    pub fn source_matches(&self,current:&remote::HostBinding)->bool {
        if self.schema.account().is_some(){return crate::remote_child_scope::advances(&self.parent.endpoint,&current.endpoint);}
        self.schema.hosts().map_or(self.parent.endpoint==current.endpoint,|h|h.source(&self.parent.endpoint,current))
    }
    pub fn target_matches(&self,current:&remote::HostBinding)->bool {
        if self.schema.account().is_some(){return crate::remote_child_scope::advances(&self.placement.target,&current.endpoint);}
        self.schema.hosts().map_or(self.placement.target==current.endpoint,|h|h.target(&self.placement.target,current))
    }
    pub fn preview_target_matches(&self,current:&EndpointRef)->bool {
        if self.schema.follows_registration(){crate::remote_child_scope::advances(&self.placement.target,current)}else{self.placement.target==*current}
    }
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(hosts)=self.schema.hosts(){hosts.validate()?;}
        self.parent.validate()?; self.placement.validate()?; self.model.validate()?;
        if !remote::native_work_id(&self.parent_execution) {
            return Err(ValidationError::InvalidIdentity);
        }
        let source = &self.parent.endpoint;
        let target = &self.placement.target;
        if source.account_subject != target.account_subject {
            return Err(ValidationError::InvalidScope);
        }
        match self.schema.descendants(){
            None if self.remote_depth.0!=MAX_REMOTE_DEPTH=>return Err(ValidationError::InvalidScope),
            None=>{},
            Some(d)=>{
                let same_work=|old:&WorkRef,current:&WorkRef|if self.schema.hosts().is_some(){crate::remote_child_scope::same_work(old,current)}else{old==current};
                let same_endpoint=|old:&EndpointRef,current:&EndpointRef|if self.schema.hosts().is_some(){crate::remote_child_scope::advances(old,current)}else{old==current};
                d.origin.validate()?;
                if !remote::native_work_id(&d.origin_execution) || !(2..=MAX_DESCENDANT_DEPTH).contains(&d.max_remote_depth.0)
                    || d.ancestry.len() as u64+1!=self.remote_depth.0 || self.remote_depth>d.max_remote_depth
                    || (self.remote_depth==d.max_remote_depth && self.tools.iter().any(|name|name=="Task"))
                    || d.origin.endpoint.account_subject!=source.account_subject{return Err(ValidationError::InvalidScope);}
                let mut prior:Option<&Hop>=None;
                for (index,hop) in d.ancestry.iter().enumerate(){
                    hop.parent.validate()?;hop.target_work.validate()?;hop.credit.validate()?;
                    if !remote::native_work_id(&hop.parent_execution)
                        || hop.parent.endpoint.account_subject!=source.account_subject
                        || hop.target_work.endpoint.account_subject!=source.account_subject
                        || hop.child_id==self.child_id || d.ancestry[..index].iter().any(|old|old.child_id==hop.child_id)
                        || prior.is_some_and(|p|!same_work(&p.target_work,&hop.parent) || hop.credit.within(p.credit)!=Ok(true))
                        || (index==0 && !same_endpoint(&d.origin.endpoint,&hop.parent.endpoint)){return Err(ValidationError::InvalidScope);}
                    prior=Some(hop);
                }
                if let Some(last)=prior {
                    if !same_work(&last.target_work,&self.parent) || self.credit.within(last.credit)!=Ok(true) {return Err(ValidationError::InvalidScope);}
                }else if !same_endpoint(&d.origin.endpoint,&self.parent.endpoint){return Err(ValidationError::InvalidScope);}
            },
        }
        tool_set(&self.tools)?; tool_set(&self.approval_exclusions)?;
        if self.tools.iter().any(|tool| self.approval_exclusions.contains(tool)) {
            return Err(ValidationError::InvalidScope);
        }
        text(&self.thinking, 64)?;
        self.credit.validate()
    }
    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        remote::hash_contract(if self.schema.descendants().is_some(){b"ox.remote.child-contract.v2"}else{b"ox.remote.child-contract.v1"}, self)
    }
    pub fn from_slice(bytes: &[u8]) -> Result<Self, remote::DecodeError> {
        if bytes.len() > MAX_CONTRACT_BYTES { return Err(remote::DecodeError::TooLarge { limit: MAX_CONTRACT_BYTES }); }
        let value: Self = remote::decode_request(bytes)?;
        value.validate().map_err(remote::DecodeError::InvalidContract)?;
        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditTicket {
    pub schema: TicketSchema,
    pub child_id: String,
    pub reservation_id: String,
    pub parent: WorkRef,
    pub parent_execution: String,
    pub target: EndpointRef,
    pub contract_digest: String,
    pub credit: Credit,
    pub remote_depth: DecimalU64,
}
impl CreditTicket {
    pub fn terms(contract: &Contract) -> Result<Self, ValidationError> {
        Ok(Self { schema: TicketSchema::V1, child_id: contract.child_id.clone(), reservation_id: contract.reservation_id.clone(),
            parent: contract.parent.clone(), parent_execution: contract.parent_execution.clone(),
            target: contract.placement.target.clone(), contract_digest: contract.digest()?,
            credit: contract.credit, remote_depth: contract.remote_depth })
    }
    pub fn validate_for(&self, contract: &Contract) -> Result<(), ValidationError> {
        if self != &Self::terms(contract)? { return Err(ValidationError::InvalidScope); }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Preview {
    pub schema: PreviewSchema,
    pub contract_digest: String,
    pub target: EndpointRef,
    pub effective_config_digest: String,
    pub readiness_digest: String,
}
impl Preview {
    pub fn validate_for(&self, contract: &Contract) -> Result<(), ValidationError> {
        if self.contract_digest != contract.digest()? || !contract.preview_target_matches(&self.target) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn digest_for(&self, contract: &Contract) -> Result<String, ValidationError> {
        self.validate_for(contract)?;
        remote::hash_contract(b"ox.remote.child-preview.v1", self)
    }
}

pub fn require_tools(requested: &[String], ceilings: &[&[String]], excluded: &[String]) -> Result<(), ValidationError> {
    tool_set(requested)?; tool_set(excluded)?;
    if ceilings.is_empty() { return Err(ValidationError::InvalidScope); }
    for ceiling in ceilings { tool_set(ceiling)?; }
    if requested.iter().any(|name| excluded.contains(name) || ceilings.iter().any(|cap| !cap.contains(name))) {
        return Err(ValidationError::InvalidScope);
    }
    Ok(())
}
fn text(value: &str, max: usize) -> Result<(), ValidationError> {
    if value.is_empty() || value.len() > max {
        return Err(ValidationError::InvalidContent);
    }
    Ok(())
}
fn tool_set(names: &[String]) -> Result<(), ValidationError> {
    if names.len() > MAX_TOOLS { return Err(ValidationError::InvalidQuota); }
    for (index, name) in names.iter().enumerate() {
        text(name, 128)?;
        if names[..index].contains(name) { return Err(ValidationError::InvalidScope); }
    }
    Ok(())
}

