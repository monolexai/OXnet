use crate::{remote::{self,DecimalU64,EndpointRef,GrantBinding,HostBinding,ValidationError,WorkRef},
    remote_child::{Contract,Credit,CreditTicket,Model,Placement,Preview}};
use serde::{Deserialize,Serialize};

pub const MAX_PROMPT:usize=64*1024;
pub const MAX_RESULT:usize=64*1024;

pub fn fresh_context_digest()->String {
    remote::hash_contract(b"ox.remote.child-context.v1",&"fresh").expect("fixed scalar encodes")
}
pub fn no_role_digest()->String {
    use sha2::{Digest,Sha256};
    format!("sha256:{:x}",Sha256::digest(b"null"))
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Proposal {pub contract:Contract,pub prompt:String,
    #[serde(default,skip_serializing_if="Option::is_none")] pub whole:Option<DecimalU64>}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct PromptPart {pub after:DecimalU64,pub text:String}
impl Proposal {
    pub fn validate(&self)->Result<(),ValidationError> {
        self.contract.validate()?;
        if self.prompt.len()>MAX_PROMPT
            || remote::payload_digest(&self.prompt)!=self.contract.prompt_digest {
            return Err(ValidationError::InvalidContent);
        }
        if self.contract.http_requests.is_none() && self.contract.schema.account().is_none() {return Err(ValidationError::InvalidQuota);}
        Ok(())
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub enum GrantSchema {
    #[serde(rename="ox.remote.child-grant.v1")] V1,
    #[serde(rename="ox.remote.child-grant.v2")] V2(crate::remote_child::DescendantPolicy),
    #[serde(rename="ox.remote.child-grant.v3")] V3(ContinuousGrant),
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct ContinuousGrant {pub hosts:crate::remote_child_scope::HostScope,pub max_remote_depth:DecimalU64}
impl GrantSchema {
    pub fn descendant_depth(&self)->Option<u64>{match self {
        Self::V1=>None,Self::V2(p)=>Some(p.max_remote_depth.0),Self::V3(p)=>(p.max_remote_depth.0>1).then_some(p.max_remote_depth.0),
    }}
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Grant {
    pub schema:GrantSchema,
    pub binding:GrantBinding,
    pub source:EndpointRef,
    pub placement:Placement,
    pub model:Model,
    pub role_digest:String,
    pub tool_contract_digest:String,
    pub tools:Vec<String>,
    pub ceiling:Credit,
    pub http_requests:DecimalU64,
    pub max_children:DecimalU64,
    pub created_at_ms:DecimalU64,
    pub expires_at_ms:DecimalU64,
}
impl Grant {
    pub fn validate(&self)->Result<(),ValidationError> {
        self.source.validate()?;self.placement.validate()?;
        self.model.validate()?;self.ceiling.validate()?;
        if let GrantSchema::V3(scope)=&self.schema {
            scope.hosts.validate()?;
            if !(1..=crate::remote_child::MAX_DESCENDANT_DEPTH).contains(&scope.max_remote_depth.0){return Err(ValidationError::InvalidScope);}
        }
        if matches!(self.schema,GrantSchema::V2(p) if !(2..=crate::remote_child::MAX_DESCENDANT_DEPTH).contains(&p.max_remote_depth.0)){
            return Err(ValidationError::InvalidScope);
        }
        crate::remote_child::require_tools(&self.tools,&[&self.tools],&[])?;
        if self.source.account_subject!=self.placement.target.account_subject {
            return Err(ValidationError::InvalidScope);
        }
        let duration=self.expires_at_ms.0.checked_sub(self.created_at_ms.0).ok_or(ValidationError::InvalidExpiry)?;
        if duration>remote::MAX_GRANT_LIFETIME_MS || self.expires_at_ms.0>i64::MAX as u64 {
            return Err(ValidationError::InvalidExpiry);
        }
        Ok(())
    }
    pub fn authorize(&self,proposal:&Proposal,now:u64)->Result<(),ValidationError> {
        self.validate()?;proposal.validate()?;
        let c=&proposal.contract;
        let source_matches=match (&self.schema,c.schema.hosts()) {
            (GrantSchema::V3(scope),Some(hosts)) if &scope.hosts==hosts => {
                if c.schema.descendants().is_some_and(|d|d.max_remote_depth>scope.max_remote_depth){return Err(ValidationError::InvalidScope);}
                crate::remote_child_scope::advances(&self.source,&c.parent.endpoint)
            },
            (GrantSchema::V3(_),_)|(_,Some(_))=>return Err(ValidationError::InvalidScope),
            _=>c.parent.endpoint==self.source,
        };
        match (&self.schema,c.schema.descendants()) {
            (GrantSchema::V1,Some(_))=>return Err(ValidationError::InvalidScope),
            (GrantSchema::V2(p),Some(d)) if d.max_remote_depth>p.max_remote_depth=>return Err(ValidationError::InvalidScope),
            _=>{},
        }
        if now<self.created_at_ms.0 || now>=self.expires_at_ms.0 {return Err(ValidationError::InvalidExpiry);}
        if c.receiver_grant!=self.binding || !source_matches || c.placement!=self.placement
            || c.model!=self.model || c.role_digest!=self.role_digest
            || c.credit.within(self.ceiling)!=Ok(true) {
            return Err(ValidationError::InvalidScope);
        }
        crate::remote_child::require_tools(&c.tools,&[&self.tools],&c.approval_exclusions)
    }
    pub fn target_matches(&self,target:&HostBinding)->bool {
        match &self.schema {
            GrantSchema::V3(scope)=>scope.hosts.target(&self.placement.target,target),
            _=>self.placement.target==target.endpoint,
        }
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum PreviewSchema {#[serde(rename="ox.remote.child-preview-receipt.v1")] V1}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct PreviewReceipt {
    pub schema:PreviewSchema,
    pub preview:Preview,
    pub target:HostBinding,
    pub store_incarnation:String,
    pub child_namespace:String,
    pub observed_at_ms:DecimalU64,
    pub expires_at_ms:DecimalU64,
}
impl PreviewReceipt {
    pub fn validate_for(&self,contract:&Contract)->Result<(),ValidationError> {
        self.preview.validate_for(contract)?;self.target.validate()?;
        let span=self.expires_at_ms.0.checked_sub(self.observed_at_ms.0).ok_or(ValidationError::InvalidExpiry)?;
        if span>30_000 || self.expires_at_ms.0>i64::MAX as u64 || !contract.target_matches(&self.target) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn digest_for(&self,contract:&Contract)->Result<String,ValidationError> {
        self.validate_for(contract)?;remote::hash_contract(b"ox.remote.child-preview-receipt.v1",self)
    }
}

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Submit {pub proposal:Proposal,pub ticket:CreditTicket,pub preview:PreviewReceipt,pub preview_digest:String}
impl Submit {
    pub fn validate(&self)->Result<(),ValidationError> {
        self.proposal.validate()?;self.ticket.validate_for(&self.proposal.contract)?;
        if self.preview.digest_for(&self.proposal.contract)?!=self.preview_digest {return Err(ValidationError::InvalidDigest);}
        Ok(())
    }
    pub fn digest(&self)->Result<String,ValidationError> {
        self.validate()?;remote::hash_contract(b"ox.remote.child-submit.v1",self)
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum AcceptanceSchema {#[serde(rename="ox.remote.child-accepted.v1")] V1}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct Acceptance {
    pub schema:AcceptanceSchema,
    pub child_id:String,
    pub contract_digest:String,
    pub preview_digest:String,
    pub target:HostBinding,
    pub target_work:WorkRef,
    pub effective_config_digest:String,
    pub accepted_at_ms:DecimalU64,
}
impl Acceptance {
    pub fn validate_for(&self,submit:&Submit)->Result<(),ValidationError> {
        submit.validate()?;self.target.validate()?;self.target_work.validate()?;
        let contract=&submit.proposal.contract;
        if self.child_id!=contract.child_id || self.contract_digest!=contract.digest()?
            || self.preview_digest!=submit.preview_digest || self.target!=submit.preview.target
            || self.target_work.endpoint!=self.target.endpoint
            || (contract.schema.account().is_none()
                && (self.effective_config_digest!=submit.preview.preview.effective_config_digest
                    || self.accepted_at_ms.0<submit.preview.observed_at_ms.0 || self.accepted_at_ms.0>=submit.preview.expires_at_ms.0)) {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn digest_for(&self,submit:&Submit)->Result<String,ValidationError> {
        self.validate_for(submit)?;remote::hash_contract(b"ox.remote.child-accepted.v1",self)
    }
}

#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub enum Terminal {Succeeded,Failed,Cancelled}
#[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
pub enum ResultSchema {#[serde(rename="ox.remote.child-result.v1")] V1}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(tag="kind",rename_all="snake_case")]
pub enum Execution {NotStarted,Native {execution_id:String}}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
pub struct ChildResult {
    pub schema:ResultSchema,
    pub child_id:String,
    pub acceptance_digest:String,
    pub target_execution:Execution,
    pub terminal:Terminal,
    pub final_usage:Credit,
    pub http_requests:DecimalU64,
    pub history_upper_bound:DecimalU64,
    pub result_revision:DecimalU64,
    pub unsettled_effects:DecimalU64,
    pub text:String,
    pub text_digest:String,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub model:Option<String>,
}
impl ChildResult {
    pub fn validate_for(&self,submit:&Submit,acceptance:&Acceptance)->Result<(),ValidationError> {
        let contract=&submit.proposal.contract;
        match &self.target_execution {
            Execution::Native{execution_id} if !remote::native_work_id(execution_id) =>
                return Err(ValidationError::InvalidIdentity),
            _=>{},
        }
        acceptance.validate_for(submit)?;
        if self.child_id!=contract.child_id
            || (contract.schema.account().is_none() && self.final_usage.within(contract.credit)!=Ok(true))
            || self.history_upper_bound.0>i64::MAX as u64
            || self.result_revision.0>i64::MAX as u64 || self.unsettled_effects.0!=0
            || self.text.len()>MAX_RESULT {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }
    pub fn digest_for(&self,submit:&Submit,acceptance:&Acceptance)->Result<String,ValidationError> {
        self.validate_for(submit,acceptance)?;remote::hash_contract(b"ox.remote.child-result.v1",self)
    }
}

