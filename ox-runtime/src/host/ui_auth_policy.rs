use crate::Error;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value,json};

#[derive(Clone,Debug,Default,PartialEq,Eq,Serialize,Deserialize)]
#[serde(tag="mode",rename_all="snake_case")]
pub enum AccountPolicy {
    #[default] FollowOwnerSelection,
    PinnedAccount { #[serde(rename="providerId")] provider_id:String,
        #[serde(rename="ownerScope")] owner_scope:String,
        #[serde(rename="accountRef")] account_ref:String },
}
#[derive(Clone,Debug,Default,PartialEq,Eq,Serialize,Deserialize)]
pub struct AuthDispatchPolicyV1 {
    #[serde(default,rename="accountPolicy")] pub account:AccountPolicy,
    #[serde(default,rename="authDispatchPolicy")] pub dispatch:monolex_auth::AuthDispatchPolicy,
}
fn auth_owner_unavailable(detail: String) -> Error {
    Error::Dependency(crate::model_runtime::Readiness::Waiting {
        reason: crate::model_runtime::WaitReason::AuthUnavailable,
        retry_after_ms: 5_000,
        detail: Some(detail),
    })
}
fn require_auth_owner<T>(provider: &str, result: Result<Option<T>, monolex_auth::Error>) -> Result<T, Error> {
    match result {
        Ok(Some(value)) => Ok(value),
        Ok(None) => Err(Error::Dependency(crate::model_runtime::Readiness::Blocked {
            reason: crate::model_runtime::WaitReason::AuthUnavailable,
            detail: Some(monolex_auth::sign_in_needed(provider)),
        })),
        Err(monolex_auth::Error::Io(reason) | monolex_auth::Error::Model(reason)) =>
            Err(auth_owner_unavailable(format!("The {provider} sign-in could not be read or renewed: {reason}"))),
        Err(monolex_auth::Error::Limited(reason))=>Err(Error::Budget(reason)),
        Err(error) => Err(Error::Custody(error.to_string())),
    }
}
static ENDED:std::sync::Mutex<std::collections::BTreeSet<String>>=std::sync::Mutex::new(std::collections::BTreeSet::new());
pub(crate) fn resolve(provider:&str)->Result<monolex_auth::CapturedRequestAuth,Error> {
    let captured=require_auth_owner(provider,monolex_auth::resolve_for_dispatch(provider));
    let mut ended=ENDED.lock().unwrap_or_else(|held|held.into_inner());
    match &captured {
        Ok(_)=>{ended.remove(provider);},
        Err(Error::Custody(_))=>{ended.insert(provider.into());},
        Err(_)=>{},
    }
    captured
}
static REFUSED:std::sync::Mutex<std::collections::BTreeMap<String,String>>=std::sync::Mutex::new(std::collections::BTreeMap::new());
fn revision(provider:&str)->Option<String> {
    monolex_auth::probe_dispatch_ticket(provider).ok().flatten().map(|ticket|ticket.owner_revision)
}
pub(crate) fn heard(provider:&str,error:&str) {
    if !monolex_auth::probe_for_request(provider).is_ok_and(|auth|auth.is_some_and(|auth|auth.refused()==error)) {return;}
    if let Some(revision)=revision(provider) {
        REFUSED.lock().unwrap_or_else(|held|held.into_inner()).insert(provider.into(),revision);
    }
}
pub(crate) fn sign_in_ended(provider:&str)->bool {
    let refused=REFUSED.lock().unwrap_or_else(|held|held.into_inner()).get(provider).cloned();
    if refused.is_some() && refused==revision(provider) {return true;}
    ENDED.lock().unwrap_or_else(|held|held.into_inner()).contains(provider)
        && monolex_auth::probe_for_request(provider).is_ok_and(|auth|auth.is_some_and(|auth|auth.refresh_required))
}
impl AuthDispatchPolicyV1 {
    pub fn is_default(&self)->bool {self==&Self::default()}
    pub fn validate_provider(&self,provider:&str)->Result<(),Error> {
        if let AccountPolicy::PinnedAccount{provider_id,owner_scope,account_ref}=&self.account {
            if !super::runtime::identity(provider_id) || [owner_scope,account_ref].iter().any(|v|v.len()!=64 || !v.bytes().all(|b|b.is_ascii_hexdigit())) {
                return Err(Error::Usage("pin requires exact opaque owner and account fingerprints".into()));
            }
            if provider_id!=provider {return Err(Error::Custody("AccountMismatch: selected provider differs from pinned account".into()));}
        }
        Ok(())
    }
    pub fn check(&self,ticket:&monolex_auth::AuthDispatchTicket)->Result<(),Error> {
        self.validate_provider(&ticket.observation.provider_id)?;
        if let AccountPolicy::PinnedAccount{owner_scope,account_ref,..}=&self.account {
            if owner_scope!=&ticket.observation.owner_scope || account_ref!=&ticket.account_ref {
                return Err(Error::Custody("AccountMismatch: auth owner selection differs from pinned account".into()));
            }
        }
        Ok(())
    }
    pub fn capture(&self,provider:&str)->Result<monolex_auth::CapturedRequestAuth,Error> {
        self.validate_provider(provider)?;
        let captured=resolve(provider)?;
        self.check(&captured.ticket)?;
        Ok(captured)
    }
}
pub(super) fn init(db:&Connection)->Result<(),Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_auth_policy(session TEXT PRIMARY KEY,policy TEXT NOT NULL)")?;Ok(())
}
pub(super) fn read(db:&Connection,session:&str)->Result<AuthDispatchPolicyV1,Error> {
    let raw:Option<String>=db.query_row("SELECT policy FROM host_auth_policy WHERE session=?1",[session],|r|r.get(0)).optional()?;
    raw.map(|raw|serde_json::from_str(&raw).map_err(|e|Error::Custody(e.to_string()))).unwrap_or_else(||Ok(Default::default()))
}
pub(super) fn update(db:&Connection,session:&str,provider:&str,account:Option<Value>,dispatch:Option<String>,pin:bool)->Result<Value,Error> {
    if (account.is_none() && dispatch.is_none() && !pin) || (pin && account.is_some()) {return Err(Error::Usage("invalid authentication policy patch".into()));}
    let mut policy=read(db,session)?;
    if let Some(account)=account {policy.account=serde_json::from_value(account).map_err(|e|Error::Usage(e.to_string()))?;}
    if let Some(dispatch)=dispatch {policy.dispatch=serde_json::from_value(json!(dispatch)).map_err(|e|Error::Usage(e.to_string()))?;}
    if pin {
        let ticket=monolex_auth::probe_dispatch_ticket(provider).map_err(|e|Error::Custody(e.to_string()))?
            .ok_or_else(||Error::Custody("AuthOwnerUnavailable: no selected account".into()))?;
        policy.account=AccountPolicy::PinnedAccount {provider_id:ticket.observation.provider_id,owner_scope:ticket.observation.owner_scope,account_ref:ticket.account_ref};
    }
    policy.validate_provider(provider)?;
    db.execute("INSERT INTO host_auth_policy(session,policy) VALUES(?1,?2) ON CONFLICT(session) DO UPDATE SET policy=excluded.policy",params![session,serde_json::to_string(&policy)?])?;
    Ok(json!(policy))
}

