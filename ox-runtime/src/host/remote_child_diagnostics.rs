use crate::Error;
use serde_json::{json,Value};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Diagnostics {counts:BTreeMap<&'static str,u64>,carrier_bytes:BTreeMap<String,u64>,first_failure:Option<Value>,last_failure:Option<Value>}
impl Diagnostics {
    fn record_failure(&mut self,value:Value) {
        if self.first_failure.is_none(){self.first_failure=Some(value.clone());}
        self.last_failure=Some(value);
    }
    pub(super) fn pair_failed(&mut self,code:&ox_host_wire::remote_broker::BrokerErrorCode,knowledge:&ox_host_wire::remote_broker::Knowledge) {
        self.saw("pair_failed");self.record_failure(json!({"phase":"pair_failed","class":"transport","code":code,"knowledge":knowledge}));
    }
    pub(super) fn channel_closed(&mut self,reason:&ox_host_wire::remote_broker::CloseReason) {
        self.saw("channel_closed");self.record_failure(json!({"phase":"channel_closed","class":"transport","reason":reason}));
    }
    pub(super) fn saw(&mut self,phase:&'static str) {
        let count=self.counts.entry(phase).or_default();*count=count.saturating_add(1);
    }
    pub(super) fn failed(&mut self,phase:&'static str,error:&Error) {
        self.saw(phase);
        let (class,message)=match error {
            Error::Deny(message)=>("denied",Some(message.as_str())),
            Error::Custody(message)=>("custody",Some(message.as_str())),
            Error::Conflict(message)=>("conflict",Some(message.as_str())),
            Error::Budget(message)=>("budget",Some(message.as_str())),
            Error::Usage(message)=>("usage",Some(message.as_str())),
            Error::Sqlite(rusqlite::Error::QueryReturnedNoRows)=>("sqlite_missing_row",None),
            Error::Sqlite(_)=>("sqlite",None),Error::Io(_)=>("io",None),
            Error::Transaction(_)=>("transaction",None),Error::Dependency(_)=>("dependency",None),
            _=>("native_failure",None),
        };
        let reason=match message {
            Some("skill discovery exceeds request budget")=>Some("skill_discovery_budget"),
            Some("assembled system prompt exceeds request budget")=>Some("system_prompt_budget"),
            Some("pair policy or coverage changed after its canonical admission")=>Some("pair_policy_or_coverage_changed"),
            Some("pair attempt has closed")=>Some("pair_closed"),
            Some("remote channel permit: invalid native bootstrap")=>Some("permit_invalid_bootstrap"),
            Some("remote channel permit: generation is closing")=>Some("permit_closing"),
            Some("remote channel permit: generation is closing or revoked")=>Some("permit_revoked"),
            Some("remote channel permit: commit gate poisoned")=>Some("permit_gate_poisoned"),
            Some("remote channel permit: queued channel generation is stale")=>Some("permit_stale_generation"),
            Some("remote channel permit: channel lease expired or clock changed")=>Some("permit_lease_or_clock"),
            Some("remote channel permit: bootstrap belongs to another native Host")=>Some("permit_host_identity"),
            Some("remote channel permit: native process birth unavailable")=>Some("permit_process_unavailable"),
            Some("remote channel permit: native process incarnation changed")=>Some("permit_process_changed"),
            Some("remote channel permit: native helper clock namespace changed")=>Some("permit_clock_namespace_changed"),
            Some("remote channel permit: native clock sample invalid")=>Some("permit_invalid_clock_sample"),
            Some("remote channel permit: native Host clock domain changed")=>Some("permit_clock_domain_changed"),
            Some("remote channel permit: channel bootstrap or binding mismatch")=>Some("permit_binding_mismatch"),
            Some("remote channel permit: gate already admitted its immutable channel")=>Some("permit_already_admitted"),
            Some("remote channel permit: channel lease expired")=>Some("permit_lease_expired"),
            Some("remote channel permit: close has not begun")=>Some("permit_close_not_begun"),
            Some("remote channel permit: channel lacks canonical pair admission")=>Some("permit_missing_pair_admission"),
            Some("helper reused an in-flight request")=>Some("incoming_request_id_reused"),
            Some("remote child relation: prepared child action differs from channel")=>Some("prepared_action_channel_mismatch"),
            Some("remote child target: grant differs from target model, thinking, role or native tool contract")=>Some("target_profile_mismatch"),
            Some("remote child target: child terms exceed current administrator ceiling")=>Some("target_ceiling"),
            Some("remote child target: grant workspace manifest changed")=>Some("workspace_changed"),
            Some("remote child target: sender proof differs")=>Some("sender_proof_mismatch"),
            Some("remote child target: grant absent, revoked or oversized")=>Some("receiver_grant_unavailable"),
            Some("remote child target: new admission lacks exact endpoints or sender grant custody")=>Some("fresh_endpoint_or_custody_mismatch"),
            Some("remote child target: unsupported thinking, fork context or approval profile")=>Some("unsupported_thinking_context_or_approval"),
            _=>match error {Error::Dependency(state)=>state.wait_reason(),_=>None},
        };
        self.record_failure(json!({"phase":phase,"class":class,"reason":reason}));
    }
    pub(super) fn peer_failure(&mut self,response:&ox_host_wire::remote_child_channel::ChildResponse) {
        self.saw("peer_reply");
        if let ox_host_wire::remote_child_channel::ChildReply::Failure{code,knowledge,..}=&response.outcome {
            self.record_failure(json!({"phase":"peer_reply","class":"peer_failure","request_kind":response.request_kind,"code":code,"knowledge":knowledge}));
        }
    }
    pub(super) fn observation(&self)->Value {
        let counts:BTreeMap<_,_>=self.counts.iter().map(|(name,n)|(*name,ox_host_wire::remote::DecimalU64(*n))).collect();
        json!({"schema":"ox.remote.child-activity.v1","observation_only":true,"counts":counts,"carrier_bytes":self.carrier_bytes,
            "first_failure":self.first_failure,"last_failure":self.last_failure})
    }
    pub(super) fn traffic(&mut self,sending:bool,kind:ox_host_wire::remote_broker::OriginalRequestKind,bytes:u64) {
        use ox_host_wire::remote_broker::OriginalRequestKind;
        let operation=match kind {OriginalRequestKind::ChildSubmit=>"submit",OriginalRequestKind::DeliverResult=>"result",_=>return};
        let direction=if sending {"sent"}else{"received"};
        let sum=self.carrier_bytes.entry(format!("direct_{operation}_{direction}")).or_default();
        *sum=sum.saturating_add(bytes);
    }
}

