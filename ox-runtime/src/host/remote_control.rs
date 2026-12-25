use super::{actor::Actor,remote_links::RemoteLinks,remote_startup::RemoteStartupOptions};
use ox_host_wire::{host::Failure,remote_management::Transport};
use serde_json::{json,Value};

pub(super) fn run(actor:&Actor,remote:&mut RemoteLinks,connection:u64,boot:&str,request:&Transport)->Result<Value,Failure> {
    if actor.control.boot()!=boot {return Err(Failure::Stale);}
    let permit=actor.control.read_permit(connection,None)?;
    if !permit.valid() || actor.control.stopping() {return Err(Failure::Unauthorized);}
    if let Transport::Observe{}=request {
        return Ok(remote.observation().unwrap_or_else(||json!({"schema":"ox.remote.transport-state.v1",
            "configured":false,"state":"disabled","registration":null,"channel":null,
            "channel_admitted":false,"remote_child_ready":false})));
    }
    if actor.control.quiescing() {return Err(Failure::Busy);}
    match request {
        Transport::Open{request_id,endpoint}=>{
            let helper=super::remote_links::program().ok_or(Failure::Unauthorized)?;
            let options=RemoteStartupOptions::for_account(endpoint.clone(),helper,request_id.clone()).map_err(super::runtime::failure)?;
            remote.open(actor,options,request_id);
            Ok(json!({"request_id":request_id,"state":"requested"}))
        }
        Transport::CloseLink{peer}=>{
            remote.close_link(actor,peer);
            Ok(json!({"peer":peer,"state":"requested"}))
        }
        Transport::Renew{request_id,..}=>{
            remote.renew(actor,request_id).map_err(super::runtime::failure)?;
            Ok(json!({"request_id":request_id,"state":"requested","channel_admitted":false}))
        }
        Transport::OpenPair{plan,side}=>{
            plan.validate().map_err(|_|Failure::Invalid)?;
            remote.opener_mut().ok_or(Failure::Unauthorized)?.request_pair(actor,plan.clone(),*side).map_err(super::runtime::failure)?;
            Ok(json!({"open_id":plan.open_id,"state":"requested","channel_admitted":false}))
        }
        Transport::QueryOriginal{original}=>{
            original.validate().map_err(|_|Failure::Invalid)?;
            let request_id=remote.request_original_query(actor,original.clone()).map_err(super::runtime::failure)?;
            Ok(json!({"request_id":request_id,"state":"requested"}))
        }
        Transport::TakeQuery{request_id}=>{
            let result=remote.take_original_query(request_id);
            Ok(json!({"request_id":request_id,"state":if result.is_some(){"observed"}else{"not_observed"},"result":result}))
        }
        Transport::Observe{}=>unreachable!(),
    }
}
