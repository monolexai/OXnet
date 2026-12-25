use crate::{Error,journal::segment::Lease};
use super::worker::Config;
use ox_host_wire::{remote::{WorkRef,DecimalU64},remote_child::{Contract,Credit,Descendants,Hop,Policy,Schema}};
use rusqlite::{Connection,params};

fn denied(reason:&str)->Error{Error::Deny(format!("remote descendants: {reason}"))}
fn checksum(value:&impl serde::Serialize)->Result<String,Error>{
    use sha2::{Digest,Sha256};Ok(format!("sha256:{:x}",Sha256::digest(serde_json::to_vec(value)?)))
}
pub(crate) fn terms(db:&Connection,lease:&Lease,config:&Config)->Result<(Schema,u64,String),Error>{
    let (family,depth):(String,u32)=db.query_row("SELECT family,depth FROM admission_families WHERE session_id=?1 AND admission_id=?2",
        params![lease.work.session,lease.work.operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let (graph,session,admission)=super::family::graph_policy(db,&family)?;
    let cancelled:bool=db.query_row("SELECT cancelled FROM execution_families WHERE id=?1",[&family],|r|r.get(0))?;
    if cancelled{return Err(denied("native ancestor family is cancelled"));}
    let parent_policy=checksum(&graph)?;
    let Some(max)=graph.remote.as_ref().and_then(|p|p.schema.descendant_depth()) else {
        if depth!=0 || config.graph.remote_leaf.is_some(){return Err(denied("v1 remains root-only"));}
        return Ok((Schema::V1,1,parent_policy));
    };
    if graph.max_depth.is_some_and(|most|depth>most) {
        return Err(denied("accepted family depth or descendant policy differs"));
    }
    let mut terms=if let Some(record)=super::remote_target::execution_record(db,&lease.execution)? {
        let contract=&record.submit.proposal.contract;
        let mut terms=contract.schema.descendants().cloned().ok_or_else(||denied("legacy remote leaves cannot delegate"))?;
        if record.result.is_some() || contract.remote_depth.0>=max
            || !contract.tools.iter().any(|name|name=="Task"){return Err(denied("ancestor is settled or its depth/Task authority is exhausted"));}
        let acceptance=record.acceptance.ok_or_else(||denied("native ancestor acceptance is missing"))?;
        if acceptance.target_work.session_id!=lease.work.session || acceptance.target_work.admission_id!=lease.work.operation {
            return Err(denied("descendant producer is not the accepted target work"));
        }
        terms.ancestry.push(Hop{child_id:contract.child_id.clone(),contract_digest:contract.digest().map_err(|_|denied("invalid ancestor contract"))?,
            parent:contract.parent.clone(),parent_execution:contract.parent_execution.clone(),target_work:acceptance.target_work,
            credit:contract.credit,http_requests:contract.http_requests.ok_or_else(||denied("ancestor HTTP bound missing"))?});
        terms
    }else{
        if config.graph.remote_leaf.is_some(){return Err(denied("remote marker lost its independent native owner"));}
        let endpoint=crate::journal::remote::endpoint(db)?.ok_or_else(||denied("registered endpoint missing"))?.endpoint;
        let execution:String=db.query_row("SELECT execution_id FROM admissions WHERE session_id=?1 AND id=?2 AND state='running'",params![session,admission],|r|r.get(0))?;
        Descendants{origin:WorkRef{endpoint,session_id:session,admission_id:admission},origin_execution:execution,max_remote_depth:DecimalU64(max),ancestry:Vec::new()}
    };
    terms.max_remote_depth=DecimalU64(max);
    let depth=terms.ancestry.len() as u64+1;
    if depth>max{return Err(denied("remote depth exhausted"));}
    Ok((Schema::V2(Box::new(terms)),depth,parent_policy))
}

pub(crate) fn node_policy(config:&Config,contract:&Contract)->Result<Option<Policy>,Error>{
    let Some(terms)=contract.schema.descendants() else{return Ok(None)};
    if !contract.tools.iter().any(|name|name=="Task"){return Ok(None)}
    if contract.remote_depth>=terms.max_remote_depth{return Err(denied("Task authority cannot exceed final hop"));}
    let mut policy=config.graph.remote.clone().ok_or_else(||denied("receiver has no prepared onward catalog"))?;
    let max=policy.schema.descendant_depth().ok_or_else(||denied("receiver did not opt into descendants"))?;
    if policy.schema.continuous()!=contract.schema.hosts().is_some(){return Err(denied("onward continuity mode differs from accepted ancestor"));}
    if max<terms.max_remote_depth.0 || policy.allow_local_overlap{return Err(denied("receiver descendant bound differs"));}
    let bound=ox_host_wire::remote_child::DescendantPolicy{max_remote_depth:terms.max_remote_depth};
    policy.schema=if policy.schema.continuous(){ox_host_wire::remote_child::PolicySchema::V3(bound)}else{ox_host_wire::remote_child::PolicySchema::V2(bound)};
    policy.ceiling=contract.credit;
    policy.http_requests=contract.http_requests.ok_or_else(||denied("HTTP bound missing"))?;
    policy.max_children=1.into();
    let continuous=policy.schema.continuous();
    policy.destinations.retain(|destination|destination.tools.iter().all(|name|contract.tools.contains(name))
        && destination.model==contract.model && destination.role_digest==contract.role_digest
        && (if continuous {contract.schema.hosts().is_some_and(|hosts|
            ox_host_wire::remote_child_scope::advances(&destination.placement.target,&contract.parent.endpoint)
            && destination.target_host_boot.as_deref()==Some(hosts.source_host_boot.as_str())
            && destination.target_placement_epoch==hosts.source_placement_epoch)}else{destination.placement.target==contract.parent.endpoint}));
    for destination in &mut policy.destinations {
        destination.max_credit=minimum(destination.max_credit,contract.credit);
        destination.http_requests=DecimalU64(destination.http_requests.0.min(policy.http_requests.0));
    }
    if policy.destinations.is_empty(){return Err(denied("no onward destination fits inherited authority"));}
    policy.validate().map_err(|_|denied("attenuated onward catalog is invalid"))?;
    Ok(Some(policy))
}
fn minimum(a:Credit,b:Credit)->Credit{Credit{input_bytes:a.input_bytes.min(b.input_bytes),context_bytes:a.context_bytes.min(b.context_bytes),
    turns:a.turns.min(b.turns),tool_calls:a.tool_calls.min(b.tool_calls),output_bytes:a.output_bytes.min(b.output_bytes),active_ms:a.active_ms.min(b.active_ms)}}

pub(crate) fn verify_ancestry(db:&Connection,contract:&Contract)->Result<(),Error>{
    let Some(terms)=contract.schema.descendants() else{return Ok(())};
    let local=crate::journal::remote::store_identity(db)?.root_store_id;
    for (index,hop) in terms.ancestry.iter().enumerate(){
        let (original,acceptance,live)=if hop.target_work.endpoint.root_store_id==local {
            let record=super::remote_target::record(db,&hop.child_id)?.ok_or_else(||denied("local receiver ancestor missing"))?;
            let cancelled:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_remote_child_target_cancellations WHERE child_id=?1)",[&hop.child_id],|r|r.get(0))?;
            (record.submit.proposal.contract,record.acceptance,record.result.is_none() && !cancelled)
        }else if hop.parent.endpoint.root_store_id==local {
            let call:String=db.query_row("SELECT call_id FROM family_remote_child_relations WHERE child_id=?1",[&hop.child_id],|r|r.get(0))?;
            let relation=crate::journal::remote_children::relation(db,&hop.parent_execution,&call)?.ok_or_else(||denied("local source ancestor missing"))?;
            let cancelled:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments WHERE operation_id=?1 AND cancel_revision!=0)
                OR EXISTS(SELECT 1 FROM execution_families WHERE id=?2 AND cancelled!=0)",params![hop.parent_execution,relation.family],|r|r.get(0))?;
            (relation.proposal.contract,relation.acceptance,relation.state=="waiting" && !relation.cancellation_requested && !cancelled)
        }else{return Err(denied("descendant ancestry must stay within the authenticated native pair"));};
        let accepted=acceptance.ok_or_else(||denied("ancestor has no native acceptance"))?;
        let original_terms=original.schema.descendants().ok_or_else(||denied("ancestor did not authorize descendants"))?;
        if !live || original.child_id!=hop.child_id || original.digest().map_err(|_|denied("invalid ancestor digest"))?!=hop.contract_digest
            || original.parent!=hop.parent || original.parent_execution!=hop.parent_execution || accepted.target_work!=hop.target_work
            || original.credit!=hop.credit || original.http_requests!=Some(hop.http_requests)
            || original_terms.origin!=terms.origin || original_terms.origin_execution!=terms.origin_execution
            || original_terms.max_remote_depth!=terms.max_remote_depth || original_terms.ancestry!=terms.ancestry[..index] {
            return Err(denied("ancestry differs from its live canonical owner"));
        }
    }
    Ok(())
}
