use crate::Error;
use ox_wire::management::{AppliedRoleObservation,RoleObservation};
use ox_wire::role_child::{NativeChildLimits,NativeRoleAdmission,NativeRoleEvidence,NativeRoleEvidenceKind,NativeRoleAppliedStage,NATIVE_LIMITS_SCHEMA};
use rusqlite::{Connection,OptionalExtension,params};
use serde_json::Value;
use sha2::{Digest,Sha256};

const QUEUED:&str="Queued: no worker has been bound to this admission";
const UNBOUND:&str="No worker-bound role record for this admission's execution";
const MISMATCH:&str="Worker role record does not bind this admission's execution";

pub(super) fn read(db:&Connection,session:&str,operation:&str)->Result<Option<RoleObservation>,Error> {
    let row:Option<(u64,Option<String>,String,Option<String>,Option<String>)>=db.query_row(
        "SELECT a.seq,a.execution_id,json_extract(a.payload,'$.role'),json_extract(a.payload,'$.config'),json_extract(r.snapshot,'$.tool_names')
         FROM admissions a LEFT JOIN host_admission_resources r ON r.session_id=a.session_id AND r.operation_id=a.id
         WHERE a.session_id=?1 AND a.id=?2 AND json_type(a.payload,'$.role')='object'",
        params![session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((sequence,execution,role,config,tools))=row else {return Ok(None);};
    let role:super::roles::Frozen=serde_json::from_str(&role)?;
    let config:super::worker::Config=serde_json::from_str(&config.ok_or_else(||Error::Custody("role configuration unavailable".into()))?)?;
    let tools:Option<Vec<String>>=tools.map(|raw|serde_json::from_str(&raw)).transpose()?;
    let accepted_limits=NativeChildLimits {
        schema:NATIVE_LIMITS_SCHEMA.into(),max_turns:u32::MAX,
        request_bytes:u64::MAX,response_bytes:u64::MAX,
        http_requests:u32::MAX,http_elapsed_ms:u64::MAX,
        thinking:config.thinking.clone(),tools:serde_json::from_value(serde_json::to_value(&role.settings.tools)?)?,selected_tools:tools.clone(),
    };
    let admission=NativeRoleAdmission {session_id:session.into(),admission_id:operation.into(),admission_sequence:sequence,execution_id:execution.clone()};
    let mut observation=RoleObservation {requested_role_id:role.requested.role_id.clone(),accepted_role_id:role.accepted.role_id.clone(),
        effective_settings_digest:role.accepted.effective_settings_digest.clone(),admission,accepted_limits,applied:None,
        unavailable_reason:Some(if execution.is_none() {QUEUED}else{UNBOUND}.into())};
    let Some(execution)=execution else {return Ok(Some(observation));};
    let event:Option<(u64,String)>=db.query_row("SELECT seq,reference FROM host_events WHERE session_id=?1 AND kind='role_applied'
        AND json_extract(reference,'$.operation')=?2 ORDER BY seq DESC LIMIT 1",
        params![session,operation],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((record_sequence,raw))=event else {return Ok(Some(observation));};
    let value:Value=serde_json::from_str(&raw)?;
    let Ok(work)=serde_json::from_value::<ox_host_wire::host::Work>(value["work"].clone()) else {
        observation.unavailable_reason=Some(MISMATCH.into());return Ok(Some(observation));
    };
    let dispatched:Option<String>=db.query_row("SELECT json_extract(payload,'$.worker_execution.work') FROM operations WHERE id=?1 AND session_id=?2",
        params![execution,session],|r|r.get(0)).optional()?.flatten();
    let mut adopted=db.prepare("SELECT json_extract(to_lease,'$.work') FROM execution_adoptions WHERE execution_id=?1")?;
    let adopted:Vec<Option<String>>=adopted.query_map([&execution],|r|r.get(0))?.collect::<Result<_,_>>()?;
    let linked=dispatched.into_iter().chain(adopted.into_iter().flatten())
        .any(|raw|serde_json::from_str::<ox_host_wire::host::Work>(&raw).is_ok_and(|bound|bound==work));
    let applied_limits=NativeChildLimits {selected_tools:serde_json::from_value(value["tools"].clone()).ok(),..observation.accepted_limits.clone()};
    let evidence=NativeRoleEvidence {kind:NativeRoleEvidenceKind::DurableReceiptV1,session_id:session.into(),admission_id:operation.into(),
        admission_sequence:sequence,execution_id:execution.clone(),record_sequence,
        record_digest:format!("sha256:{:x}",Sha256::digest(raw.as_bytes())),stage:NativeRoleAppliedStage::WorkerBoundBeforeModel};
    let bound=linked && work.session==session && work.operation==operation;
    if !bound {observation.unavailable_reason=Some(MISMATCH.into());return Ok(Some(observation));}
    observation.applied=Some(AppliedRoleObservation {evidence,limits:applied_limits});
    observation.unavailable_reason=None;
    Ok(Some(observation))
}

