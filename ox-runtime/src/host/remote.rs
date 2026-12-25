use super::store::{self, Store};
use crate::{Error, journal::remote};
use ox_host_wire::{
    remote::{DecimalU64, GrantSpec, HostBinding},
    remote_admin::{ContinuationRequest, OperationRef},
    remote_continuation::{ContinuationAuthorization, ContinuationTerms, MAX_CONTINUATIONS},
    remote_management::Management,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::cell::RefCell;

fn operation_key(value: OperationRef) -> remote::retention::OperationKey {
    remote::retention::OperationKey {
        source_account: value.source_account,
        source_device: value.source_device,
        source_endpoint: value.source_endpoint,
        operation_id: value.operation_id,
    }
}

fn current_grant(db: &Connection, request: &ContinuationRequest) -> Result<GrantSpec, Error> {
    let row: Option<(String, String, bool)> = db
        .query_row(
            "SELECT spec,proof_hash,revoked FROM remote_grants WHERE grant_id=?1",
            [&request.current_grant.grant_id],
            |row| {
                let read = |index| -> rusqlite::Result<&str> {
                    match row.get_ref(index)? {
                        rusqlite::types::ValueRef::Text(bytes) => {
                            std::str::from_utf8(bytes).map_err(|_| rusqlite::Error::InvalidQuery)
                        }
                        _ => Err(rusqlite::Error::InvalidQuery),
                    }
                };
                let spec = read(0)?;
                let proof = read(1)?;
                if spec.len() > 16384 || proof.len() != 64 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok((spec.to_owned(), proof.to_owned(), row.get(2)?))
            },
        )
        .optional()?;
    let (raw, proof, revoked) =
        row.ok_or_else(|| Error::Deny("current continuation grant is absent".into()))?;
    let spec: GrantSpec = ox_host_wire::remote::decode_request(raw.as_bytes())
        .map_err(|_| Error::Custody("invalid canonical continuation grant".into()))?;
    spec.validate()
        .map_err(|_| Error::Custody("invalid canonical continuation grant".into()))?;
    let history = remote::grant_revision(db, &spec.grant_id, spec.revision.0)?
        .ok_or_else(|| Error::Custody("current continuation grant history is unknown".into()))?;
    if spec.grant_id != request.current_grant.grant_id
        || spec.revision != request.current_grant.revision
        || revoked
        || history.kind != remote::GrantRevisionKind::Issued
        || history.spec != spec
        || history.proof_hash != proof
    {
        return Err(Error::Deny(
            "current continuation grant binding is stale".into(),
        ));
    }
    Ok(spec)
}

fn retained_terms(
    request: &ContinuationRequest,
    old: &ContinuationAuthorization,
) -> Result<ContinuationTerms, Error> {
    if old.validate_for(&request.intent).is_err()
        || old.authorization_id != request.authorization_id
        || old.current_source != request.current_source
        || old.current_target != request.current_target
        || old.current_grant.grant_id != request.current_grant.grant_id
        || old.current_grant.revision != request.current_grant.revision
        || old.current_binding_revision != request.current_binding_revision
        || old.coverage != request.expected_coverage
        || old.expires_at_ms != request.expires_at_ms
        || old.max_message_bytes != request.max_message_bytes
    {
        return Err(Error::Conflict(
            "continuation authorization ID conflicts with original request".into(),
        ));
    }
    Ok(ContinuationTerms {
        authorization_id: old.authorization_id.clone(),
        current_source: old.current_source.clone(),
        current_target: old.current_target.clone(),
        current_grant: old.current_grant.clone(),
        current_binding_revision: old.current_binding_revision,
        receiver_store_incarnation: old.receiver_store_incarnation.clone(),
        coverage: old.coverage.clone(),
        authorized_at_ms: old.authorized_at_ms,
        expires_at_ms: old.expires_at_ms,
        max_message_bytes: old.max_message_bytes,
        revision: old.revision,
    })
}

pub(super) fn wall_time_ms() -> Result<u64, Error> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Error::Custody("remote clock precedes Unix epoch".into()))?;
    u64::try_from(now.as_millis())
        .map_err(|_| Error::Usage("remote clock exceeds storage range".into()))
}

impl Store {
    pub(super) fn remote_manage(
        &mut self,
        boot: &str,
        request: Management,
        mut writer_clock: impl FnMut() -> u64,
        mut wall_clock: impl FnMut() -> Result<u64, Error>,
        authorized: impl FnMut() -> bool,
    ) -> Result<Value, Error> {
        if boot != self.boot() {
            return Err(Error::Conflict("stale remote management boot".into()));
        }
        let current_boot = self.boot().to_owned();
        let authorized = RefCell::new(authorized);
        self.journal.remote_checked(|tx| {
            store::require_boot(tx, &current_boot)?;
            if !(authorized.borrow_mut())() { return Err(Error::Deny("remote local operator disconnected".into())); }
            Ok(())
        }, |tx| {
            let wall_now = match &request {
                Management::Observe {} | Management::GetContinuation {..}
                | Management::QueryDecision {..} | Management::IssueContinuations {..}
                | Management::DispatchKnowledge {..} | Management::SourceArchives {..} => 0,
                _ => wall_clock()?,
            };
            let limits = remote::Limits::default();
                let result: Result<Value, Error> = match request {
                Management::Observe {} => Ok(json!({
                    "schema":"ox.remote.local-state.v1", "identity":remote::store_identity(tx)?,
                    "endpoint":remote::endpoint(tx)?, "host_boot":current_boot,
                    "pending_endpoints":crate::journal::remote_children::pending_endpoints(tx)?,
                    "transport_history":{
                        "pair_attempts":remote::pair::held_attempts(tx)?,
                        "pair_attempt_limit":ox_host_wire::remote_pair::MAX_PAIR_ATTEMPTS,
                        "rotations":remote::broker::held_rotations(tx)?,
                        "rotation_limit":remote::broker::MAX_ROTATIONS,
                    },
                    "ingress_ready":false, "remote_child_ready":false,
                    "readiness":"journal_decisions_context", "auto_wake":false,
                    "decision_context_ready":true, "retention_ready":true,
                    "coverage":remote::coverage_observation(tx)?,
                    "quarantine":remote::quarantine::status(tx)?
                })),
                Management::RegisterEndpoint {endpoint,enabled,..} => {
                    let binding = HostBinding {endpoint, host_boot:current_boot.clone(), placement_epoch:None};
                    Ok(serde_json::to_value(remote::register_endpoint(tx,&binding,enabled)?)?)
                },
                Management::Machines {machines} => {
                    crate::journal::account_machines::replace_in(tx,&machines,wall_now)?;
                    crate::journal::remote_children::replaced_in(tx,&machines)?;
                    Ok(json!({"machines":machines.len()}))
                },
                Management::BindConversation {conversation_id,source,target,target_scope,..} => {
                    let revision = remote::bind_conversation(tx,&conversation_id,&source,&target,&target_scope)?;
                    Ok(json!({"conversation_id":conversation_id,"revision":revision.to_string()}))
                },
                Management::PutGrant {spec,proof_hash,..} => {
                    let result = remote::upsert_grant(tx,&spec,&proof_hash,wall_now)?;
                    let final_now = wall_clock()?;
                    if final_now >= spec.expires_at_ms.0 {
                        return Err(Error::Deny("grant deadline elapsed or clock moved backwards before commit".into()));
                    }
                    Ok(serde_json::to_value(result)?)
                },
                Management::RevokeGrant {grant_id,withdraw_pending,..} =>
                    Ok(serde_json::to_value(remote::revoke_grant(tx,&grant_id,withdraw_pending,wall_now)?)?),
                Management::QueueMessage {writer,intent} => {
                    store::check_writer(tx,&writer,writer_clock())?;
                    if writer.session != intent.source_work.session_id {
                        return Err(Error::Deny("remote message source is not the local writer".into()));
                    }
                    let admitted:bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions
                        WHERE session_id=?1 AND id=?2 AND state IN ('queued','running','completed','stopped'))",
                        params![writer.session,intent.source_work.admission_id],|row|row.get(0))?;
                    if !admitted {return Err(Error::Deny("remote message requires an accepted source admission".into()));}
                    let source = &intent.source_work.endpoint;
                    let historical: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM remote_operations
                        WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4)",
                        params![source.account_subject, source.device_id, source.endpoint_id, intent.operation_id], |r|r.get(0))?;
                    let queued = remote::enqueue(tx,&intent,wall_now,&limits)?;
                    let final_now = wall_clock()?;
                    if !historical && final_now >= intent.requested_expiry_ms.0 {
                        return Err(Error::Deny("message deadline elapsed or clock moved backwards before commit".into()));
                    }
                    Ok(serde_json::to_value(queued)?)
                },
                Management::Outbox {limit} =>
                    Ok(serde_json::to_value(remote::pending_outbox(tx,usize::from(limit))?.0)?),
                Management::Inbox {target_scope,limit} =>
                    Ok(serde_json::to_value(remote::inbox(tx,&target_scope,usize::from(limit),wall_now)?)?),
                Management::IssueContinuations {requests} => {
                    if requests.is_empty() || requests.len() > MAX_CONTINUATIONS {
                        return Err(Error::Usage("continuation batch must contain 1..64 requests".into()));
                    }
                    let retained:Vec<_> = requests.iter().map(|request| {
                        remote::continuation::authorization(tx,&request.authorization_id)?
                            .map(|old|retained_terms(request,&old)).transpose()
                    }).collect::<Result<_,Error>>()?;
                    let issue_now = if retained.iter().all(Option::is_some) {0} else {wall_clock()?};
                    let mut issues = Vec::with_capacity(requests.len());
                    for (request,retained) in requests.into_iter().zip(retained) {
                        let terms = if let Some(terms) = retained {terms} else {
                            let coverage = remote::coverage(tx)?;
                            let local = remote::endpoint(tx)?
                                .ok_or_else(|| Error::Deny("continuation requires a registered local receiver".into()))?;
                            if request.current_target != local || request.current_target.host_boot != current_boot {
                                return Err(Error::Deny("continuation target is not the current local Host binding".into()));
                            }
                            let grant = current_grant(tx,&request)?;
                            ContinuationTerms {
                                authorization_id:request.authorization_id,
                                current_source:request.current_source,
                                current_target:request.current_target,
                                current_grant:grant,
                                current_binding_revision:request.current_binding_revision,
                                receiver_store_incarnation:coverage.store_incarnation.clone(),
                                coverage,
                                authorized_at_ms:DecimalU64(issue_now),
                                expires_at_ms:request.expires_at_ms,
                                max_message_bytes:request.max_message_bytes,
                                revision:DecimalU64(1),
                            }
                        };
                        issues.push(remote::continuation::ContinuationIssue {intent:request.intent,terms});
                    }
                    Ok(serde_json::to_value(remote::continuation::issue_continuations_at(tx,&issues,issue_now,||wall_clock())?)?)
                },
                Management::GetContinuation {authorization_id,original_intent_digest} => {
                    if !ox_host_wire::remote::canonical_uuid(&authorization_id)
                        || !ox_host_wire::remote::valid_digest(&original_intent_digest) {
                        return Err(Error::Usage("invalid continuation authorization or original digest".into()));
                    }
                    let retained = remote::continuation::authorization(tx,&authorization_id)?;
                    if let Some(value) = &retained {
                        if value.original_intent_digest != original_intent_digest {
                            return Err(Error::Conflict("continuation original intent digest differs".into()));
                        }
                    } else {
                        remote::coverage(tx)?;
                    }
                    Ok(serde_json::to_value(retained)?)
                },
                Management::QueryDecision {intent} =>
                    Ok(serde_json::to_value(remote::decision::local_decision(tx,&intent)?)?),
                Management::AcknowledgeTerminal {operation} => {
                    let key = operation_key(operation);
                    let at = remote::retention::acknowledge_terminal(tx,&key,wall_now)?;
                    Ok(json!({"operation":key,"acknowledged_at_ms":at.to_string()}))
                },
                Management::PlanCompaction {operations,retention_ms} => {
                    let keys:Vec<_> = operations.into_iter().map(operation_key).collect();
                    Ok(serde_json::to_value(remote::retention::plan_compaction(tx,&keys,wall_now,retention_ms.0)?)?)
                },
                Management::ApplyCompaction {plan} => {
                    let plan:remote::retention::CompactionPlan = serde_json::from_value(plan)
                        .map_err(|_| Error::Usage("invalid strict remote compaction plan".into()))?;
                    Ok(serde_json::to_value(remote::retention::apply_compaction(tx,&plan,wall_now)?)?)
                },
                Management::DispatchKnowledge {operation}=>{
                    let key=operation_key(operation);
                    let known=remote::maintenance::knowledge(tx,&key)?;
                    let state:Option<String>=tx.query_row("SELECT state FROM remote_outbox WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
                        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],|r|r.get(0)).optional()?;
                    let legacy_unknown=state.as_deref()==Some("dispatched_unknown") && known.is_none();
                    Ok(json!({"schema":"ox.remote.dispatch-knowledge-observation.v1","knowledge":known,
                        "legacy_unknown":legacy_unknown,"replay_authority":"none"}))
                },
                Management::SourceArchives {limit,after}=>{
                    let after=after.map(operation_key);
                    Ok(serde_json::to_value(remote::maintenance::archives(tx,usize::from(limit),after.as_ref())?)?)
                },
                Management::PlanSourceExpiry {operations,retention_ms}=>{
                    let keys:Vec<_>=operations.into_iter().map(operation_key).collect();
                    Ok(serde_json::to_value(remote::maintenance::plan(tx,&keys,wall_now,retention_ms.0,remote::maintenance::Action::CloseExpiredNeverDispatched)?)?)
                },
                Management::PlanSourcePayloadCompaction {operations,retention_ms}=>{
                    let keys:Vec<_>=operations.into_iter().map(operation_key).collect();
                    Ok(serde_json::to_value(remote::maintenance::plan(tx,&keys,wall_now,retention_ms.0,remote::maintenance::Action::CompactClosedPayload)?)?)
                },
                Management::ApplySourceMaintenance {plan}=>{
                    let plan:remote::maintenance::Plan=serde_json::from_value(plan).map_err(|_|Error::Usage("invalid strict source maintenance plan".into()))?;
                    Ok(remote::maintenance::apply(tx,&plan,wall_now)?)
                },
                Management::RetireNamespace {endpoint} =>
                    Ok(serde_json::to_value(remote::retention::retire_namespace(tx,&endpoint,wall_now)?)?),
                };
                result
        })
    }
}

