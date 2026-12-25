use super::*;
use ox_host_wire::{
    remote::DecimalU64,
    remote_continuation::{ContinuationAuthorization, ContinuedAcceptance, DeliveryAcceptance},
    remote_decision::{MessageDecision, MessageRefusal, RefusalReason},
};

const MAX_RECEIPT: usize = 32768;

struct Recorded {
    intent: Option<MessageIntent>,
    digest: String,
    raw: String,
    kind: String,
    decision: MessageDecision,
}

fn parse_decision(raw: &str) -> Result<MessageDecision, Error> {
    MessageDecision::from_slice(raw.as_bytes())
        .map_err(|_| corrupt("invalid recorded decision receipt"))
}

fn validate_peer(peer: &VerifiedRemotePeer) -> Result<(), Error> {
    validate_endpoints(&peer.source, &peer.target)
}

fn validate_endpoints(source: &HostBinding, target: &HostBinding) -> Result<(), Error> {
    if source.endpoint.account_subject != target.endpoint.account_subject {
        return Err(Error::Deny(
            "authenticated delivery endpoints are not distinct same-account identities".into(),
        ));
    }
    Ok(())
}

fn authenticated_endpoints(
    source: &HostBinding,
    target: &HostBinding,
    intent: &MessageIntent,
) -> Result<(), Error> {
    validate_endpoints(source, target)?;
    if !stable_endpoint(&source.endpoint, &intent.source_work.endpoint)
        || !stable_endpoint(&target.endpoint, &intent.target)
    {
        return Err(Error::Deny(
            "authenticated endpoints do not own the original operation".into(),
        ));
    }
    Ok(())
}

fn read_recorded(
    db: &Connection,
    source: &EndpointRef,
    operation_id: &str,
    direction: &str,
) -> Result<Option<Recorded>, Error> {
    let row: Option<(Option<String>, String, Option<String>, Option<String>)> = db.query_row(
        "SELECT intent,digest,receipt,decision_kind FROM remote_operations WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND direction=?5",
        params![source.account_subject,source.device_id,source.endpoint_id,operation_id,direction],
        |r| Ok((row_optional_text(r,0,MAX_STORED_JSON)?,row_text(r,1,71)?,
            row_optional_text(r,2,MAX_RECEIPT)?,row_optional_text(r,3,16)?))).optional()?;
    if let Some((intent, checksum, raw, kind)) = row {
        match (raw, kind) {
            (Some(raw), Some(kind)) => {
                let intent: Option<MessageIntent> = intent.map(|raw| decode(&raw)).transpose()?;
                let decision = parse_decision(&raw)?;
                return Ok(Some(Recorded {
                    intent,
                    digest: checksum,
                    raw,
                    kind,
                    decision,
                }));
            }
            _ => return Ok(None),
        }
    }
    if let Some(fence) = super::retention::lookup_fence(db, source, operation_id)? {
        let decision = fence.decision()?;
        return Ok(Some(Recorded {
            intent: None,
            digest: fence.intent_digest.clone(),
            raw: fence.receipt_raw.clone(),
            kind: fence.decision_kind.clone(),
            decision,
        }));
    }
    Ok(None)
}

fn verify_original(recorded: &Recorded, intent: &MessageIntent) -> Result<(), Error> {
    let checksum = intent
        .digest()
        .map_err(|_| invalid("invalid original message intent"))?;
    if checksum != recorded.digest || recorded.intent.as_ref().is_some_and(|old| old != intent) {
        return Err(Error::Conflict(
            "remote operation ID conflicts with its immutable decision".into(),
        ));
    }
    Ok(())
}

pub(crate) fn original_decision(
    db: &Connection,
    intent: &MessageIntent,
) -> Result<Option<MessageDecision>, Error> {
    intent
        .validate()
        .map_err(|_| invalid("invalid original message intent"))?;
    if let Some(recorded) = read_recorded(
        db,
        &intent.source_work.endpoint,
        &intent.operation_id,
        "inbound",
    )? {
        verify_original(&recorded, intent)?;
        return Ok(Some(recorded.decision));
    }
    super::retention::require_live_namespaces(db, &intent.source_work.endpoint, &intent.target)?;
    let local = endpoint(db)?
        .ok_or_else(|| Error::Deny("absence requires a registered local receiver".into()))?;
    if !stable_endpoint(&local.endpoint, &intent.target) {
        return Err(Error::Deny(
            "original operation names another canonical receiver".into(),
        ));
    }
    registered(db, &local)?;
    Ok(None)
}

pub(crate) fn local_decision(
    db: &Connection,
    intent: &MessageIntent,
) -> Result<Option<MessageDecision>, Error> {
    intent
        .validate()
        .map_err(|_| invalid("invalid local decision query intent"))?;
    let local = endpoint(db)?
        .ok_or_else(|| Error::Deny("local decision query requires a registered endpoint".into()))?;
    let source_local = stable_endpoint(&local.endpoint, &intent.source_work.endpoint);
    let target_local = stable_endpoint(&local.endpoint, &intent.target);
    let direction = match (source_local, target_local) {
        (true, false) => "outbound",
        (false, true) => "inbound",
        _ => {
            return Err(Error::Deny(
                "decision query does not name one exact local endpoint".into(),
            ))
        }
    };
    if let Some(recorded) = read_recorded(
        db,
        &intent.source_work.endpoint,
        &intent.operation_id,
        direction,
    )? {
        verify_original(&recorded, intent)?;
        return Ok(Some(recorded.decision));
    }
    if direction == "outbound" {
        let source = &intent.source_work.endpoint;
        let pending: Option<(String, String)> = db
            .query_row(
                "SELECT intent,digest FROM remote_operations
            WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4
            AND direction='outbound' AND receipt IS NULL AND decision_kind IS NULL",
                params![
                    source.account_subject,
                    source.device_id,
                    source.endpoint_id,
                    intent.operation_id
                ],
                |r| Ok((row_text(r, 0, MAX_STORED_JSON)?, row_text(r, 1, 71)?)),
            )
            .optional()?;
        if let Some((raw, checksum)) = pending {
            let original = MessageIntent::from_slice(raw.as_bytes())
                .map_err(|_| corrupt("invalid pending source original intent"))?;
            if original != *intent
                || intent
                    .digest()
                    .map_err(|_| invalid("invalid local original intent"))?
                    != checksum
            {
                return Err(Error::Conflict(
                    "local query conflicts with the immutable pending source intent".into(),
                ));
            }
        }
    }
    super::retention::require_live_namespaces(db, &intent.source_work.endpoint, &intent.target)?;
    registered(db, &local)?;
    Ok(None)
}

pub(crate) fn query_decision(
    db: &Connection,
    peer: &VerifiedRemotePeer,
    operation_id: &str,
    expected_digest: &str,
) -> Result<Option<MessageDecision>, Error> {
    query_endpoints(
        db,
        &peer.source,
        &peer.target,
        operation_id,
        expected_digest,
    )
}

pub(crate) fn query_endpoint_decision(
    db: &Connection,
    peer: &super::broker::VerifiedEndpointPeer,
    operation_id: &str,
    expected_digest: &str,
) -> Result<Option<MessageDecision>, Error> {
    query_endpoints(
        db,
        peer.source(),
        peer.target(),
        operation_id,
        expected_digest,
    )
}

pub(crate) fn query_endpoint_original(
    db: &Connection,
    peer: &super::broker::VerifiedEndpointPeer,
    original: &ox_host_wire::remote_broker::OriginalOperationRef,
) -> Result<Option<MessageDecision>, Error> {
    query_endpoint_decision(db, peer, &original.operation_id, &original.intent_digest)
}

fn query_endpoints(
    db: &Connection,
    source: &HostBinding,
    target: &HostBinding,
    operation_id: &str,
    expected_digest: &str,
) -> Result<Option<MessageDecision>, Error> {
    validate_endpoints(source, target)?;
    if let Some(recorded) = read_recorded(db, &source.endpoint, operation_id, "inbound")? {
        if let Some(intent) = &recorded.intent {
            authenticated_endpoints(source, target, intent)?;
        } else {
            let fence = super::retention::lookup_fence(db, &source.endpoint, operation_id)?
                .ok_or_else(|| corrupt("missing compacted principal provenance"))?;
            if !stable_endpoint(&source.endpoint, &fence.original.source_work.endpoint)
                || !stable_endpoint(&target.endpoint, &fence.original.target)
            {
                return Err(Error::Deny(
                    "authenticated peer does not own compacted original decision".into(),
                ));
            }
        }
        if expected_digest != recorded.digest {
            return Err(Error::Conflict(
                "original operation digest conflicts with its decision".into(),
            ));
        }
        return Ok(Some(recorded.decision));
    }
    super::retention::require_live_namespaces(db, &source.endpoint, &target.endpoint)?;
    registered(db, target)?;
    Ok(None)
}

enum Preflight {
    Direct {
        expiry: u64,
    },
    Continued {
        authorization: ContinuationAuthorization,
        expiry: u64,
    },
    Refused(RefusalReason),
}

fn original_authority(
    db: &Connection,
    intent: &MessageIntent,
    peer: &VerifiedRemotePeer,
    require_proof: bool,
) -> Result<GrantSpec, Error> {
    let history = grant_revision(db, &intent.grant.grant_id, intent.grant.revision.0)?
        .ok_or_else(|| corrupt("original issued grant history is unavailable"))?;
    if !matches!(history.kind, GrantRevisionKind::Issued) {
        return Err(Error::Deny(
            "original grant revision was not an issued authority".into(),
        ));
    }
    history
        .spec
        .validate_for(intent)
        .map_err(|_| Error::Deny("original issued grant does not cover this message".into()))?;
    if require_proof && !same_hash(&history.proof_hash, &peer.proof_hash) {
        return Err(Error::Deny(
            "original grant proof does not authenticate this message".into(),
        ));
    }
    let binding = conversation_revision(db, &intent.conversation_id, intent.binding_revision.0)?
        .ok_or_else(|| corrupt("original conversation binding history is unavailable"))?;
    if binding.revision != intent.binding_revision.0
        || binding.source != intent.source_work.endpoint
        || binding.target != intent.target
        || binding.target_scope != intent.target_scope
    {
        return Err(Error::Deny(
            "original conversation binding does not cover this message".into(),
        ));
    }
    Ok(history.spec)
}

fn exact_work_closed(db: &Connection, scope: &TargetScope) -> Result<bool, Error> {
    let TargetScope::ExactWork { work_ref } = scope else {
        return Ok(false);
    };
    let state: Option<String> = db
        .query_row(
            "SELECT state FROM admissions WHERE session_id=?1 AND id=?2",
            params![work_ref.session_id, work_ref.admission_id],
            |r| row_text(r, 0, 16),
        )
        .optional()?;
    match state.as_deref() {
        Some("completed" | "stopped" | "cancelled") => Ok(true),
        Some(_) => Ok(false),
        None => Err(corrupt("exact-work admission history is unavailable")),
    }
}

fn preflight(
    db: &Connection,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    continuation: Option<&ContinuationAuthorization>,
    now: u64,
    limits: &Limits,
) -> Result<Preflight, Error> {
    mail::authenticated(peer, intent)?;
    registered(db, &peer.target)?;
    if let Some(authorization) = continuation {
        original_authority(db, intent, peer, false)?;
        let authorization =
            super::continuation::verify_for_delivery(db, peer, intent, authorization, now)?;
        if exact_work_closed(db, &intent.target_scope)? {
            return Ok(Preflight::Refused(RefusalReason::ExactWorkClosed));
        }
        mail::quota(intent.text.len(), limits)?;
        return Ok(Preflight::Continued {
            expiry: authorization.expires_at_ms.0,
            authorization,
        });
    }
    let original = original_authority(db, intent, peer, true)?;
    let (head_raw, revoked): (String, bool) = db
        .query_row(
            "SELECT spec,revoked FROM remote_grants WHERE grant_id=?1",
            [&intent.grant.grant_id],
            |r| Ok((row_text(r, 0, 16384)?, r.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| corrupt("current grant custody is unavailable"))?;
    let head: GrantSpec = decode(&head_raw)?;
    if revoked {
        return Ok(Preflight::Refused(RefusalReason::GrantRevoked));
    }
    if now < original.created_at_ms.0 {
        return Err(Error::Deny("original grant is not yet valid".into()));
    }
    if now >= intent.requested_expiry_ms.0 {
        return Ok(Preflight::Refused(RefusalReason::IntentExpired));
    }
    if now >= original.expires_at_ms.0 {
        return Ok(Preflight::Refused(RefusalReason::GrantExpired));
    }
    if exact_work_closed(db, &intent.target_scope)? {
        return Ok(Preflight::Refused(RefusalReason::ExactWorkClosed));
    }
    if head != original {
        return Err(Error::Conflict(
            "grant changed; original intent requires explicit continuation".into(),
        ));
    }
    conversation(
        db,
        &intent.conversation_id,
        &intent.source_work.endpoint,
        &intent.target,
        &intent.target_scope,
    )?;
    mail::quota(intent.text.len(), limits)?;
    Ok(Preflight::Direct {
        expiry: intent.requested_expiry_ms.0.min(original.expires_at_ms.0),
    })
}

fn commit_refusal(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    checksum: &str,
    reason: RefusalReason,
    now: u64,
) -> Result<MessageDecision, Error> {
    let identity = store_identity(tx)?;
    let refused = MessageRefusal::new(
        intent,
        peer.target.clone(),
        identity.store_incarnation,
        reason,
        DecimalU64(now),
        DecimalU64(1),
    )
    .map_err(|_| corrupt("cannot construct terminal refusal"))?;
    let source = &intent.source_work.endpoint;
    let raw = encode(&refused)?;
    tx.execute("INSERT INTO remote_operations(source_account,source_device,source_endpoint,operation_id,digest,intent,
        receipt,direction,decision_kind,message_id,source_identity,target_identity,target_scope,decided_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7,'inbound','refused',?8,?9,?10,?11,?12)",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id,checksum,encode(intent)?,raw,
            intent.message_id,encode(source)?,encode(&intent.target)?,encode(&intent.target_scope)?,integer(now)?])?;
    event(
        tx,
        &intent.operation_id,
        "inbox_refused",
        &refused.receipt_digest,
    )?;
    Ok(MessageDecision::Refused(refused))
}

pub(crate) fn decide_message(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    continuation: Option<&ContinuationAuthorization>,
    now: u64,
    limits: &Limits,
) -> Result<MessageDecision, Error> {
    decide_message_at(tx, peer, intent, continuation, || Ok(now), limits)
}

pub(crate) fn decide_message_at(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    continuation: Option<&ContinuationAuthorization>,
    mut clock: impl FnMut() -> Result<u64, Error>,
    limits: &Limits,
) -> Result<MessageDecision, Error> {
    let checksum = intent
        .digest()
        .map_err(|_| invalid("invalid message intent"))?;
    validate_peer(peer)?;
    super::retention::require_live_namespaces(tx, &intent.source_work.endpoint, &intent.target)?;
    if let Some(recorded) = query_decision(tx, peer, &intent.operation_id, &checksum)? {
        return Ok(recorded);
    }
    mail::message_identity_available(tx, intent)?;
    let started_at = clock()?;
    let checked = preflight(tx, peer, intent, continuation, started_at, limits)?;
    let now = clock()?;
    if now < started_at {
        return Err(Error::Deny(
            "wall clock moved backwards during delivery preflight".into(),
        ));
    }
    let checked = match checked {
        Preflight::Direct { expiry } if now >= expiry => {
            Preflight::Refused(if now >= intent.requested_expiry_ms.0 {
                RefusalReason::IntentExpired
            } else {
                RefusalReason::GrantExpired
            })
        }
        Preflight::Continued { expiry, .. } if now >= expiry => {
            return Err(Error::Deny(
                "continuation authority expired during delivery preflight".into(),
            ))
        }
        other => other,
    };
    match checked {
        Preflight::Refused(reason) => commit_refusal(tx, peer, intent, &checksum, reason, now),
        Preflight::Direct { expiry } => {
            let identity = store_identity(tx)?;
            let accepted = mail::insert_accepted(tx, intent, &checksum, expiry, |sequence| {
                MessageAcceptance::new(
                    intent,
                    peer.target.clone(),
                    identity.store_incarnation,
                    DecimalU64(sequence),
                    DecimalU64(now),
                    DecimalU64(expiry),
                    DecimalU64(1),
                )
                .map(DeliveryAcceptance::Direct)
                .map_err(|_| corrupt("cannot construct direct acceptance"))
            })?;
            Ok(MessageDecision::Accepted(accepted))
        }
        Preflight::Continued {
            authorization,
            expiry,
        } => {
            let accepted = mail::insert_accepted(tx, intent, &checksum, expiry, |sequence| {
                ContinuedAcceptance::new(
                    intent,
                    authorization,
                    DecimalU64(sequence),
                    DecimalU64(now),
                    DecimalU64(expiry),
                    DecimalU64(1),
                )
                .map(DeliveryAcceptance::Continued)
                .map_err(|_| corrupt("cannot construct continued acceptance"))
            })?;
            Ok(MessageDecision::Accepted(accepted))
        }
    }
}

pub(crate) fn reconcile_decision(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    decision: &MessageDecision,
) -> Result<MessageDecision, Error> {
    reconcile_endpoints(tx, &peer.source, &peer.target, intent, decision)
}

pub(crate) fn reconcile_endpoint_decision(
    tx: &Transaction<'_>,
    peer: &super::broker::VerifiedEndpointPeer,
    intent: &MessageIntent,
    decision: &MessageDecision,
) -> Result<MessageDecision, Error> {
    reconcile_endpoints(tx, peer.source(), peer.target(), intent, decision)
}

fn reconcile_endpoints(
    tx: &Transaction<'_>,
    source_binding: &HostBinding,
    target_binding: &HostBinding,
    intent: &MessageIntent,
    decision: &MessageDecision,
) -> Result<MessageDecision, Error> {
    authenticated_endpoints(source_binding, target_binding, intent)?;
    super::retention::require_live_namespaces(tx, &intent.source_work.endpoint, &intent.target)?;
    decision
        .validate_for(intent)
        .map_err(|_| Error::Deny("remote decision does not match original source intent".into()))?;
    let target = match decision {
        MessageDecision::Accepted(receipt) => receipt.target_binding(),
        MessageDecision::Refused(receipt) => &receipt.target,
    };
    if !stable_endpoint(&target.endpoint, &target_binding.endpoint) {
        return Err(Error::Deny(
            "authenticated receiver does not own this decision".into(),
        ));
    }
    if let Some(recorded) = read_recorded(
        tx,
        &intent.source_work.endpoint,
        &intent.operation_id,
        "outbound",
    )? {
        verify_original(&recorded, intent)?;
        return Ok(recorded.decision);
    }
    let source = &intent.source_work.endpoint;
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT intent,digest FROM remote_outbox
        WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![
                source.account_subject,
                source.device_id,
                source.endpoint_id,
                intent.operation_id
            ],
            |r| {
                Ok((
                    row_text(r, 0, MAX_STORED_JSON)?,
                    row_text(r, 1, 71)?,
                ))
            },
        )
        .optional()?;
    let (raw_original, checksum) =
        row.ok_or_else(|| Error::Deny("original source outbox does not exist".into()))?;
    let original: MessageIntent = decode(&raw_original)?;
    if original != *intent
        || intent
            .digest()
            .map_err(|_| invalid("invalid source original intent"))?
            != checksum
    {
        return Err(Error::Conflict(
            "source operation conflicts with the original outbox".into(),
        ));
    }
    let (kind, raw_receipt, acceptance) = match decision {
        MessageDecision::Accepted(receipt) => {
            ("accepted", encode(receipt)?, Some(encode(receipt)?))
        }
        MessageDecision::Refused(receipt) => ("refused", encode(receipt)?, None),
    };
    let changed = tx.execute("UPDATE remote_operations SET receipt=?5,decision_kind=?6,message_id=?7,
        source_identity=?8,target_identity=?9,target_scope=?10,decided_at=?11 WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND direction='outbound'
        AND receipt IS NULL AND decision_kind IS NULL AND digest=?12",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id,raw_receipt,kind,
            intent.message_id,encode(source)?,encode(&intent.target)?,encode(&intent.target_scope)?,integer(match decision {
                MessageDecision::Accepted(receipt)=>receipt.accepted_at_ms().0,
                MessageDecision::Refused(receipt)=>receipt.refused_at_ms.0,
            })?,checksum])?;
    if changed != 1 {
        return Err(corrupt(
            "source outbox has no matching undecided canonical operation",
        ));
    }
    let changed = tx.execute("UPDATE remote_outbox SET state=?5,acceptance=?6 WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND state IN('queued','dispatched_unknown')",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id,kind,acceptance])?;
    if changed != 1 {
        return Err(corrupt(
            "source outbox changed while settling canonical decision",
        ));
    }
    event(
        tx,
        &intent.operation_id,
        if kind == "accepted" {
            "outbox_accepted"
        } else {
            "outbox_refused"
        },
        decision.receipt_digest(),
    )?;
    super::maintenance::settle_dispatch(tx,intent,decision)?;
    Ok(decision.clone())
}
