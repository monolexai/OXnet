use super::*;
use ox_host_wire::remote::DecimalU64;
use ox_host_wire::remote_decision::MessageDecision;
use std::collections::BTreeSet;

pub(super) const MAX_RECEIPT: usize = 32768;
const INBOX_COLUMNS: &str = "intent,digest,receipt,consumed_by,acknowledged,seq,target_scope,grant_id,expires_at,disposition,bytes,source_account,source_device,source_endpoint,operation_id,message_id,conversation_id";

fn effective_scope<'a>(
    intent: &'a MessageIntent,
    receipt: &'a DeliveryAcceptance,
) -> &'a TargetScope {
    receipt
        .authorization()
        .map_or(&intent.target_scope, |auth| {
            &auth.current_grant.target_scope
        })
}
fn effective_grant<'a>(intent: &'a MessageIntent, receipt: &'a DeliveryAcceptance) -> &'a str {
    receipt
        .authorization()
        .map_or(intent.grant.grant_id.as_str(), |auth| {
            auth.current_grant.grant_id.as_str()
        })
}

pub(super) fn page_charge(bytes: &mut usize, entry: &impl Serialize) -> Result<bool, Error> {
    let ceiling = ox_host_wire::remote::MAX_RESPONSE_BYTES - 4096;
    let remaining = ceiling.saturating_sub(*bytes);
    let Ok(measured) = crate::bounded_json::measure(entry, remaining) else {
        return Ok(false);
    };
    match bytes
        .checked_add(measured)
        .and_then(|n| n.checked_add(1))
        .filter(|n| *n <= ceiling)
    {
        Some(next) => {
            *bytes = next;
            Ok(true)
        }
        None => Ok(false),
    }
}

pub(super) fn intent_digest(intent: &MessageIntent) -> Result<String, Error> {
    intent
        .digest()
        .map_err(|_| invalid("invalid message intent"))
}

fn native_work(db: &Connection, work: &WorkRef) -> Result<(), Error> {
    work.validate()
        .map_err(|_| invalid("invalid native work identity"))?;
    registered_endpoint(db, &work.endpoint)?;
    let present: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM admissions
        WHERE session_id=?1 AND id=?2 AND state IN('queued','running'))",
        params![work.session_id, work.admission_id],
        |r| r.get(0),
    )?;
    if !present {
        return Err(Error::Deny(
            "remote mail requires the exact active local admission".into(),
        ));
    }
    Ok(())
}

pub(super) fn message_identity_available(
    db: &Connection,
    intent: &MessageIntent,
) -> Result<(), Error> {
    let source = &intent.source_work.endpoint;
    let present: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM remote_operations WHERE source_account=?1
            AND source_device=?2 AND source_endpoint=?3 AND (message_id=?4 OR operation_id=?5))
         OR EXISTS(SELECT 1 FROM remote_inbox WHERE source_account=?1
            AND source_device=?2 AND source_endpoint=?3 AND message_id=?4)
         OR EXISTS(SELECT 1 FROM remote_outbox WHERE source_account=?1
            AND source_device=?2 AND source_endpoint=?3 AND message_id=?4)",
        params![
            source.account_subject,
            source.device_id,
            source.endpoint_id,
            intent.message_id,
            intent.operation_id
        ],
        |r| r.get(0),
    )?;
    if present || retention::message_id_fenced(db, intent)? || maintenance::message_fenced(db,intent)? {
        return Err(Error::Conflict(
            "remote message ID is already bound to another original operation".into(),
        ));
    }
    Ok(())
}

pub(super) fn quota(bytes: usize, limits: &Limits) -> Result<(), Error> {
    if bytes > limits.max_message_bytes {
        return Err(Error::Budget("remote message byte quota exceeded".into()));
    }
    Ok(())
}

pub(super) fn read_outbox(
    db: &Connection,
    intent: &MessageIntent,
) -> Result<Option<OutboxEntry>, Error> {
    let source = &intent.source_work.endpoint;
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT intent,digest,state FROM remote_outbox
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
                    row_text(r, 2, 32)?,
                ))
            },
        )
        .optional()?;
    let Some((raw, checksum, state)) = row else {
        if let Some(archived)=maintenance::archive(db,&retention::OperationKey::from_intent(intent))? {
            if archived.intent_digest!=intent_digest(intent)? {return Err(Error::Conflict("archived source identity cannot bind another intent".into()));}
            return Ok(Some(OutboxEntry {intent: intent.clone(), state: "archived".into(), acceptance: None}));
        }
        if let Some(fence) = retention::lookup_fence(db, source, &intent.operation_id)? {
            let decision = fence.decision_for(intent)?;
            return Ok(Some(OutboxEntry {
                intent: intent.clone(),
                state: fence.state,
                acceptance: decision.acceptance().cloned(),
            }));
        }
        let direction:Option<String> = db.query_row("SELECT direction FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id], |r|row_text(r,0,16)).optional()?;
        if direction.is_some_and(|direction| direction != "outbound") {
            return Err(Error::Conflict("operation ID already belongs to an inbound decision".into()));
        }
        return Ok(None);
    };
    let stored: MessageIntent = decode(&raw)?;
    if intent_digest(intent)? != checksum || stored != *intent {
        return Err(Error::Conflict(
            "remote operation ID conflicts with the original intent".into(),
        ));
    }
    let canonical:Option<String> = db.query_row("SELECT receipt FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND direction='outbound'",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id],|r|row_optional_text(r,0,MAX_RECEIPT)).optional()?.flatten();
    let decision = canonical
        .as_deref()
        .map(|raw| {
            MessageDecision::from_slice(raw.as_bytes())
                .map_err(|_| corrupt("invalid stored outbox decision"))
        })
        .transpose()?;
    let acceptance = match decision {
        Some(MessageDecision::Accepted(value)) => Some(value),
        _ => None,
    };
    Ok(Some(OutboxEntry {
        intent: stored,
        state,
        acceptance,
    }))
}

pub(crate) fn enqueue(
    tx: &Transaction<'_>,
    intent: &MessageIntent,
    now: u64,
    limits: &Limits,
) -> Result<OutboxEntry, Error> {
    let checksum = intent_digest(intent)?;
    retention::require_live_namespaces(tx, &intent.source_work.endpoint, &intent.target)?;
    if let Some(stored) = read_outbox(tx, intent)? {
        return Ok(stored);
    }
    message_identity_available(tx, intent)?;
    native_work(tx, &intent.source_work)?;
    if stable_endpoint(&intent.source_work.endpoint, &intent.target) {
        return Err(Error::Deny(
            "remote mail cannot target its own logical endpoint".into(),
        ));
    }
    if intent.requested_expiry_ms.0 <= now {
        return Err(Error::Deny("message expiry already elapsed".into()));
    }
    quota(intent.text.len(), limits)?;
    let source = &intent.source_work.endpoint;
    let raw = encode(intent)?;
    tx.execute("INSERT INTO remote_operations(source_account,source_device,source_endpoint,operation_id,digest,intent,receipt,direction,
        decision_kind,message_id,source_identity,target_identity,target_scope,decided_at)
        VALUES(?1,?2,?3,?4,?5,?6,NULL,'outbound',NULL,?7,?8,?9,?10,NULL)",
        params![source.account_subject, source.device_id, source.endpoint_id, intent.operation_id, checksum, raw,
            intent.message_id,encode(source)?,encode(&intent.target)?,encode(&intent.target_scope)?])?;
    tx.execute("INSERT INTO remote_outbox(source_account,source_device,source_endpoint,operation_id,conversation_id,
        message_id,intent,digest,bytes,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'queued')",
        params![source.account_subject, source.device_id, source.endpoint_id, intent.operation_id,
            intent.conversation_id, intent.message_id, raw, checksum, intent.text.len()])?;
    event(tx, &intent.operation_id, "outbox_queued", &checksum)?;
    Ok(OutboxEntry {
        intent: intent.clone(),
        state: "queued".into(),
        acceptance: None,
    })
}

pub(crate) fn mark_dispatched(
    tx: &Transaction<'_>,
    intent: &MessageIntent,
) -> Result<OutboxEntry, Error> {
    intent_digest(intent)?;
    retention::require_live_namespaces(tx, &intent.source_work.endpoint, &intent.target)?;
    let row = read_outbox(tx, intent)?
        .ok_or_else(|| Error::Deny("outbox intent does not exist".into()))?;
    if row.state != "queued" {
        return Ok(row);
    }
    let source = &intent.source_work.endpoint;
    tx.execute(
        "UPDATE remote_outbox SET state='dispatched_unknown' WHERE source_account=?1 AND
        source_device=?2 AND source_endpoint=?3 AND operation_id=?4 AND state='queued'",
        params![
            source.account_subject,
            source.device_id,
            source.endpoint_id,
            intent.operation_id
        ],
    )?;
    event(
        tx,
        &intent.operation_id,
        "dispatch_unknown",
        &intent_digest(intent)?,
    )?;
    maintenance::note_dispatch(tx,intent)?;
    Ok(OutboxEntry {
        intent: intent.clone(),
        state: "dispatched_unknown".into(),
        acceptance: None,
    })
}

pub(super) fn authenticated(
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
) -> Result<(), Error> {
    if !stable_endpoint(&peer.source.endpoint, &intent.source_work.endpoint)
        || !stable_endpoint(&peer.target.endpoint, &intent.target)
    {
        return Err(Error::Deny(
            "authenticated remote identity does not own this message".into(),
        ));
    }
    Ok(())
}

pub(crate) fn receipt(
    db: &Connection,
    peer: &VerifiedRemotePeer,
    operation_id: &str,
    expected_digest: &str,
) -> Result<Option<MessageAcceptance>, Error> {
    match decision::query_decision(db, peer, operation_id, expected_digest)? {
        None => Ok(None),
        Some(MessageDecision::Accepted(DeliveryAcceptance::Direct(value))) => Ok(Some(value)),
        Some(_) => Err(Error::Custody("legacy direct receipt cannot represent the retained typed decision; query the original decision".into())),
    }
}

pub(super) fn insert_accepted(
    tx: &Transaction<'_>,
    intent: &MessageIntent,
    checksum: &str,
    expiry: u64,
    receipt_builder: impl FnOnce(u64) -> Result<DeliveryAcceptance, Error>,
) -> Result<DeliveryAcceptance, Error> {
    let source = &intent.source_work.endpoint;
    let raw_intent = encode(intent)?;
    tx.execute("INSERT INTO remote_inbox(source_account,source_device,source_endpoint,operation_id,conversation_id,
        message_id,target_scope,grant_id,intent,digest,receipt,bytes,expires_at,disposition)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'',?11,?12,'pending')",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id,
            intent.conversation_id,intent.message_id,encode(&intent.target_scope)?,intent.grant.grant_id,
            raw_intent,checksum,intent.text.len(),integer(expiry)?])?;
    let sequence =
        u64::try_from(tx.last_insert_rowid()).map_err(|_| corrupt("invalid inbox sequence"))?;
    let receipt = receipt_builder(sequence)?;
    let raw_receipt = encode(&receipt)?;
    if raw_receipt.len() > MAX_RECEIPT {
        return Err(invalid("acceptance receipt exceeds storage bound"));
    }
    let changed = tx.execute(
        "UPDATE remote_inbox SET receipt=?2,target_scope=?3,grant_id=?4 WHERE seq=?1",
        params![
            integer(sequence)?,
            raw_receipt,
            encode(effective_scope(intent, &receipt))?,
            effective_grant(intent, &receipt)
        ],
    )?;
    if changed != 1 {
        return Err(corrupt("allocated inbox row disappeared"));
    }
    tx.execute("INSERT INTO remote_operations(source_account,source_device,source_endpoint,operation_id,digest,intent,receipt,direction,
        decision_kind,message_id,source_identity,target_identity,target_scope,decided_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7,'inbound','accepted',?8,?9,?10,?11,?12)",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id,checksum,raw_intent,raw_receipt,
            intent.message_id,encode(source)?,encode(&intent.target)?,encode(&intent.target_scope)?,integer(receipt.accepted_at_ms().0)?])?;
    event(
        tx,
        &intent.operation_id,
        "inbox_accepted",
        receipt.receipt_digest(),
    )?;
    Ok(receipt)
}

pub(crate) fn accept(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    now: u64,
    limits: &Limits,
) -> Result<MessageAcceptance, Error> {
    let checksum = intent_digest(intent)?;
    retention::require_live_namespaces(tx, &intent.source_work.endpoint, &intent.target)?;
    authenticated(peer, intent)?;
    if let Some(accepted) = receipt(tx, peer, &intent.operation_id, &checksum)? {
        return Ok(accepted);
    }
    message_identity_available(tx, intent)?;
    registered(tx, &peer.target)?;
    conversation(
        tx,
        &intent.conversation_id,
        &intent.source_work.endpoint,
        &intent.target,
        &intent.target_scope,
    )?;
    let (raw_grant, proof, revoked): (String, String, bool) = tx
        .query_row(
            "SELECT spec,proof_hash,revoked FROM remote_grants WHERE grant_id=?1",
            [&intent.grant.grant_id],
            |r| Ok((row_text(r, 0, 16384)?, row_text(r, 1, 64)?, r.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| Error::Deny("remote grant does not exist".into()))?;
    let grant: GrantSpec = decode(&raw_grant)?;
    grant
        .validate_for(intent)
        .map_err(|_| Error::Deny("remote grant does not authorize this intent".into()))?;
    if revoked
        || !same_hash(&proof, &peer.proof_hash)
        || now < grant.created_at_ms.0
        || now >= grant.expires_at_ms.0
    {
        return Err(Error::Deny(
            "remote grant is revoked, expired or has invalid proof".into(),
        ));
    }
    let expiry = intent.requested_expiry_ms.0.min(grant.expires_at_ms.0);
    if expiry <= now {
        return Err(Error::Deny("message expiry already elapsed".into()));
    }
    if let TargetScope::ExactWork { work_ref } = &intent.target_scope {
        native_work(tx, work_ref)?;
    }
    quota(intent.text.len(), limits)?;
    let identity = store_identity(tx)?;
    match insert_accepted(tx, intent, &checksum, expiry, |sequence| {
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
        .map_err(|_| corrupt("cannot construct bounded acceptance"))
    })? {
        DeliveryAcceptance::Direct(value) => Ok(value),
        _ => Err(corrupt(
            "legacy acceptance builder returned another contract",
        )),
    }
}

pub(crate) fn reconcile(
    tx: &Transaction<'_>,
    peer: &VerifiedRemotePeer,
    intent: &MessageIntent,
    acceptance: &MessageAcceptance,
) -> Result<OutboxEntry, Error> {
    let decision = MessageDecision::Accepted(DeliveryAcceptance::Direct(acceptance.clone()));
    decision::reconcile_decision(tx, peer, intent, &decision)?;
    read_outbox(tx, intent)?.ok_or_else(|| corrupt("settled outbox disappeared"))
}

pub(crate) fn pending_outbox(db: &Connection, limit: usize) -> Result<(Vec<OutboxEntry>, bool), Error> {
    let (entries, next, _) = pending_outbox_page(db, 0, limit)?;
    Ok((entries, next == 0))
}

pub(crate) fn pending_outbox_page(db: &Connection, after: i64, limit: usize) -> Result<(Vec<OutboxEntry>, i64, bool), Error> {
    if limit == 0 || limit > MAX_PAGE {
        return Err(invalid("invalid outbox page limit"));
    }
    let mut query = db.prepare("SELECT seq,intent FROM remote_outbox WHERE state IN('queued','dispatched_unknown') AND seq>?1 ORDER BY seq LIMIT ?2")?;
    let mut rows = query.query(params![after, limit+1])?;
    let mut result = Vec::new();
    let mut bytes = 2;
    let mut cursor = after;
    let mut skipped = false;
    let mut read = 0;
    while let Some(row) = rows.next()? {
        if read == limit {
            return Ok((result, cursor, skipped));
        }
        let seq = row.get(0)?;
        let entry = row_text(row, 1, MAX_STORED_JSON).ok()
            .and_then(|raw| decode::<MessageIntent>(&raw).ok())
            .and_then(|intent| read_outbox(db, &intent).ok().flatten());
        match entry {
            Some(entry) if page_charge(&mut bytes, &entry)? => result.push(entry),
            Some(_) if !result.is_empty() => return Ok((result, cursor, skipped)),
            _ => skipped = true,
        }
        cursor = seq;
        read += 1;
    }
    Ok((result, 0, skipped))
}

fn read_inbox_row(row: &rusqlite::Row<'_>) -> Result<InboxEntry, Error> {
    let raw = row_text(row, 0, MAX_STORED_JSON)?;
    let receipt_raw = row_text(row, 2, MAX_RECEIPT)?;
    let consumed = row_optional_text(row, 3, 4096)?;
    let acknowledged: bool = row.get(4)?;
    let intent: MessageIntent = decode(&raw)?;
    let acceptance = DeliveryAcceptance::from_slice(receipt_raw.as_bytes())
        .map_err(|_| corrupt("invalid typed inbox acceptance"))?;
    let consumed_by: Option<WorkRef> = consumed.map(|raw| decode(&raw)).transpose()?;
    Ok(InboxEntry {
        intent,
        acceptance,
        consumed_by,
        acknowledged,
    })
}

pub(crate) fn inbox(
    db: &Connection,
    scope: &TargetScope,
    limit: usize,
    now: u64,
) -> Result<Vec<InboxEntry>, Error> {
    if limit == 0 || limit > MAX_PAGE {
        return Err(invalid("invalid inbox page limit"));
    }
    let binding = endpoint(db)?.ok_or_else(|| Error::Deny("remote endpoint is absent".into()))?;
    scope
        .validate_for(&binding.endpoint)
        .map_err(|_| invalid("invalid local inbox scope"))?;
    let mut query = db.prepare(&format!(
        "SELECT {INBOX_COLUMNS} FROM remote_inbox
        WHERE target_scope=?1 AND disposition='pending' AND expires_at>?2 ORDER BY seq LIMIT ?3"
    ))?;
    let mut rows = query.query(params![encode(scope)?, integer(now)?, limit])?;
    let mut result = Vec::new();
    let mut bytes = 2;
    while let Some(row) = rows.next()? {
        let Ok(entry) = read_inbox_row(row) else {
            continue;
        };
        if !page_charge(&mut bytes, &entry)? {
            break;
        }
        result.push(entry);
    }
    Ok(result)
}

fn selected(
    db: &Connection,
    scope: &TargetScope,
    work: &WorkRef,
    ids: &[String],
    now: u64,
    acknowledging: bool,
) -> Result<Vec<(i64, InboxEntry)>, Error> {
    if ids.is_empty() || ids.len() > MAX_PAGE {
        return Err(invalid("invalid message selection size"));
    }
    let mut unique = BTreeSet::new();
    if ids
        .iter()
        .any(|id| !unique.insert(id))
    {
        return Err(invalid("duplicate or invalid selected message ID"));
    }
    native_work(db, work)?;
    scope
        .validate_for(&work.endpoint)
        .map_err(|_| Error::Deny("work does not own recipient scope".into()))?;
    if let TargetScope::ExactWork { work_ref } = scope {
        if work_ref != work {
            return Err(Error::Deny(
                "exact-work mail cannot be inherited by another admission".into(),
            ));
        }
    }
    let scope_raw = encode(scope)?;
    let mut result = Vec::new();
    let mut bytes = 2;
    for id in ids {
        let mut query = db.prepare(&format!(
            "SELECT {INBOX_COLUMNS}
            FROM remote_inbox WHERE target_scope=?1 AND message_id=?2"
        ))?;
        let mut rows = query.query(params![scope_raw, id])?;
        let mut found = false;
        while let Some(row) = rows.next()? {
            found = true;
            let entry = read_inbox_row(row)?;
            let sequence: i64 = row.get(5)?;
            let disposition = row_text(row, 9, 32)?;
            let expiry: u64 = row.get(8)?;
            retention::require_live_namespaces(
                db,
                &entry.intent.source_work.endpoint,
                &entry.acceptance.target_binding().endpoint,
            )?;
            if let Some(consumer) = &entry.consumed_by {
                if consumer != work {
                    return Err(Error::Conflict(
                        "remote message was consumed by another admission".into(),
                    ));
                }
            } else if acknowledging {
                continue;
            } else if disposition != "pending" || expiry <= now {
                return Err(Error::Deny(
                    "remote message is revoked or expired before consumption".into(),
                ));
            }
            if !page_charge(&mut bytes, &entry)? {
                return Err(Error::Budget("remote page response byte quota exhausted".into()));
            }
            result.push((sequence, entry));
        }
        if !found {
            return Err(Error::Deny("selected remote message does not exist in this scope".into()));
        }
    }
    Ok(result)
}

pub(crate) fn consume(
    tx: &Transaction<'_>,
    scope: &TargetScope,
    work: &WorkRef,
    ids: &[String],
    now: u64,
) -> Result<Vec<InboxEntry>, Error> {
    let rows = selected(tx, scope, work, ids, now, false)?;
    let work_raw = encode(work)?;
    let mut result = Vec::new();
    for (sequence, mut entry) in rows {
        if entry.consumed_by.is_none() {
            tx.execute("INSERT INTO remote_mail_consumption(inbox_seq,work_ref,context_digest) VALUES(?1,?2,?3)",
                params![sequence, work_raw, entry.acceptance.intent_digest()])?;
            tx.execute("UPDATE remote_inbox SET disposition='consumed',consumed_by=?2 WHERE seq=?1 AND consumed_by IS NULL",
                params![sequence, work_raw])?;
            event(
                tx,
                &entry.intent.operation_id,
                "message_consumed",
                entry.acceptance.intent_digest(),
            )?;
            entry.consumed_by = Some(work.clone());
        }
        result.push(entry);
    }
    Ok(result)
}

pub(crate) fn acknowledge(
    tx: &Transaction<'_>,
    scope: &TargetScope,
    work: &WorkRef,
    ids: &[String],
    now: u64,
) -> Result<Vec<InboxEntry>, Error> {
    let rows = selected(tx, scope, work, ids, now, true)?;
    let mut result = Vec::new();
    for (sequence, mut entry) in rows {
        if !entry.acknowledged {
            tx.execute(
                "UPDATE remote_inbox SET acknowledged=1 WHERE seq=?1 AND consumed_by IS NOT NULL",
                [sequence],
            )?;
            event(
                tx,
                &entry.intent.operation_id,
                "message_acknowledged",
                entry.acceptance.intent_digest(),
            )?;
            entry.acknowledged = true;
        }
        result.push(entry);
    }
    Ok(result)
}

