use super::*;
use storage::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize)]
struct Payload {
    version: u32, boot: String, from: PeerRef, to: PeerRef, id: String,
    text: String, link: String, revision: u64,
}
struct Message { key: String, payload: Payload, state: String }
fn key(boot: &str, from: &PeerRef, id: &str) -> Result<String, Error> {
    Ok(format!("peer-{}", digest(&("oxv1-peer-delivery-v1", boot, from, id))?))
}
fn message(db: &Connection, expected: &str) -> Result<Message, Error> {
    let mut query = db.prepare("SELECT payload,state FROM peer_messages WHERE key=?1")?;
    let mut rows = query.query([expected])?;
    let row = rows.next()?.ok_or_else(|| Error::Deny("peer delivery key not found".into()))?;
    let raw = text(row, 0, FRAME)?;
    let payload: Payload = decode(&raw)?;
    let state = text(row, 1, 16)?;
    Ok(Message { key: expected.into(), payload, state })
}
fn receipt(message: &Message) -> Result<Value, Error> {
    bounded(json!({"status":"delivered","key":message.key,"id":message.payload.id,
        "to":message.payload.to,"revision":message.payload.revision}))
}

pub(super) fn status(db: &Connection, actor: &PeerRef, id: &str) -> Result<Value, Error> {
    let key = {
        let mut query = db.prepare("SELECT key FROM peer_messages WHERE source_session=?1 AND source_operation=?2 AND id=?3")?;
        let mut rows = query.query(params![actor.session, actor.operation, id])?;
        let row = rows.next()?.ok_or_else(|| Error::Deny("own peer message id not found".into()))?;
        text(row, 0, 69)?
    };
    let stored = message(db, &key)?;
    let status = match stored.state.as_str() {
        "pending" => "delivered",
        "acknowledged" => "read",
        other => other,
    };
    bounded(json!({"status":status,"key":stored.key,"id":stored.payload.id,
        "to":stored.payload.to,"revision":stored.payload.revision}))
}

fn usage(db: &Connection, boot: &str, peer: &PeerRef, sent: bool) -> Result<(usize, usize, usize), Error> {
    let predicate = if sent { "source_session=?1 AND source_operation=?2" } else { "target_session=?1 AND target_operation=?2" };
    let sql = format!("SELECT COUNT(*),COALESCE(SUM(boot=?3 AND state='pending'),0),
        COALESCE(SUM(CASE WHEN boot=?3 AND state='pending' THEN bytes ELSE 0 END),0) FROM peer_messages WHERE {predicate}");
    let (retained, pending, bytes): (i64, i64, i64) = db.query_row(&sql,
        params![peer.session, peer.operation, boot], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let count = |n| usize::try_from(n).map_err(|_| corrupt("invalid peer queue counter"));
    Ok((count(retained)?, count(pending)?, count(bytes)?))
}
fn reserve(db: &Connection, boot: &str, peer: &PeerRef, policy: &PeerPolicy, sent: bool, bytes: usize) -> Result<(), Error> {
    let (retained, pending, pending_bytes) = usage(db, boot, peer, sent)?;
    let history = if sent { policy.max_sent_messages } else { policy.max_received_messages };
    if retained >= history || pending >= policy.max_pending_messages
        || pending_bytes.checked_add(bytes).is_none_or(|n| n > policy.max_pending_bytes) {
        return Err(Error::Budget("peer retained history or pending queue is full".into()));
    }
    Ok(())
}

pub(super) fn post(tx: &Transaction<'_>, boot: &str, actor: &PeerRef, sender: &Admission,
    id: &str, to: &PeerRef, body: &str) -> Result<Value, Error> {
    valid_ref(to)?;
    if !crate::host::runtime::identity(id) { return Err(Error::Usage("peer message id must be a bounded native identity".into())); }
    let previous: Option<String> = {
        let mut query = tx.prepare("SELECT key FROM peer_messages WHERE source_session=?1 AND source_operation=?2 AND id=?3")?;
        let mut rows = query.query(params![actor.session, actor.operation, id])?;
        rows.next()?.map(|row| text(row, 0, 69)).transpose()?
    };
    if let Some(previous) = previous {
        let stored = message(tx, &previous)?;
        if stored.payload.from != *actor || stored.payload.id != id || stored.payload.to != *to || stored.payload.text != body {
            return Err(Error::Conflict("changed peer post replay".into()));
        }
        return receipt(&stored);
    }
    active(tx, actor, sender)?;
    let receiver = admitted(tx, to)?;
    active(tx, to, &receiver)?;
    let link_id = link_key(boot, actor, to)?;
    let link = read_link(tx, &link_id)?.filter(|link| link.linked)
        .ok_or_else(|| Error::Deny("peer admissions are not explicitly linked".into()))?;
    if body.len() > sender.policy.max_message_bytes || body.len() > receiver.policy.max_message_bytes {
        return Err(Error::Budget("peer message exceeds accepted byte limit".into()));
    }
    reserve(tx, boot, actor, &sender.policy, true, body.len())?;
    reserve(tx, boot, to, &receiver.policy, false, body.len())?;
    let payload = Payload { version: 1, boot: boot.into(), from: actor.clone(), to: to.clone(),
        id: id.into(), text: body.into(), link: link_id, revision: link.revision };
    let raw = crate::bounded_json::encode(&payload, FRAME, false)?;
    let key = key(boot, actor, id)?;
    let result = bounded(json!({"status":"delivered","key":key,"id":id,"to":to,"revision":link.revision}))?;
    tx.execute("INSERT INTO peer_messages(key,boot,source_session,source_operation,target_session,target_operation,id,
        link_key,link_revision,bytes,payload,digest,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'pending')",
        params![key, boot, actor.session, actor.operation, to.session, to.operation, id,
            payload.link, link.revision, body.len(), raw, digest(&(&payload, "pending"))?])?;
    Ok(result)
}

pub(super) fn receive(tx: &Transaction<'_>, boot: &str, actor: &PeerRef, policy: &PeerPolicy, limit: Option<u16>) -> Result<Value, Error> {
    let limit = limit.map_or(policy.max_receive_messages, usize::from);
    if limit > policy.max_receive_messages { return Err(Error::Budget("peer receive exceeds accepted page limit".into())); }
    let mut query = tx.prepare("SELECT key,payload FROM peer_messages WHERE boot=?1 AND target_session=?2 AND target_operation=?3 AND state='pending' ORDER BY seq LIMIT ?4")?;
    let mut rows = query.query(params![boot, actor.session, actor.operation, limit.saturating_add(1)])?;
    let mut messages = Vec::new();
    let mut has_more = false;
    while let Some(row) = rows.next()? {
        if messages.len() == limit {
            has_more = true;
            break;
        }
        let key = text(row, 0, 69)?;
        let payload: Payload = decode(&text(row, 1, FRAME)?)?;
        messages.push(json!({"key":key,"id":payload.id,"from":payload.from,
            "text":payload.text,"revision":payload.revision}));
    }
    bounded(json!({"has_more":has_more,"messages":messages}))
}

pub(super) fn ack(tx: &Transaction<'_>, boot: &str, actor: &PeerRef, policy: &PeerPolicy, keys: &[String]) -> Result<Value, Error> {
    if keys.len() > policy.max_ack_messages { return Err(Error::Budget("peer ack batch exceeds accepted limit".into())); }
    let mut seen = BTreeSet::new();
    let mut acknowledged = Vec::new();
    let mut pending = Vec::new();
    for key in keys {
        if !seen.insert(key.as_str()) { continue; }
        let Ok(stored) = message(tx, key) else { continue; };
        if stored.payload.to != *actor || stored.payload.boot != boot { continue; }
        match stored.state.as_str() {
            "pending" => pending.push((key, digest(&(&stored.payload, "acknowledged"))?)),
            "acknowledged" => {},
            _ => continue,
        }
        acknowledged.push(key);
    }
    let result = bounded(json!({"count":acknowledged.len(),"acknowledged":acknowledged}))?;
    for (key, checksum) in pending {
        if tx.execute("UPDATE peer_messages SET state='acknowledged',digest=?2 WHERE key=?1 AND state='pending'", params![key, checksum])? != 1 {
            return Err(corrupt("peer ack lost its pending delivery"));
        }
    }
    Ok(result)
}

pub(super) fn revoke_pending(tx: &Transaction<'_>, link_id: &str) -> Result<(), Error> {
    let count: i64 = tx.query_row("SELECT COUNT(*) FROM peer_messages WHERE link_key=?1 AND state='pending'", [link_id], |r| r.get(0))?;
    if count == 0 { return Ok(()); }
    let mut query = tx.prepare("SELECT key FROM peer_messages WHERE link_key=?1 AND state='pending' ORDER BY seq")?;
    let mut rows = query.query(params![link_id])?;
    let mut changes = Vec::new();
    while let Some(row) = rows.next()? {
        let key = text(row, 0, 69)?;
        let stored = message(tx, &key)?;
        changes.push((key, digest(&(&stored.payload, "revoked"))?));
    }
    drop(rows); drop(query);
    for (key, checksum) in changes {
        if tx.execute("UPDATE peer_messages SET state='revoked',digest=?2 WHERE key=?1 AND state='pending'", params![key, checksum])? != 1 {
            return Err(corrupt("peer revocation lost its pending delivery"));
        }
    }
    Ok(())
}
