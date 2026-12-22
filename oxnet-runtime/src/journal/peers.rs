use crate::Error;
use oxv1_wire::host::{PeerPolicy, PeerRef, PeerRequest};
use rusqlite::{params, Connection, Transaction};
use serde_json::{json, Value};

mod storage;
mod mail;
mod tool;
use storage::*;

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS peer_links(
        key TEXT PRIMARY KEY,boot TEXT NOT NULL,left_session TEXT NOT NULL,left_operation TEXT NOT NULL,
        right_session TEXT NOT NULL,right_operation TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0),
        linked INTEGER NOT NULL CHECK(linked IN (0,1)),digest TEXT NOT NULL,
        UNIQUE(boot,left_session,left_operation,right_session,right_operation));
        CREATE INDEX IF NOT EXISTS peer_links_left ON peer_links(boot,left_session,left_operation,linked);
        CREATE INDEX IF NOT EXISTS peer_links_right ON peer_links(boot,right_session,right_operation,linked);
        CREATE INDEX IF NOT EXISTS peer_links_left_history ON peer_links(left_session,left_operation);
        CREATE INDEX IF NOT EXISTS peer_links_right_history ON peer_links(right_session,right_operation);
        CREATE TABLE IF NOT EXISTS peer_messages(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,key TEXT NOT NULL UNIQUE,boot TEXT NOT NULL,
        source_session TEXT NOT NULL,source_operation TEXT NOT NULL,target_session TEXT NOT NULL,target_operation TEXT NOT NULL,
        id TEXT NOT NULL,link_key TEXT NOT NULL,link_revision INTEGER NOT NULL CHECK(link_revision>0),
        bytes INTEGER NOT NULL CHECK(bytes>=0),payload TEXT NOT NULL,digest TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','acknowledged','revoked')),
        UNIQUE(source_session,source_operation,id));
        CREATE INDEX IF NOT EXISTS peer_messages_inbox ON peer_messages(target_session,target_operation,boot,state,seq);
        CREATE INDEX IF NOT EXISTS peer_messages_outbox ON peer_messages(source_session,source_operation,boot,state);
        CREATE INDEX IF NOT EXISTS peer_messages_link ON peer_messages(link_key,link_revision,state);
        CREATE TABLE IF NOT EXISTS peer_tool_results(
        execution_id TEXT NOT NULL,call_id TEXT NOT NULL,boot TEXT NOT NULL,session_id TEXT NOT NULL,
        admission_id TEXT NOT NULL,generation INTEGER NOT NULL,dispatch INTEGER NOT NULL,
        revision INTEGER NOT NULL,lease_epoch INTEGER NOT NULL,arguments TEXT NOT NULL,
        result TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(execution_id,call_id));")?;
    Ok(())
}

fn linked_count(db: &Connection, boot: &str, peer: &PeerRef) -> Result<usize, Error> {
    let count: i64 = db.query_row("SELECT COUNT(*) FROM peer_links WHERE boot=?1 AND linked!=0
        AND ((left_session=?2 AND left_operation=?3) OR (right_session=?2 AND right_operation=?3))",
        params![boot, peer.session, peer.operation], |r| r.get(0))?;
    usize::try_from(count).map_err(|_| corrupt("invalid peer link count"))
}

fn retained_link_count(db: &Connection, peer: &PeerRef) -> Result<usize, Error> {
    let count: i64 = db.query_row("SELECT COUNT(*) FROM peer_links
        WHERE (left_session=?1 AND left_operation=?2) OR (right_session=?1 AND right_operation=?2)",
        params![peer.session, peer.operation], |r| r.get(0))?;
    usize::try_from(count).map_err(|_| corrupt("invalid retained peer link count"))
}

pub(crate) fn link(tx: &Transaction<'_>, boot: &str, left: &PeerRef, right: &PeerRef,
    linked: bool, expected_revision: u64) -> Result<Value, Error> {
    current_boot(tx, boot)?;
    let (left, right) = pair(left, right)?;
    let left_admission = admitted(tx, left)?;
    let right_admission = admitted(tx, right)?;
    let key = link_key(boot, left, right)?;
    let previous = read_link(tx, &key)?;
    if let Some(previous) = &previous {
        if previous.linked == linked { return bounded(link_receipt(previous)?); }
    }
    let expected_revision = previous.as_ref().map_or(expected_revision, |previous| previous.revision);
    let expected_next = expected_revision.checked_add(1).filter(|n| *n <= i64::MAX as u64)
        .ok_or_else(|| Error::Usage("peer revision exceeds storage range".into()))?;
    if previous.is_none() {
        for (peer, policy) in [(left, &left_admission.policy), (right, &right_admission.policy)] {
            if retained_link_count(tx, peer)? >= policy.max_peers {
                return Err(Error::Budget("accepted retained peer link count is exhausted".into()));
            }
        }
    }
    if linked || previous.is_none() {
        active(tx, left, &left_admission)?;
        active(tx, right, &right_admission)?;
    }
    if linked {
        for (peer, policy) in [(left, &left_admission.policy), (right, &right_admission.policy)] {
            if linked_count(tx, boot, peer)? >= policy.max_peers {
                return Err(Error::Budget("accepted peer count is exhausted".into()));
            }
        }
    }
    let next = Link { boot: boot.into(), left: left.clone(), right: right.clone(), revision: expected_next, linked };
    let result = bounded(link_receipt(&next)?)?;
    let checksum = digest(&next)?;
    mail::revoke_pending(tx, &key)?;
    if previous.is_some() {
        let changed = tx.execute("UPDATE peer_links SET revision=?2,linked=?3,digest=?4 WHERE key=?1 AND revision=?5",
            params![key, expected_next, linked, checksum, expected_revision])?;
        if changed != 1 { return Err(Error::Conflict("peer link revision changed".into())); }
    } else {
        tx.execute("INSERT INTO peer_links(key,boot,left_session,left_operation,right_session,right_operation,revision,linked,digest)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![key, boot, left.session, left.operation, right.session, right.operation, expected_next, linked, checksum])?;
    }
    Ok(result)
}

fn list(tx: &Transaction<'_>, boot: &str, actor: &PeerRef, policy: &PeerPolicy) -> Result<Value, Error> {
    let mut query = tx.prepare("SELECT key FROM peer_links WHERE boot=?1 AND linked!=0
        AND ((left_session=?2 AND left_operation=?3) OR (right_session=?2 AND right_operation=?3)) LIMIT ?4")?;
    let mut rows = query.query(params![boot, actor.session, actor.operation, policy.max_peers])?;
    let mut peers = Vec::new();
    while let Some(row) = rows.next()? {
        let key = text(row, 0, 64)?;
        let Some(link) = read_link(tx, &key)? else { continue; };
        let other = if &link.left == actor { link.right } else { link.left };
        if admitted(tx, &other).is_err() { continue; }
        peers.push((other, link.revision));
    }
    peers.sort_by(|a, b| a.0.cmp(&b.0));
    bounded(json!({"peers":peers.into_iter().map(|(peer,revision)|json!({"peer":peer,"revision":revision})).collect::<Vec<_>>()}))
}

pub(crate) fn action(tx: &Transaction<'_>, boot: &str, actor: &PeerRef, request: &PeerRequest) -> Result<Value, Error> {
    current_boot(tx, boot)?;
    valid_ref(actor)?;
    crate::bounded_json::measure(request, RESULT_LIMIT)?;
    let admission = admitted(tx, actor)?;
    if let PeerRequest::Post { id, to, text } = request {
        return mail::post(tx, boot, actor, &admission, id, to, text);
    }
    if let PeerRequest::Status { id } = request {
        return mail::status(tx, actor, id);
    }
    active(tx, actor, &admission)?;
    match request {
        PeerRequest::List {} => list(tx, boot, actor, &admission.policy),
        PeerRequest::Receive { limit } => mail::receive(tx, boot, actor, &admission.policy, *limit),
        PeerRequest::Ack { keys } => mail::ack(tx, boot, actor, &admission.policy, keys),
        PeerRequest::Post { .. } | PeerRequest::Status { .. } => unreachable!("sender receipt paths handled above"),
    }
}
