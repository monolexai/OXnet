use super::*;
use rusqlite::{Row, types::ValueRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(super) const FRAME: usize = oxv1_wire::DEFAULT_MAX_FRAME_BYTES;
pub(super) const RESULT_LIMIT: usize = FRAME - 4096;

pub(super) fn corrupt(message: &str) -> Error { Error::Custody(message.into()) }
pub(super) fn digest(value: &impl Serialize) -> Result<String, Error> {
    let raw = crate::bounded_json::encode(value, FRAME, false)?;
    Ok(format!("{:x}", Sha256::digest(raw.as_bytes())))
}
pub(super) fn text(row: &Row<'_>, column: usize, limit: usize) -> Result<String, Error> {
    let ValueRef::Text(bytes) = row.get_ref(column)? else { return Err(corrupt("peer stored field is not text")); };
    if bytes.len() > limit { return Err(corrupt("peer stored field exceeds its bound")); }
    Ok(std::str::from_utf8(bytes).map_err(|_| corrupt("peer stored text is not UTF-8"))?.to_owned())
}
pub(super) fn integer(row: &Row<'_>, column: usize) -> Result<i64, Error> {
    match row.get_ref(column)? { ValueRef::Integer(n) => Ok(n), _ => Err(corrupt("peer stored counter is not an integer")) }
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T, Error> {
    serde_json::from_str(raw).map_err(|_| corrupt("invalid typed peer storage"))
}
fn binding_integrity(error: Error) -> Error {
    match error {
        Error::Conflict(reason) => Error::Custody(format!("peer accepted binding integrity: {reason}")),
        Error::Io(_) => Error::Custody("invalid serialized peer accepted binding".into()),
        other => other,
    }
}
pub(super) fn valid_ref(peer: &PeerRef) -> Result<(), Error> {
    peer.validate().map_err(|_| Error::Usage("invalid peer admission identity".into()))
}
pub(super) fn current_boot(db: &Connection, boot: &str) -> Result<(), Error> {
    let current: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)", [boot], |r| r.get(0))?;
    if !current { return Err(corrupt("peer host boot is stale")); }
    Ok(())
}

pub(super) struct Admission {
    pub policy: PeerPolicy,
    pub state: String,
    pub execution: Option<String>,
}
pub(super) fn admitted(db: &Connection, peer: &PeerRef) -> Result<Admission, Error> {
    let mut query = db.prepare("SELECT payload,state,execution_id FROM admissions WHERE session_id=?1 AND id=?2")?;
    let mut rows = query.query(params![peer.session, peer.operation])?;
    let row = rows.next()?.ok_or_else(|| Error::Deny("peer admission does not exist".into()))?;
    let raw = text(row, 0, FRAME)?;
    let state = text(row, 1, 16)?;
    let execution = match row.get_ref(2)? {
        ValueRef::Null => None,
        _ => Some(text(row, 2, 128)?),
    };
    let payload: Value = decode(&raw)?;
    let policy = payload.get("config").and_then(|v| v.get("peer"))
        .filter(|v| v.is_object()).ok_or_else(|| Error::Deny("admission did not accept Peer policy".into()))?;
    let policy: PeerPolicy = serde_json::from_value(policy.clone()).map_err(|_| corrupt("invalid accepted Peer policy"))?;
    let resources = crate::host::resources::load(db, &peer.session, &peer.operation)
        .map_err(binding_integrity)?;
    if !resources.tool_names.as_ref().is_some_and(|names| names.iter().any(|name| name == "Peer")) {
        return Err(Error::Deny("admission did not select Peer".into()));
    }
    Ok(Admission { policy, state, execution })
}

pub(super) fn active(db: &Connection, peer: &PeerRef, admission: &Admission) -> Result<(), Error> {
    match admission.state.as_str() {
        "queued" if admission.execution.is_none() => {}
        "running" => {
            let execution = admission.execution.as_deref().ok_or_else(|| corrupt("running peer has no execution"))?;
            let live: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM operations o
                WHERE o.id=?1 AND o.session_id=?2 AND o.state='admitted'
                AND NOT EXISTS(SELECT 1 FROM execution_outcomes WHERE operation_id=o.id))", params![execution, peer.session], |r| r.get(0))?;
            if !live {
                return Err(corrupt("peer execution lacks current host custody"));
            }
        }
        _ => return Err(Error::Deny("peer admission is not active".into())),
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(super) struct Link {
    pub boot: String, pub left: PeerRef, pub right: PeerRef, pub revision: u64, pub linked: bool,
}
pub(super) fn pair<'a>(left: &'a PeerRef, right: &'a PeerRef) -> Result<(&'a PeerRef, &'a PeerRef), Error> {
    valid_ref(left)?; valid_ref(right)?;
    Ok(if left < right { (left, right) } else { (right, left) })
}
pub(super) fn link_key(boot: &str, left: &PeerRef, right: &PeerRef) -> Result<String, Error> {
    let (left, right) = pair(left, right)?;
    digest(&("oxv1-peer-link-v1", boot, left, right))
}
pub(super) fn read_link(db: &Connection, key: &str) -> Result<Option<Link>, Error> {
    let mut query = db.prepare("SELECT boot,left_session,left_operation,right_session,right_operation,revision,linked FROM peer_links WHERE key=?1")?;
    let mut rows = query.query([key])?;
    let Some(row) = rows.next()? else { return Ok(None); };
    let link = Link { boot: text(row, 0, 128)?, left: PeerRef { session: text(row, 1, 128)?, operation: text(row, 2, 128)? },
        right: PeerRef { session: text(row, 3, 128)?, operation: text(row, 4, 128)? },
        revision: u64::try_from(integer(row, 5)?).map_err(|_| corrupt("negative peer link revision"))?,
        linked: match integer(row, 6)? { 0 => false, 1 => true, _ => return Err(corrupt("invalid peer link state")) },
    };
    Ok(Some(link))
}
pub(super) fn link_receipt(link: &Link) -> Result<Value, Error> { Ok(serde_json::to_value(link)?) }
pub(super) fn bounded(value: Value) -> Result<Value, Error> {
    crate::bounded_json::measure(&value, RESULT_LIMIT)?; Ok(value)
}
