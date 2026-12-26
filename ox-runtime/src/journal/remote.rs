use crate::Error;
use ox_host_wire::remote::{
    EndpointRef, GrantSpec, HostBinding, MessageAcceptance, MessageIntent, TargetScope, WorkRef,
};
use ox_host_wire::remote_continuation::{ContinuationCoverage, DeliveryAcceptance};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::Serialize;
use sha2::{Digest, Sha256};

mod history;
mod mail;
mod schema;
pub(crate) use history::{
    conversation_revision, coverage, coverage_observation, grant_revision,
    invalidate_coverage, GrantRevisionKind,
};
pub(crate) mod broker;
pub(crate) mod continuation;
pub(crate) mod decision;
pub(crate) mod pair;
pub(crate) mod quarantine;
pub(crate) mod retention;
pub(crate) mod maintenance;
pub(crate) use mail::{
    accept, acknowledge, consume, enqueue, inbox, mark_dispatched, pending_outbox, pending_outbox_page, receipt,
    reconcile,
};

const VERSION: i64 = 6;
const MAX_STORED_JSON: usize = 128 * 1024;
const MAX_PAGE: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StoreIdentity {
    pub root_store_id: String,
    pub store_incarnation: String,
    pub schema_version: u32,
    pub contract_digest: String,
}

#[derive(Debug)]
pub(crate) struct VerifiedRemotePeer {
    source: HostBinding,
    target: HostBinding,
    proof_hash: String,
}
impl VerifiedRemotePeer {
    pub(crate) fn from_channel(
        permit: &crate::host::remote_permit::ChannelPermit,
        proof_hash: &str,
    ) -> Result<Self, Error> {
        permit.validate_after_lock()?;
        if !hash_valid(proof_hash) {
            return Err(Error::Deny(
                "presented grant proof digest is malformed".into(),
            ));
        }
        Ok(Self {
            source: permit.ready().source.clone(),
            target: permit.ready().target.clone(),
            proof_hash: proof_hash.to_owned(),
        })
    }
    pub(crate) fn source(&self) -> &HostBinding {
        &self.source
    }
    pub(crate) fn target(&self) -> &HostBinding {
        &self.target
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub max_message_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_message_bytes: 4096,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct GrantRecord {
    pub spec: GrantSpec,
    pub revoked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct OutboxEntry {
    pub intent: MessageIntent,
    pub state: String,
    pub acceptance: Option<DeliveryAcceptance>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct InboxEntry {
    pub intent: MessageIntent,
    pub acceptance: DeliveryAcceptance,
    pub consumed_by: Option<WorkRef>,
    pub acknowledged: bool,
}

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    schema::init(db)
}

fn corrupt(reason: &str) -> Error {
    Error::Custody(format!("remote journal: {reason}"))
}
fn invalid(reason: &str) -> Error {
    Error::Usage(format!("remote mail: {reason}"))
}
fn encode<T: Serialize>(value: &T) -> Result<String, Error> {
    let raw = serde_json::to_string(value)?;
    if raw.len() > MAX_STORED_JSON {
        return Err(invalid("stored record exceeds bound"));
    }
    Ok(raw)
}
fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T, Error> {
    serde_json::from_str(raw).map_err(|_| corrupt("malformed stored record"))
}
fn row_text(row: &rusqlite::Row<'_>, column: usize, limit: usize) -> rusqlite::Result<String> {
    match row.get_ref(column)? {
        rusqlite::types::ValueRef::Text(raw) if raw.len() <= limit => std::str::from_utf8(raw)
            .map(str::to_owned)
            .map_err(|_| rusqlite::Error::InvalidQuery),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}
fn row_optional_text(
    row: &rusqlite::Row<'_>,
    column: usize,
    limit: usize,
) -> rusqlite::Result<Option<String>> {
    if matches!(row.get_ref(column)?, rusqlite::types::ValueRef::Null) {
        return Ok(None);
    }
    row_text(row, column, limit).map(Some)
}
fn digest(raw: &str) -> String {
    format!("{:x}", Sha256::digest(raw.as_bytes()))
}
fn contract_digest() -> String {
    digest(&format!("ox.remote.journal.v6\n{}\nox.remote.dispatch-knowledge.v1\nox.remote.source-expired-never-dispatched.v1",v5_contract_digest()))
}
fn v5_contract_digest()->String {
    digest(&format!("ox.remote.journal.v5\n{}\nox.remote.portable-placement.v1",v4_contract_digest()))
}
fn v4_contract_digest() -> String {
    digest("ox.remote.journal.v4\nox.remote.message.v1\nox.remote.message-accepted.v1\nox.remote.message-refused.v1\nox.remote.continuation-authorization.v1\nox.remote.message-continued-accepted.v1\nox.remote.admission-context.v1\nox.remote.replay-fence.v1\nox.remote.restore-quarantine.v1\nox.remote.broker-registration-rotation.v1\nox.remote.pair-plan.v1\nox.remote.broker-pair-attempt-request.v1\nox.remote.broker-pair-attempt-receipt.v1\nox.remote.broker-pair-stage.v1\nox.remote.broker-pair-stage-receipt.v1")
}
fn hash_valid(raw: &str) -> bool {
    raw.len() == 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn same_hash(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |n, (a, b)| n | (a ^ b)) == 0
}
fn integer(value: u64) -> Result<i64, Error> {
    i64::try_from(value).map_err(|_| invalid("integer exceeds journal range"))
}
const MAX_EVENTS: i64 = 16384;

fn event_room(tx: &Transaction<'_>, wanted: i64) -> Result<(), Error> {
    let count = |tx: &Transaction<'_>| -> Result<i64, Error> {
        Ok(tx.query_row("SELECT COUNT(*) FROM remote_events", [], |r| r.get(0))?)
    };
    if count(tx)? + wanted <= MAX_EVENTS {
        return Ok(());
    }
    tx.execute("DELETE FROM remote_events WHERE seq IN(SELECT seq FROM remote_events
        WHERE kind NOT IN('dispatch_unknown','dispatch_knowledge_v1','source_expired_never_dispatched',
        'broker_pair_attempt_recorded','broker_pair_stage_recorded') ORDER BY seq LIMIT 1024)",[])?;
    Ok(())
}

fn event(tx: &Transaction<'_>, domain: &str, kind: &str, checksum: &str) -> Result<(), Error> {
    event_room(tx, 1)?;
    tx.execute(
        "INSERT INTO remote_events(domain_id,kind,digest) VALUES(?1,?2,?3)",
        params![domain, kind, checksum],
    )?;
    Ok(())
}

pub(crate) fn store_identity(db: &Connection) -> Result<StoreIdentity, Error> {
    let row: Option<(String, String, String)> = db
        .query_row(
            "SELECT root_store_id,store_incarnation,contract_digest
         FROM remote_schema WHERE singleton=1",
            [],
            |r| {
                Ok((
                    row_text(r, 0, 36)?,
                    row_text(r, 1, 36)?,
                    row_text(r, 2, 64)?,
                ))
            },
        )
        .optional()?;
    let (root_store_id, store_incarnation, contract_digest) =
        row.ok_or_else(|| corrupt("missing schema identity"))?;
    Ok(StoreIdentity {
        root_store_id,
        store_incarnation,
        schema_version: VERSION as u32,
        contract_digest,
    })
}

pub(crate) fn register_endpoint(
    tx: &Transaction<'_>,
    binding: &HostBinding,
    enabled: bool,
) -> Result<HostBinding, Error> {
    binding
        .validate()
        .map_err(|_| invalid("invalid endpoint binding"))?;
    retention::require_namespace_live(tx, &binding.endpoint)?;
    let identity = store_identity(tx)?;
    if binding.endpoint.root_store_id != identity.root_store_id {
        return Err(Error::Deny(
            "endpoint belongs to another canonical root".into(),
        ));
    }
    let enrolled: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM host_resident_profile
        WHERE singleton=1 AND agent_id=?1) AND EXISTS(SELECT 1 FROM host_incarnation WHERE boot=?2)",
        params![binding.endpoint.agent_id, binding.host_boot], |r| r.get(0))?;
    if !enrolled {
        return Err(Error::Deny(
            "endpoint requires current Host and enrolled resident identity".into(),
        ));
    }
    let previous: Option<(String, bool)> = tx
        .query_row(
            "SELECT binding,enabled FROM remote_endpoints WHERE endpoint_id=?1",
            [&binding.endpoint.endpoint_id],
            |r| Ok((row_text(r, 0, 4096)?, r.get(1)?)),
        )
        .optional()?;
    let raw = encode(binding)?;
    if let Some((previous, previous_enabled)) = previous {
        let old: HostBinding = decode(&previous)?;
        if old == *binding && previous_enabled == enabled {
            return Ok(old);
        }
        tx.execute(
            "UPDATE remote_endpoints SET binding=?2,enabled=?3 WHERE endpoint_id=?1",
            params![binding.endpoint.endpoint_id, raw, enabled],
        )?;
    } else {
        tx.execute("DELETE FROM remote_endpoints", [])?;
        tx.execute("INSERT INTO remote_endpoints(endpoint_id,root_store_id,binding,enabled) VALUES(?1,?2,?3,?4)",
            params![binding.endpoint.endpoint_id, binding.endpoint.root_store_id, raw, enabled])?;
    }
    event(
        tx,
        &binding.endpoint.endpoint_id,
        "endpoint_registered",
        &digest(&raw),
    )?;
    Ok(binding.clone())
}

fn registered(db: &Connection, target: &HostBinding) -> Result<(), Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT binding FROM remote_endpoints
        WHERE endpoint_id=?1 AND enabled=1",
            [&target.endpoint.endpoint_id],
            |r| row_text(r, 0, 4096),
        )
        .optional()?;
    let binding: HostBinding =
        decode(&raw.ok_or_else(|| Error::Deny("remote endpoint is disabled or absent".into()))?)?;
    if !stable_endpoint(&binding.endpoint, &target.endpoint) {
        return Err(Error::Conflict(
            "endpoint binding needs explicit re-registration".into(),
        ));
    }
    let current: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE boot=?1)",
        [&target.host_boot],
        |r| r.get(0),
    )?;
    if !current {
        return Err(Error::Deny(
            "registered endpoint Host incarnation is stale".into(),
        ));
    }
    Ok(())
}

pub(crate) fn endpoint(db: &Connection) -> Result<Option<HostBinding>, Error> {
    let raw: Option<String> = db
        .query_row("SELECT binding FROM remote_endpoints LIMIT 1", [], |r| {
            row_text(r, 0, 4096)
        })
        .optional()?;
    raw.map(|raw| {
        let binding: HostBinding = decode(&raw)?;
        if binding.endpoint.root_store_id != store_identity(db)?.root_store_id {
            return Err(corrupt("stored endpoint belongs to another canonical root"));
        }
        Ok(binding)
    })
    .transpose()
}

pub(crate) fn registered_endpoint(db: &Connection, endpoint: &EndpointRef) -> Result<HostBinding, Error> {
    let binding = self::endpoint(db)?
        .ok_or_else(|| Error::Deny("remote endpoint is not registered".into()))?;
    if !stable_endpoint(&binding.endpoint, endpoint) {
        return Err(Error::Conflict(
            "remote endpoint identity or revision changed".into(),
        ));
    }
    registered(db, &binding)?;
    Ok(binding)
}

fn stable_endpoint(a: &EndpointRef, b: &EndpointRef) -> bool {
    a.account_subject == b.account_subject
        && a.device_id == b.device_id
        && a.endpoint_id == b.endpoint_id
        && a.root_store_id == b.root_store_id
        && a.agent_id == b.agent_id
}

fn stable_scope(a: &TargetScope, b: &TargetScope) -> bool {
    match (a, b) {
        (
            TargetScope::AgentInbox {
                agent_id: a,
                inbox_id: ai,
            },
            TargetScope::AgentInbox {
                agent_id: b,
                inbox_id: bi,
            },
        ) => a == b && ai == bi,
        (TargetScope::ExactWork { work_ref: a }, TargetScope::ExactWork { work_ref: b }) => {
            a.session_id == b.session_id
                && a.admission_id == b.admission_id
                && stable_endpoint(&a.endpoint, &b.endpoint)
        }
        _ => false,
    }
}

pub(crate) fn bind_conversation(
    tx: &Transaction<'_>,
    conversation_id: &str,
    source: &EndpointRef,
    target: &EndpointRef,
    scope: &TargetScope,
) -> Result<u64, Error> {
    source
        .validate()
        .map_err(|_| invalid("invalid conversation source"))?;
    retention::require_live_namespaces(tx, source, target)?;
    scope
        .validate_for(target)
        .map_err(|_| invalid("invalid conversation target"))?;
    if uuid::Uuid::parse_str(conversation_id).is_err()
        || source.account_subject != target.account_subject
    {
        return Err(invalid("invalid conversation identity"));
    }
    registered_endpoint(tx, target)?;
    let old: Option<(String, String, String, u64)> = tx.query_row(
        "SELECT source,target,target_scope,revision FROM remote_conversations WHERE conversation_id=?1",
        [conversation_id], |r| Ok((row_text(r,0,4096)?, row_text(r,1,4096)?, row_text(r,2,4096)?, r.get(3)?))).optional()?;
    let next = old.as_ref().map_or(0, |o| o.3)
        .checked_add(1)
        .ok_or_else(|| invalid("conversation revision overflow"))?;
    let next_sql = integer(next)?;
    let source_raw = encode(source)?;
    let target_raw = encode(target)?;
    let scope_raw = encode(scope)?;
    if let Some((old_source, old_target, old_scope, revision)) = old {
        let old_source: EndpointRef = decode(&old_source)?;
        let old_target: EndpointRef = decode(&old_target)?;
        let old_scope: TargetScope = decode(&old_scope)?;
        if old_source == *source && old_target == *target && old_scope == *scope
        {
            return Ok(revision);
        }
        if !stable_endpoint(&old_source, source) || !stable_endpoint(&old_target, target) {
            return Err(Error::Conflict(
                "conversation stable identities cannot change".into(),
            ));
        }
        if !stable_scope(&old_scope, scope) {
            return Err(Error::Conflict("conversation scope cannot change".into()));
        }
        tx.execute("UPDATE remote_conversations SET source=?2,target=?3,target_scope=?4,revision=?5 WHERE conversation_id=?1",
            params![conversation_id, source_raw, target_raw, scope_raw, next_sql])?;
    } else {
        tx.execute(
            "INSERT INTO remote_conversations VALUES(?1,?2,?3,?4,?5)",
            params![conversation_id, source_raw, target_raw, scope_raw, next_sql],
        )?;
    }
    history::record_conversation_revision(tx, conversation_id, source, target, scope, next)?;
    event(
        tx,
        conversation_id,
        "conversation_bound",
        &digest(&format!("{source_raw}{target_raw}{scope_raw}:{next}")),
    )?;
    Ok(next)
}

fn conversation(
    db: &Connection,
    id: &str,
    source: &EndpointRef,
    target: &EndpointRef,
    scope: &TargetScope,
) -> Result<(), Error> {
    let row: Option<(String, String, String)> = db.query_row(
        "SELECT source,target,target_scope FROM remote_conversations WHERE conversation_id=?1",
        [id], |r| Ok((row_text(r,0,4096)?, row_text(r,1,4096)?, row_text(r,2,4096)?))).optional()?;
    let (source_raw, target_raw, scope_raw) =
        row.ok_or_else(|| Error::Deny("conversation is not explicitly bound".into()))?;
    let current_source: EndpointRef = decode(&source_raw)?;
    let current_target: EndpointRef = decode(&target_raw)?;
    let current_scope: TargetScope = decode(&scope_raw)?;
    if !stable_endpoint(&current_source, source)
        || !stable_endpoint(&current_target, target)
        || !stable_scope(&current_scope, scope)
    {
        return Err(Error::Conflict(
            "conversation binding or scope changed".into(),
        ));
    }
    Ok(())
}

pub(crate) fn upsert_grant(
    tx: &Transaction<'_>,
    spec: &GrantSpec,
    proof_hash: &str,
    now: u64,
) -> Result<GrantRecord, Error> {
    retention::require_live_namespaces(tx, &spec.source, &spec.target)?;
    spec.validate().map_err(|_| invalid("invalid grant"))?;
    if !hash_valid(proof_hash) {
        return Err(invalid("grant proof must be a SHA-256 hash"));
    }
    registered_endpoint(tx, &spec.target)?;
    conversation(
        tx,
        &spec.conversation_id,
        &spec.source,
        &spec.target,
        &spec.target_scope,
    )?;
    if spec.source.account_subject != spec.target.account_subject {
        return Err(Error::Deny(
            "cross-account remote grants are unsupported".into(),
        ));
    }
    if now < spec.created_at_ms.0 || now >= spec.expires_at_ms.0 {
        return Err(Error::Deny("grant is not currently valid".into()));
    }
    let raw = encode(spec)?;
    let previous: Option<(String, String, bool)> = tx
        .query_row(
            "SELECT spec,proof_hash,revoked FROM remote_grants WHERE grant_id=?1",
            [&spec.grant_id],
            |r| Ok((row_text(r, 0, 16384)?, row_text(r, 1, 64)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((old_raw, old_hash, revoked)) = previous {
        let old: GrantSpec = decode(&old_raw)?;
        if old == *spec && same_hash(&old_hash, proof_hash) && !revoked {
            return Ok(GrantRecord { spec: old, revoked });
        }
        if revoked {
            return Err(Error::Deny("revoked grant cannot be reopened".into()));
        }
        if !stable_endpoint(&old.source, &spec.source)
            || !stable_endpoint(&old.target, &spec.target)
            || !stable_scope(&old.target_scope, &spec.target_scope)
            || old.conversation_id != spec.conversation_id
        {
            return Err(Error::Conflict(
                "grant stable identity or scope cannot change".into(),
            ));
        }
        tx.execute(
            "UPDATE remote_grants SET spec=?2,proof_hash=?3 WHERE grant_id=?1",
            params![spec.grant_id, raw, proof_hash],
        )?;
    } else {
        tx.execute(
            "INSERT INTO remote_grants(grant_id,spec,proof_hash,revoked) VALUES(?1,?2,?3,0)",
            params![spec.grant_id, raw, proof_hash],
        )?;
    }
    history::record_grant_revision(tx, spec, proof_hash, GrantRevisionKind::Issued)?;
    event(tx, &spec.grant_id, "grant_issued", &digest(&raw))?;
    Ok(GrantRecord {
        spec: spec.clone(),
        revoked: false,
    })
}

pub(crate) fn revoke_grant(
    tx: &Transaction<'_>,
    grant_id: &str,
    withdraw_pending: bool,
    _now: u64,
) -> Result<GrantRecord, Error> {
    let (raw, revoked, old_withdraw, proof): (String, bool, Option<bool>, String) = tx
        .query_row(
            "SELECT spec,revoked,withdraw_pending,proof_hash FROM remote_grants WHERE grant_id=?1",
            [grant_id],
            |r| {
                Ok((
                    row_text(r, 0, 16384)?,
                    r.get(1)?,
                    r.get(2)?,
                    row_text(r, 3, 64)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| Error::Deny("grant does not exist".into()))?;
    let mut spec: GrantSpec = decode(&raw)?;
    if revoked && old_withdraw == Some(withdraw_pending) {
        return Ok(GrantRecord { spec, revoked });
    }
    let next = spec.revision.0
        .checked_add(1)
        .ok_or_else(|| invalid("grant revision overflow"))?;
    spec.revision = next.into();
    let raw = encode(&spec)?;
    tx.execute(
        "UPDATE remote_grants SET revoked=1,spec=?2,withdraw_pending=?3 WHERE grant_id=?1",
        params![grant_id, raw, withdraw_pending],
    )?;
    if withdraw_pending {
        tx.execute("UPDATE remote_inbox SET disposition='revoked' WHERE grant_id=?1 AND disposition='pending' AND consumed_by IS NULL", [grant_id])?;
    }
    history::record_grant_revision(tx, &spec, &proof, GrantRevisionKind::Revoked)?;
    event(tx, grant_id, "grant_revoked", &digest(&raw))?;
    Ok(GrantRecord {
        spec,
        revoked: true,
    })
}
