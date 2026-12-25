use super::*;
use ox_host_wire::remote::DecimalU64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrantRevisionKind {
    Issued,
    Revoked,
}
impl GrantRevisionKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Issued => "issued",
            Self::Revoked => "revoked",
        }
    }
}
#[derive(Debug, Clone)]
pub(crate) struct GrantRevision {
    pub spec: GrantSpec,
    pub proof_hash: String,
    pub kind: GrantRevisionKind,
    pub digest: String,
}
#[derive(Debug, Clone)]
pub(crate) struct ConversationRevision {
    pub source: EndpointRef,
    pub target: EndpointRef,
    pub target_scope: TargetScope,
    pub revision: u64,
    pub digest: String,
}

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch("CREATE TABLE IF NOT EXISTS remote_grant_revisions(
        grant_id TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0),
        kind TEXT NOT NULL CHECK(kind IN('issued','revoked')),spec TEXT NOT NULL,
        proof_hash TEXT NOT NULL CHECK(length(proof_hash)=64),digest TEXT NOT NULL CHECK(length(digest)=71),
        custody_digest TEXT NOT NULL CHECK(length(custody_digest)=71),
        PRIMARY KEY(grant_id,revision));
        CREATE TABLE IF NOT EXISTS remote_conversation_revisions(
        conversation_id TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0),source TEXT NOT NULL,
        target TEXT NOT NULL,target_scope TEXT NOT NULL,digest TEXT NOT NULL CHECK(length(digest)=71),
        PRIMARY KEY(conversation_id,revision));
        CREATE TABLE IF NOT EXISTS remote_history_coverage(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),store_incarnation TEXT NOT NULL,
        epoch INTEGER NOT NULL CHECK(epoch>0),state TEXT NOT NULL CHECK(state IN('complete','unknown')),
        digest TEXT NOT NULL CHECK(length(digest)=71));")?;
    Ok(())
}

fn sealed<T: Serialize>(domain: &[u8], value: &T) -> Result<String, Error> {
    let bytes = ox_host_wire::remote::canonical_bytes(value)
        .map_err(|_| corrupt("cannot canonicalize remote history"))?;
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(bytes);
    Ok(format!("sha256:{:x}", hash.finalize()))
}
fn conversation_digest(
    id: &str,
    source: &EndpointRef,
    target: &EndpointRef,
    scope: &TargetScope,
    revision: u64,
) -> Result<String, Error> {
    sealed(
        b"ox.remote.conversation-history.v1",
        &serde_json::json!({
        "conversation_id":id,"source":source,"target":target,"target_scope":scope,"revision":revision.to_string()}),
    )
}
pub(super) fn record_grant_revision(
    tx: &Transaction<'_>,
    spec: &GrantSpec,
    proof: &str,
    kind: GrantRevisionKind,
) -> Result<(), Error> {
    let checksum = ox_host_wire::remote_continuation::grant_digest(spec)
        .map_err(|_| corrupt("invalid grant history digest"))?;
    let custody = sealed(
        b"ox.remote.grant-history-custody.v1",
        &serde_json::json!({
        "grant_id":spec.grant_id,"revision":spec.revision,"kind":kind.as_str(),
        "spec":spec,"proof_hash":proof,"digest":checksum}),
    )?;
    if let Some(old) = grant_revision(tx, &spec.grant_id, spec.revision.0)? {
        if old.spec == *spec
            && old.proof_hash == proof
            && old.kind == kind
            && old.digest == checksum
        {
            return Ok(());
        }
        return Err(corrupt("immutable grant revision conflict"));
    }
    tx.execute("INSERT INTO remote_grant_revisions(grant_id,revision,kind,spec,proof_hash,digest,custody_digest)
        VALUES(?1,?2,?3,?4,?5,?6,?7)",params![spec.grant_id,integer(spec.revision.0)?,kind.as_str(),encode(spec)?,proof,checksum,custody])?;
    Ok(())
}
pub(crate) fn grant_revision(
    db: &Connection,
    id: &str,
    revision: u64,
) -> Result<Option<GrantRevision>, Error> {
    let row:Option<(String,String,String,String)>=db.query_row(
        "SELECT kind,spec,proof_hash,digest FROM remote_grant_revisions WHERE grant_id=?1 AND revision=?2",
        params![id,integer(revision)?],|r|Ok((row_text(r,0,16)?,row_text(r,1,MAX_STORED_JSON)?,row_text(r,2,64)?,row_text(r,3,71)?))).optional()?;
    let Some((kind, raw, proof_hash, checksum)) = row else {
        return Ok(None);
    };
    let spec: GrantSpec = decode(&raw)?;
    let kind = match kind.as_str() {
        "issued" => GrantRevisionKind::Issued,
        "revoked" => GrantRevisionKind::Revoked,
        _ => return Ok(None),
    };
    Ok(Some(GrantRevision {
        spec,
        proof_hash,
        kind,
        digest: checksum,
    }))
}
pub(super) fn record_conversation_revision(
    tx: &Transaction<'_>,
    id: &str,
    source: &EndpointRef,
    target: &EndpointRef,
    scope: &TargetScope,
    revision: u64,
) -> Result<(), Error> {
    let checksum = conversation_digest(id, source, target, scope, revision)?;
    if let Some(old) = conversation_revision(tx, id, revision)? {
        if old.source == *source
            && old.target == *target
            && old.target_scope == *scope
            && old.digest == checksum
        {
            return Ok(());
        }
        return Err(corrupt("immutable conversation revision conflict"));
    }
    tx.execute("INSERT INTO remote_conversation_revisions(conversation_id,revision,source,target,target_scope,digest)
        VALUES(?1,?2,?3,?4,?5,?6)",params![id,integer(revision)?,encode(source)?,encode(target)?,encode(scope)?,checksum])?;
    Ok(())
}
pub(crate) fn conversation_revision(
    db: &Connection,
    id: &str,
    revision: u64,
) -> Result<Option<ConversationRevision>, Error> {
    let row:Option<(String,String,String,String)>=db.query_row(
        "SELECT source,target,target_scope,digest FROM remote_conversation_revisions WHERE conversation_id=?1 AND revision=?2",
        params![id,integer(revision)?],|r|Ok((row_text(r,0,4096)?,row_text(r,1,4096)?,row_text(r,2,4096)?,row_text(r,3,71)?))).optional()?;
    let Some((source, target, scope, checksum)) = row else {
        return Ok(None);
    };
    let source: EndpointRef = decode(&source)?;
    let target: EndpointRef = decode(&target)?;
    let target_scope: TargetScope = decode(&scope)?;
    Ok(Some(ConversationRevision {
        source,
        target,
        target_scope,
        revision,
        digest: checksum,
    }))
}

pub(super) fn seed_current(tx: &Transaction<'_>) -> Result<(), Error> {
    let mut query = tx.prepare("SELECT spec,proof_hash,revoked FROM remote_grants")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let spec: GrantSpec = decode(&row_text(row, 0, MAX_STORED_JSON)?)?;
        let proof = row_text(row, 1, 64)?;
        let revoked: bool = row.get(2)?;
        record_grant_revision(
            tx,
            &spec,
            &proof,
            if revoked {
                GrantRevisionKind::Revoked
            } else {
                GrantRevisionKind::Issued
            },
        )?;
    }
    let mut query=tx.prepare("SELECT conversation_id,source,target,target_scope,revision FROM remote_conversations")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let id = row_text(row, 0, 128)?;
        record_conversation_revision(
            tx,
            &id,
            &decode(&row_text(row, 1, 4096)?)?,
            &decode(&row_text(row, 2, 4096)?)?,
            &decode(&row_text(row, 3, 4096)?)?,
            row.get(4)?,
        )?;
    }
    Ok(())
}

fn coverage_digest(
    db: &Connection,
    incarnation: &str,
    epoch: u64,
    state: &str,
) -> Result<String, Error> {
    let identity = store_identity(db)?;
    sealed(
        b"ox.remote.history-coverage.v1",
        &serde_json::json!({"root_store_id":identity.root_store_id,
        "store_incarnation":incarnation,"epoch":epoch.to_string(),"state":state}),
    )
}
pub(super) fn seed_coverage(tx: &Transaction<'_>) -> Result<(), Error> {
    let identity = store_identity(tx)?;
    let checksum = coverage_digest(tx, &identity.store_incarnation, 1, "complete")?;
    tx.execute(
        "INSERT INTO remote_history_coverage VALUES(1,?1,1,'complete',?2)",
        params![identity.store_incarnation, checksum],
    )?;
    Ok(())
}
pub(crate) fn coverage(db: &Connection) -> Result<ContinuationCoverage, Error> {
    Ok(read_coverage(db)?.0)
}
pub(crate) fn coverage_observation(db: &Connection) -> Result<serde_json::Value, Error> {
    let (coverage, complete) = read_coverage(db)?;
    let quarantined = quarantine::status(db)?.is_some_and(|marker| marker.cleared_at_ms.is_none());
    Ok(
        serde_json::json!({"schema":"ox.remote.history-coverage-observation.v1",
        "coverage":coverage,"state":if complete{"complete"}else{"unknown"},
        "quarantined":quarantined,"observation_only":true}),
    )
}
fn read_coverage(db: &Connection) -> Result<(ContinuationCoverage, bool), Error> {
    let (incarnation,epoch,state,checksum):(String,u64,String,String)=db.query_row(
        "SELECT store_incarnation,epoch,state,digest FROM remote_history_coverage WHERE singleton=1",[],
        |r|Ok((row_text(r,0,36)?,r.get(1)?,row_text(r,2,16)?,row_text(r,3,71)?)))?;
    Ok((
        ContinuationCoverage {
            store_incarnation: incarnation,
            epoch: DecimalU64(epoch),
            digest: checksum,
        },
        state == "complete",
    ))
}
pub(crate) fn invalidate_coverage(
    tx: &Transaction<'_>,
    new_incarnation: &str,
    reason_digest: &str,
) -> Result<(), Error> {
    let epoch: u64 = tx.query_row(
        "SELECT epoch FROM remote_history_coverage WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    let next = epoch
        .checked_add(1)
        .ok_or_else(|| corrupt("history coverage epoch overflow"))?;
    let checksum = coverage_digest(tx, new_incarnation, next, "unknown")?;
    tx.execute("UPDATE remote_history_coverage SET store_incarnation=?1,epoch=?2,state='unknown',digest=?3 WHERE singleton=1",
        params![new_incarnation,integer(next)?,checksum])?;
    event(
        tx,
        new_incarnation,
        "history_coverage_invalidated",
        reason_digest,
    )?;
    Ok(())
}
