use super::*;

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_restore_quarantine(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,restore_id TEXT NOT NULL UNIQUE,
        root_store_id TEXT NOT NULL,previous_incarnation TEXT NOT NULL,
        store_incarnation TEXT NOT NULL UNIQUE,reason TEXT NOT NULL,
        marked_at_ms INTEGER NOT NULL CHECK(marked_at_ms>=0),
        marker_digest TEXT NOT NULL CHECK(length(marker_digest)=64),
        cleared_at_ms INTEGER CHECK(cleared_at_ms>=marked_at_ms),
        custody_digest TEXT CHECK(length(custody_digest)=64),
        CHECK((cleared_at_ms IS NULL)=(custody_digest IS NULL)));
        CREATE UNIQUE INDEX IF NOT EXISTS remote_restore_one_quarantine
        ON remote_restore_quarantine((1)) WHERE cleared_at_ms IS NULL;",
    )?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RestoreMarker {
    pub restore_id: String,
    pub root_store_id: String,
    pub previous_incarnation: String,
    pub store_incarnation: String,
    pub reason: String,
    pub marked_at_ms: u64,
    pub marker_digest: String,
    pub cleared_at_ms: Option<u64>,
    pub custody_digest: Option<String>,
}

pub(crate) struct VerifiedRestoreCustody {
    root_store_id: String,
    store_incarnation: String,
    restore_id: String,
    marker_digest: String,
    evidence_digest: String,
}

fn marker_digest(marker: &RestoreMarker) -> Result<String, Error> {
    Ok(digest(&encode(&(
        "ox.remote.restore-marker.v1",
        &marker.restore_id,
        &marker.root_store_id,
        &marker.previous_incarnation,
        &marker.store_incarnation,
        &marker.reason,
        marker.marked_at_ms,
    ))?))
}

fn valid_reason(reason: &str) -> bool {
    !reason.is_empty() && reason.len() <= 128 && !reason.chars().any(char::is_control)
}

pub(crate) fn status(db: &Connection) -> Result<Option<RestoreMarker>, Error> {
    let mut query = db.prepare(
        "SELECT restore_id,root_store_id,previous_incarnation,
        store_incarnation,reason,marked_at_ms,marker_digest,cleared_at_ms,custody_digest
        FROM remote_restore_quarantine ORDER BY seq",
    )?;
    let mut rows = query.query([])?;
    let mut previous: Option<RestoreMarker> = None;
    while let Some(row) = rows.next()? {
        let marker = RestoreMarker {
            restore_id: row_text(row, 0, 36)?,
            root_store_id: row_text(row, 1, 36)?,
            previous_incarnation: row_text(row, 2, 36)?,
            store_incarnation: row_text(row, 3, 36)?,
            reason: row_text(row, 4, 128)?,
            marked_at_ms: row.get(5)?,
            marker_digest: row_text(row, 6, 64)?,
            cleared_at_ms: row.get(7)?,
            custody_digest: row_optional_text(row, 8, 64)?,
        };
        previous = Some(marker);
    }
    Ok(previous)
}

pub(crate) fn mark_restored(
    tx: &Transaction<'_>,
    expected_incarnation: &str,
    reason: &str,
    now: u64,
) -> Result<RestoreMarker, Error> {
    let identity = store_identity(tx)?;
    if !valid_reason(reason) {
        return Err(invalid("invalid supported restore reason"));
    }
    integer(now)?;
    let mut marker = RestoreMarker {
        restore_id: uuid::Uuid::new_v4().to_string(),
        root_store_id: identity.root_store_id,
        previous_incarnation: identity.store_incarnation,
        store_incarnation: uuid::Uuid::new_v4().to_string(),
        reason: reason.into(),
        marked_at_ms: now,
        marker_digest: String::new(),
        cleared_at_ms: None,
        custody_digest: None,
    };
    marker.marker_digest = marker_digest(&marker)?;
    tx.execute(
        "UPDATE remote_schema SET store_incarnation=?1 WHERE singleton=1 AND store_incarnation=?2",
        params![marker.store_incarnation, expected_incarnation],
    )?;
    tx.execute(
        "INSERT INTO remote_restore_quarantine(restore_id,root_store_id,previous_incarnation,
        store_incarnation,reason,marked_at_ms,marker_digest) VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            marker.restore_id,
            marker.root_store_id,
            marker.previous_incarnation,
            marker.store_incarnation,
            marker.reason,
            integer(now)?,
            marker.marker_digest
        ],
    )?;
    super::invalidate_coverage(tx, &marker.store_incarnation, &digest(reason))?;
    event(
        tx,
        &marker.restore_id,
        "store_restored_quarantined",
        &marker.marker_digest,
    )?;
    Ok(marker)
}

pub(crate) fn clear_restored(
    tx: &Transaction<'_>,
    authority: VerifiedRestoreCustody,
    now: u64,
) -> Result<RestoreMarker, Error> {
    let mut marker =
        status(tx)?.ok_or_else(|| Error::Deny("no restored-store quarantine exists".into()))?;
    if authority.root_store_id != marker.root_store_id
        || authority.store_incarnation != marker.store_incarnation
        || authority.restore_id != marker.restore_id
        || authority.marker_digest != marker.marker_digest
    {
        return Err(Error::Deny(
            "restore custody authority does not own this marker".into(),
        ));
    }
    if marker.custody_digest.is_some() {
        return Ok(marker);
    }
    tx.execute(
        "UPDATE remote_restore_quarantine SET cleared_at_ms=?2,custody_digest=?3
        WHERE restore_id=?1 AND cleared_at_ms IS NULL",
        params![marker.restore_id, integer(now)?, authority.evidence_digest],
    )?;
    event(
        tx,
        &marker.restore_id,
        "store_restore_custody_reconciled",
        &authority.evidence_digest,
    )?;
    marker.cleared_at_ms = Some(now);
    marker.custody_digest = Some(authority.evidence_digest);
    Ok(marker)
}

