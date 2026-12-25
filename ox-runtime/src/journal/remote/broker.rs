use super::*;
use ox_host_wire::remote_broker::{
    BrokerBootstrap, OriginalOperationRef, OriginalQueryOutcome, RegistrationCurrentAdmission,
    RegistrationRotationReceipt, RegistrationRotationRequest, RotationQueryOutcome,
};

pub(crate) const MAX_ROTATIONS: i64 = 1024;

#[derive(Debug, Clone)]
pub(crate) struct StartupSeed {
    previous: HostBinding,
    desired: HostBinding,
    incarnation: String,
    resident_revision: u64,
    coverage: ContinuationCoverage,
    startup_intent_id: String,
}
impl StartupSeed {
    pub(crate) fn previous_binding(&self) -> &HostBinding {
        &self.previous
    }
    pub(crate) fn desired_binding(&self) -> &HostBinding {
        &self.desired
    }
    pub(crate) fn store_incarnation(&self) -> &str {
        &self.incarnation
    }
    pub(crate) fn resident_revision(&self) -> u64 {
        self.resident_revision
    }
    pub(crate) fn startup_intent_id(&self) -> &str {
        &self.startup_intent_id
    }
    pub(crate) fn coverage(&self) -> &ContinuationCoverage {
        &self.coverage
    }
}

#[derive(Debug)]
pub(crate) struct VerifiedEndpointPeer {
    source: HostBinding,
    target: HostBinding,
}
impl VerifiedEndpointPeer {
    pub(crate) fn from_channel(permit: &crate::host::remote_permit::ChannelPermit) -> Result<Self, Error> {
        permit.validate_after_lock()?;
        Ok(Self { source: permit.ready().source.clone(), target: permit.ready().target.clone() })
    }
    pub(crate) fn source(&self) -> &HostBinding {
        &self.source
    }
    pub(crate) fn target(&self) -> &HostBinding {
        &self.target
    }
}

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch(
        "CREATE TABLE remote_broker_rotations(
        root_store_id TEXT NOT NULL,rotation_id TEXT NOT NULL,store_incarnation TEXT NOT NULL,
        request_digest TEXT NOT NULL CHECK(length(request_digest)=71),request TEXT NOT NULL,
        receipt TEXT NOT NULL,receipt_digest TEXT NOT NULL CHECK(length(receipt_digest)=71),
        PRIMARY KEY(root_store_id,rotation_id));",
    )?;
    Ok(())
}

fn current_profile(db: &Connection, fresh_boot: &str, agent: &str) -> Result<u64, Error> {
    let profile = crate::host::residency::validated_profile(db)?.ok_or_else(|| {
        Error::Deny("broker startup requires an explicitly enrolled resident".into())
    })?;
    if profile.0 != agent
        || profile.2 != ox_core::ResidentMode::Enabled
        || profile.3 != fresh_boot
    {
        return Err(Error::Deny(
            "broker startup requires the exact enabled resident and fresh Host boot".into(),
        ));
    }
    let current: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM host_incarnation WHERE singleton=1 AND boot=?1)",
        [fresh_boot],
        |row| row.get(0),
    )?;
    if !current {
        return Err(Error::Conflict("broker startup Host boot is stale".into()));
    }
    Ok(profile.1)
}

fn enabled_endpoint(db: &Connection) -> Result<HostBinding, Error> {
    let binding =
        endpoint(db)?.ok_or_else(|| Error::Deny("broker startup endpoint is absent".into()))?;
    let enabled: bool = db.query_row(
        "SELECT enabled FROM remote_endpoints WHERE endpoint_id=?1",
        [&binding.endpoint.endpoint_id],
        |row| row.get(0),
    )?;
    if !enabled {
        return Err(Error::Deny("broker startup endpoint is disabled".into()));
    }
    Ok(binding)
}

pub(crate) fn validate_current_local(
    db: &Connection,
    binding: &HostBinding,
) -> Result<(), Error> {
    let identity = store_identity(db)?;
    if binding.endpoint.root_store_id != identity.root_store_id
    {
        return Err(Error::Conflict(
            "current broker binding belongs to another store incarnation".into(),
        ));
    }
    retention::require_namespace_live(db, &binding.endpoint)?;
    registered(db, binding)?;
    current_profile(db, &binding.host_boot, &binding.endpoint.agent_id)?;
    Ok(())
}

pub(crate) fn startup_seed(
    db: &Connection,
    fresh_boot: &str,
    expected_stable: &EndpointRef,
    startup_intent_id: &str,
) -> Result<StartupSeed, Error> {
    let identity = store_identity(db)?;
    let previous = enabled_endpoint(db)?;
    if !stable_endpoint(expected_stable, &previous.endpoint)
        || previous.endpoint.root_store_id != identity.root_store_id
    {
        return Err(Error::Deny(
            "startup intent names a foreign registered root or agent".into(),
        ));
    }
    retention::require_namespace_live(db, &previous.endpoint)?;
    let captured_coverage = coverage(db)?;
    let resident_revision = current_profile(db, fresh_boot, &previous.endpoint.agent_id)?;
    let revision = previous
        .endpoint
        .registration_revision
        .0
        .checked_add(1)
        .filter(|n| *n <= i64::MAX as u64)
        .ok_or_else(|| invalid("broker registration revision exhausted"))?;
    let mut desired = previous.clone();
    desired.host_boot = fresh_boot.into();
    desired.endpoint.registration_revision = revision.into();
    Ok(StartupSeed {
        previous,
        desired,
        incarnation: identity.store_incarnation,
        resident_revision,
        coverage: captured_coverage,
        startup_intent_id: startup_intent_id.into(),
    })
}

fn request_for_seed(request: &RegistrationRotationRequest) -> Result<(), Error> {
    request
        .validate()
        .map_err(|_| invalid("invalid broker rotation request"))?;
    Ok(())
}

fn retained_rotation(
    db: &Connection,
    request: &RegistrationRotationRequest,
) -> Result<Option<RegistrationRotationReceipt>, Error> {
    let row:Option<(String,String,String)>=db.query_row(
        "SELECT request_digest,request,receipt FROM remote_broker_rotations
        WHERE root_store_id=?1 AND rotation_id=?2",
        params![request.original_endpoint.root_store_id,request.rotation_id],
        |row|Ok((row_text(row,0,71)?,row_text(row,1,16384)?,row_text(row,2,16384)?))).optional()?;
    let Some((checksum, original, raw)) = row else {
        return Ok(None);
    };
    let original: RegistrationRotationRequest =
        ox_host_wire::remote::decode_request(original.as_bytes())
            .map_err(|_| corrupt("malformed immutable broker rotation request"))?;
    let receipt: RegistrationRotationReceipt =
        ox_host_wire::remote::decode_response(raw.as_bytes())
            .map_err(|_| corrupt("malformed immutable broker rotation receipt"))?;
    if original != *request
        || request
            .digest()
            .map_err(|_| invalid("invalid broker rotation request digest"))?
            != checksum
    {
        return Err(Error::Conflict(
            "broker rotation ID conflicts with its immutable original request".into(),
        ));
    }
    Ok(Some(receipt))
}

fn require_current_seed(db: &Connection, seed: &StartupSeed) -> Result<(), Error> {
    let identity = store_identity(db)?;
    if identity.root_store_id != seed.previous.endpoint.root_store_id {
        return Err(Error::Conflict(
            "broker startup store custody changed".into(),
        ));
    }
    retention::require_namespace_live(db, &seed.previous.endpoint)?;
    current_profile(
        db,
        &seed.desired.host_boot,
        &seed.previous.endpoint.agent_id,
    )?;
    enabled_endpoint(db)?;
    Ok(())
}

fn retired_rotations(db: &Connection) -> Result<Vec<String>, Error> {
    let current = endpoint(db)?.map(|binding| binding.endpoint.registration_revision);
    let named = pair::rotations_named(db)?;
    let mut query = db.prepare(
        "SELECT rotation_id,receipt FROM remote_broker_rotations ORDER BY rowid",
    )?;
    let mut rows = query.query([])?;
    let mut found = Vec::new();
    while let Some(row) = rows.next()? {
        let id = row_text(row, 0, 36)?;
        let receipt: RegistrationRotationReceipt =
            ox_host_wire::remote::decode_request(row_text(row, 1, 16384)?.as_bytes())
                .map_err(|_| corrupt("malformed retained broker rotation receipt"))?;
        if Some(receipt.binding.endpoint.registration_revision) != current && !named.contains(&id) {
            found.push(id);
        }
    }
    Ok(found)
}
pub(super) fn forget_oldest_retired_rotation(tx: &Transaction<'_>) -> Result<(), Error> {
    let Some(id) = retired_rotations(tx)?.into_iter().next() else {
        return Ok(());
    };
    tx.execute("DELETE FROM remote_broker_rotations WHERE rotation_id=?1", [&id])?;
    tx.execute("DELETE FROM remote_events WHERE domain_id=?1 AND kind='broker_registration_rotated'",[&id])?;
    Ok(())
}
pub(crate) fn held_rotations(db: &Connection) -> Result<u64, Error> {
    let count: u64 =
        db.query_row("SELECT COUNT(*) FROM remote_broker_rotations", [], |row| row.get(0))?;
    Ok(count.saturating_sub(retired_rotations(db).map_or(0, |rows| rows.len() as u64)))
}

pub(crate) fn rotate_registration(
    tx: &Transaction<'_>,
    seed: &StartupSeed,
    request: &RegistrationRotationRequest,
) -> Result<RegistrationRotationReceipt, Error> {
    request_for_seed(request)?;
    if let Some(receipt) = retained_rotation(tx, request)? {
        return Ok(receipt);
    }
    require_current_seed(tx, seed)?;
    let count: i64 = tx.query_row("SELECT COUNT(*) FROM remote_broker_rotations", [], |row| {
        row.get(0)
    })?;
    if count >= MAX_ROTATIONS {
        forget_oldest_retired_rotation(tx)?;
    }
    let binding = register_endpoint(tx, &seed.desired, true)?;
    let receipt = RegistrationRotationReceipt::new(request, &binding)
        .map_err(|_| corrupt("cannot construct exact broker rotation receipt"))?;
    tx.execute(
        "INSERT INTO remote_broker_rotations(root_store_id,rotation_id,store_incarnation,
        request_digest,request,receipt,receipt_digest) VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            binding.endpoint.root_store_id,
            request.rotation_id,
            request.store_incarnation,
            request
                .digest()
                .map_err(|_| invalid("invalid broker rotation digest"))?,
            encode(request)?,
            encode(&receipt)?,
            receipt.receipt_digest
        ],
    )?;
    event(
        tx,
        &request.rotation_id,
        "broker_registration_rotated",
        &receipt.receipt_digest,
    )?;
    Ok(receipt)
}

pub(crate) fn query_rotation(
    db: &Connection,
    seed: &StartupSeed,
    request: &RegistrationRotationRequest,
) -> Result<RotationQueryOutcome, Error> {
    request
        .validate()
        .map_err(|_| invalid("invalid original broker rotation query"))?;
    let identity = store_identity(db)?;
    if identity.root_store_id != request.original_endpoint.root_store_id
        || !stable_endpoint(&seed.previous.endpoint, &request.original_endpoint)
    {
        return Err(Error::Deny(
            "rotation query names another canonical root".into(),
        ));
    }
    if let Some(receipt) = retained_rotation(db, request)? {
        return Ok(RotationQueryOutcome::Recorded { receipt });
    }
    match require_current_seed(db, seed) {
        Ok(()) => {}
        Err(Error::Custody(_) | Error::Deny(_) | Error::Conflict(_)) => {
            return Ok(RotationQueryOutcome::HistoryUnavailable {
                code: ox_host_wire::remote_broker::BrokerErrorCode::HistoryUnavailable,
            })
        }
        Err(error) => return Err(error),
    }
    Ok(RotationQueryOutcome::ProvenAbsent {
        store_incarnation: identity.store_incarnation,
        coverage: coverage(db)?,
    })
}

pub(crate) fn current_registration_for_rotation(
    db: &Connection,
    seed: &StartupSeed,
    bootstrap: &BrokerBootstrap,
    request_id: &str,
    rotation: &RegistrationRotationRequest,
    receipt: &RegistrationRotationReceipt,
) -> Result<Option<RegistrationCurrentAdmission>, Error> {
    let identity = store_identity(db)?;
    if identity.root_store_id != seed.desired.endpoint.root_store_id {
        return Ok(None);
    }
    let observed_coverage = coverage(db)?;
    let Some(head) = endpoint(db)? else {
        return Ok(None);
    };
    if head != seed.desired {
        return Ok(None);
    }
    let enabled: i64 = db.query_row(
        "SELECT enabled FROM remote_endpoints WHERE endpoint_id=?1",
        [&head.endpoint.endpoint_id],
        |row| row.get(0),
    )?;
    if enabled == 0 {
        return Ok(None);
    }
    let current_boot: String = db.query_row(
        "SELECT boot FROM host_incarnation WHERE singleton=1",
        [],
        |row| row_text(row, 0, 36),
    )?;
    if current_boot != seed.desired.host_boot {
        return Ok(None);
    }
    let Some(profile) = crate::host::residency::validated_profile(db)? else {
        return Ok(None);
    };
    if profile.0 != seed.desired.endpoint.agent_id
        || profile.2 != ox_core::ResidentMode::Enabled
        || profile.3 != seed.desired.host_boot
    {
        return Ok(None);
    }
    retention::require_namespace_live(db, &seed.desired.endpoint)?;
    let observed = RegistrationCurrentAdmission::new(
        request_id,
        bootstrap,
        rotation,
        receipt,
        seed.resident_revision.into(),
        observed_coverage,
    )
    .map_err(|_| corrupt("cannot construct exact current registration observation"))?;
    Ok(Some(observed))
}

pub(crate) fn query_original(
    db: &Connection,
    peer: &VerifiedEndpointPeer,
    original: &OriginalOperationRef,
) -> Result<OriginalQueryOutcome, Error> {
    original
        .validate()
        .map_err(|_| invalid("invalid original decision selector"))?;
    if !stable_endpoint(&peer.source.endpoint, &original.source)
        || !stable_endpoint(&peer.target.endpoint, &original.original_target)
    {
        return Err(Error::Deny(
            "query selector does not name the authenticated endpoint pair".into(),
        ));
    }
    match decision::query_endpoint_original(db, peer, original) {
        Ok(Some(decision)) => Ok(OriginalQueryOutcome::Recorded { decision }),
        Ok(None) => {
            let identity = store_identity(db)?;
            Ok(OriginalQueryOutcome::ProvenAbsent {
                target: peer.target.clone(),
                store_incarnation: identity.store_incarnation,
                coverage: coverage(db)?,
            })
        }
        Err(Error::Custody(_)) => Ok(OriginalQueryOutcome::HistoryUnavailable {
            code: ox_host_wire::remote_broker::BrokerErrorCode::HistoryUnavailable,
        }),
        Err(error) => Err(error),
    }
}

pub(crate) fn reconcile_original(
    tx: &Transaction<'_>,
    peer: &VerifiedEndpointPeer,
    intent: &MessageIntent,
    decision: &ox_host_wire::remote_decision::MessageDecision,
) -> Result<ox_host_wire::remote_decision::MessageDecision, Error> {
    decision::reconcile_endpoint_decision(tx, peer, intent, decision)
}
