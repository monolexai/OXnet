use super::broker::StartupSeed;
use super::*;
use ox_host_wire::remote_broker::{
    BrokerBootstrap, BrokerErrorCode, Knowledge, RegistrationRotationReceipt,
    RegistrationRotationRequest,
};
use ox_host_wire::remote_pair::{
    PairAttempt, PairAttemptQueryOutcome, PairAttemptReceipt, PairOpened, PairSide, PairStageKind,
    PairStageObservation, PairStageReceipt, PairStageRecord, MAX_PAIR_ATTEMPTS,
    MAX_PAIR_RECEIPT_BYTES, MAX_PAIR_REQUEST_BYTES, MAX_PAIR_RETAINED_BYTES, MAX_PAIR_STAGES,
    MAX_PAIR_STAGE_BYTES,
};

#[derive(Debug)]
pub(crate) struct CurrentPairAdmission {
    bootstrap: BrokerBootstrap,
    opened: PairOpened,
}
impl CurrentPairAdmission {
    pub(crate) fn bootstrap(&self) -> &BrokerBootstrap {
        &self.bootstrap
    }
    pub(crate) fn opened(&self) -> &PairOpened {
        &self.opened
    }
    pub(crate) fn binding(&self) -> &HostBinding {
        &self.bootstrap.host
    }
    pub(crate) fn store_incarnation(&self) -> &str {
        &self.bootstrap.store_incarnation
    }
    pub(crate) fn open_id(&self) -> &str {
        &self.opened.open_id
    }
    pub(crate) fn plan_digest(&self) -> &str {
        &self.opened.plan_digest
    }
    pub(crate) fn attempt_receipt(&self) -> &PairAttemptReceipt {
        &self.opened.attempt_receipt
    }
}

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch("CREATE TABLE remote_broker_pair_attempts(
        root_store_id TEXT NOT NULL CHECK(length(root_store_id)=36),
        open_id TEXT NOT NULL CHECK(length(open_id)=36),
        store_incarnation TEXT NOT NULL CHECK(length(store_incarnation)=36),
        bootstrap_id TEXT NOT NULL CHECK(length(bootstrap_id)=36),
        broker_incarnation TEXT NOT NULL CHECK(length(broker_incarnation)=36),
        socket_operation_id TEXT NOT NULL CHECK(length(socket_operation_id)=36),
        route_operation_id TEXT NOT NULL CHECK(length(route_operation_id)=36),
        request_digest TEXT NOT NULL CHECK(length(request_digest)=71),
        request TEXT NOT NULL CHECK(length(CAST(request AS BLOB)) BETWEEN 1 AND 16384),
        receipt_digest TEXT NOT NULL CHECK(length(receipt_digest)=71),
        receipt TEXT NOT NULL CHECK(length(CAST(receipt AS BLOB)) BETWEEN 1 AND 16384),
        PRIMARY KEY(root_store_id,open_id),
        UNIQUE(root_store_id,bootstrap_id,broker_incarnation),
        UNIQUE(root_store_id,socket_operation_id),UNIQUE(root_store_id,route_operation_id));
        CREATE TABLE remote_broker_pair_stages(
        root_store_id TEXT NOT NULL CHECK(length(root_store_id)=36),
        open_id TEXT NOT NULL CHECK(length(open_id)=36),
        stage_id TEXT NOT NULL CHECK(length(stage_id)=36),
        sequence INTEGER NOT NULL CHECK(sequence BETWEEN 1 AND 16),
        stage_digest TEXT NOT NULL CHECK(length(stage_digest)=71),
        observation TEXT NOT NULL CHECK(length(CAST(observation AS BLOB)) BETWEEN 1 AND 4096),
        receipt_digest TEXT NOT NULL CHECK(length(receipt_digest)=71),
        receipt TEXT NOT NULL CHECK(length(CAST(receipt AS BLOB)) BETWEEN 1 AND 4096),
        PRIMARY KEY(root_store_id,open_id,stage_id),UNIQUE(root_store_id,open_id,sequence),
        FOREIGN KEY(root_store_id,open_id) REFERENCES remote_broker_pair_attempts(root_store_id,open_id));")?;
    Ok(())
}

fn bounded<T: Serialize>(value: &T, limit: usize) -> Result<String, Error> {
    let raw = ox_host_wire::serialize_json_line_with_limit(value, limit)
        .map_err(|_| invalid("pair canonical record exceeds its byte bound"))?;
    Ok(raw.trim_end_matches('\n').to_owned())
}
fn parsed<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T, Error> {
    ox_host_wire::remote::decode_request(raw.as_bytes())
        .map_err(|_| corrupt("invalid retained pair record"))
}

fn subject(
    bootstrap: &BrokerBootstrap,
    attempt: &PairAttempt,
) -> Result<(), Error> {
    if attempt.open.plan.local(attempt.open.side) != &bootstrap.host
        || attempt.bootstrap_id != bootstrap.bootstrap_id
        || attempt.broker_incarnation != bootstrap.broker_incarnation
    {
        return Err(Error::Deny(
            "pair attempt differs from its native startup subject".into(),
        ));
    }
    Ok(())
}

fn rotation(
    db: &Connection,
    attempt: &PairAttempt,
) -> Result<RegistrationRotationRequest, Error> {
    let local = attempt.open.plan.local(attempt.open.side);
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT request,receipt
        FROM remote_broker_rotations WHERE root_store_id=?1 AND rotation_id=?2",
            params![local.endpoint.root_store_id, attempt.open.local_rotation_id],
            |r| {
                Ok((
                    row_text(r, 0, 16384)?,
                    row_text(r, 1, 16384)?,
                ))
            },
        )
        .optional()?;
    let (raw, receipt_raw) =
        row.ok_or_else(|| Error::Deny("pair requires a retained native rotation".into()))?;
    let original: RegistrationRotationRequest = parsed(&raw)?;
    let receipt: RegistrationRotationReceipt = parsed(&receipt_raw)?;
    if receipt.receipt_digest != attempt.local_rotation_receipt_digest
        || receipt.binding != *local
        || receipt.key_digest != attempt.open.plan.key_digest(attempt.open.side)
    {
        return Err(Error::Conflict(
            "pair attempt disagrees with immutable registration history".into(),
        ));
    }
    Ok(original)
}

fn current(db: &Connection, bootstrap: &BrokerBootstrap) -> Result<(), Error> {
    broker::validate_current_local(db, &bootstrap.host)
}

struct Retained {
    attempt: PairAttempt,
    receipt: PairAttemptReceipt,
    stages: Vec<PairStageRecord>,
}
fn retained(db:&Connection,root:&str,open:&str)->Result<Option<Retained>,Error> {
    let row: Option<(String,String)> = db.query_row(
        "SELECT request,receipt
        FROM remote_broker_pair_attempts WHERE root_store_id=?1 AND open_id=?2",params![root,open],
        |r|Ok((row_text(r,0,MAX_PAIR_REQUEST_BYTES)?,row_text(r,1,MAX_PAIR_RECEIPT_BYTES)?))).optional()?;
    let Some((raw, receipt_raw)) = row
    else {
        return Ok(None);
    };
    let attempt: PairAttempt = parsed(&raw)?;
    let receipt: PairAttemptReceipt = parsed(&receipt_raw)?;
    let mut query = db.prepare("SELECT observation,receipt FROM remote_broker_pair_stages
        WHERE root_store_id=?1 AND open_id=?2 ORDER BY sequence LIMIT 17")?;
    let mut rows = query.query(params![root, open])?;
    let mut stages = Vec::new();
    while let Some(row) = rows.next()? {
        if stages.len() >= MAX_PAIR_STAGES {
            return Err(corrupt("retained pair stages exceed their bound"));
        }
        let stage_raw = row_text(row, 0, MAX_PAIR_STAGE_BYTES)?;
        let result_raw = row_text(row, 1, MAX_PAIR_STAGE_BYTES)?;
        if stage_raw.len() + result_raw.len() + 27 > MAX_PAIR_STAGE_BYTES {
            return Err(corrupt("retained joint pair stage exceeds its byte bound"));
        }
        let stage: PairStageObservation = parsed(&stage_raw)?;
        let result: PairStageReceipt = parsed(&result_raw)?;
        let record = PairStageRecord {
            observation: stage,
            receipt: result,
        };
        stages.push(record);
    }
    Ok(Some(Retained {
        attempt,
        receipt,
        stages,
    }))
}

fn same_original(known: &Retained, attempt: &PairAttempt) -> Result<(), Error> {
    if known.attempt != *attempt {
        return Err(Error::Conflict(
            "pair open ID conflicts with its immutable original attempt".into(),
        ));
    }
    Ok(())
}

fn usage(db: &Connection) -> Result<(usize, usize), Error> {
    let (count,bytes):(u64,u64)=db.query_row("SELECT COUNT(*),COALESCE(SUM(
        length(CAST(root_store_id AS BLOB))+length(CAST(open_id AS BLOB))+length(CAST(store_incarnation AS BLOB))+
        length(CAST(bootstrap_id AS BLOB))+length(CAST(broker_incarnation AS BLOB))+length(CAST(socket_operation_id AS BLOB))+
        length(CAST(route_operation_id AS BLOB))+length(CAST(request_digest AS BLOB))+length(CAST(request AS BLOB))+
        length(CAST(receipt_digest AS BLOB))+length(CAST(receipt AS BLOB))),0) FROM remote_broker_pair_attempts",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let stage_bytes:u64=db.query_row("SELECT COALESCE(SUM(
        length(CAST(root_store_id AS BLOB))+length(CAST(open_id AS BLOB))+length(CAST(stage_id AS BLOB))+8+
        length(CAST(stage_digest AS BLOB))+length(CAST(observation AS BLOB))+length(CAST(receipt_digest AS BLOB))+
        length(CAST(receipt AS BLOB))),0) FROM remote_broker_pair_stages",[],|r|r.get(0))?;
    let event_bytes:u64=db.query_row("SELECT COALESCE(SUM(8+length(CAST(domain_id AS BLOB))+length(CAST(kind AS BLOB))+length(CAST(digest AS BLOB))),0)
        FROM remote_events WHERE kind IN('broker_pair_attempt_recorded','broker_pair_stage_recorded')",[],|r|r.get(0))?;
    let total = bytes
        .checked_add(stage_bytes)
        .and_then(|n| n.checked_add(event_bytes))
        .ok_or_else(|| corrupt("pair retained byte total overflow"))?;
    Ok((count as usize, total as usize))
}
fn retired(db: &Connection) -> Result<Vec<(String, String)>, Error> {
    let current = endpoint(db)?.map(|binding| binding.endpoint.registration_revision);
    let mut query = db.prepare(
        "SELECT root_store_id,open_id,request FROM remote_broker_pair_attempts ORDER BY rowid",
    )?;
    let mut rows = query.query([])?;
    let mut found = Vec::new();
    while let Some(row) = rows.next()? {
        let attempt: PairAttempt = parsed(&row_text(row, 2, MAX_PAIR_REQUEST_BYTES)?)?;
        let local = attempt.open.plan.local(attempt.open.side);
        if Some(local.endpoint.registration_revision) != current {
            found.push((row_text(row, 0, 36)?, row_text(row, 1, 36)?));
        }
    }
    Ok(found)
}
fn forget(db: &Connection, root: &str, open: &str) -> Result<(), Error> {
    let key = params![root, open];
    db.execute(
        "DELETE FROM remote_broker_pair_stages WHERE root_store_id=?1 AND open_id=?2",
        key,
    )?;
    db.execute(
        "DELETE FROM remote_broker_pair_attempts WHERE root_store_id=?1 AND open_id=?2",
        key,
    )?;
    db.execute("DELETE FROM remote_events WHERE domain_id=?1
        AND kind IN('broker_pair_attempt_recorded','broker_pair_stage_recorded')",[open])?;
    Ok(())
}
fn reserve(db: &Connection, new_attempt: bool, additional: usize) -> Result<(), Error> {
    let fits = |(count, bytes): (usize, usize)| {
        !(new_attempt && count >= MAX_PAIR_ATTEMPTS)
            && additional <= MAX_PAIR_RETAINED_BYTES.saturating_sub(bytes)
    };
    let mut used = usage(db)?;
    if !fits(used) {
        for (root, open) in retired(db)? {
            forget(db, &root, &open)?;
            used = usage(db)?;
            if fits(used) {
                break;
            }
        }
    }
    Ok(())
}
pub(crate) fn held_attempts(db: &Connection) -> Result<u64, Error> {
    let count: u64 =
        db.query_row("SELECT COUNT(*) FROM remote_broker_pair_attempts", [], |r| r.get(0))?;
    Ok(count.saturating_sub(retired(db).map_or(0, |rows| rows.len() as u64)))
}
pub(super) fn rotations_named(db: &Connection) -> Result<std::collections::HashSet<String>, Error> {
    let mut query =
        db.prepare("SELECT request FROM remote_broker_pair_attempts")?;
    let mut rows = query.query([])?;
    let mut named = std::collections::HashSet::new();
    while let Some(row) = rows.next()? {
        let attempt: PairAttempt = parsed(&row_text(row, 0, MAX_PAIR_REQUEST_BYTES)?)?;
        named.insert(attempt.open.local_rotation_id);
    }
    Ok(named)
}

pub(crate) fn record_attempt(
    tx: &Transaction<'_>,
    bootstrap: &BrokerBootstrap,
    attempt: &PairAttempt,
) -> Result<PairAttemptReceipt, Error> {
    subject(bootstrap, attempt)?;
    let root = &bootstrap.host.endpoint.root_store_id;
    if let Some(known) = retained(tx, root, &attempt.open.plan.open_id)? {
        same_original(&known, attempt)?;
        return Ok(known.receipt);
    }
    current(tx, bootstrap)?;
    rotation(tx, attempt)?;
    let collision:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM remote_broker_pair_attempts WHERE root_store_id=?1 AND
        ((bootstrap_id=?2 AND broker_incarnation=?3) OR socket_operation_id IN(?4,?5) OR route_operation_id IN(?4,?5)))",
        params![root,attempt.bootstrap_id,attempt.broker_incarnation,attempt.local_effect_ids.socket_operation_id,attempt.local_effect_ids.route_operation_id],|r|r.get(0))?;
    if collision {
        return Err(Error::Conflict(
            "pair helper generation or effect IDs are already spent".into(),
        ));
    }
    let receipt = PairAttemptReceipt::new(attempt)
        .map_err(|_| invalid("invalid canonical pair attempt receipt"))?;
    let raw = bounded(attempt, MAX_PAIR_REQUEST_BYTES)?;
    let result = bounded(&receipt, MAX_PAIR_RECEIPT_BYTES)?;
    let additional = root.len()
        + attempt.open.plan.open_id.len()
        + attempt.store_incarnation.len()
        + attempt.bootstrap_id.len()
        + attempt.broker_incarnation.len()
        + attempt.local_effect_ids.socket_operation_id.len()
        + attempt.local_effect_ids.route_operation_id.len()
        + receipt.request_digest.len()
        + raw.len()
        + receipt.receipt_digest.len()
        + result.len()
        + 8
        + receipt.open_id.len()
        + "broker_pair_attempt_recorded".len()
        + receipt.receipt_digest.len();
    reserve(tx, true, additional)?;
    tx.execute(
        "INSERT INTO remote_broker_pair_attempts VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![
            root,
            attempt.open.plan.open_id,
            attempt.store_incarnation,
            attempt.bootstrap_id,
            attempt.broker_incarnation,
            attempt.local_effect_ids.socket_operation_id,
            attempt.local_effect_ids.route_operation_id,
            receipt.request_digest,
            raw,
            receipt.receipt_digest,
            result
        ],
    )?;
    event(
        tx,
        &receipt.open_id,
        "broker_pair_attempt_recorded",
        &receipt.receipt_digest,
    )?;
    Ok(receipt)
}

pub(crate) fn query_attempt(
    db: &Connection,
    bootstrap: &BrokerBootstrap,
    attempt: &PairAttempt,
) -> Result<PairAttemptQueryOutcome, Error> {
    subject(bootstrap, attempt)?;
    if let Some(known) = retained(
        db,
        &bootstrap.host.endpoint.root_store_id,
        &attempt.open.plan.open_id,
    )? {
        same_original(&known, attempt)?;
        return Ok(PairAttemptQueryOutcome::Recorded {
            receipt: known.receipt,
            stages: known.stages,
        });
    }
    rotation(db, attempt)?;
    match current(db, bootstrap) {
        Ok(()) => {}
        Err(Error::Deny(_) | Error::Conflict(_)) => {
            return Ok(PairAttemptQueryOutcome::HistoryUnavailable {
                code: BrokerErrorCode::HistoryUnavailable,
            })
        }
        Err(error) => return Err(error),
    }
    Ok(PairAttemptQueryOutcome::ProvenAbsent {
        store_incarnation: bootstrap.store_incarnation.clone(),
        coverage: coverage(db)?,
    })
}

fn stage_transition(
    stages: &[PairStageRecord],
    stage: &PairStageObservation,
) -> Result<(), Error> {
    if stage.sequence.0 != stages.len() as u64 + 1 || stages.len() >= MAX_PAIR_STAGES {
        return Err(Error::Conflict(
            "pair stage sequence is not the next immutable position".into(),
        ));
    }
    let early_terminal = matches!(
        stage.kind,
        PairStageKind::Closed | PairStageKind::Failed | PairStageKind::Held
    ) && stage.knowledge == Knowledge::NotDispatchedThisAttempt;
    if stages.is_empty()
        && !early_terminal
        && (stage.kind != PairStageKind::SocketRequested
            || stage.knowledge != Knowledge::DispatchedUnknown)
    {
        return Err(Error::Deny(
            "first pair stage must arm the original socket effect".into(),
        ));
    }
    if matches!(
        stage.kind,
        PairStageKind::SocketRequested | PairStageKind::RouteRequested
    ) && stage.knowledge != Knowledge::DispatchedUnknown
    {
        return Err(Error::Deny(
            "pair effect must be armed unknown before I/O".into(),
        ));
    }
    if stage.knowledge == Knowledge::NotDispatchedThisAttempt
        && stages
            .iter()
            .any(|s| s.observation.knowledge != Knowledge::NotDispatchedThisAttempt)
    {
        return Err(Error::Conflict(
            "later stage cannot erase original possible dispatch".into(),
        ));
    }
    Ok(())
}

pub(crate) fn append_stage(
    tx: &Transaction<'_>,
    bootstrap: &BrokerBootstrap,
    receipt: &PairAttemptReceipt,
    stage: &PairStageObservation,
) -> Result<PairStageReceipt, Error> {
    stage
        .validate_for(receipt)
        .map_err(|_| invalid("invalid original pair stage"))?;
    let known = retained(tx, &receipt.root_store_id, &receipt.open_id)?
        .ok_or_else(|| Error::Deny("pair stage has no recorded attempt".into()))?;
    subject(bootstrap, &known.attempt)?;
    if known.receipt != *receipt {
        return Err(Error::Conflict(
            "stage names another immutable pair receipt".into(),
        ));
    }
    if let Some(old) = known
        .stages
        .iter()
        .find(|s| s.observation.stage_id == stage.stage_id)
    {
        if old.observation != *stage {
            return Err(Error::Conflict(
                "pair stage ID conflicts with its original body".into(),
            ));
        }
        return Ok(old.receipt.clone());
    }
    if let Some(closed) = known.stages.iter().find(|s| {
        matches!(
            s.observation.kind,
            PairStageKind::Closed | PairStageKind::Failed | PairStageKind::Held
        )
    }) {
        return Ok(closed.receipt.clone());
    }
    current(tx, bootstrap)?;
    stage_transition(&known.stages, stage)?;
    let result = PairStageReceipt::new(stage).map_err(|_| invalid("invalid pair stage receipt"))?;
    let raw = bounded(stage, MAX_PAIR_STAGE_BYTES)?;
    let receipt_raw = bounded(&result, MAX_PAIR_STAGE_BYTES)?;
    if raw.len() + receipt_raw.len() + 27 > MAX_PAIR_STAGE_BYTES {
        return Err(invalid("joint pair stage exceeds its byte bound"));
    }
    reserve(
        tx,
        false,
        receipt.root_store_id.len()
            + receipt.open_id.len()
            + stage.stage_id.len()
            + 8
            + result.stage_digest.len()
            + raw.len()
            + result.receipt_digest.len()
            + receipt_raw.len()
            + 8
            + receipt.open_id.len()
            + "broker_pair_stage_recorded".len()
            + result.receipt_digest.len(),
    )?;
    tx.execute(
        "INSERT INTO remote_broker_pair_stages VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            receipt.root_store_id,
            receipt.open_id,
            stage.stage_id,
            integer(stage.sequence.0)?,
            result.stage_digest,
            raw,
            result.receipt_digest,
            receipt_raw
        ],
    )?;
    event(
        tx,
        &receipt.open_id,
        "broker_pair_stage_recorded",
        &result.receipt_digest,
    )?;
    Ok(result)
}

pub(crate) fn admit_pair(
    tx: &Transaction<'_>,
    seed: &StartupSeed,
    bootstrap: &BrokerBootstrap,
    request_id: &str,
    receipt: &PairAttemptReceipt,
    opened: &PairOpened,
) -> Result<CurrentPairAdmission, Error> {
    if request_id != opened.request_id {
        return Err(invalid(
            "pair admission request is not the exact original open request",
        ));
    }
    let known = retained(tx, &receipt.root_store_id, &receipt.open_id)?
        .ok_or_else(|| Error::Deny("pair admission has no canonical attempt".into()))?;
    subject(bootstrap, &known.attempt)?;
    if known.receipt != *receipt {
        return Err(Error::Conflict(
            "pair admission receipt conflicts with retained bytes".into(),
        ));
    }
    opened
        .validate_for(&known.attempt, receipt)
        .map_err(|_| Error::Deny("pair opened proof differs from canonical original".into()))?;
    let route_id = match known.attempt.open.side {
        PairSide::Source => &opened.channel.route.issue_operation_id,
        PairSide::Target => &opened.channel.route.redemption_operation_id,
    };
    if route_id != &known.attempt.local_effect_ids.route_operation_id {
        return Err(Error::Deny(
            "pair opened proof replaces its durably armed route operation".into(),
        ));
    }
    current(tx, bootstrap)?;
    opened
        .channel
        .validate_for(bootstrap)
        .map_err(|_| Error::Deny("pair channel differs from native bootstrap".into()))?;
    let finished = match known.attempt.open.side {
        PairSide::Source => PairStageKind::FinishSent,
        PairSide::Target => PairStageKind::FinishReceived,
    };
    if !known
        .stages
        .iter()
        .any(|s| s.observation.kind == finished && s.observation.knowledge == Knowledge::Recorded)
        || known.stages.iter().any(|s| {
            matches!(
                s.observation.kind,
                PairStageKind::Closed | PairStageKind::Failed | PairStageKind::Held
            )
        })
    {
        return Err(Error::Deny(
            "pair admission lacks retained completed possession stage".into(),
        ));
    }
    Ok(CurrentPairAdmission {
        bootstrap: bootstrap.clone(),
        opened: opened.clone(),
    })
}

pub(crate) fn require_current_pair_use(
    db: &Connection,
    admitted: &CurrentPairAdmission,
) -> Result<(), Error> {
    broker::validate_current_local(db, admitted.binding())
}
