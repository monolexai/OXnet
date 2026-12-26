use super::*;

pub(super) const BASE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS remote_schema(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,
        minimum_reader_version INTEGER NOT NULL,root_store_id TEXT NOT NULL,
        store_incarnation TEXT NOT NULL,contract_digest TEXT NOT NULL CHECK(length(contract_digest)=64));
        CREATE TABLE IF NOT EXISTS remote_endpoints(
        endpoint_id TEXT PRIMARY KEY,root_store_id TEXT NOT NULL UNIQUE,
        binding TEXT NOT NULL,enabled INTEGER NOT NULL CHECK(enabled IN(0,1)));
        CREATE TABLE IF NOT EXISTS remote_grants(
        grant_id TEXT PRIMARY KEY,spec TEXT NOT NULL,proof_hash TEXT NOT NULL CHECK(length(proof_hash)=64),
        revoked INTEGER NOT NULL CHECK(revoked IN(0,1)),
        withdraw_pending INTEGER CHECK(withdraw_pending IN(0,1)));
        CREATE TABLE IF NOT EXISTS remote_conversations(
        conversation_id TEXT PRIMARY KEY,source TEXT NOT NULL,target TEXT NOT NULL,
        target_scope TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0));
        CREATE TABLE IF NOT EXISTS remote_operations(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,
        operation_id TEXT NOT NULL,digest TEXT NOT NULL CHECK(length(digest)=71),
        intent TEXT NOT NULL,receipt TEXT,direction TEXT NOT NULL CHECK(direction IN('inbound','outbound')),
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id));
        CREATE TABLE IF NOT EXISTS remote_outbox(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,source_account TEXT NOT NULL,source_device TEXT NOT NULL,
        source_endpoint TEXT NOT NULL,operation_id TEXT NOT NULL,conversation_id TEXT NOT NULL,
        message_id TEXT NOT NULL,intent TEXT NOT NULL,digest TEXT NOT NULL,bytes INTEGER NOT NULL CHECK(bytes>=0),
        state TEXT NOT NULL CHECK(state IN('queued','dispatched_unknown','accepted','refused')),
        acceptance TEXT,UNIQUE(source_account,source_device,source_endpoint,operation_id),
        UNIQUE(source_account,source_device,source_endpoint,message_id));
        CREATE INDEX IF NOT EXISTS remote_outbox_pending ON remote_outbox(state,seq);
        CREATE TABLE IF NOT EXISTS remote_inbox(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,source_account TEXT NOT NULL,source_device TEXT NOT NULL,
        source_endpoint TEXT NOT NULL,operation_id TEXT NOT NULL,conversation_id TEXT NOT NULL,
        message_id TEXT NOT NULL,target_scope TEXT NOT NULL,grant_id TEXT NOT NULL,
        intent TEXT NOT NULL,digest TEXT NOT NULL,receipt TEXT NOT NULL,bytes INTEGER NOT NULL CHECK(bytes>=0),
        expires_at INTEGER NOT NULL,disposition TEXT NOT NULL CHECK(disposition IN('pending','consumed','revoked')),
        consumed_by TEXT,acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged IN(0,1)),
        UNIQUE(source_account,source_device,source_endpoint,operation_id),
        UNIQUE(source_account,source_device,source_endpoint,message_id));
        CREATE INDEX IF NOT EXISTS remote_inbox_pending ON remote_inbox(target_scope,disposition,seq);
        CREATE TABLE IF NOT EXISTS remote_mail_consumption(
        inbox_seq INTEGER PRIMARY KEY,work_ref TEXT NOT NULL,context_digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS remote_events(
        seq INTEGER PRIMARY KEY AUTOINCREMENT,domain_id TEXT NOT NULL,kind TEXT NOT NULL,digest TEXT NOT NULL);";

fn table_exists(db: &Connection, name: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )?)
}

fn extend_operations(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch(
        "ALTER TABLE remote_operations ADD COLUMN decision_kind TEXT
        CHECK(decision_kind IN('accepted','refused'));
        ALTER TABLE remote_operations ADD COLUMN message_id TEXT;
        ALTER TABLE remote_operations ADD COLUMN source_identity TEXT;
        ALTER TABLE remote_operations ADD COLUMN target_identity TEXT;
        ALTER TABLE remote_operations ADD COLUMN target_scope TEXT;
        ALTER TABLE remote_operations ADD COLUMN decided_at INTEGER CHECK(decided_at>=0);
        CREATE UNIQUE INDEX remote_operations_message_identity ON remote_operations(
            source_account,source_device,source_endpoint,message_id);",
    )?;
    Ok(())
}

fn init_extensions(tx: &Transaction<'_>) -> Result<(), Error> {
    history::init_schema(tx)?;
    continuation::init_schema(tx)?;
    retention::init_schema(tx)?;
    quarantine::init_schema(tx)?;
    broker::init_schema(tx)?;
    pair::init_schema(tx)?;
    maintenance::init_schema(tx)?;
    Ok(())
}

fn legacy_intent(raw: &str) -> Result<MessageIntent, Error> {
    MessageIntent::from_slice(raw.as_bytes()).map_err(|_| corrupt("invalid legacy message intent"))
}

fn legacy_acceptance(raw: &str) -> Result<MessageAcceptance, Error> {
    MessageAcceptance::from_slice(raw.as_bytes())
        .map_err(|_| corrupt("invalid legacy acceptance"))
}

fn validate_outbox(
    db: &Connection,
    intent: &MessageIntent,
    receipt: Option<&str>,
) -> Result<Option<u64>, Error> {
    let source = &intent.source_work.endpoint;
    let state: Option<String> = db.query_row(
        "SELECT state FROM remote_outbox
            WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![source.account_subject,source.device_id,source.endpoint_id,intent.operation_id],
        |r| row_text(r,0,32)).optional()?;
    match (state.as_deref(), receipt) {
        (Some("accepted"), Some(raw)) => Ok(Some(legacy_acceptance(raw)?.accepted_at_ms.0)),
        _ => Ok(None),
    }
}

fn validate_inbox(receipt: Option<&str>) -> Result<Option<u64>, Error> {
    Ok(receipt
        .map(legacy_acceptance)
        .transpose()?
        .map(|accepted| accepted.accepted_at_ms.0))
}

fn backfill_operations(tx: &Transaction<'_>) -> Result<(), Error> {
    let mut query = tx.prepare("SELECT source_account,source_device,source_endpoint,operation_id,intent,receipt,direction
        FROM remote_operations")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let account = row_text(row, 0, 256)?;
        let device = row_text(row, 1, 256)?;
        let endpoint = row_text(row, 2, 36)?;
        let operation = row_text(row, 3, 36)?;
        let raw = row_text(row, 4, MAX_STORED_JSON)?;
        let receipt = row_optional_text(row, 5, 16384)?;
        let direction = row_text(row, 6, 16)?;
        let intent = legacy_intent(&raw)?;
        let source = &intent.source_work.endpoint;
        let decided = match direction.as_str() {
            "inbound" => validate_inbox(receipt.as_deref())?,
            "outbound" => validate_outbox(tx, &intent, receipt.as_deref())?,
            _ => None,
        };
        tx.execute("UPDATE remote_operations SET decision_kind=?5,message_id=?6,source_identity=?7,
            target_identity=?8,target_scope=?9,decided_at=?10 WHERE source_account=?1 AND source_device=?2
            AND source_endpoint=?3 AND operation_id=?4",
            params![account,device,endpoint,operation,decided.map(|_|"accepted"),intent.message_id,
                encode(source)?,encode(&intent.target)?,encode(&intent.target_scope)?,decided.map(integer).transpose()?])?;
    }
    Ok(())
}

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    let count: i64 = if table_exists(&tx, "remote_schema")? {
        tx.query_row("SELECT COUNT(*) FROM remote_schema", [], |r| r.get(0))?
    } else {
        0
    };
    if count >= 1 {
        let version: i64 = tx.query_row(
            "SELECT version FROM remote_schema WHERE singleton=1",
            [],
            |r| r.get(0),
        )?;
        if version >= VERSION {
            tx.commit()?;
            return Ok(());
        }
        if version == 5 {
            maintenance::init_schema(&tx)?;
            tx.execute("UPDATE remote_schema SET version=?1,minimum_reader_version=?1,contract_digest=?2 WHERE singleton=1",
                params![VERSION,contract_digest()])?;
            tx.commit()?;return Ok(());
        }
        if version == 4 {
            maintenance::init_schema(&tx)?;
            tx.execute("UPDATE remote_schema SET version=?1,minimum_reader_version=?1,contract_digest=?2 WHERE singleton=1",
                params![VERSION,contract_digest()])?;
            tx.commit()?;
            return Ok(());
        }
        if version == 3 {
            pair::init_schema(&tx)?;
            maintenance::init_schema(&tx)?;
            tx.execute("UPDATE remote_schema SET version=?1,minimum_reader_version=?1,contract_digest=?2 WHERE singleton=1",
                params![VERSION,contract_digest()])?;
            tx.commit()?;
            return Ok(());
        }
        if version == 2 {
            broker::init_schema(&tx)?;
            pair::init_schema(&tx)?;
            maintenance::init_schema(&tx)?;
            tx.execute("UPDATE remote_schema SET version=?1,minimum_reader_version=?1,contract_digest=?2 WHERE singleton=1",
                params![VERSION,contract_digest()])?;
            tx.commit()?;
            return Ok(());
        }
        extend_operations(&tx)?;
        backfill_operations(&tx)?;
        init_extensions(&tx)?;
        tx.execute("UPDATE remote_schema SET version=?1,minimum_reader_version=?1,contract_digest=?2 WHERE singleton=1",
            params![VERSION,contract_digest()])?;
    } else {
        tx.execute_batch(BASE_SCHEMA)?;
        extend_operations(&tx)?;
        init_extensions(&tx)?;
        tx.execute(
            "INSERT INTO remote_schema VALUES(1,?1,?1,?2,?3,?4)",
            params![
                VERSION,
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                contract_digest()
            ],
        )?;
    }
    history::seed_current(&tx)?;
    history::seed_coverage(&tx)?;
    tx.commit()?;
    Ok(())
}
