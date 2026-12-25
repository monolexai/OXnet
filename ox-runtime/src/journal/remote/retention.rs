use super::*;
use ox_host_wire::remote::{DecimalU64, GrantBinding, MessageSchema};
use ox_host_wire::remote_decision::MessageDecision;
use serde::Deserialize;
use std::collections::BTreeSet;

pub(crate) const MAX_COMPACTION_ROWS: usize = 64;
pub(crate) const MIN_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

pub(super) fn init_schema(tx: &Transaction<'_>) -> Result<(), Error> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_replay_fences(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,
        operation_id TEXT NOT NULL,message_id TEXT NOT NULL,digest TEXT NOT NULL,
        direction TEXT NOT NULL CHECK(direction IN('inbound','outbound')),
        state TEXT NOT NULL CHECK(state IN('accepted','refused')),
        decision_kind TEXT NOT NULL CHECK(decision_kind IN('accepted','refused')),
        intent_metadata TEXT NOT NULL,receipt TEXT NOT NULL,compacted_at_ms INTEGER NOT NULL,
        fence_digest TEXT NOT NULL CHECK(length(fence_digest)=64),
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id),
        UNIQUE(source_account,source_device,source_endpoint,message_id));
        CREATE TABLE IF NOT EXISTS remote_retention_ack(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,
        operation_id TEXT NOT NULL,acknowledged_at_ms INTEGER NOT NULL CHECK(acknowledged_at_ms>=0),
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id));
        CREATE TABLE IF NOT EXISTS remote_retention_pins(
        source_account TEXT NOT NULL,source_device TEXT NOT NULL,source_endpoint TEXT NOT NULL,
        operation_id TEXT NOT NULL,kind TEXT NOT NULL,reference_id TEXT NOT NULL,
        PRIMARY KEY(source_account,source_device,source_endpoint,operation_id,kind,reference_id));
        CREATE TABLE IF NOT EXISTS remote_retired_endpoints(
        endpoint_id TEXT PRIMARY KEY,endpoint TEXT NOT NULL,retired_at_ms INTEGER NOT NULL,
        expectations_digest TEXT NOT NULL CHECK(length(expectations_digest)=64),
        retirement_digest TEXT NOT NULL CHECK(length(retirement_digest)=64));",
    )?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct OperationKey {
    pub source_account: String,
    pub source_device: String,
    pub source_endpoint: String,
    pub operation_id: String,
}
impl OperationKey {
    pub(crate) fn from_intent(intent: &MessageIntent) -> Self {
        let source = &intent.source_work.endpoint;
        Self {
            source_account: source.account_subject.clone(),
            source_device: source.device_id.clone(),
            source_endpoint: source.endpoint_id.clone(),
            operation_id: intent.operation_id.clone(),
        }
    }
    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.source_account.is_empty()
            || self.source_account.len() > 256
            || self.source_device.is_empty()
            || self.source_device.len() > 256
            || self.source_account.chars().any(char::is_control)
            || self.source_device.chars().any(char::is_control)
            || !ox_host_wire::remote::canonical_uuid(&self.source_endpoint)
            || !ox_host_wire::remote::canonical_uuid(&self.operation_id)
        {
            return Err(invalid("invalid retention operation key"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct IntentMetadata {
    pub schema: MessageSchema,
    pub operation_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub source_work: WorkRef,
    pub target: EndpointRef,
    pub target_scope: TargetScope,
    pub origin_sequence: DecimalU64,
    pub binding_revision: DecimalU64,
    pub grant: GrantBinding,
    pub content_type: String,
    pub payload_digest: String,
    pub requested_expiry_ms: DecimalU64,
    pub reply_to_message_id: Option<String>,
}
impl IntentMetadata {
    pub(super) fn from_intent(value: &MessageIntent) -> Self {
        Self {
            schema: value.schema,
            operation_id: value.operation_id.clone(),
            conversation_id: value.conversation_id.clone(),
            message_id: value.message_id.clone(),
            source_work: value.source_work.clone(),
            target: value.target.clone(),
            target_scope: value.target_scope.clone(),
            origin_sequence: value.origin_sequence,
            binding_revision: value.binding_revision,
            grant: value.grant.clone(),
            content_type: value.content_type.clone(),
            payload_digest: value.payload_digest.clone(),
            requested_expiry_ms: value.requested_expiry_ms,
            reply_to_message_id: value.reply_to_message_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MinimalDecisionFence {
    pub original: IntentMetadata,
    pub intent_digest: String,
    pub direction: String,
    pub state: String,
    pub decision_kind: String,
    pub receipt_raw: String,
    pub compacted_at_ms: u64,
    pub fence_digest: String,
}
impl MinimalDecisionFence {
    fn calculate_digest(&self) -> Result<String, Error> {
        Ok(digest(&serde_json::to_string(&(
            "ox.remote.replay-fence.v1",
            &self.original,
            &self.intent_digest,
            &self.direction,
            &self.state,
            &self.decision_kind,
            &self.receipt_raw,
            self.compacted_at_ms,
        ))?))
    }
    pub(crate) fn decision(&self) -> Result<MessageDecision, Error> {
        MessageDecision::from_slice(self.receipt_raw.as_bytes())
            .map_err(|_| corrupt("invalid replay fence decision"))
    }
    pub(crate) fn decision_for(&self, intent: &MessageIntent) -> Result<MessageDecision, Error> {
        if intent
            .digest()
            .map_err(|_| invalid("invalid replay intent"))?
            != self.intent_digest
            || IntentMetadata::from_intent(intent) != self.original
        {
            return Err(Error::Conflict(
                "remote operation ID conflicts with compacted original intent".into(),
            ));
        }
        self.decision()
    }
}

pub(crate) fn lookup_fence(
    db: &Connection,
    source: &EndpointRef,
    operation_id: &str,
) -> Result<Option<MinimalDecisionFence>, Error> {
    source
        .validate()
        .map_err(|_| invalid("invalid replay principal"))?;
    let value = db
        .query_row(
            "SELECT intent_metadata,digest,direction,state,decision_kind,receipt,
        compacted_at_ms,fence_digest FROM remote_replay_fences WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![
                source.account_subject,
                source.device_id,
                source.endpoint_id,
                operation_id
            ],
            |row| {
                Ok((
                    row_text(row, 0, 16384)?,
                    row_text(row, 1, 71)?,
                    row_text(row, 2, 16)?,
                    row_text(row, 3, 16)?,
                    row_text(row, 4, 16)?,
                    row_text(row, 5, MAX_STORED_JSON)?,
                    row.get::<_, u64>(6)?,
                    row_text(row, 7, 64)?,
                ))
            },
        )
        .optional()?;
    value
        .map(
            |(
                metadata,
                intent_digest,
                direction,
                state,
                decision_kind,
                receipt_raw,
                compacted_at_ms,
                fence_digest,
            )| {
                Ok::<_, Error>(MinimalDecisionFence {
                    original: decode(&metadata)?,
                    intent_digest,
                    direction,
                    state,
                    decision_kind,
                    receipt_raw,
                    compacted_at_ms,
                    fence_digest,
                })
            },
        )
        .transpose()
}

pub(crate) fn message_id_fenced(db: &Connection, intent: &MessageIntent) -> Result<bool, Error> {
    let source = &intent.source_work.endpoint;
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM remote_replay_fences WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND message_id=?4)",
        params![
            source.account_subject,
            source.device_id,
            source.endpoint_id,
            intent.message_id
        ],
        |row| row.get(0),
    )?)
}

pub(crate) fn require_namespace_live(db: &Connection, endpoint: &EndpointRef) -> Result<(), Error> {
    super::coverage(db)?;
    endpoint
        .validate()
        .map_err(|_| invalid("invalid endpoint namespace"))?;
    let row: Option<String> = db
        .query_row(
            "SELECT endpoint FROM remote_retired_endpoints WHERE endpoint_id=?1",
            [&endpoint.endpoint_id],
            |row| row_text(row, 0, 4096),
        )
        .optional()?;
    if let Some(raw) = row {
        let original: EndpointRef = decode(&raw)?;
        if !stable_endpoint(&original, endpoint) {
            return Err(corrupt("retired endpoint stable identity conflict"));
        }
        return Err(Error::Custody(
            "remote namespace_retired: history_unavailable for permanently closed endpoint".into(),
        ));
    }
    Ok(())
}

pub(crate) fn require_live_namespaces(
    db: &Connection,
    source: &EndpointRef,
    target: &EndpointRef,
) -> Result<(), Error> {
    require_namespace_live(db, source)?;
    require_namespace_live(db, target)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactionRow {
    pub key: OperationKey,
    pub intent_digest: String,
    pub row_digest: String,
    pub dependency_digest: String,
    pub payload_bytes: u64,
    pub acknowledged_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactionPlan {
    pub store_incarnation: String,
    pub planned_at_ms: u64,
    pub retention_ms: u64,
    pub rows: Vec<CompactionRow>,
    pub plan_digest: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CompactionReport {
    pub plan_digest: String,
    pub compacted_operations: usize,
    pub reclaimed_payload_bytes: u64,
    pub retained_fences: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "value")]
enum SqlCell {
    Null,
    Integer(i64),
    Text(String),
}
fn snapshot(db: &Connection, sql: &str, key: &OperationKey) -> Result<Vec<Vec<SqlCell>>, Error> {
    snapshot_params(
        db,
        sql,
        params![
            key.source_account,
            key.source_device,
            key.source_endpoint,
            key.operation_id
        ],
    )
}
fn snapshot_params<P: rusqlite::Params>(
    db: &Connection,
    sql: &str,
    parameters: P,
) -> Result<Vec<Vec<SqlCell>>, Error> {
    let mut query = db.prepare(sql)?;
    let columns = query.column_count();
    let mut rows = query.query(parameters)?;
    let mut result = Vec::new();
    let mut bytes = 0usize;
    while let Some(row) = rows.next()? {
        let mut record = Vec::new();
        for column in 0..columns {
            record.push(match row.get_ref(column)? {
                rusqlite::types::ValueRef::Null => SqlCell::Null,
                rusqlite::types::ValueRef::Integer(value) => SqlCell::Integer(value),
                rusqlite::types::ValueRef::Text(raw) if raw.len() <= MAX_STORED_JSON => {
                    bytes = bytes
                        .checked_add(raw.len())
                        .filter(|n| *n <= MAX_STORED_JSON * 8)
                        .ok_or_else(|| {
                            Error::Budget("retention dependency byte bound exceeded".into())
                        })?;
                    SqlCell::Text(
                        std::str::from_utf8(raw)
                            .map_err(|_| corrupt("non-UTF8 retention row"))?
                            .into(),
                    )
                }
                _ => return Err(corrupt("unsupported retention row value")),
            });
        }
        result.push(record);
    }
    Ok(result)
}


struct Candidate {
    intent: MessageIntent,
    receipt_raw: String,
    direction: String,
    state: String,
    row_digest: String,
    dependency_digest: String,
    acknowledged_at_ms: u64,
    inbox_seq: Option<i64>,
}

fn local_work_dependencies(db: &Connection, work: &WorkRef) -> Result<serde_json::Value, Error> {
    if work.endpoint.root_store_id != store_identity(db)?.root_store_id {
        return Ok(serde_json::Value::Null);
    }
    let row: Option<(String, Option<String>)> = db
        .query_row(
            "SELECT state,execution_id FROM admissions
        WHERE session_id=?1 AND id=?2",
            params![work.session_id, work.admission_id],
            |row| Ok((row_text(row, 0, 32)?, row_optional_text(row, 1, 128)?)),
        )
        .optional()?;
    let (state, execution) =
        row.ok_or_else(|| Error::Custody("retention local work relation is unknown".into()))?;
    if !matches!(state.as_str(), "completed" | "stopped" | "cancelled") {
        return Err(Error::Deny(
            "retention payload is pinned by unsettled native work".into(),
        ));
    }
    let mut settlement = Vec::new();
    if let Some(execution) = &execution {
        let children: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM execution_children WHERE parent_execution=?1)",
            [execution],
            |row| row.get(0),
        )?;
        let source_domain:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='family_remote_child_relations')",[],|row|row.get(0))?;
        let remote_children = if source_domain {
            db.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_relations WHERE parent_execution=?1)",[execution],|row|row.get::<_,bool>(0))?
        } else {
            false
        };
        if children || remote_children {
            return Err(Error::Deny("retention payload has child references".into()));
        }
        let unsettled: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM effects WHERE operation_id=?1 AND outcome IS NULL)
            OR EXISTS(SELECT 1 FROM model_attempts WHERE operation_id=?1 AND outcome IS NULL)
            OR EXISTS(SELECT 1 FROM tool_plans WHERE operation_id=?1 AND state IN('planned','dispatched'))
            OR NOT EXISTS(SELECT 1 FROM execution_outcomes WHERE operation_id=?1
                AND kind IN('completed','failed','cancelled','limited','panicked'))
            OR NOT EXISTS(SELECT 1 FROM operations WHERE id=?1 AND session_id=?2 AND state IN('completed','stopped'))",
            params![execution,work.session_id],|row|row.get(0))?;
        if unsettled {
            return Err(Error::Deny(
                "retention source work has unresolved execution effects".into(),
            ));
        }
        for sql in [
            "SELECT call_id,outcome FROM effects WHERE operation_id=?1 ORDER BY call_id",
            "SELECT id,step_id,ordinal,outcome FROM model_attempts WHERE operation_id=?1 ORDER BY id",
            "SELECT call_id,attempt_id,state FROM tool_plans WHERE operation_id=?1 ORDER BY call_id",
            "SELECT kind,cause FROM execution_outcomes WHERE operation_id=?1",
            "SELECT id,session_id,state FROM operations WHERE id=?1",
        ] { settlement.push(snapshot_params(db,sql,[execution])?); }
    }
    Ok(serde_json::json!({"work":work,"state":state,"execution":execution,"settlement":settlement}))
}

fn candidate(db: &Connection, key: &OperationKey) -> Result<Candidate, Error> {
    key.validate()?;
    if super::maintenance::archive(db, key)?.is_some() {
        return Err(corrupt("retention decision overlaps a source archive"));
    }
    let dispatch_knowledge = super::maintenance::knowledge(db, key)?;
    if dispatch_knowledge
        .as_ref()
        .is_some_and(|value| value.terminal_digest.is_none())
    {
        return Err(Error::Deny(
            "retention original dispatch is unresolved".into(),
        ));
    }
    let operation: Option<(String,Option<String>,String)> = db.query_row("SELECT intent,receipt,direction
        FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
        params![key.source_account,key.source_device,key.source_endpoint,key.operation_id], |row| {
            Ok((row_text(row,0,MAX_STORED_JSON)?,row_optional_text(row,1,MAX_STORED_JSON)?,row_text(row,2,16)?))
        }).optional()?;
    let (raw, receipt, direction) = operation
        .ok_or_else(|| Error::Deny("retention operation payload does not exist".into()))?;
    let intent: MessageIntent = decode(&raw)?;
    let receipt_raw = receipt.ok_or_else(|| {
        Error::Deny("retention operation is pending or dispatched_unknown".into())
    })?;
    let decision = MessageDecision::from_slice(receipt_raw.as_bytes())
        .map_err(|_| corrupt("invalid retained decision"))?;
    let state = match &decision {
        MessageDecision::Accepted(_) => "accepted",
        MessageDecision::Refused(_) => "refused",
    }
    .to_owned();
    let inbox_rows = snapshot(db,"SELECT * FROM remote_inbox WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",key)?;
    let outbox_rows = snapshot(db,"SELECT * FROM remote_outbox WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",key)?;
    let mut consumed_by = None;
    let mut inbox_seq = None;
    match direction.as_str() {
        "inbound" if state == "accepted" => {
            let (seq,disposition,consumer,ack):(i64,String,Option<String>,bool) = db.query_row(
                "SELECT seq,disposition,consumed_by,acknowledged FROM remote_inbox
                WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
                params![key.source_account,key.source_device,key.source_endpoint,key.operation_id], |row| Ok((row.get(0)?,
                    row_text(row,1,16)?,row_optional_text(row,2,4096)?,row.get(3)?)))?;
            if disposition != "consumed" || !ack || consumer.is_none() {
                return Err(Error::Deny(
                    "retention inbox is not consumed and acknowledged".into(),
                ));
            }
            consumed_by = consumer.map(|raw| decode::<WorkRef>(&raw)).transpose()?;
            inbox_seq = Some(seq);
        }
        "outbound" => {
            let out_state: String = db.query_row(
                "SELECT state FROM remote_outbox WHERE source_account=?1
                AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
                params![
                    key.source_account,
                    key.source_device,
                    key.source_endpoint,
                    key.operation_id
                ],
                |row| row_text(row, 0, 32),
            )?;
            if out_state != state {
                return Err(Error::Deny(
                    "retention outbox has unsettled or unknown delivery state".into(),
                ));
            }
        }
        _ => {}
    }
    let pins = snapshot(db,"SELECT * FROM remote_retention_pins WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 ORDER BY kind,reference_id",key)?;
    if !pins.is_empty() {
        return Err(Error::Deny(
            "retention payload has explicit or unknown dependency pins".into(),
        ));
    }
    let mut native_context = Vec::new();
    if consumed_by.is_some()
        && crate::host::remote_context::retention_pinned(
            db,
            &key.source_account,
            &key.source_device,
            &key.source_endpoint,
            &key.operation_id,
        )?
    {
        return Err(Error::Deny(
            "retention payload is pinned by native context".into(),
        ));
    }
    if consumed_by.is_some() {
        native_context = snapshot_params(db,"SELECT c.digest,m.ordinal FROM host_admission_remote_context c
            JOIN host_remote_context_messages m ON m.session_id=c.session_id AND m.admission_id=c.operation_id
            WHERE m.source_account=?1 AND m.source_device=?2 AND m.source_endpoint=?3 AND m.remote_operation_id=?4",
            params![key.source_account,key.source_device,key.source_endpoint,key.operation_id])?;
    }
    let authorizations = snapshot(
        db,
        "SELECT * FROM remote_continuation_authorizations WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4 ORDER BY binding_revision",
        key,
    )?;
    let mut works = vec![local_work_dependencies(db, &intent.source_work)?];
    if let TargetScope::ExactWork { work_ref } = &intent.target_scope {
        works.push(local_work_dependencies(db, work_ref)?);
    }
    if let Some(work) = &consumed_by {
        works.push(local_work_dependencies(db, work)?);
    }
    let consumption = snapshot(db,"SELECT c.* FROM remote_mail_consumption c JOIN remote_inbox i ON i.seq=c.inbox_seq
        WHERE i.source_account=?1 AND i.source_device=?2 AND i.source_endpoint=?3 AND i.operation_id=?4 ORDER BY c.inbox_seq",key)?;
    let acknowledged_at_ms: u64 = db
        .query_row(
            "SELECT acknowledged_at_ms FROM remote_retention_ack
        WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![
                key.source_account,
                key.source_device,
                key.source_endpoint,
                key.operation_id
            ],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::Deny("retention requires an explicit durable acknowledgement clock".into())
        })?;
    let operations = snapshot(db,"SELECT * FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",key)?;
    Ok(Candidate {
        intent,
        receipt_raw,
        direction,
        state,
        row_digest: digest(&serde_json::to_string(&(
            operations,
            inbox_rows,
            outbox_rows,
        ))?),
        dependency_digest: digest(&serde_json::to_string(&(
            pins,
            works,
            consumption,
            authorizations,
            native_context,
            dispatch_knowledge,
            acknowledged_at_ms,
        ))?),
        acknowledged_at_ms,
        inbox_seq,
    })
}

pub(crate) fn acknowledge_terminal(
    tx: &Transaction<'_>,
    key: &OperationKey,
    now: u64,
) -> Result<u64, Error> {
    key.validate()?;
    integer(now)?;
    let original: Option<u64> = tx
        .query_row(
            "SELECT acknowledged_at_ms FROM remote_retention_ack WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![
                key.source_account,
                key.source_device,
                key.source_endpoint,
                key.operation_id
            ],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(time) = original {
        return Ok(time);
    }
    let row: Option<(Option<String>, String)> = tx
        .query_row(
            "SELECT receipt,direction FROM remote_operations WHERE source_account=?1
        AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![
                key.source_account,
                key.source_device,
                key.source_endpoint,
                key.operation_id
            ],
            |row| {
                Ok((
                    row_optional_text(row, 0, MAX_STORED_JSON)?,
                    row_text(row, 1, 16)?,
                ))
            },
        )
        .optional()?;
    let (receipt, direction) = row.ok_or_else(|| {
        Error::Deny("terminal acknowledgement requires retained operation".into())
    })?;
    let decision = MessageDecision::from_slice(
        receipt
            .ok_or_else(|| Error::Deny("cannot acknowledge pending or unknown delivery".into()))?
            .as_bytes(),
    )
    .map_err(|_| corrupt("invalid acknowledged decision"))?;
    if direction == "inbound" && matches!(decision, MessageDecision::Accepted(_)) {
        let acknowledged: bool = tx.query_row("SELECT acknowledged=1 AND disposition='consumed' AND consumed_by IS NOT NULL FROM remote_inbox
            WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
            params![key.source_account,key.source_device,key.source_endpoint,key.operation_id],|row|row.get(0))?;
        if !acknowledged {
            return Err(Error::Deny(
                "inbound application acknowledgement is incomplete".into(),
            ));
        }
    }
    tx.execute(
        "INSERT INTO remote_retention_ack VALUES(?1,?2,?3,?4,?5)",
        params![
            key.source_account,
            key.source_device,
            key.source_endpoint,
            key.operation_id,
            integer(now)?
        ],
    )?;
    event(
        tx,
        &key.operation_id,
        "terminal_retention_acknowledged",
        decision.receipt_digest(),
    )?;
    Ok(now)
}

fn validate_selection(keys: &[OperationKey]) -> Result<(), Error> {
    if keys.is_empty() || keys.len() > MAX_COMPACTION_ROWS {
        return Err(invalid(
            "compaction selection must contain 1..64 operations",
        ));
    }
    let mut unique = BTreeSet::new();
    for key in keys {
        key.validate()?;
        if !unique.insert(key) {
            return Err(invalid("duplicate compaction operation"));
        }
    }
    Ok(())
}
fn plan_digest(plan: &CompactionPlan) -> Result<String, Error> {
    Ok(digest(&serde_json::to_string(&(
        "ox.remote.compaction-plan.v1",
        &plan.store_incarnation,
        plan.planned_at_ms,
        plan.retention_ms,
        &plan.rows,
    ))?))
}
pub(crate) fn plan_compaction(
    db: &Connection,
    keys: &[OperationKey],
    now: u64,
    retention_ms: u64,
) -> Result<CompactionPlan, Error> {
    super::coverage(db)?;
    validate_selection(keys)?;
    integer(now)?;
    integer(retention_ms)?;
    let identity = store_identity(db)?;
    let mut rows = Vec::new();
    for key in keys {
        if super::maintenance::archive(db, key)?.is_some() {
            continue;
        }
        let candidate = candidate(db, key)?;
        if now
            .checked_sub(candidate.acknowledged_at_ms)
            .is_none_or(|elapsed| elapsed < retention_ms)
        {
            return Err(Error::Deny(
                "acknowledged payload retention has not elapsed".into(),
            ));
        }
        rows.push(CompactionRow {
            key: key.clone(),
            intent_digest: candidate
                .intent
                .digest()
                .map_err(|_| corrupt("invalid compaction intent"))?,
            row_digest: candidate.row_digest,
            dependency_digest: candidate.dependency_digest,
            payload_bytes: candidate.intent.text.len() as u64,
            acknowledged_at_ms: candidate.acknowledged_at_ms,
        });
    }
    let mut plan = CompactionPlan {
        store_incarnation: identity.store_incarnation,
        planned_at_ms: now,
        retention_ms,
        rows,
        plan_digest: String::new(),
    };
    plan.plan_digest = plan_digest(&plan)?;
    Ok(plan)
}

pub(crate) fn apply_compaction(
    tx: &Transaction<'_>,
    plan: &CompactionPlan,
    now: u64,
) -> Result<CompactionReport, Error> {
    let keys: Vec<_> = plan.rows.iter().map(|row| row.key.clone()).collect();
    validate_selection(&keys)?;
    if plan.plan_digest != plan_digest(plan)?
        || now < plan.planned_at_ms
        || store_identity(tx)?.store_incarnation != plan.store_incarnation
    {
        return Err(Error::Conflict(
            "compaction plan identity or digest changed".into(),
        ));
    }
    let fresh = plan_compaction(tx, &keys, plan.planned_at_ms, plan.retention_ms)?;
    if fresh != *plan {
        return Err(Error::Conflict(
            "compaction plan rows or dependencies changed".into(),
        ));
    }
    let existing: usize = tx.query_row("SELECT COUNT(*) FROM remote_replay_fences", [], |row| {
        row.get(0)
    })?;
    let candidates: Vec<_> = keys
        .iter()
        .map(|key| candidate(tx, key))
        .collect::<Result<_, _>>()?;
    tx.execute_batch("SAVEPOINT remote_payload_compaction")?;
    let result = (|| {
        let mut reclaimed = 0u64;
        for (key, candidate) in keys.iter().zip(candidates) {
            let original = IntentMetadata::from_intent(&candidate.intent);
            let mut fence = MinimalDecisionFence {
                original,
                intent_digest: candidate
                    .intent
                    .digest()
                    .map_err(|_| corrupt("invalid compacted intent"))?,
                direction: candidate.direction,
                state: candidate.state.clone(),
                decision_kind: candidate.state,
                receipt_raw: candidate.receipt_raw,
                compacted_at_ms: now,
                fence_digest: String::new(),
            };
            fence.fence_digest = fence.calculate_digest()?;
            tx.execute("INSERT INTO remote_replay_fences VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
                params![key.source_account,key.source_device,key.source_endpoint,key.operation_id,
                    fence.original.message_id,fence.intent_digest,fence.direction,fence.state,fence.decision_kind,
                    encode(&fence.original)?,fence.receipt_raw,integer(now)?,fence.fence_digest])?;
            let table = if fence.direction == "inbound" {
                "remote_inbox"
            } else {
                "remote_outbox"
            };
            let deleted = tx.execute(&format!("DELETE FROM {table} WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4"),
                params![key.source_account,key.source_device,key.source_endpoint,key.operation_id])?;
            if deleted
                != usize::from(candidate.inbox_seq.is_some() || fence.direction == "outbound")
            {
                return Err(corrupt("compaction payload relation changed"));
            }
            let deleted = tx.execute("DELETE FROM remote_operations WHERE source_account=?1 AND source_device=?2 AND source_endpoint=?3 AND operation_id=?4",
                params![key.source_account,key.source_device,key.source_endpoint,key.operation_id])?;
            if deleted != 1 {
                return Err(corrupt("compaction original operation disappeared"));
            }
            event(
                tx,
                &key.operation_id,
                "payload_compacted_receipt_retained",
                &fence.fence_digest,
            )?;
            reclaimed = reclaimed
                .checked_add(candidate.intent.text.len() as u64)
                .ok_or_else(|| corrupt("compaction byte counter overflow"))?;
        }
        Ok(CompactionReport {
            plan_digest: plan.plan_digest.clone(),
            compacted_operations: keys.len(),
            reclaimed_payload_bytes: reclaimed,
            retained_fences: existing + keys.len(),
        })
    })();
    match result {
        Ok(report) => {
            tx.execute_batch("RELEASE remote_payload_compaction")?;
            Ok(report)
        }
        Err(error) => {
            tx.execute_batch(
                "ROLLBACK TO remote_payload_compaction; RELEASE remote_payload_compaction",
            )?;
            Err(error)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RetiredNamespace {
    pub endpoint: EndpointRef,
    pub retired_at_ms: u64,
    pub expectations_digest: String,
    pub retirement_digest: String,
}

fn retired_digest(endpoint: &EndpointRef, now: u64, expectations: &str) -> Result<String, Error> {
    Ok(digest(&serde_json::to_string(&(
        "ox.remote.closed-endpoint.v1",
        endpoint,
        now,
        expectations,
    ))?))
}

fn settled_fence_references(db: &Connection, fence: &MinimalDecisionFence) -> Result<(), Error> {
    let source = &fence.original.source_work.endpoint;
    let key = OperationKey {
        source_account: source.account_subject.clone(),
        source_device: source.device_id.clone(),
        source_endpoint: source.endpoint_id.clone(),
        operation_id: fence.original.operation_id.clone(),
    };
    let pins = snapshot(
        db,
        "SELECT * FROM remote_retention_pins WHERE source_account=?1 AND source_device=?2
        AND source_endpoint=?3 AND operation_id=?4 ORDER BY kind,reference_id",
        &key,
    )?;
    if !pins.is_empty() {
        return Err(Error::Deny(
            "retired namespace has pinned decision references".into(),
        ));
    }
    if fence.direction == "inbound"
        && fence.state == "accepted"
        && crate::host::remote_context::retention_pinned(
            db,
            &key.source_account,
            &key.source_device,
            &key.source_endpoint,
            &key.operation_id,
        )?
    {
        return Err(Error::Deny(
            "retired namespace has unresolved frozen context references".into(),
        ));
    }
    local_work_dependencies(db, &fence.original.source_work)?;
    if let TargetScope::ExactWork { work_ref } = &fence.original.target_scope {
        local_work_dependencies(db, work_ref)?;
    }
    Ok(())
}

pub(crate) fn retire_namespace(
    tx: &Transaction<'_>,
    endpoint: &EndpointRef,
    now: u64,
) -> Result<RetiredNamespace, Error> {
    super::coverage(tx)?;
    endpoint
        .validate()
        .map_err(|_| invalid("invalid retirement endpoint"))?;
    integer(now)?;
    let previous: Option<(String, u64, String, String)> = tx
        .query_row(
            "SELECT endpoint,retired_at_ms,expectations_digest,retirement_digest FROM remote_retired_endpoints
        WHERE endpoint_id=?1",
            [&endpoint.endpoint_id],
            |row| Ok((row_text(row, 0, 4096)?, row.get(1)?, row_text(row, 2, 64)?,row_text(row,3,64)?)),
        )
        .optional()?;
    if let Some((raw, retired_at_ms, expectations_digest, retirement_digest)) = previous {
        let old: EndpointRef = decode(&raw)?;
        if !stable_endpoint(&old, endpoint) {
            return Err(Error::Conflict("retired endpoint identity changed".into()));
        }
        return Ok(RetiredNamespace {
            endpoint: old,
            retired_at_ms,
            expectations_digest,
            retirement_digest,
        });
    }
    let binding = super::endpoint(tx)?
        .ok_or_else(|| Error::Deny("retirement requires registered local endpoint".into()))?;
    if !stable_endpoint(&binding.endpoint, endpoint) {
        return Err(Error::Conflict(
            "retirement requires exact current endpoint revision".into(),
        ));
    }
    let enabled: bool = tx.query_row(
        "SELECT enabled FROM remote_endpoints WHERE endpoint_id=?1",
        [&endpoint.endpoint_id],
        |row| row.get(0),
    )?;
    if enabled {
        return Err(Error::Deny(
            "endpoint must be explicitly disabled before namespace retirement".into(),
        ));
    }
    let mut grant_expectations = Vec::new();
    let mut grants = tx.prepare("SELECT spec,revoked FROM remote_grants ORDER BY grant_id")?;
    let mut rows = grants.query([])?;
    while let Some(row) = rows.next()? {
        let grant: GrantSpec = decode(&row_text(row, 0, 16384)?)?;
        grant
            .validate()
            .map_err(|_| corrupt("invalid grant during retirement"))?;
        let revoked: bool = row.get(1)?;
        if (stable_endpoint(&grant.source, endpoint) || stable_endpoint(&grant.target, endpoint))
            && !revoked
            && grant.expires_at_ms.0 > now
        {
            return Err(Error::Deny("namespace has an active grant".into()));
        }
        if stable_endpoint(&grant.source, endpoint) || stable_endpoint(&grant.target, endpoint) {
            grant_expectations.push((grant, revoked));
        }
    }
    drop(rows);
    drop(grants);
    let mut authorization_expectations = Vec::new();
    let mut authorizations = tx.prepare("SELECT intent,authorization_id FROM remote_continuation_authorizations ORDER BY authorization_id")?;
    let mut authorization_rows = authorizations.query([])?;
    while let Some(row) = authorization_rows.next()? {
        let intent: MessageIntent = decode(&row_text(row, 0, MAX_STORED_JSON)?)?;
        intent
            .validate()
            .map_err(|_| corrupt("invalid continuation relation during retirement"))?;
        if stable_endpoint(&intent.source_work.endpoint, endpoint)
            || stable_endpoint(&intent.target, endpoint)
        {
            let authorization = super::continuation::authorization(tx, &row_text(row, 1, 36)?)?
                .ok_or_else(|| corrupt("retirement continuation disappeared"))?;
            authorization_expectations.push(authorization.authorization_digest);
            if let Some(fence) =
                lookup_fence(tx, &intent.source_work.endpoint, &intent.operation_id)?
            {
                fence.decision_for(&intent)?;
                settled_fence_references(tx, &fence)?;
            } else if super::maintenance::archive(tx, &OperationKey::from_intent(&intent))?.is_none() {
                candidate(tx, &OperationKey::from_intent(&intent))?;
            }
        }
    }
    drop(authorization_rows);
    drop(authorizations);
    let mut operations = tx.prepare("SELECT source_account,source_device,source_endpoint,operation_id,intent FROM remote_operations")?;
    let mut rows = operations.query([])?;
    let mut related = Vec::new();
    while let Some(row) = rows.next()? {
        let intent: MessageIntent = decode(&row_text(row, 4, MAX_STORED_JSON)?)?;
        if stable_endpoint(&intent.source_work.endpoint, endpoint)
            || stable_endpoint(&intent.target, endpoint)
        {
            related.push(OperationKey {
                source_account: row_text(row, 0, 256)?,
                source_device: row_text(row, 1, 256)?,
                source_endpoint: row_text(row, 2, 36)?,
                operation_id: row_text(row, 3, 36)?,
            });
        }
    }
    drop(rows);
    drop(operations);
    let mut operation_expectations = Vec::new();
    for key in &related {
        if super::maintenance::archive(tx, key)?.is_some() {
            continue;
        }
        let candidate = candidate(tx, key)?;
        operation_expectations.push((key, candidate.row_digest, candidate.dependency_digest));
    }
    let mut fence_query = tx.prepare("SELECT intent_metadata FROM remote_replay_fences ORDER BY source_account,source_device,source_endpoint,operation_id")?;
    let mut fence_rows = fence_query.query([])?;
    let mut related_fences = Vec::new();
    while let Some(row) = fence_rows.next()? {
        let metadata: IntentMetadata = decode(&row_text(row, 0, 16384)?)?;
        if stable_endpoint(&metadata.source_work.endpoint, endpoint)
            || stable_endpoint(&metadata.target, endpoint)
        {
            let fence = lookup_fence(tx, &metadata.source_work.endpoint, &metadata.operation_id)?
                .ok_or_else(|| corrupt("retirement decision fence disappeared"))?;
            settled_fence_references(tx, &fence)?;
            related_fences.push(fence.fence_digest);
        }
    }
    let expectations_digest = digest(&serde_json::to_string(&(
        &grant_expectations,
        &authorization_expectations,
        &operation_expectations,
        &related_fences,
        &super::maintenance::retirement_expectations(tx, endpoint)?,
    ))?);
    let retirement_digest = retired_digest(endpoint, now, &expectations_digest)?;
    tx.execute(
        "INSERT INTO remote_retired_endpoints VALUES(?1,?2,?3,?4,?5)",
        params![
            endpoint.endpoint_id,
            encode(endpoint)?,
            integer(now)?,
            expectations_digest,
            retirement_digest
        ],
    )?;
    event(
        tx,
        &endpoint.endpoint_id,
        "endpoint_namespace_retired",
        &retirement_digest,
    )?;
    Ok(RetiredNamespace {
        endpoint: endpoint.clone(),
        retired_at_ms: now,
        expectations_digest,
        retirement_digest,
    })
}

