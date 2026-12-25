use super::{history, managed};
use crate::{bounded_json, journal::segment::Lease, Error};
use monolex_ai::{InputText, LlmMsg, ToolCall};
use ox_json::{Document, View};
use ox_memory::{OwnedList, Quota};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize, ser::SerializeMap};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mode { #[default] Fresh, FrozenFork }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Source {
    pub parent: Lease,
    pub call: String,
    pub attempt: String,
    pub ordinal: i64,
    pub sampled_history_revision: i64,
    pub capture_history_revision: i64,
    pub capture_envelope_revision: i64,
    pub selected_head: Option<String>,
    pub cut_leaf: Option<String>,
    pub response_entry: String,
    pub nodes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SeedBinding {
    pub version: u32,
    pub projection: u32,
    pub child: String,
    pub mode: Mode,
    pub source: Source,
    pub messages: usize,
    pub bytes: usize,
    pub message_digest: String,
    pub digest: String,
}

pub(crate) struct ChildSeed<'tx> {
    transaction: &'tx Connection,
    mode: Mode,
    source: Source,
    messages: OwnedList<Document>,
    bytes: usize,
    message_digest: String,
}
fn corrupt(reason: &str) -> Error {Error::Custody(reason.into())}
fn memory(error: ox_memory::Error) -> Error {Error::Budget(error.to_string())}
fn check() -> Result<(), Error> {
    if crate::abort_requested() {return Err(Error::Cancelled("child context cancelled"));}
    Ok(())
}
fn text<'a>(v: View<'a>, key: &str) -> Option<&'a str> {v.get(key).and_then(View::as_str)}
fn number(v: View<'_>, key: &str) -> Option<i64> {v.get(key).and_then(View::number).and_then(|n| n.as_i64())}
fn digest(bytes: &[u8]) -> String {format!("{:x}", Sha256::digest(bytes))}
fn hash_message(hash: &mut Sha256, bytes: &[u8]) {hash.update((bytes.len() as u64).to_le_bytes());hash.update(bytes);}
fn node_id(child: &str, index: usize) -> String {
    format!("seed-{}", digest(format!("oxv1-child-context-v1\0{child}\0{index}").as_bytes()))
}
fn read_document(db: &Connection, sql: &str, args: impl rusqlite::Params,
    quota: Arc<Quota>) -> Result<Document, Error>
{
    let mut query = db.prepare(sql)?; let mut rows = query.query(args)?;
    let row = rows.next()?.ok_or_else(|| corrupt("required child context source is missing"))?;
    let bytes = match row.get_ref(0)? {
        rusqlite::types::ValueRef::Text(bytes) | rusqlite::types::ValueRef::Blob(bytes) => bytes,
        _ => return Err(corrupt("child context source has invalid storage type")),
    };
    managed::decode(quota, bytes)
}
fn binding_digest(binding: &SeedBinding, quota: Arc<Quota>) -> Result<String, Error> {
    let mut unsigned = binding.clone(); unsigned.digest.clear();
    Ok(digest(bounded_json::encode_exact(&unsigned, Some(quota))?.as_bytes()))
}

enum Projection<'a> {Message(View<'a>), Added(View<'a>), Summary {role: &'static str, summary: View<'a>}}
impl Serialize for Projection<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Message(message) => message.serialize(serializer),
            Self::Added(content) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("role", "user")?; map.serialize_entry("content", content)?; map.end()
            }
            Self::Summary {role, summary} => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("role", role)?; map.serialize_entry("summary", summary)?; map.end()
            }
        }
    }
}
struct Pairs {pending: Vec<Option<InputText>>, seen: Vec<InputText>}
impl Pairs {
    fn new() -> Self {
        Self {pending: Vec::new(), seen: Vec::new()}
    }
    fn accept(&mut self, message: &LlmMsg) -> Result<(), Error> {
        if message.role == "tool" {
            let id = message.tool_call_id.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| corrupt("frozen tool result has no call identity"))?;
            let index = self.pending.iter().position(|p| p.as_ref().is_some_and(|p| p.as_str() == id))
                .ok_or_else(|| corrupt("frozen context has an orphan or repeated tool result"))?;
            self.pending[index] = None;
        } else {
            if self.pending.iter().any(Option::is_some) {return Err(corrupt("frozen context cuts an unresolved tool batch"));}
            while self.pending.pop().is_some() {}
            for call in &message.tool_calls {
                if message.role != "assistant" || call.id.is_empty() || call.name.is_empty()
                    || self.seen.iter().any(|id| id.as_str() == call.id.as_str()) {
                    return Err(corrupt("frozen context has invalid or repeated tool call identity"));
                }
                self.seen.push(call.id.clone());
                self.pending.push(Some(call.id.clone()));
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if self.pending.iter().any(Option::is_some) {Err(corrupt("frozen context ends with unresolved tool calls"))} else {Ok(())}
    }
}

pub(crate) fn capture_in<'tx>(tx: &'tx Transaction<'_>, parent: &Lease, call: &ToolCall, mode: Mode,
    quota: Arc<Quota>) -> Result<ChildSeed<'tx>, Error>
{
    check()?;
    if call.name != "Task" || call.id.is_empty() {
        return Err(corrupt("child context requires exact native model Task identity"));
    }
    let exact: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_segments s
        JOIN admissions a ON a.execution_id=s.operation_id AND a.session_id=s.session_id
        JOIN operations o ON o.id=s.operation_id JOIN execution_starts x ON x.operation_id=o.id
        JOIN execution_epochs e ON e.session_id=s.session_id JOIN host_incarnation h ON h.singleton=1
        WHERE s.operation_id=?1 AND s.session_id=?2 AND a.id=?3 AND a.state='running' AND o.state='admitted'
        AND s.boot=?4 AND h.boot=s.boot AND s.generation=?5 AND s.dispatch=?6 AND s.revision=?7
        AND s.lease_epoch=?8 AND e.epoch=s.lease_epoch AND s.state='running'
        AND NOT EXISTS(SELECT 1 FROM execution_outcomes WHERE operation_id=o.id))",
        params![parent.execution,parent.work.session,parent.work.operation,parent.work.boot,
            parent.work.generation,parent.work.dispatch,parent.revision,parent.epoch], |r| r.get(0))?;
    if !exact || parent.work.generation == 0 || parent.work.dispatch == 0 || parent.revision == 0 || parent.epoch <= 0
        || crate::journal::adoption::current_work(tx, &parent.work.session, &parent.work.operation)? != parent.work {
        return Err(corrupt("child context parent lease is stale"));
    }
    let args = managed::decode(quota.clone(), call.arguments.as_bytes())?;
    let canonical = bounded_json::encode_exact(&args.root(), Some(quota.clone()))?;
    if text(args.root(), "adapter").is_some_and(|v| v != "model") || text(args.root(), "kind") == Some("service") {
        return Err(corrupt("native service has no frozen model context"));
    }
    let (attempt, ordinal, response): (String, i64, String) = tx.query_row(
        "SELECT p.attempt_id,p.ordinal,l.entry_id FROM tool_plans p
        JOIN response_history_links l ON l.attempt_id=p.attempt_id AND l.operation_id=p.operation_id
        JOIN model_attempts a ON a.id=p.attempt_id AND a.operation_id=p.operation_id
        WHERE p.operation_id=?1 AND p.call_id=?2 AND p.name='Task' AND p.arguments=?3 AND p.state='planned'
        AND l.session_id=?4
        AND p.attempt_id=(SELECT json_extract(payload,'$.attempt_id') FROM journal_events
            WHERE operation_id=p.operation_id AND kind='model_attempt_started' ORDER BY seq DESC LIMIT 1)
        AND json_extract(a.outcome,'$.status')='response' AND json_extract(a.outcome,'$.stop_reason')='toolUse'",
        params![parent.execution,call.id,canonical.as_str(),parent.work.session], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))
        .optional()?.ok_or_else(|| corrupt("child context lacks its exact planned response link"))?;
    let request = read_document(tx, "SELECT s.request FROM model_steps s JOIN model_attempts a
        ON a.operation_id=s.operation_id AND a.step_id=s.step_id WHERE a.id=?1 AND a.operation_id=?2",
        params![attempt,parent.execution], quota.clone())?;
    let sampled_revision = number(request.root(), "history_revision")
        .ok_or_else(|| corrupt("child context sample revision missing"))?;
    let head = read_document(tx, "SELECT document FROM session_documents WHERE session_id=?1 AND format_version>=2",
        [&parent.work.session], quota.clone())?;
    let selected_head = text(head.root(), "leaf_id").map(str::to_owned);
    let mut cursor = selected_head.clone(); let mut found = None;
    let mut upper = number(head.root(), "count").and_then(|n| n.checked_add(1)).ok_or_else(|| corrupt("source head count missing"))?;
    while let Some(id) = cursor {
        check()?;
        let doc = read_document(tx, "SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2",
            params![parent.work.session,id], quota.clone())?;
        let (seq, indexed_parent): (i64, Option<String>) = tx.query_row(
            "SELECT seq,parent_id FROM history_nodes WHERE session_id=?1 AND id=?2",
            params![parent.work.session,id], |r| Ok((r.get(0)?,r.get(1)?)))?;
        if seq <= 0 || seq >= upper {
            return Err(corrupt("child source tail index/payload mismatch"));
        }
        upper = seq;
        if id == response {
            let message = doc.root().get("message").ok_or_else(|| corrupt("linked response has no message"))?;
            let calls = message.get("content").and_then(View::array).ok_or_else(|| corrupt("linked response has no blocks"))?;
            let mut matched = 0;
            for item in calls {if text(item, "type") == Some("toolCall") && text(item, "id") == Some(call.id.as_str()) {
                matched += 1;
            }}
            if matched != 1 {return Err(corrupt("linked response call missing or repeated"));}
            found = Some(indexed_parent); break;
        }
        cursor = indexed_parent;
    }
    let cut = found.ok_or_else(|| corrupt("delegation response is not on selected ancestry"))?;
    let (history_revision, envelope_revision): (i64,i64) = tx.query_row("SELECT h.revision,e.revision
        FROM session_documents h JOIN session_heads e ON e.thread_id=h.session_id WHERE h.session_id=?1",
        [&parent.work.session], |r| Ok((r.get(0)?,r.get(1)?)))?;
    drop(request); drop(head); drop(args); drop(canonical);
    let selected = managed::load_at_in(tx, &parent.work.session, if mode == Mode::Fresh {None} else {cut.as_deref()},
        quota.clone(), check)?.ok_or_else(|| corrupt("child context source unavailable"))?;
    let source = Source {parent:parent.clone(),call:call.id.clone(),attempt,ordinal,
        sampled_history_revision:sampled_revision,capture_history_revision:history_revision,
        capture_envelope_revision:envelope_revision,selected_head,cut_leaf:cut,response_entry:response,nodes:selected.entries.len()};
    let mut messages = OwnedList::new(quota.clone(), selected.entries.len()).map_err(memory)?;
    let mut pairs = Pairs::new(); let mut bytes = 0; let mut hash = Sha256::new();
    for doc in selected.entries.iter() {
        check()?; let v = doc.root();
        let Some(model) = crate::managed_context::entry(v, quota.clone())? else {continue;};
        pairs.accept(&model)?;
        let projection = match text(v, "type") {
            Some("message") => Projection::Message(v.get("message").ok_or_else(|| corrupt("source message missing"))?),
            Some("custom_message") => Projection::Added(v.get("content").ok_or_else(|| corrupt("source text missing"))?),
            Some("compaction" | "branch_summary") => Projection::Summary {
                role:if text(v,"type") == Some("compaction") {"compactionSummary"} else {"branchSummary"},
                summary:v.get("summary").ok_or_else(|| corrupt("source summary missing"))?,
            }, _ => return Err(corrupt("unexpected effective source entry")),
        };
        let encoded = bounded_json::encode_exact(&projection, Some(quota.clone()))?;
        bytes += encoded.len(); hash_message(&mut hash, encoded.as_bytes());
        messages.try_push(managed::decode(quota.clone(), encoded.as_bytes())?).map_err(memory)?;
    }
    pairs.finish()?;
    Ok(ChildSeed {transaction:tx,mode,source,messages,bytes,message_digest:format!("{:x}",hash.finalize())})
}

#[derive(Serialize)]
struct Entry<'a> {
    #[serde(rename = "type")] kind: &'static str,
    id: &'a str,
    #[serde(rename = "parentId")] parent: Option<&'a str>,
    message: View<'a>,
}
pub(crate) fn bootstrap_in(tx: &Transaction<'_>, child: &str, parent: &str, metadata: &str, cwd: &str,
    seed: ChildSeed<'_>, quota: Arc<Quota>, inherit_cache:bool) -> Result<SeedBinding, Error>
{
    check()?;
    if !std::ptr::eq(seed.transaction, &**tx) || parent != seed.source.parent.work.session {return Err(corrupt("child context bootstrap identity mismatch"));}
    let meta = managed::decode(quota.clone(), metadata.as_bytes())?;
    if text(meta.root(), "id") != Some(child) {return Err(corrupt("child context metadata identity mismatch"));}
    let cache = if inherit_cache && seed.mode == Mode::FrozenFork {
        super::history::read_head(tx,parent)?.and_then(|(_,head)| {
            let mut basis=super::side::Basis::at(tx,&head.header,seed.source.cut_leaf.as_deref(),Some(seed.source.sampled_history_revision))?;
            basis.delegated=true;
            let route=monolex_ai::prompt_cache::InheritedCacheRoute::capture_at(&head.header,
                text(meta.root(),"provider")?,text(meta.root(),"model")?,basis.binding.as_ref())?;
            Some((route,basis))
        })
    } else {None};
    drop(meta);
    let mut binding = SeedBinding {version:VERSION,projection:VERSION,child:child.into(),mode:seed.mode,
        source:seed.source,messages:seed.messages.len(),bytes:seed.bytes,message_digest:seed.message_digest,
        digest:String::new()};
    binding.digest = binding_digest(&binding, quota.clone())?;
    let mut header = json!({"type":"session","version":super::CURRENT_SESSION_VERSION,"id":child,"cwd":cwd,
        "timestamp":super::iso_now(),"parentSession":parent,"childContext":binding});
    if let Some((route,basis))=cache {
        monolex_ai::prompt_cache::InheritedCacheRoute::write_header(&mut header,Some(&route));
        super::side::Basis::save(tx,child,Some(basis))?;
    }
    crate::tape::save_snapshot_in(tx, child, None, metadata, &[])?;
    let (revision, mut count) = history::begin_save(tx, child, None, &header)?;
    let mut previous = None;
    for (i, message) in seed.messages.iter().enumerate() {
        check()?; let id = node_id(child, i); count = history::next_count(count)?;
        let entry = Entry {kind:"message",id:&id,parent:previous.as_deref(),message:message.root()};
        history::append_node_view(tx, child, count, Some(&id), Some("message"), previous.as_deref(), &entry, Some(quota.clone()))?;
        previous = Some(id);
    }
    history::finish_save(tx, child, revision, &header, count, previous.as_deref())?;
    Ok(binding)
}

pub(crate) fn verify_in(db: &Connection, child: &str, binding: &SeedBinding,
    quota: Arc<Quota>) -> Result<(), Error>
{
    if db.is_autocommit() {
        let tx = db.unchecked_transaction()?;
        verify_snapshot(&tx, child, binding, quota)?; tx.commit()?; Ok(())
    } else {verify_snapshot(db, child, binding, quota)}
}
fn verify_snapshot(db: &Connection, child: &str, binding: &SeedBinding, quota: Arc<Quota>) -> Result<(), Error> {
    check()?;
    if child != binding.child {
        return Err(corrupt("invalid retained child context binding"));
    }
    let head = read_document(db, "SELECT document FROM session_documents WHERE session_id=?1 AND format_version>=2",
        [child], quota)?;
    let header = head.root().get("header").ok_or_else(|| corrupt("child history header missing"))?;
    if text(header,"id") != Some(child) {
        return Err(corrupt("child history does not match admitted seed"));
    }
    Ok(())
}

