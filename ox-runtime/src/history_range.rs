use crate::{managed_context, session, ChatMsg, Error};
use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};
use monolex_ai::{InputText, LlmMsg, SharedText};
use ox_memory::{Grant, Quota, Resources};
use rusqlite::{params, Connection, Transaction};
use std::{
    collections::{HashMap, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
    mem,
    sync::{Arc, Mutex, Weak},
};

const STORE_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct Cursor {
    pub count: i64,
    pub leaf: Option<String>,
}

pub(crate) struct Head {
    pub revision: i64,
    pub count: i64,
    pub leaf: Option<String>,
}

enum Message {
    Text { assistant: bool, text: SharedText },
    Tool { text: Arc<ToolText>, call_id: Option<String>, node: Option<String> },
    Cold { text: Box<ColdText>, call_id: Option<String> },
    Structured { chat: Box<LlmMsg>, ts:String, provider: Option<Box<serde_json::value::RawValue>> },
}

impl Message {
    fn input_bytes(&self) -> usize {
        match self {
            Self::Text {text,..} => text.len(),
            Self::Tool {text,..} => text.value.len(),
            Self::Cold {text,..} => text.len,
            Self::Structured {chat,..} => {
                chat.text.len() + chat.thinking.len()
                    + chat.images.iter().map(|i|i.data.len()).sum::<usize>()
                    + chat.tool_calls.iter().map(|c|c.id.len()+c.name.len()+c.arguments.len()).sum::<usize>()
            }
        }
    }

    fn shared(text: &InputText) -> SharedText {
        match text { InputText::Legacy(value) => value.clone(), InputText::Managed(value) => value.as_str().to_owned().into() }
    }
    fn bytes(&self) -> usize {
        let shared = |len| len + mem::size_of::<String>() + 2 * mem::size_of::<usize>();
        match self {
            Self::Text { text, .. } => shared(text.capacity()),
            Self::Tool { call_id, node, .. } => call_id.as_ref().map_or(0, String::capacity) + node.as_ref().map_or(0, String::capacity),
            Self::Cold { call_id, .. } => call_id.as_ref().map_or(0, String::capacity),
            Self::Structured { chat, provider, ts } => {
                let field=|value:&InputText|shared(match value {InputText::Legacy(s)=>s.capacity(),InputText::Managed(s)=>s.len()});
                mem::size_of::<LlmMsg>() + chat.role.capacity() + field(&chat.text)
                    + field(&chat.thinking) + ts.capacity() + chat.tool_call_id.as_ref().map_or(0,String::capacity)
                    + chat.images.capacity() * mem::size_of::<monolex_ai::ImageBlock>()
                    + chat.images.iter().map(|i| field(&i.data) + i.mime_type.capacity()).sum::<usize>()
                    + chat.tool_calls.capacity() * mem::size_of::<monolex_ai::InputToolCall>()
                    + chat.tool_calls.iter().map(|t| field(&t.id) + field(&t.name) + field(&t.arguments)).sum::<usize>()
                    + provider.as_ref().map_or(0,|v| v.get().len()+mem::size_of::<monolex_ai::ProviderContent>()+2*mem::size_of::<usize>())
            }
        }
    }

    fn chat(m: &ChatMsg) -> Result<Self, Error> {
        if matches!(m.role.as_str(), "user" | "assistant") && m.thinking.is_empty() && m.ts.is_empty()
            && m.images.is_empty() && m.tool_calls.is_empty() && m.tool_call_id.is_none() && m.provider_content.is_none() {
            return Ok(Self::Text { assistant: m.role == "assistant", text: Self::shared(&m.text) });
        }
        let mut chat=crate::to_llm(m);
        if m.role!="assistant" {chat.thinking=m.thinking.clone().into();}
        Self::structured(chat,m.ts.clone())
    }

    fn structured(mut chat: LlmMsg,ts:String) -> Result<Self,Error> {
        chat.text=Self::shared(&chat.text).into();
        chat.thinking=Self::shared(&chat.thinking).into();
        for i in &mut chat.images {i.data=Self::shared(&i.data).into();}
        for c in &mut chat.tool_calls {
            c.id=Self::shared(&c.id).into();
            c.name=Self::shared(&c.name).into();
            c.arguments=Self::shared(&c.arguments).into();
        }
        let provider=chat.provider_content.as_ref().map(serde_json::value::to_raw_value).transpose()?;
        Ok(Self::Structured {chat:Box::new(chat),ts,provider})
    }

    fn model(m: &LlmMsg) -> Result<Self, Error> {
        if matches!(m.role.as_str(), "user" | "assistant") && m.thinking.is_empty()
            && m.tool_calls.is_empty() && m.images.is_empty() && m.tool_call_id.is_none() && m.provider_content.is_none() {
            return Ok(Self::Text { assistant: m.role == "assistant", text: Self::shared(&m.text) });
        }
        Self::structured(m.clone(),String::new())
    }

    fn tool_value(&self, tx: &Transaction<'_>, id: &str) -> Option<SharedText> {
        match self {
            Self::Tool { text, .. } => Some(text.value.clone()),
            Self::Cold { text, .. } => text.expand(tx, id),
            _ => None,
        }
    }
    fn read_chat(&self, tx: &Transaction<'_>, id: &str) -> Option<ChatMsg> {
        Some(match self {
            Self::Tool { call_id, .. } | Self::Cold { call_id, .. } => ChatMsg {
                role: "tool".into(), text: self.tool_value(tx, id)?.into(), ts: String::new(),
                thinking: String::new(), tool_call_id: call_id.clone(),
                tool_calls: vec![], images: vec![], provider_content: None,
            },
            Self::Text { assistant, text } => ChatMsg {
                role: if *assistant { "assistant" } else { "user" }.into(), text: text.clone().into(),
                ts: String::new(), thinking: String::new(), tool_call_id: None, tool_calls: vec![],
                images: vec![], provider_content: None,
            },
            Self::Structured {chat:m,ts,..} => ChatMsg {
                role:m.role.clone(), text:m.text.clone(), ts:ts.clone(), thinking:m.thinking.as_str().to_owned(),
                tool_call_id:m.tool_call_id.clone(), provider_content:m.provider_content.clone(),
                images:m.images.iter().map(|i|crate::EnvImage {data:Self::shared(&i.data), mime_type:i.mime_type.clone()}).collect(),
                tool_calls:m.tool_calls.iter().map(|c|crate::EnvToolCall {id:c.id.as_str().into(),name:c.name.as_str().into(),arguments:c.arguments.as_str().into()}).collect(),
            },
        })
    }
}

pub(crate) struct SnapshotRange {
    pub previous: Option<(i64, usize)>,
    pub loaded: usize,
}

#[derive(Default)]
pub(crate) struct Projection {
    cursor: Option<Cursor>,
    pub snapshot: Option<(i64, usize)>,
    pub borrowed_len: Option<usize>,
    model_only: bool,
    messages: Vec<(Message, Grant)>,
    input_bytes: usize,
    skip: bool,
    source: Option<[u8; 16]>,
    owner: Weak<Store>,
    leaf_memory: Option<Grant>,
    request_basis: Option<RequestSlot>,
    response_history: Option<monolex_ai::response_history::ResponseHistory>,
    rematerialized: usize,
    counted_tokens: (usize,u64),
    compress_on_idle: bool,
    scanned: usize,
}

struct RequestParts {
    ids: Vec<i64>,
    bytes: usize,
    _grant: Grant,
}

type RequestSlot = Arc<std::sync::OnceLock<RequestParts>>;

pub(crate) struct RequestReuse {
    previous: Option<RequestParts>,
    pub start: usize,
    pub count: usize,
    pub extra: usize,
    pub staged: Option<(Vec<i64>, usize)>,
    next: RequestSlot,
    grant: Grant,
}

impl RequestReuse {
    pub fn previous_bytes(&self) -> usize {
        self.previous.as_ref().map_or(0, |parts|parts.bytes)
    }

    pub fn shared(&self) -> &[i64] {
        self.previous.as_ref().map_or(&[], |parts|&parts.ids)
    }

    pub fn committed(self) {
        if let Some((ids,bytes)) = self.staged {
            let _ = self.next.set(RequestParts {ids,bytes,_grant:self.grant});
        }
    }
}

impl Projection {
    pub(crate) fn request_tokens(&mut self, messages:&[LlmMsg]) -> Option<u64> {
        if !self.ready() { return None; }
        let prefix = messages.len().checked_sub(self.messages.len())?;
        let (system,history) = messages.split_at(prefix);
        let (count,tokens) = self.counted_tokens;
        let add = |total:u64, items:&[LlmMsg]| {
            items.iter().map(monolex_ai::context_tokens::message).fold(total,u64::saturating_add)
        };
        let stable = add(tokens,history.get(count..self.rematerialized)?);
        self.counted_tokens = (self.rematerialized,stable);
        Some(add(add(stable,system),&history[self.rematerialized..]))
    }

    pub(crate) fn provider_json(&self, from_end:usize, content:&Arc<monolex_ai::ProviderContent>) -> Option<&serde_json::value::RawValue> {
        let (message,_) = self.messages.get(self.messages.len().checked_sub(from_end)?)?;
        match message {
            Message::Structured {provider:Some(raw), chat,..} if chat.provider_content.as_ref().is_some_and(|live|Arc::ptr_eq(live,content)) => Some(raw),
            _ => None,
        }
    }

    pub(crate) fn request_quota(&self) -> Option<Arc<Quota>> {
        Some(self.owner.upgrade()?.memory.clone())
    }

    pub(crate) fn response_range(&mut self, total:usize) -> Option<monolex_ai::response_history::HistoryRange> {
        let start=total.checked_sub(self.messages.len())?;
        let quota=if self.compress_on_idle {crate::host::worker::context_memory()?} else {self.request_quota()?};
        Some(self.response_history.get_or_insert_with(Default::default).range(quota,start,self.rematerialized))
    }

    pub(crate) fn request_reuse(&mut self, total:usize, plain_history:bool) -> Option<RequestReuse> {
        let previous = self.request_basis.take().and_then(Arc::into_inner).and_then(std::sync::OnceLock::into_inner);
        if !plain_history || !self.ready() { return None; }
        let start = total.checked_sub(self.messages.len())?;
        let count = self.messages.len();
        let grant = self.owner.upgrade()?.reserve(count * mem::size_of::<i64>())?;
        let next = RequestSlot::default();
        self.request_basis = Some(next.clone());
        let extra = previous.as_ref().map_or(0, |parts| {
            let omitted = parts.ids.len();
            parts.bytes + if omitted == total {omitted.saturating_sub(1)} else {omitted}
        });
        Some(RequestReuse { previous, start, count, extra, staged:None, next, grant })
    }
    pub fn clear(&mut self) { *self = Self {source:self.source,owner:self.owner.clone(),..Self::default()}; }
    pub fn observe(&mut self,tx:&Transaction<'_>) {
        let source=tx.query_row("SELECT token FROM history_range_rewrites WHERE rowid=1",[],|r|r.get(0)).ok();
        if source.is_none() || self.source!=source {self.clear();self.source=source;}
    }
    pub fn updating(&mut self) { self.cursor = None; }
    fn remember(&mut self, make:impl FnOnce()->Result<Message,Error>) {
        if self.skip || self.source.is_none() {return;}
        if let Ok(m)=make() {
            let size=m.bytes();
            let previous=self.messages.capacity();
            if self.messages.try_reserve(1).is_ok() {
                let growth=(self.messages.capacity()-previous)*mem::size_of::<(Message,Grant)>();
                if let Some(grant)=self.owner.upgrade().and_then(|s|s.reserve(size.saturating_add(growth))) {
                    self.input_bytes+=m.input_bytes();
                    self.messages.push((m,grant));
                    return;
                }
            }
        }
        self.clear();
        self.skip=true;
    }
    pub fn remember_chat(&mut self, m:&ChatMsg) { self.remember(||Message::chat(m)); }
    pub fn remember_model(&mut self, m:&LlmMsg,entry:ox_json::View<'_>) {
        if m.role=="user" && entry.get("type").and_then(|v|v.as_str())!=Some("custom_message") {
            let user=entry.get("message");
            self.model_only |= user.and_then(|v|v.get("role")).and_then(|v|v.as_str())!=Some("user")
                || user.and_then(|v|v.get("content")).and_then(|v|v.array()).into_iter().flatten()
                    .any(|b|b.get("type").and_then(|v|v.as_str())==Some("thinking"));
        }
        let owner = self.owner.clone();
        self.remember(|| {
            if m.role == "tool" && m.images.is_empty() {
                if let Some(text) = owner.upgrade().and_then(|store| store.tool_text(&m.text)) {
                    let node = entry.get("id").and_then(|v| v.as_str()).map(str::to_owned);
                    return Ok(Message::Tool { text, call_id: m.tool_call_id.clone(), node });
                }
            }
            Message::model(m)
        });
    }
    pub fn usable_for_execution(&self, execution:&Self)->bool {
        self.ready() && !self.model_only && self.source==execution.source
    }
    pub fn finish(&mut self, cursor: Cursor) {
        self.leaf_memory=None;
        let bytes=cursor.leaf.as_ref().map_or(0,String::capacity);
        if bytes != 0 { self.leaf_memory=self.owner.upgrade().and_then(|s|s.reserve(bytes)); }
        self.cursor = Some(cursor);
        if (bytes != 0 && self.leaf_memory.is_none()) || self.source.is_none() || self.skip { self.clear(); }
    }
    pub fn chats(&self, tx: &Transaction<'_>, id: &str) -> Option<Vec<ChatMsg>> {
        let mut chats = Vec::with_capacity(self.messages.len());
        for (message, _) in &self.messages {
            chats.push(message.read_chat(tx, id)?);
        }
        Some(chats)
    }
    pub fn models(&mut self, tx: &Transaction<'_>, id: &str, quota: Arc<Quota>, extra: usize) -> Result<Option<(ox_memory::OwnedList<LlmMsg>,Grant)>, Error> {
        let capacity=self.messages.len().checked_add(extra).ok_or_else(|| Error::Budget("history message count overflow".into()))?;
        let grant=quota.reserve(Resources::bytes(self.input_bytes)).map_err(|e|Error::Budget(e.to_string()))?;
        let mut out = ox_memory::OwnedList::new(quota, capacity).map_err(|e| Error::Budget(e.to_string()))?;
        for (message,_) in &self.messages {
            let value=match message {
                Message::Text {assistant,text}=>{
                    managed_context::message(if *assistant {"assistant"} else {"user"},text.clone().into())
                }
                Message::Tool { call_id, .. } | Message::Cold { call_id, .. } => {
                    let Some(value) = message.tool_value(tx, id) else { return Ok(None); };
                    let mut msg = managed_context::message("tool", value.into());
                    msg.tool_call_id = call_id.clone();
                    msg
                }
                Message::Structured {chat,..}=>(**chat).clone(),
            };
            out.try_push(value).map_err(|e| Error::Budget(e.to_string()))?;
        }
        self.rematerialized = self.messages.len();
        Ok(Some((out,grant)))
    }
    pub fn ready(&self) -> bool { self.cursor.is_some() }
    pub fn snapshot_range(&self) -> Option<SnapshotRange> {
        let loaded=self.borrowed_len.or_else(||self.ready().then_some(self.messages.len()))?;
        Some(SnapshotRange { previous:self.snapshot,loaded })
    }
    pub(crate) fn observed_source(&self)->Option<[u8;16]> {self.source}

    pub fn delta<T>(&self, tx: &Transaction<'_>, id: &str, head: &Head,
        mut decode: impl FnMut(&[u8], &str, Option<&str>, &str) -> Result<Option<T>,Error>)
        -> Result<Option<(Cursor, Vec<T>)>, Error> {
        let Some(previous) = &self.cursor else { return Ok(None); };
        let mut count = previous.count;
        let mut leaf = previous.leaf.clone();
        if head.count < count || head.count == i64::MAX { return Ok(None); }
        let mut added = Vec::new();
        if count < head.count {
            let mut stmt = tx.prepare_cached("SELECT seq, id, parent_id, kind, payload FROM history_nodes
                WHERE session_id=?1 AND seq>?2 AND seq<=?3 ORDER BY seq")?;
            let mut rows = stmt.query(params![id, count, head.count])?;
            while let Some(row) = rows.next()? {
                let seq: i64 = row.get(0)?;
                let next: String = row.get(1)?;
                let parent: Option<String> = row.get(2)?;
                let kind: String = row.get(3)?;
                if seq != count + 1 || parent != leaf || kind == "compaction" || kind.is_empty() { return Ok(None); }
                let raw = row.get_ref(4)?.as_blob().map_err(|e| Error::Custody(e.to_string()))?;
                let Some(value)=decode(raw,&next,parent.as_deref(),&kind)?
                    else {return Ok(None);};
                added.push(value);
                count = seq;
                leaf = Some(next);
            }
        }
        if count != head.count || leaf != head.leaf { return Ok(None); }
        Ok(Some((Cursor { count, leaf }, added)))
    }
}

#[derive(Default)]
pub(crate) struct Views {
    pub execution: Projection,
    pub model: Projection,
    file: Option<session::FileCursor>,
    pub(crate) publication: Option<Arc<crate::host::worker_io::Publication>>,
}

impl Views {
    pub(crate) fn file_seed(&self)->Option<session::FileCursor> {
        match &self.publication {
            Some(job)=>job.cursor(),
            None=>self.file.clone(),
        }
    }
    pub(crate) fn file_for_write(&mut self)->&mut Option<session::FileCursor> {
        if let Some(job)=self.publication.take() {self.file=job.wait();}
        &mut self.file
    }
}

enum ColdSource {
    Block(Vec<u8>),
    Node(String),
}

struct ColdText {
    data: ColdSource,
    len: usize,
    grant: Grant,
    context: Arc<Quota>,
    active: std::sync::OnceLock<Option<(SharedText, Grant)>>,
}

impl ColdText {
    fn pack(input: &str, node: &mut Option<String>, context: &Arc<Quota>) -> Option<Self> {
        let len = input.len();
        let capacity = get_maximum_output_size(len);
        let grant = context.reserve(Resources::bytes(capacity + mem::size_of::<Self>())).ok()?;
        let mut data = Vec::new();
        data.try_reserve_exact(capacity).ok()?;
        data.resize(capacity, 0);
        let used = compress_into(input.as_bytes(), &mut data).ok()?;
        let data = if used + mem::size_of::<Self>() < len {
            data.truncate(used);
            data.shrink_to_fit();
            ColdSource::Block(data)
        } else if len > mem::size_of::<Self>() {
            ColdSource::Node(node.take()?)
        } else {
            return None;
        };
        Some(Self { data, len, grant, context: context.clone(), active: Default::default() })
    }

    fn expand(&self, tx: &Transaction<'_>, id: &str) -> Option<SharedText> {
        self.active.get_or_init(|| {
            let size = self.len + mem::size_of::<String>() + 2 * mem::size_of::<usize>();
            let grant = self.context.reserve(Resources::bytes(size)).ok()?;
            let data = match &self.data {
                ColdSource::Block(data) => data,
                ColdSource::Node(node) => {
                    let mut stmt = tx.prepare_cached("SELECT payload FROM history_nodes WHERE session_id=?1 AND id=?2").ok()?;
                    let mut rows = stmt.query(params![id,node]).ok()?;
                    let raw = rows.next().ok()??.get_ref(0).ok()?.as_blob().ok()?;
                    let doc = session::managed::decode(self.context.clone(), raw).ok()?;
                    let message = managed_context::entry(doc.root(), self.context.clone()).ok()??;
                    return Some((Message::shared(&message.text), grant));
                }
            };
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(self.len).ok()?;
            bytes.resize(self.len, 0);
            let used = decompress_into(data, &mut bytes).ok()?;
            bytes.truncate(used);
            Some((String::from_utf8(bytes).ok()?.into(), grant))
        }).as_ref().map(|(value, _)| value.clone())
    }
}

impl Projection {
    fn release_active(&mut self, context: &Arc<Quota>, memory: &Arc<Quota>) {
        for (item, _) in &mut self.messages[..self.scanned] {
            if let Message::Cold { text, .. } = item { text.active.take(); }
        }
        if !mem::take(&mut self.compress_on_idle) { return; }
        self.response_history = None;
        for (item, _) in &mut self.messages[self.scanned..] {
            let Message::Tool { text, call_id, node } = item else { continue };
            if Arc::strong_count(text) != 1 { continue; }
            let Some(packed) = ColdText::pack(&text.value, node, context) else { continue };
            let bytes = mem::size_of::<ColdText>() + match &packed.data {
                ColdSource::Block(data) => data.capacity(),
                ColdSource::Node(_) => 0,
            };
            *item = Message::Cold { text: Box::new(packed), call_id: call_id.take() };
            let Ok(grant) = memory.reserve(Resources::bytes(bytes)) else {
                self.clear();
                return;
            };
            if let Message::Cold { text, .. } = item { text.grant = grant; }
        }
        self.scanned = self.messages.len();
    }
}

struct ToolText {
    value: SharedText,
    owner: Weak<Store>,
    key: u64,
    _grant: Grant,
}

impl Drop for ToolText {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.upgrade() {
            let mut texts = owner.texts.lock().unwrap_or_else(|e| e.into_inner());
            if texts.get(&self.key).is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self)) {
                texts.remove(&self.key);
            }
        }
    }
}

pub(crate) struct Store {
    texts: Mutex<HashMap<u64, Weak<ToolText>>>,
    idle: Mutex<VecDeque<(String, Views, Grant)>>,
    memory: Arc<Quota>,
    database: Option<std::path::PathBuf>,
}
pub(crate) struct Active {
    context: Arc<Quota>,
    owner: Arc<Store>, session: String, memory: Option<Grant>, pub views: Views,
}
impl Active {
    pub(crate) fn publication_memory(&self)->Arc<Quota> {self.owner.memory.clone()}
}
impl Store {
    pub fn open(db:&Connection)->Option<Arc<Self>> {
        let tx=db.unchecked_transaction().ok()?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS history_range_rewrites(token BLOB);
            INSERT OR IGNORE INTO history_range_rewrites(rowid,token) VALUES(1,randomblob(16));
            CREATE TRIGGER IF NOT EXISTS history_range_update AFTER UPDATE ON history_nodes BEGIN
                UPDATE history_range_rewrites SET token=randomblob(16) WHERE rowid=1; END;
            CREATE TRIGGER IF NOT EXISTS history_range_delete AFTER DELETE ON history_nodes BEGIN
                UPDATE history_range_rewrites SET token=randomblob(16) WHERE rowid=1; END;
            CREATE TRIGGER IF NOT EXISTS history_range_replace BEFORE INSERT ON history_nodes
                WHEN EXISTS(SELECT 1 FROM history_nodes WHERE session_id=NEW.session_id AND id=NEW.id)
                  OR EXISTS(SELECT 1 FROM history_nodes WHERE session_id=NEW.session_id AND seq>=NEW.seq)
                BEGIN UPDATE history_range_rewrites SET token=randomblob(16) WHERE rowid=1; END;").ok()?;
        tx.commit().ok()?;
        Some(Arc::new(Self {
            texts: Default::default(), idle: Default::default(),
            memory: Quota::new(Resources::bytes(STORE_BYTES)), database: db.path().map(Into::into),
        }))
    }
    fn tool_text(self: &Arc<Self>, input: &InputText) -> Option<Arc<ToolText>> {
        let mut hash = DefaultHasher::new();
        input.as_str().hash(&mut hash);
        let key = hash.finish();
        let cached = self.texts.lock().unwrap_or_else(|e| e.into_inner())
            .get(&key).and_then(Weak::upgrade);
        if let Some(text) = cached.filter(|t| t.value.as_str() == input.as_str()) {
            return Some(text);
        }
        let value = Message::shared(input);
        let bytes = value.capacity() + mem::size_of::<String>() + mem::size_of::<ToolText>()
            + 4 * mem::size_of::<usize>() + 2 * mem::size_of::<(u64, Weak<ToolText>)>();
        let grant = self.reserve(bytes)?;
        let text = Arc::new(ToolText { value, owner: Arc::downgrade(self), key, _grant: grant });
        self.texts.lock().unwrap_or_else(|e| e.into_inner()).insert(key, Arc::downgrade(&text));
        Some(text)
    }
    fn reserve(&self,size:usize)->Option<Grant> {
        let fits=||self.memory.snapshot().used.bytes.saturating_add(size)<=STORE_BYTES;
        if !fits() {
            let mut idle=self.idle.lock().unwrap_or_else(|e|e.into_inner());
            'evict: {
                for (_,views,_) in idle.iter_mut() {
                    if views.model.response_history.take().is_some() {
                        views.model.compress_on_idle = true;
                        if fits() {break 'evict;}
                    }
                }
                for (_,views,_) in idle.iter_mut() {
                    if views.execution.ready() {
                        views.execution.clear();
                        if fits() {break 'evict;}
                    }
                }
                while idle.pop_front().is_some() && !fits() {}
            }
        }
        self.memory.reserve(Resources::bytes(size)).ok()
    }
    pub fn take(self: &Arc<Self>, session: &str, context: Arc<Quota>) -> Option<Active> {
        let saved = {
            let mut idle=self.idle.lock().unwrap_or_else(|e|e.into_inner());
            idle.iter().position(|(id,_,_)| id==session).and_then(|i|idle.remove(i))
        };
        let (session,mut views,memory)=match saved {
            Some(saved)=>saved,
            None=>(session.to_owned(),Views::default(),self.reserve(session.len()+mem::size_of::<(String,Views,Grant)>())?),
        };
        for view in [&mut views.execution,&mut views.model] {
            view.owner=Arc::downgrade(self);
        }
        Some(Active {context,owner:self.clone(),session,memory:Some(memory),views})
    }
}
impl Drop for Store {
    fn drop(&mut self) {
        let Some(path)=self.database.as_deref() else {return};
        let Some(root)=path.parent() else {return};
        let idle=self.idle.get_mut().unwrap_or_else(|error|error.into_inner());
        if idle.is_empty() {return}
        let save=||->Result<(),Error>{
            let mut db=Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            db.busy_timeout(std::time::Duration::ZERO)?;
            let tx=db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for (session,views,_) in idle.iter() {
                if let Some(cursor)=views.file_seed() {
                    let path=session::jsonl_path(&root.join("sessions"),session);
                    cursor.persist(&tx,session,&path)?;
                }
            }
            tx.commit()?;
            Ok(())
        };
        if let Err(error)=save() {eprintln!("History projection cursor writeback: {error}");}
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        let mut views = mem::take(&mut self.views);
        views.model.release_active(&self.context, &self.owner.memory);
        if !views.execution.ready() && !views.model.ready() && views.file.is_none() && views.publication.is_none() { return; }
        if let Some(memory)=self.memory.take() {
            let mut idle=self.owner.idle.lock().unwrap_or_else(|e|e.into_inner());
            idle.push_back((mem::take(&mut self.session),views,memory));
        }
    }
}
