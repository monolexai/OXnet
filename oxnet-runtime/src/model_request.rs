use monolex_ai::{LlmMsg, ToolSpec};
use serde_json::Value;
use serde::Serialize;

#[derive(Serialize)]
pub(crate) struct SnapshotView<'a> {
    #[serde(skip_serializing_if="Option::is_none")] codex_effort:Option<&'a str>,
    #[serde(skip_serializing_if="Option::is_none")] max_output_tokens:Option<u64>,
    history_revision:Option<i64>,
    #[serde(skip_serializing_if="Option::is_none")] local_runtime:Option<&'a crate::model_runtime::LocalDescriptor>,messages:Messages<'a>,model:&'a str,provider:&'a str,
    runtime_terminal_boundary_indexes:&'a [usize],
    thinking:&'a Option<String>,tools:&'a serde_json::value::RawValue,version:u8,
}
#[derive(Serialize)]
struct MessageView<'a> {
    images:Images<'a>,#[serde(skip_serializing_if="Option::is_none")] provider_content:Option<ProviderView<'a>>,
    role:&'a str,text:&'a str,tool_call_id:&'a Option<String>,tool_calls:Calls<'a>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    developer_prefix: bool,
}
#[derive(Serialize)]
struct ImageView<'a> {data:&'a str,mime_type:&'a str}
#[derive(Serialize)]
struct CallView<'a> {arguments:&'a str,id:&'a str,name:&'a str}
#[derive(Serialize)]
struct ToolView<'a> {description:&'a str,name:&'a str,parameters:&'a Value}
#[derive(Serialize)]
#[serde(untagged)]
enum ProviderView<'a> {
    Encoded(&'a serde_json::value::RawValue),
    Live(&'a monolex_ai::ProviderContent),
}
struct Messages<'a>(&'a [LlmMsg],Option<&'a crate::history_range::Projection>,std::ops::Range<usize>);
impl SnapshotView<'_> {
    pub(crate) fn omit_history(&mut self, start:usize, count:usize) {
        self.messages.2 = start..start+count;
    }
}
struct Images<'a>(&'a [monolex_ai::ImageBlock]);
struct Calls<'a>(&'a [monolex_ai::InputToolCall]);
struct Tools<'a>(&'a [ToolSpec]);
impl Serialize for Messages<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        let indexes = (0..self.2.start).chain(self.2.end..self.0.len());
        s.collect_seq(indexes.map(|index| {
            let m = &self.0[index];
            let developer_prefix = m.role == "developer";
            let provider_content = m.provider_content.as_ref().map(|content| {
                self.1.and_then(|view| view.provider_json(self.0.len()-index,content))
                    .map_or(ProviderView::Live(content),ProviderView::Encoded)
            });
            MessageView {images:Images(&m.images),provider_content,
                role:if developer_prefix { "system" } else { &m.role },
                text:m.text.as_str(),tool_call_id:&m.tool_call_id,tool_calls:Calls(&m.tool_calls),developer_prefix}
        }))
    }
}
impl Serialize for Images<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        s.collect_seq(self.0.iter().map(|i|ImageView {data:i.data.as_str(),mime_type:&i.mime_type}))
    }
}
impl Serialize for Calls<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        s.collect_seq(self.0.iter().map(|c|CallView {arguments:&c.arguments,id:&c.id,name:&c.name}))
    }
}
impl Serialize for Tools<'_> {
    fn serialize<S:serde::Serializer>(&self,s:S)->Result<S::Ok,S::Error> {
        s.collect_seq(self.0.iter().map(|t|ToolView {description:&t.description,name:&t.name,parameters:&t.parameters}))
    }
}

pub(crate) struct TurnTools {
    specs: Vec<ToolSpec>,
    snapshot: Box<serde_json::value::RawValue>,
    tokens: u64,
}

impl std::ops::Deref for TurnTools {
    type Target=[ToolSpec];
    fn deref(&self)->&Self::Target { &self.specs }
}

impl TurnTools {
    pub(crate) fn selected(names:Option<&[String]>) -> Result<std::rc::Rc<Self>,crate::Error> {
        Self::for_stamp(names,crate::host::worker::context_stamp().as_ref())
    }

    pub(crate) fn for_stamp(names:Option<&[String]>,stamp:Option<&crate::host::context::Stamp>) -> Result<std::rc::Rc<Self>,crate::Error> {
        use std::{cell::RefCell,rc::Rc};
        use sha2::{Digest,Sha256};
        thread_local! {
            static LAST:RefCell<Option<([u8;32],Rc<TurnTools>)>>=const {RefCell::new(None)};
        }
        let mut hash=Sha256::new();
        serde_json::to_writer(&mut hash,&(stamp.map(|s|s.profile()),names))?;
        let key:[u8;32]=hash.finalize().into();
        if let Some(tools)=LAST.with(|last|last.borrow().as_ref().filter(|(digest,_)|*digest==key).map(|(_,tools)|tools.clone())) {
            return Ok(tools);
        }
        let specs=crate::tools::specs_for_stamp(names,stamp);
        let snapshot=serde_json::value::to_raw_value(&Tools(&specs))?;
        let tokens=monolex_ai::context_tokens::request(&[],&specs);
        let tools=Rc::new(Self {specs,snapshot,tokens});
        LAST.with(|last| *last.borrow_mut()=Some((key,tools.clone())));
        Ok(tools)
    }
}

pub(crate) struct ModelRequest {
    pub response_history: Option<monolex_ai::response_history::HistoryRange>,
    pub step_id: String,
    pub model: String,
    pub provider: String,
    pub messages: MessageList,
    pub thinking: Option<String>,
    pub codex_effort: Option<String>,
    pub max_output_tokens: Option<u64>,
    pub history_revision: Option<i64>,
    pub runtime_boundaries:Vec<usize>,
    pub local_runtime:Option<crate::model_runtime::LocalDescriptor>,
}
pub(crate) enum MessageList {Legacy(Vec<LlmMsg>),Managed {items:oxv1_memory::OwnedList<LlmMsg>,_shared:Option<oxv1_memory::Grant>}}
impl From<Vec<LlmMsg>> for MessageList {fn from(messages:Vec<LlmMsg>)->Self {Self::Legacy(messages)}}
impl std::ops::Deref for MessageList {type Target=[LlmMsg];fn deref(&self)->&[LlmMsg] {match self {Self::Legacy(m)=>m,Self::Managed{items,..}=>items}}}
impl std::ops::DerefMut for MessageList {fn deref_mut(&mut self)->&mut [LlmMsg] {match self {Self::Legacy(m)=>m,Self::Managed{items,..}=>items}}}

impl ModelRequest {
    pub(crate) fn needs_compaction(&self, tools:&TurnTools, history:Option<&mut crate::history_range::Projection>) -> Result<bool, crate::Error> {
        let capacity=if let Some(local)=&self.local_runtime {Some(local.context_window)} else {
            monolex_ai::providers::catalog::catalog_model(&self.provider, &self.model).ok().flatten().map(|model|model.context_window)
        };
        let Some(capacity) = capacity else {
            return Ok(false);
        };
        if capacity == 0 { return Ok(false); }
        let reserve=if let Some(local)=&self.local_runtime {local.max_output_tokens} else {crate::compaction::DEFAULT_RESERVE_TOKENS as u64};
        let available = capacity.saturating_sub(reserve);
        let tokens = history.and_then(|view|view.request_tokens(&self.messages))
            .unwrap_or_else(||monolex_ai::context_tokens::request(&self.messages,&[]));
        Ok(tokens.saturating_add(tools.tokens) > available)
    }

    pub(crate) fn snapshot_view<'a>(&'a self,tools:&'a TurnTools,history:Option<&'a crate::history_range::Projection>)->SnapshotView<'a> {
        let Self {step_id:_,response_history:_,model,provider,messages,thinking,codex_effort,max_output_tokens,history_revision,runtime_boundaries,local_runtime}=self;
        SnapshotView {codex_effort:codex_effort.as_deref(),max_output_tokens:*max_output_tokens,history_revision:*history_revision,local_runtime:local_runtime.as_ref(),messages:Messages(messages,history,0..0),model,provider,
            runtime_terminal_boundary_indexes:runtime_boundaries,thinking,tools:&tools.snapshot,version:if local_runtime.is_some(){2}else{1}}
    }
}
