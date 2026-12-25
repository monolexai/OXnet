mod sign_in;

pub use sign_in::{forget, sign_in};

use rmcp::{
    model::{CallToolRequestParams, CallToolResponse, ClientCapabilities, ClientConfig, ContentBlock, Implementation, ProtocolVersion, ResourceContents},
    service::{ClientInitializeError, ClientLifecycleMode, ClientServiceExt, Peer, RoleClient, RunningService, ServiceError},
    transport::{auth::AuthClient, child_process::process_wrap::tokio::{CommandWrap, KillOnDrop}, streamable_http_client::{StreamableHttpClientTransportConfig, StreamableHttpError}, IntoTransport, StreamableHttpClientTransport, TokioChildProcess},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    path::Path,
    process::Stdio,
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::ChildStderr, runtime::Runtime};

const KEPT_BYTES: usize = 8 * 1024;
const KEPT_LINES: usize = 20;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

pub enum Part {
    Text(String),
    Picture { data: String, kind: String },
}

pub struct Answer {
    pub parts: Vec<Part>,
    pub failed: bool,
}

#[derive(Debug)]
pub enum Failure {
    SignIn,
    Stopped,
    TimedOut(String),
    Said(String),
    Lost(String),
}

#[derive(Clone, Copy)]
pub struct Caller<'a> {
    pub version: &'a str,
    pub limit: Duration,
    pub stop: Option<&'a AtomicBool>,
}

type Service = RunningService<RoleClient, ClientConfig>;

pub struct Connection {
    peer: Peer<RoleClient>,
    service: Mutex<Option<Service>>,
    wrote: Arc<Mutex<Vec<u8>>>,
    leader: Option<u32>,
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("ox-mcp")
        .enable_all().build().expect("threads for MCP servers"))
}

async fn stopped(stop: Option<&AtomicBool>) {
    while !stop.is_some_and(|stop| stop.load(Ordering::SeqCst)) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn wait<T>(caller: Caller<'_>, work: impl Future<Output = Result<T, Failure>>) -> Result<T, Failure> {
    runtime().block_on(async {
        tokio::select! {
            done = work => done,
            () = stopped(caller.stop) => Err(Failure::Stopped),
            () = tokio::time::sleep(caller.limit) => Err(Failure::TimedOut(String::new())),
        }
    })
}

async fn keep_last_words(mut errors: ChildStderr, wrote: Arc<Mutex<Vec<u8>>>) {
    let mut chunk = [0; 4096];
    while let Ok(read @ 1..) = errors.read(&mut chunk).await {
        let mut wrote = wrote.lock().unwrap_or_else(|error| error.into_inner());
        wrote.extend_from_slice(&chunk[..read]);
        let over = wrote.len().saturating_sub(KEPT_BYTES);
        wrote.drain(..over);
    }
}

async fn serve<T, E, A>(transport: T, version: &str) -> Result<Service, ClientInitializeError>
where
    T: IntoTransport<RoleClient, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let own = ClientConfig::new(ClientCapabilities::default(), Implementation::new("ox", version));
    own.serve_with_lifecycle(transport, ClientLifecycleMode::Auto {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        legacy_version: Some(ProtocolVersion::LATEST_WITH_INITIALIZE),
    }).await
}

fn not_open(error: ClientInitializeError) -> Failure {
    if error.is_authorization_required() || error.auth_challenge().is_some() {
        return Failure::SignIn;
    }
    match error {
        ClientInitializeError::JsonRpcError(error) => Failure::Said(error.message.into_owned()),
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => not_open(*fallback),
        ClientInitializeError::ConnectionClosed(_) => Failure::Lost("it ended before it answered".into()),
        ClientInitializeError::TransportError { error, .. } => Failure::Lost(unsent(error.error.as_ref(), "it ended before it answered")),
        error => Failure::Lost(causes(&error)),
    }
}

fn unsent(error: &(dyn std::error::Error + Send + Sync + 'static), ended: &str) -> String {
    if error.downcast_ref::<std::io::Error>().is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe) {
        return ended.to_owned();
    }
    let Some(StreamableHttpError::Client(error)) = error.downcast_ref::<StreamableHttpError<reqwest::Error>>() else {
        return causes(error);
    };
    let mut root: &dyn std::error::Error = error;
    while let Some(cause) = root.source() {
        root = cause;
    }
    root.to_string()
}

fn causes(error: &dyn std::error::Error) -> String {
    let mut said = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        let cause_said = cause.to_string();
        if !said.contains(&cause_said) {
            said = format!("{said}: {cause_said}");
        }
        next = cause.source();
    }
    let page = said.find(": <").unwrap_or(said.len());
    said[..page].lines().next().unwrap_or_default().chars().take(300).collect()
}

impl Connection {
    fn new(service: Service, wrote: Arc<Mutex<Vec<u8>>>, leader: Option<u32>) -> Self {
        Self { peer: service.peer().clone(), service: Mutex::new(Some(service)), wrote, leader }
    }

    pub fn program(command: std::process::Command, caller: Caller<'_>) -> Result<Self, Failure> {
        let wrote = Arc::<Mutex<Vec<u8>>>::default();
        let kept = wrote.clone();
        let (service, leader) = wait(caller, async {
            let mut command = CommandWrap::from(tokio::process::Command::from(command));
            command.wrap(KillOnDrop);
            let (transport, errors) = TokioChildProcess::builder(command).stderr(Stdio::piped()).spawn().map_err(|error| Failure::Lost(error.to_string()))?;
            let leader = transport.id();
            let reading = errors.map(|errors| tokio::spawn(keep_last_words(errors, kept)));
            match serve(transport, caller.version).await {
                Ok(service) => Ok((service, leader)),
                Err(error) => {
                    if let Some(reading) = reading {
                        let _ = tokio::time::timeout(Duration::from_millis(300), reading).await;
                    }
                    Err(not_open(error))
                }
            }
        }).map_err(|failure| with_last_words(failure, &wrote))?;
        Ok(Self::new(service, wrote, leader))
    }

    pub fn address(name: &str, url: &str, headers: &BTreeMap<String, String>, sign_ins: &Path, caller: Caller<'_>) -> Result<Self, Failure> {
        let service = wait(caller, async {
            let mut config = StreamableHttpClientTransportConfig::with_uri(url);
            for (key, value) in headers {
                config.custom_headers.insert(
                    key.parse().map_err(|_| Failure::Lost(format!("{key} is not a header name")))?,
                    value.parse().map_err(|_| Failure::Lost(format!("the header {key} has a value that cannot be sent")))?,
                );
            }
            let opened = match sign_in::stored(name, url, sign_ins).await {
                Some(manager) => serve(StreamableHttpClientTransport::with_client(AuthClient::new(reqwest::Client::new(), manager), config), caller.version).await,
                None => serve(StreamableHttpClientTransport::from_config(config), caller.version).await,
            };
            opened.map_err(not_open)
        })?;
        Ok(Self::new(service, Arc::default(), None))
    }

    pub fn about(&self) -> Option<String> {
        self.peer.peer_info().and_then(|info| info.instructions.clone()).filter(|about| !about.trim().is_empty())
    }

    pub fn alive(&self) -> bool {
        !self.peer.is_transport_closed()
            && self.service.lock().unwrap_or_else(|error| error.into_inner()).as_ref().is_some_and(|service| !service.is_closed())
    }

    fn failed(&self, error: ServiceError) -> Failure {
        if error.is_authorization_required() || error.auth_challenge().is_some() {
            return Failure::SignIn;
        }
        match error {
            ServiceError::McpError(error) => Failure::Said(error.message.into_owned()),
            ServiceError::TransportClosed => with_last_words(Failure::Lost("it ended".into()), &self.wrote),
            ServiceError::TransportSend(error) => with_last_words(Failure::Lost(unsent(error.error.as_ref(), "it ended")), &self.wrote),
            error => Failure::Said(causes(&error)),
        }
    }

    pub fn tools(&self, caller: Caller<'_>) -> Result<Vec<Tool>, Failure> {
        if self.peer.peer_info().is_some_and(|info| info.capabilities.tools.is_none()) {
            return Ok(Vec::new());
        }
        let tools = wait(caller, async { self.peer.list_all_tools().await.map_err(|error| self.failed(error)) })?;
        Ok(tools.into_iter().map(|tool| {
            let mut parameters = Value::Object((*tool.input_schema).clone());
            if let Some(parameters) = parameters.as_object_mut() {
                parameters.remove("$schema");
            }
            Tool { name: tool.name.into_owned(), description: tool.description.unwrap_or_default().trim().to_owned(), parameters }
        }).collect())
    }

    pub fn call(&self, tool: &str, arguments: Map<String, Value>, caller: Caller<'_>) -> Result<Answer, Failure> {
        let asked = CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments);
        let answer = wait(caller, async { self.peer.call_tool_once(asked).await.map_err(|error| self.failed(error)) })?;
        let CallToolResponse::Complete(result) = answer else {
            return Err(Failure::Said("it asks for something OX does not do: a question to the person or work that goes on by itself".into()));
        };
        let mut parts: Vec<Part> = result.content.into_iter().map(part).collect();
        if let (true, Some(value)) = (parts.is_empty(), result.structured_content) {
            parts.push(Part::Text(value.to_string()));
        }
        Ok(Answer { parts, failed: result.is_error == Some(true) })
    }

    pub fn end(&self) {
        if let Some(service) = self.service.lock().unwrap_or_else(|error| error.into_inner()).take() {
            runtime().spawn(service.cancel());
        }
    }
}

pub fn end_all(connections: &[Arc<Connection>], limit: Duration) {
    let services: Vec<Service> = connections.iter()
        .filter_map(|connection| connection.service.lock().unwrap_or_else(|error| error.into_inner()).take()).collect();
    if services.is_empty() {
        return;
    }
    let ended = runtime().block_on(async {
        let ending: Vec<_> = services.into_iter().map(|service| tokio::spawn(service.cancel())).collect();
        tokio::time::timeout(limit, async {
            for one in ending {
                let _ = one.await;
            }
        }).await.is_ok()
    });
    if !ended {
        connections.iter().filter_map(|connection| connection.leader).for_each(kill);
    }
}

#[cfg(unix)]
fn kill(leader: u32) {
    unsafe { libc::kill(-(leader as libc::pid_t), libc::SIGKILL) };
}

#[cfg(not(unix))]
fn kill(_leader: u32) {}

fn with_last_words(failure: Failure, wrote: &Mutex<Vec<u8>>) -> Failure {
    let wrote = String::from_utf8_lossy(&wrote.lock().unwrap_or_else(|error| error.into_inner())).into_owned();
    let lines: Vec<String> = wrote.lines().filter(|line| !line.trim().is_empty()).map(|line| line.trim_end().chars().take(500).collect()).collect();
    let words = match lines.len() {
        0 => return failure,
        all => format!("\nIt wrote: {}", lines[all.saturating_sub(KEPT_LINES)..].join("\n")),
    };
    match failure {
        Failure::Lost(why) => Failure::Lost(why + &words),
        Failure::TimedOut(_) => Failure::TimedOut(words),
        failure => failure,
    }
}

fn part(content: ContentBlock) -> Part {
    let named = |what: &str, name: &str, kind: Option<&str>, bytes: usize| {
        let kind = kind.map(|kind| format!(", {kind}")).unwrap_or_default();
        Part::Text(format!("[{what} {name}{kind}, {bytes} bytes]"))
    };
    let as_sent = |value: serde_json::Result<String>| Part::Text(value.unwrap_or_default());
    match content {
        ContentBlock::Text(text) => Part::Text(text.text),
        ContentBlock::Image(picture) => Part::Picture { data: picture.data, kind: picture.mime_type },
        ContentBlock::Audio(audio) => named("audio", "", Some(&audio.mime_type), audio.data.len() / 4 * 3),
        ContentBlock::ResourceLink(link) => Part::Text(format!("[{} {}]", link.name, link.uri)),
        ContentBlock::Resource(resource) => match resource.resource {
            ResourceContents::TextResourceContents { uri, text, .. } => Part::Text(format!("{uri}\n{text}")),
            ResourceContents::BlobResourceContents { uri, mime_type, blob, .. } => named("file", &uri, mime_type.as_deref(), blob.len() / 4 * 3),
            other => as_sent(serde_json::to_string(&other)),
        },
        other => as_sent(serde_json::to_string(&other)),
    }
}
