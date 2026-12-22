use crate::{err, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{ffi::OsString, io::{BufReader, Read}, os::unix::{net::UnixStream,
    process::CommandExt}, path::{Path, PathBuf}, process::{Command, Stdio}, time::{Duration, Instant}};

const INVOCATION: &str = "OX_AUTH_INVOCATION";
const TARGET_SOCKET: &str = "OX_AUTH_TARGET_SOCKET";
const TARGET_SESSION: &str = "OX_AUTH_TARGET_SESSION_ID";
const TARGET_HOST: &str = "OX_AUTH_TARGET_HOST_NAME";
const TARGET_GENERATION: &str = "OX_AUTH_TARGET_HOST_GENERATION";
const TARGET_FIELDS: [&str; 5] = [TARGET_SOCKET, TARGET_SESSION, TARGET_HOST, TARGET_GENERATION, "OX_AUTH_TARGET_CONTEXT"];

struct SelectedTarget {
    socket: Option<PathBuf>,
    session: String,
}

fn invocation(mut get: impl FnMut(&str) -> Option<OsString>) -> Option<SelectedTarget> {
    if get(INVOCATION).as_deref().and_then(|value| value.to_str()) != Some("selected") {
        return None;
    }
    Some(SelectedTarget {
        socket: get(TARGET_SOCKET).map(PathBuf::from),
        session: get(TARGET_SESSION).and_then(|value| value.into_string().ok()).unwrap_or_default(),
    })
}

pub(crate) fn is_command(verb: &str) -> bool {
    matches!(verb, "login" | "logout" | "providers" | "logged-in" | "models-try")
}

pub(crate) fn command(
    executable: &Path,
    args: impl IntoIterator<Item = impl AsRef<std::ffi::OsStr>>,
) -> Result<Command> {
    let directory = executable.parent().ok_or_else(|| err("missing executable dir"))?;
    let mut command = Command::new(crate::local::adjacent_runtime(directory));
    command.args(args);
    Ok(command)
}

pub(crate) fn forward(args: &[String]) -> Result<()> {
    let mut command = command(&std::env::current_exe()?, args)?;
    if let Some(target) = invocation(|name| std::env::var_os(name)) {
        if args.first().map(String::as_str) == Some("providers") {
            if let Ok(context) = read_context(&target, Duration::from_millis(500)) {
                bind_context(&mut command, &context);
            }
        } else {
            let context = selected_context(&target)?;
            bind_context(&mut command, &context);
        }
    }
    Err(command.exec().into())
}

fn standalone_command(executable: &Path, args: &[String]) -> Result<Command> {
    let mut command = command(executable, args)?;
    clear_invocation(&mut command);
    Ok(command)
}

pub(crate) fn clear_invocation(command: &mut Command) {
    for name in std::iter::once(INVOCATION).chain(TARGET_FIELDS) {
        command.env_remove(name);
    }
}

pub(crate) fn forward_standalone(args: &[String]) -> Result<()> {
    Err(standalone_command(&std::env::current_exe()?, args)?.exec().into())
}

pub(crate) fn store_directory(context: &Value) -> Option<&Path> {
    let path = Path::new(context["auth_path"].as_str()?);
    path.parent().filter(|dir| dir.is_absolute())
}

pub(crate) fn bind_context(command: &mut Command, context: &Value) {
    if let Some(directory) = store_directory(context) {
        command.env("OX_AUTH_DIR", directory);
        if let Some(backend) = context["backend"].as_str() {
            command.env("OX_AUTH_BACKEND", backend);
        }
    }
}

#[derive(Deserialize, Serialize)]
struct StoreLocation {
    auth_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backend: Option<String>,
}

pub(crate) fn native_context() -> Result<Value> {
    let executable = std::env::current_exe()?;
    let directory = executable.parent().ok_or_else(|| err("missing executable dir"))?;
    let location: StoreLocation = command_json(Command::new(crate::local::adjacent_runtime(directory))
        .arg("auth-context"), "native authentication context unavailable")?;
    let context = serde_json::to_value(location)?;
    store_directory(&context).ok_or_else(|| err("native authentication directory unavailable"))?;
    Ok(context)
}

pub(crate) fn command_json<T: DeserializeOwned + Send + 'static>(command: &mut Command, failure: &str) -> Result<T> {
    let mut child = command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let stdout = child.stdout.take().expect("piped command output");
    let mut stderr = child.stderr.take().expect("piped command error output");
    let (output_writer, output_reader) = std::sync::mpsc::channel();
    let (error_writer, error_reader) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = output_writer.send(serde_json::from_reader::<_, T>(BufReader::new(stdout)));
    });
    std::thread::spawn(move || {
        let mut diagnostic = Vec::new();
        let _ = stderr.by_ref().take(4096).read_to_end(&mut diagnostic);
        let _ = std::io::copy(&mut stderr, &mut std::io::sink());
        let _ = error_writer.send(diagnostic);
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    let result = (|| -> Result<T> {
        let status = loop {
            if let Some(status) = child.try_wait()? { break status; }
            if Instant::now() >= deadline { return Err(err(format!("{failure}: timed out"))); }
            std::thread::sleep(Duration::from_millis(5));
        };
        if !status.success() {
            let diagnostic = error_reader.recv_timeout(deadline.saturating_duration_since(Instant::now())).unwrap_or_default();
            let reason: String = String::from_utf8_lossy(&diagnostic).chars().take(1024)
                .map(|ch| if ch.is_control() { ' ' } else { ch }).collect();
            return Err(err(format!("{failure}: {}", reason.trim())));
        }
        let parsed = output_reader.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| err(format!("{failure}: output unavailable")))?;
        Ok(parsed?)
    })();
    if result.is_err() && !matches!(child.try_wait(), Ok(Some(_))) {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

fn root_context(socket: &Path, session: &str, patience: Duration) -> Result<Value> {
    let mut stream = UnixStream::connect(socket)?;
    root_context_exchange(&mut stream, session, Instant::now() + patience)
}

fn root_context_exchange(stream: &mut UnixStream, session: &str, deadline: Instant) -> Result<Value> {
    use crate::prompt_io::{DeadlineReader, write_all_until};
    #[derive(Deserialize)]
    struct HelloSession { id: Option<String> }
    #[derive(Deserialize)]
    struct Hello { session: Option<HelloSession> }
    #[derive(Deserialize)]
    struct Reply { success: bool, data: Option<StoreLocation>, error: Option<String> }
    let socket = stream.try_clone()?;
    let mut reader = BufReader::new(DeadlineReader { stream: &socket, deadline });
    let hello = Hello::deserialize(&mut serde_json::Deserializer::from_reader(&mut reader))?;
    let session = hello.session.as_ref().and_then(|s| s.id.as_deref()).unwrap_or(session);
    let id = uuid::Uuid::new_v4().to_string();
    let mut request = serde_json::to_vec(&json!({"type":"auth_context","id":id,"sessionId":session}))?;
    request.push(b'\n');
    write_all_until(stream, &request, deadline)?;
    let response = Reply::deserialize(&mut serde_json::Deserializer::from_reader(&mut reader))?;
    if !response.success {
        return Err(err(response.error.unwrap_or_else(|| "selected host gave no authentication context".into())));
    }
    Ok(serde_json::to_value(response.data)?)
}

fn read_context(target: &SelectedTarget, patience: Duration) -> Result<Value> {
    let context = if let Some(socket) = &target.socket {
        root_context(socket, &target.session, patience)?
    } else {
        let socket = match std::env::var_os("OXV1_HOST_SOCKET").filter(|value| !value.is_empty()) {
            Some(socket) => PathBuf::from(socket),
            None => crate::local::live_socket(&crate::local::root()?)?,
        };
        let info = crate::wire::Wire::connect(&socket)?.call(json!({"type":"get_host_info"}))?;
        info["auth_context"].clone()
    };
    if store_directory(&context).is_none() {
        return Err(err("selected host gave no authentication directory"));
    }
    Ok(context)
}

fn selected_context(target: &SelectedTarget) -> Result<Value> {
    let patience = Duration::from_secs(15);
    read_context(target, patience).or_else(|_| {
        std::thread::sleep(Duration::from_millis(250));
        read_context(target, patience)
            .map_err(|error| err(format!("Could not read the selected runtime's authentication store: {error}")))
    })
}

