use crate::{err, identity, local, Result};
use std::path::{Path, PathBuf};

pub(crate) struct Selection {
    pub session: Option<String>,
    pub new_session: bool,
}

pub(crate) fn selection(
    args: &[String],
    keyed: bool,
    new_session: Option<&str>,
    otherwise_new: bool,
) -> Result<Selection> {
    if keyed {
        return Ok(Selection { session: None, new_session: false });
    }
    let session = match args {
        [] => None,
        [flag, named] if flag == "--session" && !named.is_empty() => Some(named.clone()),
        _ => return Err(err("client accepts rpc [--session ID] only")),
    };
    let new_session = session.is_none()
        && new_session.map_or(otherwise_new, |value| value == "1");
    Ok(Selection { session, new_session })
}

pub(crate) fn unknown(named: &str, error: Box<dyn std::error::Error + Send + Sync>) -> Box<dyn std::error::Error + Send + Sync> {
    if matches!(crate::wire::refusal(error.as_ref()), Some("stale" | "invalid")) { err(format!("no conversation {named} is kept here")) } else { error }
}

pub(crate) fn conversation(wire: &mut crate::wire::Wire, named: String) -> Result<String> {
    if uuid::Uuid::parse_str(&named).is_ok() { return Ok(named); }
    let file = named.contains(['/', '\\']) || named.ends_with(".jsonl");
    let asked = if file { std::path::absolute(&named)?.to_string_lossy().into_owned() } else { named.clone() };
    let found = wire.call(serde_json::json!({"type":"attach","session":asked})).map_err(|error| unknown(&named, error))?;
    let session = found["session"].as_str().filter(|id| identity(id)).ok_or_else(|| err("session missing"))?.to_owned();
    wire.call(serde_json::json!({"type":"detach","session":session}))?;
    Ok(session)
}

pub(crate) fn socket(root: &Path, keyed: bool) -> Result<PathBuf> {
    let named = ox_native::setting("HOST_SOCKET").filter(|value| !value.is_empty()).map(PathBuf::from)
        .filter(|named| elsewhere(root, named) || crate::wire::Wire::connect(named).is_ok());
    let service = crate::resident_service::owns(root)?;
    match named {
        Some(named) if service || !keyed => Ok(named),
        _ if keyed && !service => local::live_socket(root),
        _ => host(root),
    }
}

pub(crate) fn elsewhere(root: &Path, socket: &Path) -> bool {
    let real = |path: &Path| ox_native::canonicalize(path).ok();
    socket.parent().and_then(real) != real(root)
}

pub(crate) fn host(root: &Path) -> Result<PathBuf> {
    let executable = std::env::current_exe()?;
    let bins = executable.parent().ok_or_else(|| err("missing executable dir"))?;
    let ready = local::ensure_host(root, bins)?;
    Ok(PathBuf::from(ready["socket"].as_str().ok_or_else(|| err("socket missing"))?))
}

