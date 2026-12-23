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
    detached: bool,
) -> Result<Selection> {
    if keyed {
        return Ok(Selection { session: None, new_session: false });
    }
    let session = match args {
        [] => None,
        [flag, id] if flag == "--session" && identity(id) => Some(id.clone()),
        [flag, _] if flag == "--session" => {
            return Err(err("host session must be an ID, not a file path"));
        }
        _ => return Err(err("client accepts rpc [--session UUID] only")),
    };
    let new_session = session.is_none()
        && new_session.map_or(detached, |value| value == "1");
    Ok(Selection { session, new_session })
}

pub(crate) fn socket(root: &Path, keyed: bool) -> Result<PathBuf> {
    let named = std::env::var_os("OXV1_HOST_SOCKET").filter(|value| !value.is_empty()).map(PathBuf::from);
    if crate::resident_service::owns(root)? {
        return crate::resident_service::rpc_socket(root, named.as_deref());
    }
    if keyed {
        return local::live_socket(root);
    }
    if let Some(named) = named {
        return Ok(named);
    }
    let executable = std::env::current_exe()?;
    let bins = executable.parent().ok_or_else(|| err("missing executable dir"))?;
    let ready = local::ensure_host(root, bins)?;
    Ok(PathBuf::from(ready["socket"].as_str().ok_or_else(|| err("socket missing"))?))
}

