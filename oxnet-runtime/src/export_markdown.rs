use ox_session_markdown::{conversation as conversation_json, document, Form, Header, Scope};
use serde_json::Value;
use std::ffi::OsString;

pub(crate) fn run(args: impl Iterator<Item = OsString>) -> Result<String, String> {
    let mut args = args.map(|arg| arg.into_string().map_err(|_| "export-markdown takes text arguments".to_owned()));
    let mut positional = Vec::new();
    let mut turn = None;
    let mut body = false;
    while let Some(arg) = args.next() {
        let arg = arg?;
        match arg.as_str() {
            "--turn" => turn = Some(args.next().ok_or_else(|| "--turn needs a message id".to_owned())??),
            "--body" => body = true,
            _ => positional.push(arg),
        }
    }
    let id = positional.first().ok_or_else(|| "export-markdown needs a session id".to_owned())?;
    let scope = turn.as_deref().map_or(Scope::Session, Scope::Turn);
    read(id, positional.get(1).map(String::as_str), |header, entries| {
        document(header, entries, &scope, if body { Form::Body } else { Form::Document })
    })?
}

pub(crate) fn conversation(args: impl Iterator<Item = OsString>) -> Result<String, String> {
    let positional = args
        .map(|arg| arg.into_string().map_err(|_| "read-conversation takes text arguments".to_owned()))
        .collect::<Result<Vec<_>, _>>()?;
    let id = positional.first().ok_or_else(|| "read-conversation needs a session id".to_owned())?;
    read(id, positional.get(1).map(String::as_str), |header, entries| conversation_json(header, entries).to_string())
}

fn read<T>(id: &str, cwd: Option<&str>, write: impl FnOnce(&Header<'_>, &[Value]) -> T) -> Result<T, String> {
    let root = crate::runtime_root().map_err(|error| error.to_string())?;
    let (header, entries) = crate::session::Session::active_entries(&root, id)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "this conversation is not in the store".to_owned())?;
    let listing = crate::tape::listing_metadata(&root, id).map_err(|error| error.to_string())?;
    let header = Header {
        id,
        provider: "oxv1",
        title: listing.as_ref().map(|listing| listing.title.as_str()),
        model: listing.as_ref().map(|listing| listing.model.as_str()),
        cwd: cwd.filter(|cwd| !cwd.is_empty()).or(header["cwd"].as_str()),
        started_at: header["timestamp"].as_str(),
    };
    Ok(write(&header, &entries))
}
