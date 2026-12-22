use super::{adopted, claim, local, say_line, Client, Result, CLAIMED, SOCKET_PATH};
use crate::{err, root_paths::Locations};
use serde_json::Value;
use std::{thread, time::{Duration, Instant}};

fn directories(paths: &Locations) -> Result<()> {
    local::private_dir(paths.legacy_directory())?;
    local::private_dir(paths.directory())?;
    super::sweep_departed(paths.directory());
    if paths.legacy_directory() != paths.directory() {
        super::sweep_departed(paths.legacy_directory());
    }
    Ok(())
}

fn original(paths: &Locations, session: &str, client: &mut Client) -> Result<Option<Value>> {
    let selected = paths.socket(session)?;
    if let Some(door) = adopted(&selected, client)? { return Ok(Some(door)); }
    let legacy = paths.canonical_socket(session);
    if legacy != selected && legacy.as_os_str().as_encoded_bytes().len() <= SOCKET_PATH {
        if let Some(door) = adopted(&legacy, client)? { return Ok(Some(door)); }
    }
    Ok(None)
}

pub(super) fn adopt_or_serve(paths: &Locations, client: Client) -> Result<()> {
    adopt_with(paths, client, super::adopt_or_serve_at)
}

pub(super) fn adopt_with(
    paths: &Locations,
    mut client: Client,
    serve: impl FnOnce(&std::path::Path, Client) -> Result<()>,
) -> Result<()> {
    directories(paths)?;
    let session = client.session.clone();
    if let Some(door) = original(paths, &session, &mut client)? { return say_line(&door); }
    let canonical = paths.canonical_socket(&session);
    if let Some(_canonical_claim) = claim(&canonical)? {
        if let Some(door) = original(paths, &session, &mut client)? { return say_line(&door); }
        return serve(&paths.socket(&session)?, client);
    }
    let deadline = Instant::now() + CLAIMED;
    loop {
        if let Some(door) = original(paths, &session, &mut client)? { return say_line(&door); }
        if Instant::now() >= deadline {
            return Err(err(format!("the original Root holds this session but did not answer; nothing was started: {}; restore its OXV1_ROOT_SOCKET_DIR", canonical.display())));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

pub(super) fn serve(paths: &Locations, client: Client) -> Result<()> {
    serve_with(paths, client, super::serve_at)
}

pub(super) fn serve_with(
    paths: &Locations,
    client: Client,
    serve: impl FnOnce(&std::path::Path, Client) -> Result<()>,
) -> Result<()> {
    directories(paths)?;
    let canonical = paths.canonical_socket(&client.session);
    let Some(_canonical_claim) = claim(&canonical)? else {
        return Err(err(format!("a Root already holds this session: {}; nothing was started", canonical.display())));
    };
    let selected = paths.socket(&client.session)?;
    serve(&selected, client)
}
