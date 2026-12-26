use super::{end_all, entries, forget, held, reach, settings, Connection, Server, Slot, RUNNING};
use serde_json::{json, Value};
use std::{ffi::OsString, path::{Path, PathBuf}, sync::{mpsc, Arc}, thread, time::Duration};

pub(crate) fn command(mut args: impl Iterator<Item = OsString>) -> Result<String, String> {
    match args.next() {
        None => listing(),
        Some(_) => Err("ox lsp".into()),
    }
}

fn here(server: &Server, cwd: &Path) -> PathBuf {
    server.root(&cwd.join("file"), cwd)
}

fn endings(server: &Server) -> String {
    server.languages.keys().map(String::as_str).collect::<Vec<_>>().join(" ")
}

fn ready(server: &Server, cwd: &Path) -> Result<(), String> {
    let connection = reach(server, &here(server, cwd))?;
    while !connection.ready()? {
        thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

fn listing() -> Result<String, String> {
    let path = crate::models::display_path().map_err(|error| error.to_string())?;
    let entries = entries(&settings()?);
    if entries.is_empty() {
        return Ok(format!("No language servers in {}.\n\n{}", path.display(), include_str!("empty.md")));
    }
    let cwd = crate::execution_context::current_dir().and_then(ox_native::canonicalize).map_err(|error| error.to_string())?;
    let width = entries.iter().map(|(name, _)| name.chars().count()).max().unwrap_or_default();
    println!("{}\n", path.display());
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        for server in entries.iter().filter_map(|(_, server)| server.as_ref().ok()) {
            let (send, cwd) = (send.clone(), &cwd);
            scope.spawn(move || send.send((server, ready(server, cwd))));
        }
        drop(send);
        for (server, state) in receive {
            let said = match state {
                Ok(()) => format!("ready, for {}", endings(server)),
                Err(why) => format!("not running: {why}"),
            };
            println!("  {:width$}  {}", server.name, said.replace('\n', &format!("\n  {:width$}  ", "")));
        }
    });
    end_all();
    let unused: Vec<String> = entries.iter().filter_map(|(name, server)| Some(format!("  {name:width$}  {}\n", server.as_ref().err()?))).collect();
    Ok(if unused.is_empty() { String::new() } else { format!("\nNot used\n{}", unused.concat()) })
}

fn running(server: &Server, cwd: &Path) -> Option<Result<Arc<Connection>, String>> {
    Some(match held(&RUNNING).get(&server.key(&here(server, cwd)))? {
        Slot::Open { connection, .. } => Ok(connection.clone()),
        Slot::Failed { why, .. } => Err(why.clone()),
    })
}

fn phase(connection: Result<Arc<Connection>, String>) -> String {
    match connection.and_then(|connection| connection.ready()) {
        Ok(true) => "running".into(),
        Ok(false) => "starting".into(),
        Err(why) => format!("not running: {why}"),
    }
}

pub(crate) fn control(action: &str, name: Option<&str>, cwd: &Path) -> Value {
    let entries = match settings() {
        Ok(settings) => entries(&settings),
        Err(why) => return json!({"configured": [], "servers": [], "configurationError": why}),
    };
    let named = entries.iter().find(|(known, _)| Some(known.as_str()) == name).map(|(_, server)| server);
    match (action, named) {
        ("start", Some(Ok(server))) => {
            let root = here(server, cwd);
            held(&RUNNING).retain(|key, slot| *key != server.key(&root) || matches!(slot, Slot::Open { .. }));
            json!({"server": server.name, "phase": phase(reach(server, &root))})
        }
        ("stop", Some(Ok(server))) => {
            let ended = held(&RUNNING).remove(&server.key(&here(server, cwd)));
            if let Some(Slot::Open { connection, .. }) = ended {
                forget(&connection);
                let _ = thread::Builder::new().name("ox-lsp-end".into()).spawn(move || connection.end());
            }
            json!({"server": server.name, "phase": "stopped"})
        }
        ("start" | "stop", Some(Err(why))) => json!({"error": format!("{} is not used: {why}", name.unwrap_or_default())}),
        ("start" | "stop", None) => json!({"error": format!("There is no language server {} in the settings", name.unwrap_or_default())}),
        _ => {
            let used = || entries.iter().filter_map(|(_, server)| server.as_ref().ok());
            let unused: Vec<String> = entries.iter().filter_map(|(name, server)| Some(format!("{name} is not used: {}", server.as_ref().err()?))).collect();
            json!({
                "configured": used().map(|server| json!({"id": server.name, "program": server.command, "extensions": server.languages.keys().collect::<Vec<_>>()})).collect::<Vec<_>>(),
                "servers": used().filter_map(|server| Some(json!({"server": server.name, "phase": phase(running(server, cwd)?), "epoch": server.id}))).collect::<Vec<_>>(),
                "configurationError": (!unused.is_empty()).then(|| unused.join("; ")),
            })
        }
    }
}
