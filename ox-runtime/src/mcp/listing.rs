use super::{end_all, entries, known, known_of, not_started, read, settings, sign_ins, Server, Way, FIRST_START, IN_TERMINAL};
use ox_mcp::{Caller, Failure};
use std::{ffi::OsString, io::{self, IsTerminal}, process::{Command, Stdio}, sync::{atomic::Ordering, mpsc}, thread, time::Duration};

const SIGN_IN: Duration = Duration::from_secs(600);

pub(crate) fn command(args: impl Iterator<Item = OsString>) -> Result<String, String> {
    IN_TERMINAL.store(true, Ordering::SeqCst);
    let args: Vec<String> = args.map(|arg| arg.to_string_lossy().into_owned()).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        [] => listing(),
        ["login", name] => login(name),
        ["logout", name] => logout(name),
        _ => Err("ox mcp, ox mcp login NAME or ox mcp logout NAME".into()),
    }
}

fn state(server: &Server) -> Result<usize, Failure> {
    read(server, &crate::execution_context::current_dir().unwrap_or_default(), FIRST_START, None)
        .map(|()| known_of(server, &mut known()).map_or(0, |known| known.tools.len()))
}

fn count(tools: usize) -> String {
    if tools == 1 { "1 tool".into() } else { format!("{tools} tools") }
}

fn listing() -> Result<String, String> {
    let path = crate::models::display_path().map_err(|error| error.to_string())?;
    let entries = entries(&settings()?);
    if entries.is_empty() {
        return Ok(format!("No MCP servers in {}.\n\n{}", path.display(), include_str!("empty.md")));
    }
    let width = entries.iter().map(|(name, _)| name.chars().count()).max().unwrap_or_default();
    println!("{}\n", path.display());
    thread::scope(|scope| {
        let (send, receive) = mpsc::channel();
        for server in entries.iter().filter_map(|(_, server)| server.as_ref().ok()) {
            let send = send.clone();
            scope.spawn(move || send.send((server, state(server))));
        }
        drop(send);
        for (server, state) in receive {
            let said = match state {
                Ok(tools) => count(tools),
                Err(Failure::SignIn) => format!("needs a sign-in: ox mcp login {}", server.name),
                Err(failure) => not_started(server, &failure, FIRST_START),
            };
            println!("  {:width$}  {}", server.name, said.replace('\n', &format!("\n  {:width$}  ", "")));
        }
    });
    end_all();
    let unused: Vec<String> = entries.iter().filter_map(|(name, server)| Some(format!("  {name:width$}  {}\n", server.as_ref().err()?))).collect();
    Ok(if unused.is_empty() { String::new() } else { format!("\nNot used\n{}", unused.concat()) })
}

fn address(name: &str) -> Result<(Server, String), String> {
    let known = entries(&settings()?);
    let names = || known.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(", ");
    let (_, server) = known.iter().find(|(known, _)| known == name).ok_or_else(|| format!("There is no MCP server {name} in the settings. There are: {}", names()))?;
    let server = server.clone().map_err(|why| format!("{name} is not used: {why}"))?;
    match &server.way {
        Way::Address { url, .. } => { let url = url.clone(); Ok((server, url)) }
        Way::Program { .. } => Err(format!("{name} is a program on this machine and has no sign-in here")),
    }
}

fn login(name: &str) -> Result<String, String> {
    let (server, url) = address(name)?;
    let show = |address: &str| {
        eprintln!("Sign in to {name} in the browser. If it does not open, go to\n\n{address}\n");
        if io::stdin().is_terminal() {
            eprintln!("If this machine cannot receive the answer, paste the address the browser ends on.");
        }
        open(address);
    };
    let pasted = || {
        let mut line = String::new();
        (io::stdin().is_terminal() && io::stdin().read_line(&mut line).is_ok()).then(|| line.trim().to_owned()).filter(|line| !line.is_empty())
    };
    let caller = Caller { version: env!("CARGO_PKG_VERSION"), limit: SIGN_IN, stop: None };
    ox_mcp::sign_in(name, &url, &sign_ins(), show, pasted, caller).map_err(|failure| match failure {
        Failure::TimedOut(_) => format!("Nobody signed in to {name} within {} minutes", SIGN_IN.as_secs() / 60),
        Failure::Said(why) | Failure::Lost(why) => format!("Not signed in to {name}: {why}"),
        Failure::SignIn | Failure::Stopped => format!("Not signed in to {name}"),
    })?;
    let state = state(&server);
    end_all();
    Ok(match state {
        Ok(tools) => format!("Signed in to {name}, {}\n", count(tools)),
        Err(failure) => format!("Signed in, but {name} {}\n", not_started(&server, &failure, FIRST_START)),
    })
}

fn logout(name: &str) -> Result<String, String> {
    let (_, url) = address(name)?;
    Ok(if ox_mcp::forget(name, &url, &sign_ins())? { format!("Signed out of {name}\n") } else { format!("{name} was not signed in\n") })
}

fn open(address: &str) {
    let mut command = if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(windows) {
        let mut command = Command::new("rundll32");
        command.arg("url.dll,FileProtocolHandler");
        command
    } else {
        Command::new("xdg-open")
    };
    let _ = command.arg(address).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn();
}
