use crate::{entry_text, err, pump, Client, Event, Peer, Result, Sink};
use serde_json::{json, Value};
use std::{
    io::{ErrorKind, IsTerminal, Write},
    sync::{mpsc, Arc},
};

#[derive(Default)]
pub(crate) struct Answer {
    asked: bool,
    ended: bool,
    text: String,
    failure: Option<String>,
}

impl Answer {
    pub(crate) fn hear(&mut self, line: &[u8]) {
        let Ok(signal) = serde_json::from_slice::<Value>(line) else { return };
        match signal["type"].as_str() {
            Some("agent_start") => self.asked = true,
            Some("agent_settled") => self.ended = self.asked,
            Some("message_end") if signal["message"]["role"] == "assistant" => self.text = entry_text(&signal),
            Some("response") if signal["success"] == false => {
                self.failure = signal["error"].as_str().map(str::to_owned);
                self.ended = !self.asked;
            }
            Some("auto_retry_start") => {
                let reason = signal["errorMessage"].as_str().unwrap_or("");
                let gap = if reason.is_empty() { "" } else { " · " };
                let seconds = signal["delayMs"].as_u64().unwrap_or(0).div_ceil(1000);
                eprintln!("Retry {} in {seconds}s{gap}{reason}", signal["attempt"].as_u64().unwrap_or(1));
            }
            Some("hook_error" | "hook_completed") => {
                let hook = signal["hook_name"].as_str().unwrap_or("");
                for said in [&signal["error"], &signal["details"]].into_iter().filter_map(Value::as_str).filter(|said| !said.is_empty()) {
                    eprintln!("Hook {hook}: {said}");
                }
            }
            Some("info") => eprintln!("{}", signal["message"].as_str().unwrap_or("")),
            _ => {}
        }
    }
    pub(crate) fn ended(&self) -> bool {
        self.ended
    }
}

pub(crate) fn prompt(args: &[String]) -> Option<(Vec<String>, String)> {
    let at = args.iter().position(|arg| arg == "--once")?;
    let (session, words) = (&args[..at], &args[at + 1..]);
    let named = matches!(session, [flag, _] if flag == "--session");
    let text = words.join(" ").trim().to_owned();
    let on_the_screen = std::io::stdout().is_terminal() || !(session.is_empty() || named) || text.is_empty()
        || text.starts_with(['/', '!']) || words.iter().any(|word| word.starts_with('@'));
    (!on_the_screen).then(|| (session.to_vec(), text))
}

pub(crate) fn run(session: &[String], prompt: &str) -> Result<()> {
    std::env::set_var("OX_ONCE", "1");
    if session.is_empty() { std::env::set_var("OXV1_NEW_SESSION", "1"); }
    let mut client = Client::open(session)?;
    if let Some(note) = client.limits.take() { eprintln!("{note}"); }
    let (tx, events) = mpsc::sync_channel(32);
    let tx = Arc::new(tx);
    let _ = client.stream_wake.set(Arc::downgrade(&tx));
    let _ = tx.send(Event::Line(0, Ok(json!({"id":"once","type":"prompt","message":prompt}))));
    let mut sink = Sink { peer: Some(Peer::Answer(Answer::default())), ..Sink::detached() };
    pump(&mut client, &mut sink, &events, None, None, None)?;
    let Some(Peer::Answer(answer)) = sink.peer else { return Err(err("the answer was not kept")) };
    if let Some(failure) = answer.failure { return Err(err(failure)); }
    if answer.text.trim().is_empty() { return Err(err("the turn ended without an answer")); }
    match writeln!(std::io::stdout(), "{}", answer.text) {
        Err(error) if error.kind() != ErrorKind::BrokenPipe => Err(error.into()),
        _ => std::process::exit(0),
    }
}
