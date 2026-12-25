use ox_status::{native, service::CredentialSource};
use std::{
    sync::mpsc::{self, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

const PATIENCE: Duration = Duration::from_secs(4);
const JUDGED: [&str; 6] = ["low", "medium", "high", "xhigh", "max", "ultra"];
const HIGHEST_FIRST: [&str; 8] = ["ultra", "max", "xhigh", "high", "medium", "low", "minimal", "off"];

pub(crate) fn available() -> bool {
    matches!(native::credential_status().source, CredentialSource::Stored | CredentialSource::Environment)
}

fn unjudged(levels: &[String], current: &str) -> Option<String> {
    let first = levels.iter().find(|level| JUDGED.contains(&level.as_str()))?;
    Some(levels.iter().find(|level| *level == current && current != "off").unwrap_or(first).clone())
}

pub(crate) fn chosen(levels: &[String], current: &str) -> Result<String, &'static str> {
    if !available() {
        return Err("Auto thinking asks a small model how hard each request is; sign in to TypeSafe (Jev), or pick another model as judgeModel in settings.json");
    }
    unjudged(levels, current).ok_or("This model has no supported automatic reasoning level")
}

pub(crate) fn judge(prompt: &str, levels: &[String], current: &str) -> String {
    let otherwise = unjudged(levels, current).unwrap_or_else(|| current.to_owned());
    if prompt.split(|c: char| !c.is_alphanumeric()).any(|word| word.eq_ignore_ascii_case("ultrathink")) {
        return HIGHEST_FIRST.into_iter().find(|level| levels.iter().any(|known| known == level)).map_or(otherwise, String::from);
    }
    let (send, answer) = mpsc::channel();
    let prompt = ox_status::bounded_text(prompt);
    let asked = thread::Builder::new().name("ox-auto-thinking".into()).spawn(move || send.send(native::difficulty_owned(&prompt)));
    let until = Instant::now() + PATIENCE;
    while asked.is_ok() && !crate::abort_requested() && Instant::now() < until {
        match answer.recv_timeout(Duration::from_millis(50)) {
            Ok(Ok(decision)) if levels.contains(&decision.level) => return decision.level,
            Err(RecvTimeoutError::Timeout) => {}
            _ => break,
        }
    }
    otherwise
}
