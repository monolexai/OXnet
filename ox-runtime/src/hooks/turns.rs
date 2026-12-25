use super::{announce, ask, cut, matching, read, tell, told, At, Said};
use crate::{host::{limits, worker}, journal::Journal, session::Session, Envelope, Error};
use serde_json::json;

const MORE: u64 = 8;

pub(crate) fn opening(id: &str, env: &mut Envelope, journal: &mut Journal, operation: &str) -> Result<(), Error> {
    let start = At { operation, event: "SessionStart" };
    let prompt = At { operation, event: "UserPromptSubmit" };
    let Some(words) = env.messages.last().filter(|last| last.role == "user").map(|last| last.text.to_string()) else {
        return Ok(());
    };
    if worker::delegated() {
        return Ok(());
    }
    let entries = read(prompt);
    let submitted = matching(prompt, &entries, &[]);
    let starts = !limits::current().bare() && entries.iter().any(|entry| entry.event == start.event && entry.hook.is_ok());
    if (submitted.is_empty() && !starts) || journal.hook_answer(operation, "prompt")?.is_some() {
        return Ok(());
    }
    let source = if starts { crate::execution_session(id, &env.messages)?.start_owed() } else { None };
    let mut opened = Vec::new();
    if let Some(source) = source {
        let hooks = matching(start, &entries, &[source]);
        for (hook, reply) in hooks.iter().zip(ask(start, &hooks, &told(start.event, json!({"source": source})))) {
            if let Some(why) = reply.refused {
                tell(start, &hook.name, why);
            }
            opened.extend(reply.context.map(|text| hook.says(text)));
        }
    }
    let mut remarks = Vec::new();
    let mut refusal = None;
    for (hook, reply) in submitted.iter().zip(ask(prompt, &submitted, &told(prompt.event, json!({"prompt": words})))) {
        if let Some(why) = reply.refused.or(reply.stopped) {
            refusal.get_or_insert(format!("The hook {} refused this message: {}", hook.name, cut(&why)));
        }
        remarks.extend(reply.context.map(|text| hook.says(text)));
    }
    if crate::abort_requested() {
        return Ok(());
    }
    if let Some(refusal) = refusal {
        let mut history = crate::execution_session(id, &env.messages)?;
        history.refuse_last_prompt(&refusal);
        history.flush().map_err(Error::Custody)?;
        env.messages.pop();
        env.updated_at = crate::now_iso();
        crate::save_envelope(env)?;
        journal.record_hook_answer(operation, "prompt", &json!({"refused": refusal}), None)?;
        return Err(Error::Deny(refusal));
    }
    if source.is_some() || !remarks.is_empty() {
        let mut history = crate::append_session(id, &env.messages)?;
        if source.is_some() {
            add(&mut history, env, start.event, &opened);
        }
        if !remarks.is_empty() {
            add(&mut history, env, prompt.event, &remarks);
        }
        history.flush().map_err(Error::Custody)?;
    }
    journal.record_hook_answer(operation, "prompt", &json!({}), None)
}

pub(crate) fn steered(operation: &str, words: &str) -> Option<Vec<Said>> {
    if worker::delegated() {
        return Some(Vec::new());
    }
    let at = At { operation, event: "UserPromptSubmit" };
    let hooks = matching(at, &read(at), &[]);
    let mut remarks = Vec::new();
    for (hook, reply) in hooks.iter().zip(ask(at, &hooks, &told(at.event, json!({"prompt": words})))) {
        if let Some(why) = reply.refused.or(reply.stopped) {
            announce(at, &hook.name, format!("refused your message: {}", cut(&why)));
            return None;
        }
        remarks.extend(reply.context.map(|text| hook.says(text)));
    }
    Some(remarks)
}

pub(crate) fn before_end(journal: &mut Journal, operation: &str, answer: &str) -> Result<Vec<Said>, Error> {
    if worker::delegated() || crate::abort_requested() {
        return Ok(Vec::new());
    }
    let at = At { operation, event: "Stop" };
    let hooks = matching(at, &read(at), &[]);
    let found = crate::lsp::before_end();
    if hooks.is_empty() && found.is_empty() {
        return Ok(Vec::new());
    }
    let times = journal.hook_answer(operation, "stop")?.and_then(|answer| answer["times"].as_u64()).unwrap_or_default();
    let replies = ask(at, &hooks, &told(at.event, json!({"stop_hook_active": times > 0, "last_assistant_message": answer})));
    if crate::abort_requested() || replies.iter().any(|reply| reply.stopped.is_some()) {
        return Ok(Vec::new());
    }
    let more: Vec<Said> = hooks.iter().zip(replies).filter_map(|(hook, reply)| reply.refused.map(|why| hook.says(why))).chain(found).collect();
    let Some(first) = more.first() else { return Ok(more) };
    if times == MORE {
        first.shown(at, format!("asked for more {MORE} times; the turn ends here"));
        return Ok(Vec::new());
    }
    for said in &more {
        said.shown(at, if said.server { cut(&said.text).into() } else { format!("asked for more: {}", cut(&said.text)) });
    }
    journal.record_hook_answer(operation, "stop", &json!({"times": times + 1}), None)?;
    Ok(more)
}

pub(crate) fn keep(id: &str, env: &mut Envelope, event: &str, said: &[Said]) -> Result<(), Error> {
    if said.is_empty() {
        return Ok(());
    }
    let mut history = crate::append_session(id, &env.messages)?;
    add(&mut history, env, event, said);
    history.flush().map_err(Error::Custody)
}

fn add(history: &mut Session, env: &mut Envelope, event: &str, said: &[Said]) {
    let text = said.iter().map(Said::reminder).collect::<Vec<_>>().join("\n\n");
    history.append_hook_text(event, &text);
    if !text.is_empty() {
        env.messages.push(crate::user_chat_with_images(text, Vec::new()));
    }
}
