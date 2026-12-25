use super::{known, known_of, names, not_started, reach, read, wanted, warm, Known, Server, START};
use crate::tools::{self, image::{process_image, ProcessImageResult}, truncate::{format_size, truncate_head, DEFAULT_MAX_BYTES, DEFAULT_MAX_LINES}, ImageOut, ToolOutput, ToolStatus};
use base64::{engine::general_purpose::STANDARD, Engine};
use ox_mcp::{Answer, Caller, Failure, Part, Tool};
use serde_json::{json, Map, Value};
use std::{cmp::Reverse, collections::BTreeMap, thread};

pub(crate) const LOOK: &str = "mcp_tools";
pub(crate) const CALL: &str = "mcp_call";

pub(crate) fn run(name: &str, raw: &str) -> ToolOutput {
    let asked: Value = serde_json::from_str(raw).unwrap_or_default();
    let servers = wanted();
    if name == LOOK { look(&servers, &asked) } else { call(&servers, &asked) }
}

type Servers = [(String, Result<Server, String>)];

fn no_server(servers: &Servers, name: &str) -> ToolOutput {
    ToolOutput::failed(match servers.iter().find(|(known, _)| known == name) {
        Some((_, Err(why))) => format!("{name} is not used: {why}"),
        _ => format!("There is no MCP server {name}. Connected: {}", servers.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(", ")),
    })
}

fn look(servers: &Servers, asked: &Value) -> ToolOutput {
    let wanted = asked["server"].as_str().map(str::trim).filter(|name| !name.is_empty());
    let search = asked["search"].as_str().unwrap_or_default().to_lowercase();
    let chosen: Vec<&Server> = servers.iter().filter_map(|(_, server)| server.as_ref().ok()).filter(|server| wanted.is_none_or(|name| name == server.name)).collect();
    if chosen.is_empty() {
        return no_server(servers, wanted.unwrap_or_default());
    }
    let folder = crate::execution_context::current_dir().unwrap_or_default();
    let stop = tools::abort_flag();
    let mut before = known();
    let (ready, unread): (Vec<&Server>, Vec<&Server>) = chosen.iter().partition(|server| known_of(server, &mut before).is_some_and(|known| known.trouble.is_none()));
    thread::scope(|scope| {
        for server in unread {
            scope.spawn(|| read(server, &folder, START, stop.as_deref()));
        }
    });
    if crate::abort_requested() {
        return ToolOutput::with_status("Stopped before the servers answered", ToolStatus::Cancelled);
    }
    if wanted.is_some() {
        for server in ready {
            warm(server, &folder);
        }
    }
    let mut now = known();
    let found: Vec<(&Server, Known)> = chosen.into_iter().map(|server| (server, known_of(server, &mut now).unwrap_or_default())).collect();
    let words: Vec<&str> = search.split_whitespace().collect();
    fitted(if wanted.is_none() && words.is_empty() { overview(&found) } else { details(&found, &words, wanted.is_some()) }, ToolStatus::Succeeded)
}

fn heading(server: &Server, known: &Known) -> String {
    match &known.trouble {
        Some(trouble) => format!("{} {trouble}", server.name),
        None => format!("{} has {} tools", server.name, known.tools.len()),
    }
}

fn overview(found: &[(&Server, Known)]) -> String {
    let servers: Vec<String> = found.iter().map(|(server, known)| match (known.tools.is_empty(), &known.trouble) {
        (true, _) => heading(server, known),
        (false, None) => format!("{}: {}", heading(server, known), names(&known.tools)),
        (false, Some(_)) => format!("{}\nIts tools before that: {}", heading(server, known), names(&known.tools)),
    }).collect();
    format!("{}\n\nserver or search shows what a tool does and takes.", servers.join("\n\n"))
}

fn fits(words: &[&str], server: &Server, tool: &Tool) -> usize {
    let (name, about) = (tool.name.to_lowercase(), format!("{} {}", server.name, tool.description).to_lowercase());
    let has = |text: &str, word: &str| text.split(|c: char| !c.is_alphanumeric()).any(|part| part == word || (word.len() > 2 && part.starts_with(word)));
    words.iter().map(|word| if name == *word { 9 } else { 3 * usize::from(has(&name, word) || (word.len() > 2 && name.contains(word))) + usize::from(has(&about, word)) }).sum()
}

fn details(found: &[(&Server, Known)], words: &[&str], one: bool) -> String {
    let mut text: Vec<String> = found.iter().filter(|(_, known)| one || known.trouble.is_some()).map(|(server, known)| match &known.about {
        Some(about) if one => format!("{}\n\n{about}", heading(server, known)),
        _ => heading(server, known),
    }).collect();
    let mut rows: Vec<(usize, &Server, &Tool)> = found.iter().flat_map(|(server, known)| known.tools.iter().map(|tool| (fits(words, server, tool), *server, tool)))
        .filter(|(fit, ..)| words.is_empty() || *fit > 0).collect();
    rows.sort_by_key(|(fit, ..)| Reverse(*fit));
    if rows.is_empty() && !words.is_empty() {
        text.push(format!("No tool has these words: {}", words.join(" ")));
        text.push(overview(found));
        return text.join("\n\n");
    }
    let room = if words.is_empty() { DEFAULT_MAX_BYTES * 3 / 4 } else { DEFAULT_MAX_BYTES / 3 };
    let mut used = 0;
    let mut rest: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (_, server, tool) in rows {
        let row = format!("server {}, tool {}\n{}\nparameters {}", server.name, tool.name, tool.description, tool.parameters);
        if used > 0 && used + row.len() > room {
            rest.entry(&server.name).or_default().push(&tool.name);
        } else {
            used += row.len();
            text.push(row);
        }
    }
    for (server, tools) in rest {
        text.push(format!("More of {server}, search one of them to see it: {}", tools.join(", ")));
    }
    text.join("\n\n")
}

fn call(servers: &Servers, asked: &Value) -> ToolOutput {
    let name = asked["server"].as_str().unwrap_or_default();
    let Some(server) = servers.iter().filter_map(|(_, server)| server.as_ref().ok()).find(|server| server.name == name) else { return no_server(servers, name) };
    let tool = tool_name(asked);
    let arguments = asked["arguments"].as_object().cloned().unwrap_or_default();
    let stop = tools::abort_flag();
    let folder = crate::execution_context::current_dir().unwrap_or_default();
    let connection = match reach(server, &folder, START, stop.as_deref()) {
        Ok(connection) => connection,
        Err(Failure::Stopped) => return ToolOutput::with_status(format!("Stopped before {name} was ready"), ToolStatus::Cancelled),
        Err(failure) => return ToolOutput::failed(format!("{name} {}", not_started(server, &failure, START))),
    };
    let caller = Caller { version: env!("CARGO_PKG_VERSION"), limit: server.limit, stop: stop.as_deref() };
    match connection.call(tool, arguments, caller) {
        Ok(answer) => output(answer),
        Err(Failure::Said(why)) => ToolOutput::failed(format!("{name} answered: {why}{}", takes(server, tool))),
        Err(Failure::SignIn) => {
            connection.end();
            ToolOutput::failed(format!("{name} {}", not_started(server, &Failure::SignIn, START)))
        }
        Err(Failure::Stopped) => ToolOutput::with_status(format!("Stopped, and {name} was told"), ToolStatus::Cancelled),
        Err(Failure::TimedOut(_)) => ToolOutput::with_status(format!("{name} did not answer within {} s and was told to stop", server.limit.as_secs_f64()), ToolStatus::TimedOut),
        Err(Failure::Lost(why)) => ToolOutput::failed(format!("{name} was lost during the call: {why}\nWhether the call did its work is not known. It was not repeated.")),
    }
}

fn tool_name(asked: &Value) -> &str {
    let (server, tool) = (asked["server"].as_str().unwrap_or_default(), asked["tool"].as_str().unwrap_or_default());
    tool.strip_prefix(&format!("mcp__{server}__")).or_else(|| tool.strip_prefix(&format!("{server}."))).unwrap_or(tool)
}

fn takes(server: &Server, tool: &str) -> String {
    let Some(known) = known_of(server, &mut known()) else { return String::new() };
    match known.tools.iter().find(|known| known.name == tool) {
        Some(tool) => format!("\n\nThe parameters of {}: {}", tool.name, tool.parameters),
        None => format!("\n\nThe tools of {}: {}", server.name, names(&known.tools)),
    }
}

fn output(answer: Answer) -> ToolOutput {
    let sees = tools::session_env().is_none_or(|session| session.model_accepts_images);
    let mut text = Vec::new();
    let mut images = Vec::new();
    for part in answer.parts {
        match part {
            Part::Text(part) => text.push(part),
            Part::Picture { kind, .. } if !sees => text.push(format!("[A picture, {kind}, left out because the selected model cannot read images]")),
            Part::Picture { data, kind } => match STANDARD.decode(data.trim()).map_err(|error| error.to_string()).map(|bytes| process_image(&bytes, &kind, true)) {
                Ok(ProcessImageResult::Ok(picture)) => {
                    text.push(format!("[A picture, {}]", picture.mime_type));
                    images.push(ImageOut { data: picture.data, mime_type: picture.mime_type });
                }
                Ok(ProcessImageResult::Err { message }) | Err(message) => text.push(format!("[A picture, {kind}, that cannot be read: {message}]")),
            },
        }
    }
    let text = if text.is_empty() { "(no output)".to_owned() } else { text.join("\n") };
    ToolOutput { images, ..fitted(text, if answer.failed { ToolStatus::Failed } else { ToolStatus::Succeeded }) }
}

fn fitted(text: String, status: ToolStatus) -> ToolOutput {
    let cut = truncate_head(&text, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES);
    if !cut.truncated {
        return ToolOutput::with_status(text, status);
    }
    let mut whole = tools::output_accumulator::OutputAccumulator::new("ox-mcp");
    whole.append(text.as_bytes());
    whole.finish();
    let path = whole.snapshot(true).ok().and_then(|snapshot| snapshot.full_output_path).unwrap_or_default();
    whole.close_temp_file();
    let shown = if cut.first_line_exceeds_limit {
        let end = (0..=DEFAULT_MAX_BYTES).rev().find(|end| text.is_char_boundary(*end)).unwrap_or_default();
        format!("{}\n\n[Showing the first {} of {}. Full output: {path}]", &text[..end], format_size(end), format_size(cut.total_bytes))
    } else {
        format!("{}\n\n[Showing lines 1-{} of {}. Full output: {path}]", cut.content, cut.output_lines, cut.total_lines)
    };
    ToolOutput { artifacts: whole.artifact().into_iter().collect(), ..ToolOutput::with_status(shown, status) }
}

fn plain(name: &str) -> String {
    name.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') { c } else { '_' }).collect()
}

pub(crate) fn hooked(asked: &Value) -> (String, Value) {
    let name = format!("mcp__{}__{}", plain(asked["server"].as_str().unwrap_or_default()), plain(tool_name(asked)));
    (name, asked.get("arguments").cloned().unwrap_or_else(|| json!({})))
}

pub(crate) fn unpacked(asked: &mut Value) {
    if let Some(arguments) = asked["arguments"].as_str().and_then(|text| serde_json::from_str::<Map<String, Value>>(text).ok()) {
        asked["arguments"] = Value::Object(arguments);
    }
}

pub(crate) fn rehooked(asked: &Value, arguments: Value) -> Value {
    let mut asked = asked.clone();
    asked["arguments"] = arguments;
    asked
}
