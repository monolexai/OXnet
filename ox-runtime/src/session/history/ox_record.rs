use crate::Error;
use ox_protocol::canonical::{entry_view, journal::{Event, Record, SCHEMA}};
use serde_json::{json, Value};
use std::{collections::{BTreeMap, HashSet}, fs::File, io::{BufRead, BufReader, Read, Seek, SeekFrom}, path::{Path, PathBuf}, time::SystemTime};

const LOOKED_AT: u64 = 256 * 1024;

pub(crate) struct Conversation {
    pub header: Value,
    pub entries: Vec<Value>,
    pub leaf: Option<String>,
}

impl Conversation {
    pub(crate) fn name(&self) -> &str {
        self.entries.iter().rev().find(|entry| entry["type"] == "session_info")
            .and_then(|entry| entry["name"].as_str()).unwrap_or("")
    }
    pub(crate) fn branch(&self) -> Vec<Value> {
        let entries: BTreeMap<&str, &Value> = self.entries.iter().filter_map(|entry| Some((entry["id"].as_str()?, entry))).collect();
        let (mut found, mut seen, mut cursor) = (Vec::new(), HashSet::new(), self.leaf.as_deref());
        while let Some(entry) = cursor.filter(|id| seen.insert(*id)).and_then(|id| entries.get(id)) {
            cursor = entry["parentId"].as_str();
            found.push((*entry).clone());
        }
        found.reverse();
        found
    }
    pub(super) fn last_used(&self) -> &str {
        self.entries.iter().rev().find_map(|entry| entry["timestamp"].as_str())
            .or(self.header["timestamp"].as_str()).unwrap_or("")
    }
}

fn files(children: bool) -> Vec<(Option<SystemTime>, PathBuf)> {
    let root = std::env::var_os("OX_CODING_AGENT_SESSION_DIR").filter(|dir| !dir.is_empty()).map(PathBuf::from)
        .or_else(|| ox_protocol::paths::agent_dir().map(|dir| dir.join("sessions")));
    let mut folders: Vec<PathBuf> = root.into_iter().collect();
    let mut found = Vec::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                if children || path.extension().is_none_or(|extension| extension != "agents") { folders.push(path); }
            } else if id(&path).is_some() {
                found.push((entry.metadata().and_then(|file| file.modified()).ok(), path));
            }
        }
    }
    found.sort();
    found
}

pub(super) fn find(named: &str) -> Option<PathBuf> {
    if Path::new(named).is_absolute() { return Some(named.into()); }
    files(true).into_iter().rfind(|(_, path)| id(path).is_some_and(|id| id.starts_with(named))).map(|(_, path)| path)
}

pub(crate) fn listed() -> BTreeMap<String, (Option<SystemTime>, PathBuf)> {
    files(false).into_iter().filter_map(|file| Some((id(&file.1).filter(|id| uuid::Uuid::parse_str(id).is_ok())?.to_owned(), file))).collect()
}

pub(super) fn free(path: &Path) -> bool {
    File::open(path).is_ok_and(|file| !matches!(file.try_lock(), Err(std::fs::TryLockError::WouldBlock)))
}

pub(crate) fn summary(modified: Option<SystemTime>, path: &Path) -> Option<Value> {
    let entries = |bytes: &[u8]| -> Vec<Value> {
        bytes.split(|byte| *byte == b'\n').filter_map(|line| record(line.to_vec())).filter_map(|record| entry_view(&record)).collect()
    };
    let mut file = File::open(path).ok()?;
    let (mut start, mut end) = (Vec::new(), Vec::new());
    (&mut file).take(LOOKED_AT).read_to_end(&mut start).ok()?;
    let behind = file.metadata().ok()?.len().saturating_sub(LOOKED_AT);
    file.seek(SeekFrom::Start(behind)).ok()?;
    file.read_to_end(&mut end).ok()?;
    let (start, end) = (entries(&start), entries(&end));
    let header = start.iter().find(|entry| entry["type"] == "session" && entry["cwd"].is_string())?;
    let first = start.iter().find(|entry| entry["message"]["role"] == "user").map(super::super::entry_user_text);
    if first.is_none() && behind == 0 { return None; }
    let name = start.iter().chain(&end).rfind(|entry| entry["type"] == "session_info").and_then(|entry| entry["name"].as_str()).unwrap_or("");
    let used = modified.and_then(|at| at.duration_since(SystemTime::UNIX_EPOCH).ok()).map(|at| at.as_millis() as u64);
    Some(json!({"title": name, "named": !name.is_empty(), "cwd": header["cwd"], "source_session": header["parentSessionId"],
        "first_message": first.map(|first| first.chars().filter(|c| !c.is_control() || *c == '\n').take(512).collect::<String>()),
        "message_count": null, "activity_ms": used}))
}

fn id(path: &Path) -> Option<&str> {
    path.file_name()?.to_str()?.strip_suffix(".jsonl")?.rsplit_once('_').map(|(_, id)| id)
}

pub(crate) fn read(path: &Path) -> Result<Option<Conversation>, Error> {
    let mut lines = BufReader::new(File::open(path)?).split(b'\n');
    let Some(first) = lines.next().transpose()? else { return Ok(None) };
    if !serde_json::from_slice::<Value>(&first).is_ok_and(|line| line["schema"] == SCHEMA) { return Ok(None); }
    let mut found = Conversation { header: Value::Null, entries: Vec::new(), leaf: None };
    let mut known = HashSet::new();
    for line in lines {
        let Some(record) = record(line?) else { continue };
        if let Event::StateRecorded { name, value } = &record.body {
            if name == "branch_head" {
                found.leaf = value.as_str().map(str::to_owned);
                continue;
            }
        }
        let Some(entry) = entry_view(&record) else { continue };
        if entry["type"] == "session" {
            found.header = entry;
            continue;
        }
        let Some(id) = entry["id"].as_str().filter(|id| !id.is_empty()).map(str::to_owned) else { continue };
        if !known.insert(id.clone()) { continue; }
        found.leaf = Some(id);
        found.entries.push(entry);
    }
    if !found.leaf.as_ref().is_none_or(|leaf| known.contains(leaf)) {
        found.leaf = found.entries.last().and_then(|entry| entry["id"].as_str()).map(str::to_owned);
    }
    Ok(found.header["cwd"].is_string().then_some(found))
}

fn record(mut line: Vec<u8>) -> Option<Record> {
    let text = std::str::from_utf8(&line).ok()?;
    if !text.contains(r#""kind":"message_recorded""#) && !text.contains(r#""kind":"state_recorded""#) { return None; }
    line.push(b'\n');
    Record::from_line(&line).ok()
}
