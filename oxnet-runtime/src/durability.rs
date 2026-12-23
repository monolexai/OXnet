use crate::{journal::wal_io, runtime_root, tape, Error};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Policy {
    pub mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    flush_interval_ms: Option<u64>,
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

impl Default for Policy {
    fn default() -> Self {
        Self { mode: "strict".into(), flush_interval_ms: None, extra: Default::default() }
    }
}

impl Policy {
    pub fn interval(&self) -> Option<Duration> {
        let ms = match self.mode.as_str() {
            "balanced" => 1000,
            "performance" => 5000,
            "custom" => self.flush_interval_ms.filter(|ms| *ms > 0)?,
            _ => return None,
        };
        Some(Duration::from_millis(ms))
    }

    pub fn set_mode(&mut self, mode: &str) -> Result<(), Error> {
        match mode {
            "strict" | "balanced" | "performance" => self.flush_interval_ms = None,
            "custom" => self.flush_interval_ms = Some(self.flush_interval_ms.filter(|ms| *ms > 0).unwrap_or(1000)),
            _ => return Err(Error::Usage("durability modes are strict, balanced, performance and custom".into())),
        }
        self.mode = mode.to_owned();
        Ok(())
    }

    pub fn set_interval(&mut self, value: &str) -> Result<(), Error> {
        let ms = value.parse::<u64>().ok().filter(|ms| *ms > 0)
            .ok_or_else(|| Error::Usage("durability.flushIntervalMs must be a positive integer".into()))?;
        self.mode = "custom".into();
        self.flush_interval_ms = Some(ms);
        Ok(())
    }
}

pub(crate) fn interval(root: &Path) -> Option<Duration> {
    crate::read_settings(&root.join("settings.json")).ok()?.durability.interval()
}

pub(super) struct Draft {
    buffer: Option<Arc<Mutex<String>>>,
    _stop: Option<mpsc::Sender<()>>,
}

impl Draft {
    pub fn new(session: &str, attempt: &str) -> Self {
        let mut draft = Self { buffer: None, _stop: None };
        let Ok(root) = runtime_root() else { return draft };
        let delay = match crate::completion::FilePublisher::current(session) {
            Some(publisher) => publisher.interval,
            None => interval(&root),
        };
        let Some(delay) = delay else { return draft };
        let buffer = Arc::new(Mutex::new(String::new()));
        let input = buffer.clone();
        let (stop, wait) = mpsc::channel();
        let attempt = attempt.to_owned();
        match std::thread::Builder::new().name("ox-response-draft".into()).spawn(move || {
            write_intervals(tape::path(&root), &attempt, input, delay, wait)
        }) {
            Ok(_) => {
                draft.buffer = Some(buffer);
                draft._stop = Some(stop);
            }
            Err(e) => eprintln!("ox: unable to start draft writer: {e}"),
        }
        draft
    }

    pub fn push(&self, text: &str) {
        if let Some(buffer) = &self.buffer {
            buffer.lock().unwrap_or_else(|e| e.into_inner()).push_str(text);
        }
    }
}

fn writer(path: &Path) -> rusqlite::Result<Connection> {
    let db = wal_io::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.execute_batch("PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS response_drafts(attempt_id TEXT NOT NULL, text TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS response_drafts_attempt ON response_drafts(attempt_id);
        CREATE TRIGGER IF NOT EXISTS clear_response_draft AFTER UPDATE OF outcome ON model_attempts
        WHEN NEW.outcome IS NOT NULL
        BEGIN
            DELETE FROM response_drafts WHERE attempt_id=NEW.id AND json_extract(NEW.outcome,'$.status') IS NOT 'abandoned';
        END;
        CREATE TRIGGER IF NOT EXISTS remove_response_draft AFTER DELETE ON model_attempts
        BEGIN DELETE FROM response_drafts WHERE attempt_id=OLD.id; END;")?;
    Ok(db)
}

fn write_intervals(path: PathBuf, attempt: &str, input: Arc<Mutex<String>>, delay: Duration, wait: mpsc::Receiver<()>) {
    let mut connection = None;
    let mut pending = String::new();
    while let Err(mpsc::RecvTimeoutError::Timeout) = wait.recv_timeout(delay) {
        let chunk = std::mem::take(&mut *input.lock().unwrap_or_else(|e| e.into_inner()));
        if pending.is_empty() { pending = chunk; } else { pending.push_str(&chunk); }
        if pending.is_empty() { continue; }
        let mut append = || -> rusqlite::Result<usize> {
            if connection.is_none() { connection = Some(writer(&path)?); }
            connection.as_ref().unwrap().execute(
                "INSERT INTO response_drafts(attempt_id,text) SELECT id,?2 FROM model_attempts WHERE id=?1 AND outcome IS NULL",
                params![attempt, pending],
            )
        };
        match append() {
            Ok(0) => break,
            Ok(_) => pending.clear(),
            Err(e) => eprintln!("ox: response draft write deferred: {e}"),
        }
    }
}

pub(super) fn show(session: &str) -> Result<(), Error> {
    let path = tape::path(&runtime_root()?);
    let mut drafts = Vec::new();
    if path.try_exists()? {
        let db = wal_io::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        if db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='response_drafts')", [], |row| row.get::<_,bool>(0))? {
            let mut query = db.prepare(
                "SELECT d.attempt_id, a.operation_id, a.outcome IS NOT NULL,
                 group_concat(d.text,'' ORDER BY d.rowid)
                 FROM operations o JOIN model_attempts a ON a.operation_id=o.id
                 JOIN response_drafts d ON d.attempt_id=a.id
                 WHERE o.session_id=?1 GROUP BY d.attempt_id ORDER BY min(d.rowid)")?;
            let mut rows = query.query([session])?;
            while let Some(row) = rows.next()? {
                drafts.push(json!({"attemptId":row.get::<_,String>(0)?, "executionId":row.get::<_,String>(1)?,
                    "abandoned":row.get::<_,bool>(2)?, "text":row.get::<_,String>(3)?}));
            }
        }
    }
    println!("{}", json!({"sessionId":session,"provisional":true,"drafts":drafts}));
    Ok(())
}
