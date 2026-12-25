use rusqlite::{Connection, OpenFlags};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub(super) const LARGE_REPLY_BYTES: usize = 64 * 1024;
const REPLY_BYTES_PER_PASS: usize = 256 * 1024;
const MIN_WAL_BYTES: u64 = 3 * 1024 * 1024;

struct Worker {
    sender: SyncSender<()>,
    thread: JoinHandle<()>,
    remaining: usize,
}

pub(super) struct Checkpointer {
    path: PathBuf,
    worker: Mutex<Option<Worker>>,
}

impl Checkpointer {
    pub(super) fn new(root: &Path) -> Self {
        Self { path: crate::tape::path(root), worker: Mutex::default() }
    }
    pub(super) fn request(&self, reply_bytes: usize) {
        let Ok(mut slot) = self.worker.try_lock() else { return; };
        if slot.is_none() {
            let (sender, receiver) = mpsc::sync_channel(1);
            let path = self.path.clone();
            let worker = thread::Builder::new().name("ox-wal-checkpoint".into())
                .spawn(move || maintain(path, receiver));
            if let Ok(worker) = worker {
                *slot = Some(Worker {sender, thread:worker, remaining:0});
            }
        }
        if let Some(worker) = slot.as_mut() {
            worker.remaining = worker.remaining.saturating_sub(reply_bytes);
            if worker.remaining == 0 {
                match worker.sender.try_send(()) {
                    Ok(()) | Err(TrySendError::Full(())) => worker.remaining = REPLY_BYTES_PER_PASS,
                    Err(TrySendError::Disconnected(())) => *slot = None,
                }
            }
        }
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.get_mut().unwrap_or_else(|e|e.into_inner()).take() {
            drop(worker.sender);
            let _ = worker.thread.join();
        }
    }
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    db.busy_timeout(Duration::ZERO)?;
    db.pragma_update(None, "synchronous", "FULL")?;
    Ok(db)
}

fn maintain(path: PathBuf, receiver: Receiver<()>) {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let wal = PathBuf::from(wal);
    let mut connection = None;
    while receiver.recv().is_ok() {
        if !wal.metadata().is_ok_and(|meta| meta.len() >= MIN_WAL_BYTES) {
            continue;
        }
        if connection.is_none() {
            connection = open(&path).ok();
        }
        if connection.as_ref().is_some_and(|db| {
            db.query_row("PRAGMA main.wal_checkpoint(PASSIVE)", [], |_| Ok(())).is_err()
        }) {
            connection = None;
        }
    }
}
