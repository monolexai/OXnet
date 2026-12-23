use serde_json::{json, Value};
use std::{
    ffi::CString,
    fs::{self, File, OpenOptions},
    io::Write,
    os::fd::AsRawFd,
    os::unix::{ffi::OsStrExt, fs::{FileExt, MetadataExt, OpenOptionsExt}},
    path::Path,
    sync::mpsc::{self, Receiver},
    thread::JoinHandle,
    time::Duration,
};
use tempfile::NamedTempFile;

const CLEAR: &str = "ox-clear";
const NEXT: &str = "ox-next";
const FLAGS: i32 = libc::O_EXLOCK | libc::O_NONBLOCK | libc::O_NOFOLLOW;
type Prepared = Receiver<(Value, NamedTempFile)>;
type Completion = mpsc::Sender<super::Result<()>>;

pub(crate) enum Publication<'a> {
    Immediate,
    Prompt(&'a mut Option<Receiver<super::Result<()>>>),
    Completed,
}

enum Flush {
    Prompt(File, File, Completion),
    Completed(File, File),
}

fn synchronize(jobs: Receiver<Flush>) {
    let mut completed = None;
    loop {
        let job = if completed.is_some() {
            jobs.recv_timeout(Duration::from_millis(5)).ok()
        } else {
            jobs.recv().ok()
        };
        let remaining = match job {
            Some(Flush::Completed(file, dir)) => completed.replace((file, dir)),
            Some(Flush::Prompt(file, dir, done)) => {
                let result = super::flush_pending(&file, &dir);
                let previous = completed.take().filter(|_| result.is_err());
                let _ = done.send(result);
                previous
            }
            None if completed.is_some() => completed.take(),
            None => break,
        };
        if let Some((file, dir)) = remaining {
            if let Err(error) = super::flush_pending(&file, &dir) {
                eprintln!("ox: completed selector device sync failed: {error}");
            }
        }
    }
}

pub(crate) fn reclaim(path: &Path) {
    for name in [CLEAR, NEXT] {
        let scratch = path.with_extension(name);
        if let Ok(_unused) = OpenOptions::new().read(true).custom_flags(FLAGS).open(&scratch) {
            let _ = fs::remove_file(scratch);
        }
    }
}

#[derive(Default)]
pub(crate) struct Upcoming {
    clear: Option<Prepared>,
    next: Option<(String, Prepared)>,
    flush: Option<(mpsc::SyncSender<Flush>, JoinHandle<()>)>,
    published: Option<(File, bool)>,
    empty: Option<NamedTempFile>,
    spare: Option<NamedTempFile>,
}

impl Drop for Upcoming {
    fn drop(&mut self) {
        if let Some((send, worker)) = self.flush.take() {
            drop(send);
            let _ = worker.join();
        }
    }
}

impl Upcoming {
    pub(super) fn publish(&mut self, file: NamedTempFile, path: &Path, submitting: bool) -> std::io::Result<File> {
        let previous = self.published.take();
        let active = match previous {
            Some((old, was_pending)) if submitting != was_pending && exchange(&old, file.path(), path) => {
                let (active, name) = file.into_parts();
                let inactive = NamedTempFile::from_parts(old, name);
                if submitting {
                    self.empty = Some(inactive);
                } else {
                    self.spare = Some(inactive);
                }
                active
            }
            _ => file.persist(path)?,
        };
        self.published = active.try_clone().ok().map(|f| (f, submitting));
        Ok(active)
    }

    pub(super) fn sync(&self, file: File, dir: File, publication: Publication<'_>) -> super::Result<()> {
        let Some((send, _)) = &self.flush else { return super::flush_pending(&file, &dir) };
        let job = match publication {
            Publication::Prompt(receipt) if unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_BARRIERFSYNC) } == 0 => {
                let (done, result) = mpsc::channel();
                *receipt = Some(result);
                Flush::Prompt(file, dir, done)
            }
            Publication::Completed if unsafe { libc::fsync(dir.as_raw_fd()) } == 0 => Flush::Completed(file, dir),
            _ => return super::flush_pending(&file, &dir),
        };
        match send.try_send(job) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(job) | mpsc::TrySendError::Disconnected(job)) => match job {
                Flush::Completed(file, dir) => super::flush_pending(&file, &dir),
                Flush::Prompt(file, dir, done) => {
                    super::flush_pending(&file, &dir)?;
                    let _ = done.send(Ok(()));
                    Ok(())
                }
            },
        }
    }

    pub(crate) fn operation(&self) -> String {
        self.next.as_ref().map(|(id, _)| id.clone()).unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
    }

    pub(crate) fn prepare(&mut self, path: &Path, session: &str) {
        if self.flush.is_none() {
            let (send, jobs) = mpsc::sync_channel(0);
            if let Ok(worker) = std::thread::Builder::new().spawn(move || synchronize(jobs)) {
                self.flush = Some((send, worker));
            }
        }
        let (empty, clear) = mpsc::channel();
        let (ready, next) = mpsc::channel();
        let id = uuid::Uuid::new_v4().to_string();
        self.clear = Some(clear);
        self.next = Some((id.clone(), next));
        let recycled = self.empty.take();
        let spare = self.spare.take();
        let path = path.to_owned();
        let session = session.to_owned();
        let _ = std::thread::Builder::new().spawn(move || -> super::Result<()> {
            let reversed = recycled.as_ref().is_some_and(|f| f.path() == path.with_extension(NEXT))
                || spare.as_ref().is_some_and(|f| f.path() == path.with_extension(CLEAR));
            let (clear_name, next_name) = if reversed { (NEXT, CLEAR) } else { (CLEAR, NEXT) };
            for (name, pending, send, slot) in [(clear_name, None, empty, recycled), (next_name, Some(id), ready, spare)] {
                let value = json!({"version":1,"session":session,"pending":pending});
                if let Some(file) = slot {
                    if pending.is_some() {
                        file.as_file().write_all_at(&serde_json::to_vec(&value)?, 0)?;
                        super::order_pending(file.as_file())?;
                    }
                    if send.send((value, file)).is_err() { break; }
                    continue;
                }
                let scratch = path.with_extension(name);
                let mut file = tempfile::Builder::new()
                    .prefix(scratch.file_name().ok_or_else(|| super::err("missing selector name"))?)
                    .rand_bytes(0)
                    .make_in(scratch.parent().ok_or_else(|| super::err("missing parent"))?, |p| {
                        OpenOptions::new().write(true).create_new(true).mode(0o600).custom_flags(FLAGS).open(p)
                    })?;
                file.write_all(&serde_json::to_vec(&value)?)?;
                super::order_pending(file.as_file())?;
                if send.send((value, file)).is_err() { break; }
            }
            Ok(())
        });
    }

    pub(super) fn take(&mut self, value: &Value, submitting: bool) -> Option<NamedTempFile> {
        let receiver = if submitting { self.next.take()?.1 } else { self.clear.take()? };
        let (key, file) = receiver.try_recv().ok()?;
        (key == *value).then_some(file)
    }
}

fn exchange(old: &File, scratch: &Path, path: &Path) -> bool {
    let (Ok(slot), Ok(current)) = (old.metadata(), fs::symlink_metadata(path)) else { return false };
    if (slot.dev(), slot.ino()) != (current.dev(), current.ino()) || current.nlink() != 1 { return false; }
    let (Ok(from), Ok(to)) = (CString::new(scratch.as_os_str().as_bytes()), CString::new(path.as_os_str().as_bytes())) else { return false };
    unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_SWAP) == 0 }
}
