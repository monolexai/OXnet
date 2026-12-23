use rusqlite::{ffi, Connection, OpenFlags, Transaction};
use std::cell::Cell;
use std::ffi::{c_int, c_void};
use std::path::Path;
use std::ptr;
use std::sync::Arc;

#[path = "wal_vfs.rs"]
mod vfs;

type File = ffi::sqlite3_file;
const CAPACITY: usize = 64 * 1024;
const WAL_HEADER: i64 = 32;
const FRAME_HEADER: usize = 24;

pub(crate) fn open(path: &Path) -> rusqlite::Result<Connection> {
    open_with_flags(path, OpenFlags::default())
}

pub(crate) fn open_with_flags(path: &Path, flags: OpenFlags) -> rusqlite::Result<Connection> {
    if vfs::registered() {
        Connection::open_with_flags_and_vfs(path, flags, vfs::NAME)
    } else {
        Connection::open_with_flags(path, flags)
    }
}

struct Batch {
    database: *mut File,
    file: *mut File,
    page_size: usize,
    offset: i64,
    payload_at: Option<i64>,
    bytes: Vec<u8>,
}

thread_local! {
    static ACTIVE: Cell<*mut Batch> = const { Cell::new(ptr::null_mut()) };
}

struct Restore(*mut Batch);
impl Drop for Restore {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.set(self.0));
    }
}

pub(super) fn commit(
    tx: &Transaction<'_>,
    page_size: usize,
    quota: Option<Arc<oxv1_memory::Quota>>,
) -> rusqlite::Result<()> {
    let commit = || tx.execute_batch("COMMIT");
    let Some(quota) = quota else {
        return commit();
    };
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return commit();
    }
    let mut file = ptr::null_mut::<File>();
    let mut database = ptr::null_mut::<File>();
    let result = unsafe {
        ffi::sqlite3_file_control(
            tx.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&mut database as *mut *mut File).cast(),
        );
        ffi::sqlite3_file_control(
            tx.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_JOURNAL_POINTER,
            (&mut file as *mut *mut File).cast(),
        )
    };
    if result != ffi::SQLITE_OK
        || file.is_null()
        || !vfs::owns_database(database)
        || !ptr::eq(unsafe { (*file).pMethods }, &vfs::METHODS)
    {
        return commit();
    }
    let Ok(_memory) = quota.reserve(oxv1_memory::Resources::bytes(CAPACITY)) else {
        return commit();
    };
    let mut batch = Batch {
        database,
        file,
        page_size,
        offset: 0,
        payload_at: None,
        bytes: Vec::new(),
    };
    if batch.bytes.try_reserve_exact(CAPACITY).is_err() {
        return commit();
    }
    {
        let _restore = Restore(ACTIVE.with(|active| active.replace(&mut batch)));
        commit()
    }
}

impl Batch {
    fn flush(&mut self) -> c_int {
        self.payload_at = None;
        if self.bytes.is_empty() {
            return ffi::SQLITE_OK;
        }
        let rc = unsafe {
            vfs::write_native(
                self.file,
                self.bytes.as_ptr().cast(),
                self.bytes.len() as c_int,
                self.offset,
            )
        };
        self.bytes.clear();
        if rc != ffi::SQLITE_OK {
            self.file = ptr::null_mut();
        }
        rc
    }

    fn write(&mut self, data: &[u8], offset: i64) -> c_int {
        let header = data.len() == FRAME_HEADER
            && offset >= WAL_HEADER
            && (offset - WAL_HEADER) % (self.page_size + FRAME_HEADER) as i64 == 0;
        let nonterminal = header && data[4..8] == [0; 4];
        let payload = self.payload_at == Some(offset) && data.len() == self.page_size;
        let contiguous = self.bytes.is_empty()
            || self.offset.checked_add(self.bytes.len() as i64) == Some(offset);
        if !contiguous || self.bytes.len() + data.len() > CAPACITY || !(nonterminal || payload) {
            let rc = self.flush();
            if rc != ffi::SQLITE_OK {
                return rc;
            }
        }
        if !(nonterminal || payload) {
            let file = self.file;
            if header {
                self.file = ptr::null_mut();
            }
            let rc = unsafe {
                vfs::write_native(file, data.as_ptr().cast(), data.len() as c_int, offset)
            };
            if rc != ffi::SQLITE_OK {
                self.file = ptr::null_mut();
            }
            return rc;
        }
        if self.bytes.is_empty() {
            self.offset = offset;
        }
        self.bytes.extend_from_slice(data);
        self.payload_at = if nonterminal {
            offset.checked_add(FRAME_HEADER as i64)
        } else {
            None
        };
        ffi::SQLITE_OK
    }
}

fn during(
    file: *mut File,
    database: bool,
    action: impl FnOnce(&mut Batch) -> c_int,
) -> Option<c_int> {
    ACTIVE.with(|active| {
        let raw = active.get();
        if raw.is_null() {
            return None;
        }
        let target = unsafe {
            if database {
                (*raw).database
            } else {
                (*raw).file
            }
        };
        if target != file {
            return None;
        }
        let _restore = Restore(active.replace(ptr::null_mut()));
        Some(action(unsafe { &mut *raw }))
    })
}

fn flush(file: *mut File) -> c_int {
    during(file, false, Batch::flush).unwrap_or(ffi::SQLITE_OK)
}

fn release(file: *mut File, database: bool) -> c_int {
    during(file, database, |batch| {
        let rc = batch.flush();
        batch.database = ptr::null_mut();
        batch.file = ptr::null_mut();
        rc
    })
    .unwrap_or(ffi::SQLITE_OK)
}

unsafe extern "C" fn write(
    file: *mut File,
    data: *const c_void,
    size: c_int,
    offset: i64,
) -> c_int {
    if size > 0 {
        if let Some(rc) = during(file, false, |batch| {
            batch.write(
                std::slice::from_raw_parts(data.cast(), size as usize),
                offset,
            )
        }) {
            return rc;
        }
    }
    vfs::write_native(file, data, size, offset)
}
