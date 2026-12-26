use super::{flush, File};
use rusqlite::ffi;
use std::ffi::{c_char, c_int, c_void};
use std::mem;
use std::ptr;
use std::sync::OnceLock;

type Vfs = ffi::sqlite3_vfs;
type Symbol = Option<unsafe extern "C" fn(*mut Vfs, *mut c_void, *const c_char)>;
pub(super) const NAME: &str = "ox-start-wal";

#[repr(C, align(8))]
struct WalFile {
    file: File,
}

unsafe fn inner(file: *mut File) -> *mut File {
    file.cast::<WalFile>().add(1).cast()
}

pub(super) unsafe fn write_native(
    file: *mut File,
    data: *const c_void,
    size: c_int,
    offset: i64,
) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xWrite.unwrap())(native, data, size, offset)
}

macro_rules! file_op {
    ($name:ident, $method:ident, $($arg:ident : $ty:ty),*) => {
        unsafe extern "C" fn $name(file: *mut File, $($arg: $ty),*) -> c_int {
            let rc = flush(file);
            if rc != ffi::SQLITE_OK { return rc; }
            let native = inner(file);
            ((*(*native).pMethods).$method.unwrap())(native, $($arg),*)
        }
    }
}
file_op!(read, xRead, data: *mut c_void, size: c_int, offset: i64);
file_op!(truncate, xTruncate, length: i64);
file_op!(sync, xSync, flags: c_int);
file_op!(size, xFileSize, length: *mut i64);
file_op!(lock, xLock, mode: c_int);
file_op!(unlock, xUnlock, mode: c_int);
file_op!(reserved, xCheckReservedLock, result: *mut c_int);
file_op!(control, xFileControl, op: c_int, arg: *mut c_void);

unsafe extern "C" fn sector_size(file: *mut File) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xSectorSize.unwrap())(native)
}

unsafe extern "C" fn characteristics(file: *mut File) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xDeviceCharacteristics.unwrap())(native)
}

unsafe extern "C" fn close(file: *mut File) -> c_int {
    let rc = super::release(file, owns_database(file));
    let native = inner(file);
    let closed = ((*(*native).pMethods).xClose.unwrap())(native);
    (*file).pMethods = ptr::null();
    if rc == ffi::SQLITE_OK {
        closed
    } else {
        rc
    }
}

unsafe extern "C" fn shm_map(
    file: *mut File,
    page: c_int,
    size: c_int,
    extend: c_int,
    result: *mut *mut c_void,
) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xShmMap.unwrap())(native, page, size, extend, result)
}

unsafe extern "C" fn shm_lock(file: *mut File, offset: c_int, count: c_int, flags: c_int) -> c_int {
    let rc = if offset == 0 && flags & ffi::SQLITE_SHM_UNLOCK != 0 {
        super::release(file, true)
    } else {
        ffi::SQLITE_OK
    };
    let native = inner(file);
    let locked = ((*(*native).pMethods).xShmLock.unwrap())(native, offset, count, flags);
    if rc == ffi::SQLITE_OK {
        locked
    } else {
        rc
    }
}

unsafe extern "C" fn shm_barrier(file: *mut File) {
    let native = inner(file);
    ((*(*native).pMethods).xShmBarrier.unwrap())(native)
}

unsafe extern "C" fn shm_unmap(file: *mut File, remove: c_int) -> c_int {
    let rc = super::release(file, true);
    let native = inner(file);
    let unmapped = ((*(*native).pMethods).xShmUnmap.unwrap())(native, remove);
    if rc == ffi::SQLITE_OK {
        unmapped
    } else {
        rc
    }
}

unsafe extern "C" fn fetch(
    file: *mut File,
    offset: i64,
    size: c_int,
    result: *mut *mut c_void,
) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xFetch.unwrap())(native, offset, size, result)
}

unsafe extern "C" fn unfetch(file: *mut File, offset: i64, result: *mut c_void) -> c_int {
    let native = inner(file);
    ((*(*native).pMethods).xUnfetch.unwrap())(native, offset, result)
}

pub(super) static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(close),
    xRead: Some(read),
    xWrite: Some(super::write),
    xTruncate: Some(truncate),
    xSync: Some(sync),
    xFileSize: Some(size),
    xLock: Some(lock),
    xUnlock: Some(unlock),
    xCheckReservedLock: Some(reserved),
    xFileControl: Some(control),
    xSectorSize: Some(sector_size),
    xDeviceCharacteristics: Some(characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};
static DATABASE_V2: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xShmMap: Some(shm_map),
    xShmLock: Some(shm_lock),
    xShmBarrier: Some(shm_barrier),
    xShmUnmap: Some(shm_unmap),
    ..METHODS
};
static DATABASE_V3: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 3,
    xFetch: Some(fetch),
    xUnfetch: Some(unfetch),
    ..DATABASE_V2
};
pub(super) fn owns_database(file: *mut File) -> bool {
    !file.is_null()
        && unsafe {
            ptr::eq((*file).pMethods, &DATABASE_V2) || ptr::eq((*file).pMethods, &DATABASE_V3)
        }
}

unsafe extern "C" fn open(
    vfs: *mut Vfs,
    name: ffi::sqlite3_filename,
    file: *mut File,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let parent = (*vfs).pAppData.cast::<Vfs>();
    let open = (*parent).xOpen.unwrap();
    if flags & (ffi::SQLITE_OPEN_WAL | ffi::SQLITE_OPEN_MAIN_DB) == 0 {
        return open(parent, name, file, flags, out);
    }
    (*file).pMethods = ptr::null();
    let native = inner(file);
    let rc = open(parent, name, native, flags, out);
    if rc == ffi::SQLITE_OK {
        let methods = &*(*native).pMethods;
        (*file).pMethods = if flags & ffi::SQLITE_OPEN_MAIN_DB != 0
            && methods.iVersion >= 2
            && methods.xShmMap.is_some()
            && methods.xShmLock.is_some()
            && methods.xShmBarrier.is_some()
            && methods.xShmUnmap.is_some()
        {
            if methods.iVersion >= 3 && methods.xFetch.is_some() && methods.xUnfetch.is_some() {
                &DATABASE_V3
            } else {
                &DATABASE_V2
            }
        } else {
            &METHODS
        };
    } else if !(*native).pMethods.is_null() {
        ((*(*native).pMethods).xClose.unwrap())(native);
    }
    rc
}

macro_rules! vfs_ops {
    ($($name:ident => $method:ident ($($arg:ident : $ty:ty),*) -> $ret:ty);+ $(;)?) => {
        $(unsafe extern "C" fn $name(vfs: *mut Vfs, $($arg: $ty),*) -> $ret {
            let parent = (*vfs).pAppData.cast::<Vfs>();
            ((*parent).$method.unwrap())(parent, $($arg),*)
        })+
        unsafe fn delegate(vfs: &mut Vfs, parent: *mut Vfs) {
            $(if (*parent).$method.is_some() {vfs.$method=Some($name);})+
        }
    }
}
vfs_ops! {
    delete => xDelete(path: *const c_char, sync_dir: c_int) -> c_int;
    access => xAccess(path: *const c_char, mode: c_int, result: *mut c_int) -> c_int;
    full_path => xFullPathname(path: *const c_char, size: c_int, result: *mut c_char) -> c_int;
    dl_open => xDlOpen(path: *const c_char) -> *mut c_void;
    dl_error => xDlError(size: c_int, result: *mut c_char) -> ();
    dl_sym => xDlSym(handle: *mut c_void, name: *const c_char) -> Symbol;
    dl_close => xDlClose(handle: *mut c_void) -> ();
    randomness => xRandomness(size: c_int, result: *mut c_char) -> c_int;
    sleep => xSleep(micros: c_int) -> c_int;
    current_time => xCurrentTime(result: *mut f64) -> c_int;
    last_error => xGetLastError(size: c_int, result: *mut c_char) -> c_int;
    time64 => xCurrentTimeInt64(result: *mut i64) -> c_int;
    set_call => xSetSystemCall(name: *const c_char, call: ffi::sqlite3_syscall_ptr) -> c_int;
    get_call => xGetSystemCall(name: *const c_char) -> ffi::sqlite3_syscall_ptr;
    next_call => xNextSystemCall(name: *const c_char) -> *const c_char;
}

pub(super) fn registered() -> bool {
    static READY: OnceLock<bool> = OnceLock::new();
    *READY.get_or_init(|| unsafe {
        let parent = ffi::sqlite3_vfs_find(ptr::null());
        if parent.is_null() || parent != ffi::sqlite3_vfs_find(c"unix".as_ptr()) {
            return false;
        }
        let Some(size) = (*parent)
            .szOsFile
            .checked_add(mem::size_of::<WalFile>() as c_int)
        else {
            return false;
        };
        let mut vfs = Box::new(ptr::read(parent));
        vfs.szOsFile = size;
        vfs.pNext = ptr::null_mut();
        vfs.zName = c"ox-start-wal".as_ptr();
        vfs.pAppData = parent.cast();
        vfs.xOpen = Some(open);
        delegate(&mut vfs, parent);
        if ffi::sqlite3_vfs_register(&mut *vfs, 0) != ffi::SQLITE_OK {
            return false;
        }
        Box::leak(vfs);
        true
    })
}
