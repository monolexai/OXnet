use std::{
    ffi::{OsStr, OsString},
    fs::{self, DirBuilder, File, OpenOptions},
    io,
    ops::Deref,
    os::windows::io::AsRawHandle,
    path::{Path, PathBuf, Prefix, Component},
    time::{SystemTime, UNIX_EPOCH},
};
use windows_sys::Win32::Storage::FileSystem::{
    FileAttributeTagInfo, FileBasicInfo, GetFileInformationByHandle, GetFileInformationByHandleEx,
    BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_TAG_INFO, FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
};

const REPARSE_TAG_AF_UNIX: u32 = 0x8000_0023;

pub const O_NONBLOCK: i32 = 0;
pub const O_CLOEXEC: i32 = 0;
pub const O_NOFOLLOW: i32 = FILE_FLAG_OPEN_REPARSE_POINT as i32;
pub const O_DIRECTORY: i32 = FILE_FLAG_BACKUP_SEMANTICS as i32;

pub use self::Meta as Metadata;

pub trait OpenOptionsExt {
    fn mode(&mut self, mode: u32) -> &mut Self;
    fn custom_flags(&mut self, flags: i32) -> &mut Self;
}

impl OpenOptionsExt for OpenOptions {
    fn mode(&mut self, _: u32) -> &mut Self {
        self
    }
    fn custom_flags(&mut self, flags: i32) -> &mut Self {
        std::os::windows::fs::OpenOptionsExt::custom_flags(self, flags as u32)
    }
}

pub trait DirBuilderExt {
    fn mode(&mut self, mode: u32) -> &mut Self;
}

impl DirBuilderExt for DirBuilder {
    fn mode(&mut self, _: u32) -> &mut Self {
        self
    }
}

pub trait OsStrExt {
    fn as_bytes(&self) -> &[u8];
}

impl OsStrExt for OsStr {
    fn as_bytes(&self) -> &[u8] {
        self.as_encoded_bytes()
    }
}

#[derive(Clone)]
pub struct Meta {
    standard: fs::Metadata,
    device: u64,
    index: u64,
    links: u64,
    changed: i64,
    socket: bool,
}

impl Deref for Meta {
    type Target = fs::Metadata;
    fn deref(&self) -> &fs::Metadata {
        &self.standard
    }
}

fn since_epoch(time: io::Result<SystemTime>) -> (i64, i64) {
    match time.map(|time| time.duration_since(UNIX_EPOCH)) {
        Ok(Ok(elapsed)) => (elapsed.as_secs() as i64, i64::from(elapsed.subsec_nanos())),
        _ => (0, 0),
    }
}

pub trait MetadataExt {
    fn dev(&self) -> u64;
    fn ino(&self) -> u64;
    fn nlink(&self) -> u64;
    fn mode(&self) -> u32;
    fn mtime(&self) -> i64;
    fn mtime_nsec(&self) -> i64;
    fn ctime(&self) -> i64;
    fn ctime_nsec(&self) -> i64;
}

impl MetadataExt for Meta {
    fn dev(&self) -> u64 {
        self.device
    }
    fn ino(&self) -> u64 {
        self.index
    }
    fn nlink(&self) -> u64 {
        self.links
    }
    fn mode(&self) -> u32 {
        if self.standard.is_dir() { 0o700 } else { 0o600 }
    }
    fn mtime(&self) -> i64 {
        since_epoch(self.standard.modified()).0
    }
    fn mtime_nsec(&self) -> i64 {
        since_epoch(self.standard.modified()).1
    }
    fn ctime(&self) -> i64 {
        self.changed / 10_000_000
    }
    fn ctime_nsec(&self) -> i64 {
        self.changed % 10_000_000 * 100
    }
}

pub fn file_metadata(file: &File) -> io::Result<Meta> {
    let handle = file.as_raw_handle();
    let mut identity: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(handle, &mut identity) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut basic: FILE_BASIC_INFO = unsafe { std::mem::zeroed() };
    unsafe {
        GetFileInformationByHandleEx(handle, FileBasicInfo, (&mut basic as *mut FILE_BASIC_INFO).cast(),
            std::mem::size_of::<FILE_BASIC_INFO>() as u32)
    };
    let mut tag: FILE_ATTRIBUTE_TAG_INFO = unsafe { std::mem::zeroed() };
    unsafe {
        GetFileInformationByHandleEx(handle, FileAttributeTagInfo, (&mut tag as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32)
    };
    Ok(Meta {
        standard: file.metadata()?,
        device: u64::from(identity.dwVolumeSerialNumber),
        index: u64::from(identity.nFileIndexHigh) << 32 | u64::from(identity.nFileIndexLow),
        links: u64::from(identity.nNumberOfLinks),
        changed: basic.ChangeTime,
        socket: tag.ReparseTag == REPARSE_TAG_AF_UNIX,
    })
}

fn observe(path: &Path, flags: u32) -> io::Result<Meta> {
    let mut options = OpenOptions::new();
    std::os::windows::fs::OpenOptionsExt::access_mode(&mut options, FILE_READ_ATTRIBUTES);
    std::os::windows::fs::OpenOptionsExt::custom_flags(&mut options, flags);
    file_metadata(&options.open(path)?)
}

pub fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Meta> {
    observe(path.as_ref(), FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
}

pub fn metadata(path: impl AsRef<Path>) -> io::Result<Meta> {
    observe(path.as_ref(), FILE_FLAG_BACKUP_SEMANTICS)
}

pub fn is_socket(metadata: &Meta) -> bool {
    metadata.socket
}

pub fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let real = fs::canonicalize(path)?;
    let Some(Component::Prefix(prefix)) = real.components().next() else { return Ok(real) };
    let text = match (prefix.kind(), real.to_str()) {
        (Prefix::VerbatimDisk(_), Some(text)) => text[4..].to_owned(),
        (Prefix::VerbatimUNC(..), Some(text)) => format!(r"\\{}", &text[8..]),
        _ => return Ok(real),
    };
    Ok(if text.len() < 260 { PathBuf::from(text) } else { real })
}

pub fn set_mode(_: impl AsRef<Path>, _: u32) -> io::Result<()> {
    Ok(())
}

pub fn sync_folder(_: impl AsRef<Path>) -> io::Result<()> {
    Ok(())
}

pub fn is_loop(_: &io::Error) -> bool {
    false
}

pub fn slashed(path: &OsStr) -> std::borrow::Cow<'_, [u8]> {
    path.as_encoded_bytes().iter().map(|byte| if *byte == b'\\' { b'/' } else { *byte }).collect::<Vec<_>>().into()
}

pub fn home() -> Option<OsString> {
    std::env::var_os("HOME").filter(|home| !home.is_empty()).or_else(|| std::env::var_os("USERPROFILE"))
}

pub struct Account {
    pub name: OsString,
    pub shell: OsString,
}

pub fn account() -> Option<Account> {
    None
}
