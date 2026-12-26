use std::fs::{self, File, OpenOptions};
use std::io;
use ox_native::OpenOptionsExt;
use std::path::{Path, PathBuf};

pub(crate) enum PendingFile {
    Named(PathBuf),
    #[cfg(target_os="linux")]
    Unlinked(File),
}

impl PendingFile {
    pub(crate) fn publish(self,path:&Path)->io::Result<()> {
        match &self {
            Self::Named(staged)=>fs::rename(staged,path),
            #[cfg(target_os="linux")]
            Self::Unlinked(file)=>{
                use std::{ffi::CString,os::{fd::AsRawFd,unix::ffi::OsStrExt}};
                let name=temporary_path(path)?;
                let source=CString::new(format!("/proc/self/fd/{}",file.as_raw_fd()))?;
                let destination=CString::new(name.as_os_str().as_bytes())?;
                if unsafe {libc::linkat(libc::AT_FDCWD,source.as_ptr(),libc::AT_FDCWD,destination.as_ptr(),libc::AT_SYMLINK_FOLLOW)} != 0 {
                    return Err(io::Error::last_os_error());
                }
                PendingFile::Named(name).publish(path)
            }
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        match self {
            Self::Named(path)=>{let _=fs::remove_file(path);},
            #[cfg(target_os="linux")]
            Self::Unlinked(_)=>{},
        }
    }
}

fn folder(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

#[cfg(windows)]
pub fn sync(file: &File) -> io::Result<()> {
    file.sync_all()
}

#[cfg(windows)]
pub(crate) fn projection_lock(_:&Path)->io::Result<Option<File>> {
    Ok(None)
}

#[cfg(unix)]
pub fn sync(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    loop {
        if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(unix)]
pub(crate) fn projection_lock(parent:&Path)->io::Result<Option<File>> {
    use std::os::fd::AsRawFd;
    let directory=File::open(parent)?;
    loop {
        if unsafe {libc::flock(directory.as_raw_fd(),libc::LOCK_EX)}==0 {return Ok(Some(directory));}
        let error=io::Error::last_os_error();
        if error.kind()==io::ErrorKind::Interrupted {continue;}
        if matches!(error.raw_os_error(),Some(libc::ENOTSUP)|Some(libc::ENOSYS)|Some(libc::EINVAL)) {return Ok(None);}
        return Err(error);
    }
}

pub fn flush(path: &Path) -> io::Result<()> {
    if cfg!(target_os = "macos") {
        File::open(folder(path))?.sync_all()?;
    }
    Ok(())
}

pub fn replace(path: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    place(path, write, File::sync_all)?;
    ox_native::sync_folder(folder(path))
}

pub fn replace_projection(path: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    place(path, write, sync)?;
    sync_projection_folder(path)
}

pub(crate) fn stage_projection(path:&Path,write:impl FnOnce(&mut File)->io::Result<()>) -> io::Result<PendingFile> {
    stage(path,write,sync)
}

#[cfg(target_os="linux")]
pub(crate) fn stage_unlinked(path:&Path,write:impl FnOnce(&mut File)->io::Result<()>) -> io::Result<PendingFile> {
    let mut file=OpenOptions::new().read(true).write(true).custom_flags(libc::O_TMPFILE).mode(0o600).open(folder(path))?;
    write(&mut file)?;
    sync(&file)?;
    Ok(PendingFile::Unlinked(file))
}

#[cfg(windows)]
pub(crate) fn sync_projection_folder(_:&Path)->io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) fn sync_projection_folder(path:&Path)->io::Result<()> {
    sync(&File::open(folder(path))?)
}

fn place(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
    sync: fn(&File) -> io::Result<()>,
) -> io::Result<()> {
    let parent = folder(path);
    fs::create_dir_all(parent)?;
    stage(path,write,sync)?.publish(path)
}

fn temporary_path(path:&Path) -> io::Result<PathBuf> {
    let mut name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing filename"))?
        .to_os_string();
    name.push(format!(".{}.tmp", uuid::Uuid::new_v4()));
    Ok(folder(path).join(name))
}

fn stage(path:&Path,write:impl FnOnce(&mut File)->io::Result<()>,sync:fn(&File)->io::Result<()>) -> io::Result<PendingFile> {
    let temporary=temporary_path(path)?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temporary)?;
    let pending = PendingFile::Named(temporary);
    write(&mut file)?;
    sync(&file)?;
    drop(file);
    Ok(pending)
}

