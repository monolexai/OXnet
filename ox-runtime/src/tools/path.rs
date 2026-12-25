#[cfg(unix)]
use std::ffi::{CString, OsStr};
use std::fs::{File, Metadata};
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use unicode_normalization::UnicodeNormalization;

#[derive(Debug)]
pub(super) enum OpenReadError {
    Denied(String),
    Io(String),
}

#[derive(Debug)]
pub(super) struct OpenedRead {
    pub file: File,
    pub metadata: Metadata,
    pub path: PathBuf,
}

fn home() -> Option<String> {
    ox_native::home()?.into_string().ok()
}

fn expand_path(file_path: &str) -> String {
    let mut s = file_path.trim().to_string();
    if let Some(rest) = s.strip_prefix('@') {
        s = rest.to_string();
    }
    s = s.replace('\u{00a0}', " ");
    if let Some(rest) = s.strip_prefix("~/") {
        if let Some(home) = home() {
            s = format!("{home}/{rest}");
        }
    } else if s == "~" {
        if let Some(home) = home() {
            s = home;
        }
    }
    s
}

fn try_macos_screenshot_path(file_path: &str) -> String {
    let re_am = " AM.";
    let re_pm = " PM.";
    file_path
        .replace(re_am, "\u{202F}AM.")
        .replace(re_pm, "\u{202F}PM.")
        .replace(" am.", "\u{202F}am.")
        .replace(" pm.", "\u{202F}pm.")
}

fn try_nfd_variant(file_path: &str) -> String {
    file_path.nfd().collect()
}

fn try_curly_quote_variant(file_path: &str) -> String {
    file_path.replace('\'', "\u{2019}")
}

fn inside(path: &Path, folder: &Path) -> bool {
    for ancestor in path.ancestors() {
        if ancestor.symlink_metadata().is_ok() {
            return ox_native::canonicalize(ancestor).is_ok_and(|real| real.starts_with(folder));
        }
    }
    false
}

fn resolve_from(path: &str, cwd: &Path) -> Result<PathBuf, String> {
    let raw = path;
    let path = expand_path(path);
    if path.is_empty() || path.contains('\0') {
        return Err("denied: bad path".into());
    }
    let requested = if Path::new(&path).is_absolute() {
        PathBuf::from(&path)
    } else {
        cwd.join(&path)
    };
    let mut out = PathBuf::new();
    for c in requested.components() {
        match c {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    if !crate::access::current_file_scope().is_all() && !(out.starts_with(cwd) && inside(&out, cwd)) {
        return Err(format!("denied: {raw} is outside {}; this agent works in that folder only", cwd.display()));
    }
    Ok(out)
}

pub fn resolve(path: &str) -> Result<PathBuf, String> {
    let cwd = crate::execution_context::current_dir()
        .and_then(ox_native::canonicalize)
        .map_err(|e| e.to_string())?;
    resolve_from(path, &cwd)
}

#[cfg(unix)]
fn cstring(value: &OsStr) -> io::Result<CString> {
    CString::new(value.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in path"))
}

pub(super) fn retry_interrupted<T>(mut op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match op() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

#[cfg(unix)]
fn open_at(directory: &File, name: &OsStr) -> io::Result<File> {
    let name = cstring(name)?;
    let flags = libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NONBLOCK;
    let descriptor = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(), flags) };
    if descriptor < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(descriptor) })
}

enum OpenAttempt {
    Missing,
    Denied(String),
    Io(String),
}

#[cfg(windows)]
fn open_from(_: &File, _: &Path, path: &Path) -> Result<OpenedRead, OpenAttempt> {
    use ox_native::OpenOptionsExt;
    match std::fs::OpenOptions::new().read(true).custom_flags(ox_native::O_DIRECTORY).open(path) {
        Ok(file) => opened_file(file, path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Err(OpenAttempt::Missing),
        Err(error) => Err(OpenAttempt::Io(format!("{}: {error}", path.display()))),
    }
}

#[cfg(unix)]
fn open_from(root: &File, cwd: &Path, path: &Path) -> Result<OpenedRead, OpenAttempt> {
    let relative = path.strip_prefix(cwd).unwrap_or(path);
    let name = if relative.as_os_str().is_empty() { OsStr::new(".") } else { relative.as_os_str() };
    match retry_interrupted(|| open_at(root, name)) {
        Ok(file) => opened_file(file, path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Err(OpenAttempt::Missing),
        Err(error) => Err(OpenAttempt::Io(format!("{}: {error}", path.display()))),
    }
}

fn opened_file(current: File, path: &Path) -> Result<OpenedRead, OpenAttempt> {
    let metadata = retry_interrupted(|| current.metadata())
        .map_err(|error| OpenAttempt::Io(format!("{}: {error}", path.display())))?;
    if !metadata.is_file() {
        return Err(OpenAttempt::Denied(format!(
            "denied: read path is not a regular file: {}",
            path.display()
        )));
    }
    Ok(OpenedRead {
        file: current,
        metadata,
        path: path.to_path_buf(),
    })
}

fn read_path_candidates(path: PathBuf) -> Vec<PathBuf> {
    let original = path.to_string_lossy().into_owned();
    let nfd = try_nfd_variant(&original);
    let variants = [
        try_macos_screenshot_path(&original),
        nfd.clone(),
        try_curly_quote_variant(&original),
        try_curly_quote_variant(&nfd),
    ];
    let mut candidates = vec![path];
    for variant in variants {
        let candidate = PathBuf::from(variant);
        if !candidates.contains(&candidate) {
            candidates.push(candidate);
        }
    }
    candidates
}

pub(super) fn open_read(file_path: &str) -> Result<OpenedRead, OpenReadError> {
    let (cwd, root) = crate::execution_context::current_directory()
        .map_err(|error| OpenReadError::Io(format!("cannot open cwd: {error}")))?;
    let resolved = resolve_from(file_path, &cwd).map_err(OpenReadError::Denied)?;
    for candidate in read_path_candidates(resolved.clone()) {
        let candidate = match resolve_from(&candidate.to_string_lossy(), &cwd) {
            Ok(candidate) => candidate,
            Err(_) => continue,
        };
        match open_from(&root, &cwd, &candidate) {
            Ok(opened) => return Ok(opened),
            Err(OpenAttempt::Missing) => {}
            Err(OpenAttempt::Denied(error)) => return Err(OpenReadError::Denied(error)),
            Err(OpenAttempt::Io(error)) => return Err(OpenReadError::Io(error)),
        }
    }
    Err(OpenReadError::Io(format!(
        "{}: {}",
        resolved.display(),
        io::Error::from(io::ErrorKind::NotFound)
    )))
}
