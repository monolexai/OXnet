use std::path::{Path, PathBuf};

pub struct SocketAddress {
    path: PathBuf,
    #[cfg(target_os = "linux")]
    _folder: Option<std::fs::File>,
}

impl SocketAddress {
    pub fn of(socket: &Path) -> Self {
        by_folder_number(socket).unwrap_or_else(|| Self {
            path: socket.to_path_buf(),
            #[cfg(target_os = "linux")]
            _folder: None,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(target_os = "macos")]
fn by_folder_number(socket: &Path) -> Option<SocketAddress> {
    use std::os::unix::fs::MetadataExt;
    if socket.as_os_str().len() < 104 {
        return None;
    }
    let folder = std::fs::metadata(socket.parent()?).ok()?;
    let path = PathBuf::from(format!("/.vol/{}/{}", folder.dev(), folder.ino())).join(socket.file_name()?);
    Some(SocketAddress { path })
}

#[cfg(target_os = "linux")]
fn by_folder_number(socket: &Path) -> Option<SocketAddress> {
    use std::os::fd::AsRawFd;
    if socket.as_os_str().len() < 108 {
        return None;
    }
    let folder = std::fs::File::open(socket.parent()?).ok()?;
    let path = PathBuf::from(format!("/proc/self/fd/{}", folder.as_raw_fd())).join(socket.file_name()?);
    Some(SocketAddress { path, _folder: Some(folder) })
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn by_folder_number(_socket: &Path) -> Option<SocketAddress> {
    None
}
