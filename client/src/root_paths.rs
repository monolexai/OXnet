use crate::{err, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use sha2::{Digest, Sha256};
use std::{ffi::OsStr, path::{Component, Path, PathBuf}};

pub(crate) const DIRECTORY_ENV: &str = "OX_ROOT_SOCKET_DIR";
#[cfg(unix)]
const PATH_BYTES: usize = 100;
#[cfg(windows)]
const PATH_BYTES: usize = 240;

#[derive(Debug, Clone)]
pub(crate) struct Locations {
    data: PathBuf,
    legacy: PathBuf,
    directory: PathBuf,
}

impl Locations {
    pub(crate) fn configured(data: &Path) -> Result<Self> {
        Self::with_directory(data, ox_native::setting("ROOT_SOCKET_DIR").as_deref())
    }

    pub(crate) fn with_directory(data: &Path, selected: Option<&OsStr>) -> Result<Self> {
        let legacy = data.join("roots");
        let directory = selected.map_or_else(|| legacy.clone(), PathBuf::from);
        if selected.is_some() {
            if !directory.is_absolute()
                || directory.components().any(|part| matches!(part, Component::ParentDir))
                || directory.as_os_str().as_encoded_bytes().iter().any(u8::is_ascii_control)
            {
                return Err(err(format!("{DIRECTORY_ENV} requires a nonempty absolute directory without parent traversal or control bytes")));
            }
            std::env::join_paths([&directory]).map_err(|_| err(format!("{DIRECTORY_ENV} cannot be encoded in native Root discovery paths")))?;
        }
        Ok(Self { data: data.into(), legacy, directory })
    }

    pub(crate) fn directory(&self) -> &Path { &self.directory }
    pub(crate) fn legacy_directory(&self) -> &Path { &self.legacy }
    pub(crate) fn relocated(&self) -> bool { self.directory != self.legacy }

    pub(crate) fn socket(&self, session: &str) -> PathBuf {
        if !self.relocated() { return legacy_path(&self.directory, session); }
        let mut digest = Sha256::new();
        digest.update(b"oxv1.scoped-root.socket.v1\0");
        digest.update(self.data.as_os_str().as_encoded_bytes());
        digest.update(b"\0");
        digest.update(session.as_bytes());
        digest_path(&self.directory, &digest.finalize())
    }

    pub(crate) fn canonical_socket(&self, session: &str) -> PathBuf {
        legacy_path(&self.legacy, session)
    }

    #[cfg(unix)]
    pub(crate) fn older_socket(&self, session: &str) -> Option<PathBuf> {
        use std::os::unix::fs::MetadataExt;
        let fits = |directory: &Path| directory.join(compact_name(&[0; 20])).as_os_str().as_encoded_bytes().len() <= PATH_BYTES;
        if fits(&self.legacy) { return None; }
        let account = unsafe { libc::geteuid() };
        let name = format!("oxv1-roots-{account}");
        let temporary = std::env::temp_dir().join(&name);
        let directory = if fits(&temporary) { temporary } else { Path::new("/tmp").join(name) };
        let own = std::fs::symlink_metadata(&directory).is_ok_and(|folder| folder.is_dir() && folder.uid() == account);
        own.then(|| Self { directory, ..self.clone() }.socket(session))
    }

    #[cfg(windows)]
    pub(crate) fn older_socket(&self, _: &str) -> Option<PathBuf> { None }

    pub(crate) fn discovery_directories(&self) -> Vec<PathBuf> {
        let mut directories = vec![self.directory.clone()];
        if self.relocated() { directories.push(self.legacy.clone()); }
        directories
    }
}

pub(crate) fn legacy_path(directory: &Path, session: &str) -> PathBuf {
    let legacy = directory.join(format!("{session}.sock"));
    if legacy.as_os_str().as_encoded_bytes().len() <= PATH_BYTES { return legacy; }
    let mut digest = Sha256::new();
    digest.update(b"oxv1.root.socket.v1\0");
    digest.update(session.as_bytes());
    digest_path(directory, &digest.finalize())
}

fn digest_path(directory: &Path, digest: &sha2::digest::Output<Sha256>) -> PathBuf {
    let hex = format!("{digest:x}");
    let path = directory.join(format!("~{}.sock", &hex[..40]));
    if path.as_os_str().as_encoded_bytes().len() <= PATH_BYTES {
        return path;
    }
    directory.join(compact_name(digest))
}

fn compact_name(digest: &[u8]) -> String {
    format!("~{}.sock", URL_SAFE_NO_PAD.encode(&digest[..20]))
}
