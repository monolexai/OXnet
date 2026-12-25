use crate::{err, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use sha2::{Digest, Sha256};
use std::{ffi::OsStr, path::{Component, Path, PathBuf}};

pub(crate) const DIRECTORY_ENV: &str = "OX_ROOT_SOCKET_DIR";
#[cfg(unix)]
pub(crate) const PATH_BYTES: usize = 100;
#[cfg(windows)]
pub(crate) const PATH_BYTES: usize = 240;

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
        let directory = selected.map_or_else(|| {
            if legacy.join(compact_name(&[0; 20])).as_os_str().as_encoded_bytes().len() <= PATH_BYTES {
                return legacy.clone();
            }
            #[cfg(unix)]
            let name = format!("oxv1-roots-{}", unsafe { libc::geteuid() });
            #[cfg(windows)]
            let name = "oxv1-roots".to_owned();
            let temporary = std::env::temp_dir().join(&name);
            if temporary.join(compact_name(&[0; 20])).as_os_str().as_encoded_bytes().len() <= PATH_BYTES {
                temporary
            } else {
                Path::new("/tmp").join(name)
            }
        }, PathBuf::from);
        if selected.is_some() {
            if !directory.is_absolute()
                || directory.components().any(|part| matches!(part, Component::ParentDir))
                || directory.as_os_str().as_encoded_bytes().iter().any(u8::is_ascii_control)
            {
                return Err(err(format!("{DIRECTORY_ENV} requires a nonempty absolute directory without parent traversal or control bytes")));
            }
            let probe = directory.join(compact_name(&[0; 20]));
            if probe.as_os_str().as_encoded_bytes().len() > PATH_BYTES {
                return Err(err(format!("{DIRECTORY_ENV} directory is too long for a native Root socket; select a shorter private directory")));
            }
            std::env::join_paths([&directory]).map_err(|_| err(format!("{DIRECTORY_ENV} cannot be encoded in native Root discovery paths")))?;
        }
        Ok(Self { data: data.into(), legacy, directory })
    }

    pub(crate) fn directory(&self) -> &Path { &self.directory }
    pub(crate) fn legacy_directory(&self) -> &Path { &self.legacy }
    pub(crate) fn relocated(&self) -> bool { self.directory != self.legacy }

    pub(crate) fn socket(&self, session: &str) -> Result<PathBuf> {
        if !self.relocated() { return checked_legacy(&self.directory, session); }
        let mut digest = Sha256::new();
        digest.update(b"oxv1.scoped-root.socket.v1\0");
        digest.update(self.data.as_os_str().as_encoded_bytes());
        digest.update(b"\0");
        digest.update(session.as_bytes());
        let path = digest_path(&self.directory, &digest.finalize());
        if path.as_os_str().as_encoded_bytes().len() > PATH_BYTES {
            return Err(err(format!("{DIRECTORY_ENV} socket exceeds the native Root pathname budget")));
        }
        Ok(path)
    }

    pub(crate) fn canonical_socket(&self, session: &str) -> PathBuf {
        legacy_path(&self.legacy, session)
    }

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

pub(crate) fn checked_legacy(directory: &Path, session: &str) -> Result<PathBuf> {
    let path = legacy_path(directory, session);
    if path.as_os_str().as_encoded_bytes().len() > PATH_BYTES {
        return Err(err(format!("root socket directory is too long to bind even with a compact session name: {}; select a shorter private {DIRECTORY_ENV}", path.display())));
    }
    Ok(path)
}

