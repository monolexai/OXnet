use std::path::{Path, PathBuf};

pub fn data_root(home: &Path, override_root: Option<&Path>) -> PathBuf {
    override_root.map(Path::to_path_buf).unwrap_or_else(|| {
        let first = home.join(".oxv1/runtime");
        if first.is_dir() { first } else { home.join(".ox/runtime") }
    })
}

pub fn shared_auth_path() -> Result<PathBuf, String> {
    monolex_auth::auth_path().map_err(|e| e.to_string())
}

