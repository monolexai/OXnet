use std::path::{Path, PathBuf};

pub fn data_root(home: &Path, override_root: Option<&Path>) -> PathBuf {
    override_root
        .map(Path::to_path_buf)
        .unwrap_or_else(|| home.join(".oxv1/runtime"))
}

pub fn shared_auth_path() -> Result<PathBuf, String> {
    monolex_auth::auth_path().map_err(|e| e.to_string())
}

