#[cfg(unix)]
#[path = "unix.rs"]
mod system;
#[cfg(windows)]
#[path = "windows/mod.rs"]
mod system;
mod folder;
#[cfg(unix)]
mod terminal;

pub use folder::present;
pub use system::*;
#[cfg(unix)]
pub use terminal::Terminal;

pub fn setting(name: &str) -> Option<std::ffi::OsString> {
    std::env::var_os(format!("OXV1_{name}")).or_else(|| std::env::var_os(format!("OX_{name}")))
}

pub fn store(home: &std::path::Path) -> std::path::PathBuf {
    let (first, later) = (home.join(".oxv1/host"), home.join(".ox/host"));
    if !first.is_dir() && later.is_dir() { later } else { first }
}
