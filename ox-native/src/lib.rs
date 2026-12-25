#[cfg(unix)]
#[path = "unix.rs"]
mod system;
#[cfg(windows)]
#[path = "windows/mod.rs"]
mod system;
mod folder;
#[cfg(unix)]
mod socket_address;
#[cfg(unix)]
mod terminal;

pub use folder::present;
#[cfg(unix)]
pub use socket_address::SocketAddress;
pub use system::*;
#[cfg(unix)]
pub use terminal::Terminal;

pub fn setting(name: &str) -> Option<std::ffi::OsString> {
    std::env::var_os(format!("OXV1_{name}")).or_else(|| std::env::var_os(format!("OX_{name}")))
}

pub fn store(home: &std::path::Path) -> std::path::PathBuf {
    let first = home.join(".oxv1/host");
    if first.is_dir() { first } else { home.join(".ox/host") }
}
