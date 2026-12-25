use std::{ffi::OsString, fs::{self, File}, io, path::{Path, PathBuf}};

pub use libc::{pollfd, O_CLOEXEC, O_DIRECTORY, O_NOFOLLOW, O_NONBLOCK, POLLIN, POLLOUT};
pub use std::fs::Metadata;
pub use std::os::{
    fd::{AsRawFd, RawFd},
    unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        net::{UnixListener, UnixStream},
    },
};

pub type RootStream = UnixStream;
pub type RootListener = UnixListener;

pub fn connect(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(crate::SocketAddress::of(path).path())
}

pub fn bind(path: &Path) -> io::Result<UnixListener> {
    UnixListener::bind(crate::SocketAddress::of(path).path())
}

pub fn connect_root(path: &Path) -> io::Result<RootStream> {
    connect(path)
}

pub fn bind_root(path: &Path) -> io::Result<RootListener> {
    bind(path)
}

pub fn poll(fds: &mut [pollfd], ms: libc::c_int) -> libc::c_int {
    unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, ms) }
}

pub fn receive_now(stream: &UnixStream, bytes: &mut [u8]) -> io::Result<usize> {
    let n = unsafe { libc::recv(stream.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len(), libc::MSG_DONTWAIT) };
    usize::try_from(n).map_err(|_| io::Error::last_os_error())
}

pub fn peek_now(stream: &RootStream, bytes: &mut [u8]) -> io::Result<usize> {
    let n = unsafe {
        libc::recv(stream.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len(), libc::MSG_PEEK | libc::MSG_DONTWAIT)
    };
    usize::try_from(n).map_err(|_| io::Error::last_os_error())
}

pub trait Pipe: AsRawFd + Into<std::process::Stdio> {}
impl<T: AsRawFd + Into<std::process::Stdio>> Pipe for T {}

pub fn unblock(pipe: &impl AsRawFd) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn read_now(pipe: &mut impl io::Read, bytes: &mut [u8]) -> io::Result<usize> {
    pipe.read(bytes)
}

pub fn read_on(pipe: impl Pipe) {
    let fd = pipe.as_raw_fd();
    unsafe { libc::fcntl(fd, libc::F_SETFL, libc::fcntl(fd, libc::F_GETFL) & !libc::O_NONBLOCK) };
    let mut reader = std::process::Command::new("/bin/sh");
    std::os::unix::process::CommandExt::process_group(&mut reader, 0);
    let _ = reader
        .args(["-c", "exec 3<&0; cat <&3 >/dev/null 2>&1 &"])
        .env_clear()
        .envs(std::env::var_os("PATH").map(|path| ("PATH", path)))
        .current_dir("/")
        .stdin(pipe)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

pub fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    fs::symlink_metadata(path)
}

pub fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    fs::metadata(path)
}

pub fn file_metadata(file: &File) -> io::Result<Metadata> {
    file.metadata()
}

pub fn is_socket(metadata: &Metadata) -> bool {
    std::os::unix::fs::FileTypeExt::is_socket(&metadata.file_type())
}

pub fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    fs::canonicalize(path)
}

pub fn set_mode(path: impl AsRef<Path>, mode: u32) -> io::Result<()> {
    fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(mode))
}

pub fn sync_folder(path: impl AsRef<Path>) -> io::Result<()> {
    File::open(path)?.sync_all()
}

pub fn become_program(command: &mut std::process::Command) -> io::Error {
    std::os::unix::process::CommandExt::exec(command)
}

pub fn quiet(command: &mut std::process::Command) -> &mut std::process::Command {
    command
}

pub struct Job(libc::pid_t);

impl Job {
    pub fn prepare(command: &mut std::process::Command) {
        std::os::unix::process::CommandExt::process_group(command, 0);
    }
    pub fn adopt(child: &std::process::Child) -> io::Result<Self> {
        Ok(Self(child.id() as libc::pid_t))
    }
    pub fn end(&self) -> io::Result<()> {
        if unsafe { libc::kill(-self.0, libc::SIGKILL) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub fn release(self) -> io::Result<()> {
        Ok(())
    }
}

pub fn is_loop(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::ELOOP)
}

pub fn user_number() -> u32 {
    unsafe { libc::geteuid() }
}

pub fn slashed(path: &std::ffi::OsStr) -> std::borrow::Cow<'_, [u8]> {
    path.as_bytes().into()
}

pub fn home() -> Option<OsString> {
    std::env::var_os("HOME")
}

pub fn new_terminal() -> Option<std::collections::BTreeMap<String, String>> {
    None
}

pub struct Account {
    pub name: OsString,
    pub shell: OsString,
}

pub fn account() -> Option<Account> {
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut buffer = vec![0 as libc::c_char; 16 * 1024];
    let mut found = std::ptr::null_mut();
    let code = unsafe { libc::getpwuid_r(libc::geteuid(), &mut entry, buffer.as_mut_ptr(), buffer.len(), &mut found) };
    if code != 0 || found.is_null() || entry.pw_name.is_null() || entry.pw_shell.is_null() {
        return None;
    }
    let text = |text| std::ffi::OsStr::from_bytes(unsafe { std::ffi::CStr::from_ptr(text) }.to_bytes()).to_owned();
    Some(Account { name: text(entry.pw_name), shell: text(entry.pw_shell) })
}
