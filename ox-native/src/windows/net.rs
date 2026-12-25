use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::windows::io::{AsRawSocket, FromRawSocket, IntoRawSocket},
    path::Path,
    sync::{atomic::{AtomicBool, AtomicU64, Ordering}, Arc},
    time::{Duration, Instant},
};
use windows_sys::Win32::Networking::WinSock::{
    WSADuplicateSocketW, WSAIoctl, WSAPoll, WSASocketW, WSAStartup, INVALID_SOCKET, SIO_AF_UNIX_GETPEERPID, SOCKET,
    SOCKET_ERROR, WSADATA, WSAPOLLFD, WSAPROTOCOL_INFOW, WSA_FLAG_NO_HANDLE_INHERIT, WSA_FLAG_OVERLAPPED,
};

#[allow(non_camel_case_types)]
pub type pollfd = WSAPOLLFD;
pub const POLLIN: i16 = windows_sys::Win32::Networking::WinSock::POLLIN;
pub const POLLOUT: i16 = windows_sys::Win32::Networking::WinSock::POLLOUT;

pub type RawFd = SOCKET;

pub trait AsRawFd {
    fn as_raw_fd(&self) -> SOCKET;
}

pub fn poll(fds: &mut [pollfd], ms: i32) -> i32 {
    unsafe { WSAPoll(fds.as_mut_ptr(), fds.len() as u32, ms) }
}

fn ready(socket: SOCKET, events: i16, deadline: Option<Instant>) -> io::Result<bool> {
    loop {
        let ms = match deadline {
            None => -1,
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                left.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128) as i32
            }
        };
        let mut fds = [pollfd { fd: socket, events, revents: 0 }];
        match poll(&mut fds, ms) {
            0 if deadline.is_some_and(|deadline| Instant::now() < deadline) => {}
            0 => return Ok(false),
            n if n > 0 => return Ok(true),
            _ => return Err(io::Error::last_os_error()),
        }
    }
}

#[derive(Default)]
struct Mode {
    nonblocking: AtomicBool,
    read: AtomicU64,
    write: AtomicU64,
}

impl Mode {
    fn wait(&self, socket: SOCKET, events: i16, limit: &AtomicU64) -> io::Result<()> {
        if self.nonblocking.load(Ordering::Acquire) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let limit = limit.load(Ordering::Acquire);
        let deadline = (limit > 0).then(|| Instant::now() + Duration::from_micros(limit));
        if ready(socket, events, deadline)? {
            Ok(())
        } else {
            Err(io::ErrorKind::WouldBlock.into())
        }
    }
}

fn limit(duration: Option<Duration>) -> io::Result<u64> {
    match duration {
        None => Ok(0),
        Some(duration) if duration.is_zero() => Err(io::ErrorKind::InvalidInput.into()),
        Some(duration) => Ok(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX).max(1)),
    }
}

pub struct UnixStream {
    socket: uds_windows::UnixStream,
    mode: Arc<Mode>,
}

impl UnixStream {
    fn adopt(socket: uds_windows::UnixStream) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self { socket, mode: Arc::default() })
    }
    pub fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        match uds_windows::UnixStream::connect(path) {
            Ok(socket) => Self::adopt(socket),
            Err(error) => match std::fs::symlink_metadata(path) {
                Err(missing) if missing.kind() == io::ErrorKind::NotFound => Err(missing),
                _ => Err(error),
            },
        }
    }
    pub fn pair() -> io::Result<(Self, Self)> {
        let (one, other) = uds_windows::UnixStream::pair()?;
        Ok((Self::adopt(one)?, Self::adopt(other)?))
    }
    pub fn into_tcp(self) -> std::net::TcpStream {
        unsafe { std::net::TcpStream::from_raw_socket(self.socket.into_raw_socket()) }
    }
    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self { socket: self.socket.try_clone()?, mode: self.mode.clone() })
    }
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.mode.nonblocking.store(nonblocking, Ordering::Release);
        Ok(())
    }
    pub fn set_read_timeout(&self, duration: Option<Duration>) -> io::Result<()> {
        self.mode.read.store(limit(duration)?, Ordering::Release);
        Ok(())
    }
    pub fn set_write_timeout(&self, duration: Option<Duration>) -> io::Result<()> {
        self.mode.write.store(limit(duration)?, Ordering::Release);
        Ok(())
    }
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.socket.shutdown(how)
    }
}

impl AsRawFd for UnixStream {
    fn as_raw_fd(&self) -> SOCKET {
        self.socket.as_raw_socket() as SOCKET
    }
}

impl Read for &UnixStream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        loop {
            match (&self.socket).read(bytes) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.mode.wait(self.as_raw_fd(), POLLIN, &self.mode.read)?;
                }
                result => return result,
            }
        }
    }
}

impl Read for UnixStream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        (&*self).read(bytes)
    }
}

impl Write for &UnixStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            match (&self.socket).write(bytes) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.mode.wait(self.as_raw_fd(), POLLOUT, &self.mode.write)?;
                }
                result => return result,
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Write for UnixStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        (&*self).write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct UnixListener {
    socket: uds_windows::UnixListener,
    mode: Mode,
}

impl UnixListener {
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let socket = uds_windows::UnixListener::bind(path)?;
        socket.set_nonblocking(true)?;
        Ok(Self { socket, mode: Mode::default() })
    }
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.mode.nonblocking.store(nonblocking, Ordering::Release);
        Ok(())
    }
    pub fn accept(&self) -> io::Result<(UnixStream, ())> {
        loop {
            match self.socket.accept() {
                Ok((socket, _)) => return Ok((UnixStream::adopt(socket)?, ())),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.mode.wait(self.as_raw_fd(), POLLIN, &self.mode.read)?;
                }
                Err(error) => return Err(error),
            }
        }
    }
}

impl AsRawFd for UnixListener {
    fn as_raw_fd(&self) -> SOCKET {
        self.socket.as_raw_socket() as SOCKET
    }
}

pub fn connect(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(path)
}

pub fn bind(path: &Path) -> io::Result<UnixListener> {
    UnixListener::bind(path)
}

pub fn receive_now(stream: &UnixStream, bytes: &mut [u8]) -> io::Result<usize> {
    (&stream.socket).read(bytes)
}

pub fn peer_pid(stream: &UnixStream) -> Option<u32> {
    let mut pid = 0u32;
    let mut returned = 0u32;
    let read = unsafe {
        WSAIoctl(
            stream.as_raw_fd(),
            SIO_AF_UNIX_GETPEERPID,
            std::ptr::null(),
            0,
            (&mut pid as *mut u32).cast(),
            std::mem::size_of::<u32>() as u32,
            &mut returned,
            std::ptr::null_mut(),
            None,
        )
    };
    (read != SOCKET_ERROR && pid > 0).then_some(pid)
}

pub fn refused(path: &Path) -> bool {
    (0..3).all(|attempt| {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(20));
        }
        UnixStream::connect(path).is_err_and(|error| error.kind() == io::ErrorKind::ConnectionRefused)
    })
}

pub fn give(stream: &UnixStream, pid: u32) -> io::Result<Vec<u8>> {
    let mut info: WSAPROTOCOL_INFOW = unsafe { std::mem::zeroed() };
    if unsafe { WSADuplicateSocketW(stream.as_raw_fd(), pid, &mut info) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let bytes = (&info as *const WSAPROTOCOL_INFOW).cast::<u8>();
    Ok(unsafe { std::slice::from_raw_parts(bytes, std::mem::size_of::<WSAPROTOCOL_INFOW>()) }.to_vec())
}

pub fn take(bytes: &[u8]) -> io::Result<UnixStream> {
    if bytes.len() != std::mem::size_of::<WSAPROTOCOL_INFOW>() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let info = unsafe { bytes.as_ptr().cast::<WSAPROTOCOL_INFOW>().read_unaligned() };
    let mut started: WSADATA = unsafe { std::mem::zeroed() };
    unsafe { WSAStartup(0x202, &mut started) };
    let raw = unsafe {
        WSASocketW(info.iAddressFamily, info.iSocketType, info.iProtocol, &info, 0,
            WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT)
    };
    if raw == INVALID_SOCKET {
        return Err(io::Error::last_os_error());
    }
    UnixStream::adopt(unsafe { uds_windows::UnixStream::from_raw_socket(raw as u64) })
}
