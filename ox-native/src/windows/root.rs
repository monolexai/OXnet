use super::process_birth;
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    os::windows::io::AsRawSocket,
    path::Path,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::ERROR_INSUFFICIENT_BUFFER,
    NetworkManagement::IpHelper::{GetExtendedTcpTable, MIB_TCPROW_OWNER_PID, TCP_TABLE_OWNER_PID_CONNECTIONS},
    Networking::WinSock::{ioctlsocket, AF_INET, FIONREAD},
};

const KNOCK: Duration = Duration::from_secs(2);

pub type RootStream = TcpStream;

pub struct RootListener {
    socket: TcpListener,
    token: String,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

pub fn bind_root(path: &Path) -> io::Result<RootListener> {
    RootListener::bind(path)
}

pub fn connect_root(path: &Path) -> io::Result<RootStream> {
    let descriptor: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let port = descriptor["port"].as_u64().and_then(|port| u16::try_from(port).ok()).ok_or_else(|| invalid("missing port"))?;
    if descriptor["pid"].as_u64().and_then(|pid| u32::try_from(pid).ok()).is_some_and(|pid| process_birth(pid).is_err()) {
        return Err(io::ErrorKind::ConnectionRefused.into());
    }
    let mut stream = TcpStream::connect_timeout(&SocketAddrV4::new(Ipv4Addr::LOCALHOST, port).into(), KNOCK)?;
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(KNOCK))?;
    let mut line = serde_json::json!({"type": "auth", "token": descriptor["token"]}).to_string();
    line.push('\n');
    stream.write_all(line.as_bytes())?;
    stream.set_write_timeout(None)?;
    Ok(stream)
}

impl RootListener {
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let socket = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))?;
        let token = uuid::Uuid::new_v4().to_string();
        let descriptor = serde_json::json!({
            "transport": "tcp", "port": socket.local_addr()?.port(), "token": token, "pid": std::process::id(),
        });
        let staged = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4().simple()));
        std::fs::write(&staged, descriptor.to_string())?;
        std::fs::rename(&staged, path)?;
        Ok(Self { socket, token })
    }
    pub fn accept(&self) -> io::Result<(RootStream, ())> {
        loop {
            let (mut stream, _) = self.socket.accept()?;
            if self.knows(&mut stream).unwrap_or(false) {
                stream.set_nodelay(true)?;
                return Ok((stream, ()));
            }
        }
    }
    fn knows(&self, stream: &mut RootStream) -> io::Result<bool> {
        let deadline = Instant::now() + KNOCK;
        let mut line = Vec::new();
        let mut byte = [0u8];
        while line.len() < 512 {
            let left = deadline.checked_duration_since(Instant::now()).filter(|left| !left.is_zero());
            stream.set_read_timeout(Some(left.ok_or(io::ErrorKind::TimedOut)?))?;
            if stream.read(&mut byte)? == 0 {
                return Ok(false);
            }
            if byte[0] == b'\n' {
                break;
            }
            line.push(byte[0]);
        }
        stream.set_read_timeout(None)?;
        let knock: serde_json::Value = serde_json::from_slice(&line)?;
        Ok(knock["type"] == "auth" && knock["token"] == self.token)
    }
}

pub fn peek_now(stream: &RootStream, bytes: &mut [u8]) -> io::Result<usize> {
    let mut waiting = 0u32;
    if unsafe { ioctlsocket(stream.as_raw_socket() as usize, FIONREAD, &mut waiting) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if waiting == 0 {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    let wanted = bytes.len().min(waiting as usize);
    stream.peek(&mut bytes[..wanted])
}

pub fn root_peer_pid(stream: &RootStream) -> Option<u32> {
    let peer = stream.peer_addr().ok()?.port();
    let own = stream.local_addr().ok()?.port();
    let mut bytes = 65536u32;
    loop {
        let mut table = vec![0u32; bytes.div_ceil(4) as usize];
        let read = unsafe {
            GetExtendedTcpTable(table.as_mut_ptr().cast(), &mut bytes, 0, u32::from(AF_INET),
                TCP_TABLE_OWNER_PID_CONNECTIONS, 0)
        };
        if read == ERROR_INSUFFICIENT_BUFFER {
            continue;
        }
        if read != 0 {
            return None;
        }
        let width = std::mem::size_of::<MIB_TCPROW_OWNER_PID>() / 4;
        let rows = table[0] as usize;
        return table.get(1..)?.chunks_exact(width).take(rows)
            .map(|row| unsafe { row.as_ptr().cast::<MIB_TCPROW_OWNER_PID>().read() })
            .find(|row| u16::from_be(row.dwLocalPort as u16) == peer && u16::from_be(row.dwRemotePort as u16) == own)
            .map(|row| row.dwOwningPid);
    }
}
