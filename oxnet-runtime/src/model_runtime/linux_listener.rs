use std::{
    mem::size_of,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
};

const LISTEN: u8 = 10;
const NETLINK_SOCK_DIAG: libc::c_int = 4;
const SOCK_DIAG_BY_FAMILY: u16 = 20;

#[repr(C)]
struct SocketId {
    source_port: u16,
    destination_port: u16,
    source: [u8; 16],
    destination: [u8; 16],
    interface: u32,
    cookie: [u32; 2],
}

#[repr(C)]
struct Request {
    header: libc::nlmsghdr,
    family: u8,
    protocol: u8,
    extensions: u8,
    pad: u8,
    states: u32,
    id: SocketId,
}

#[repr(C)]
struct Reply {
    header: libc::nlmsghdr,
    family: u8,
    state: u8,
    timer: u8,
    retransmits: u8,
    id: SocketId,
    expires: u32,
    receive_queue: u32,
    write_queue: u32,
    uid: u32,
    inode: u32,
}

fn ipv4_listener_inode(address: SocketAddrV4) -> Option<u32> {
    let raw = unsafe {
        libc::socket(libc::AF_NETLINK, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                     NETLINK_SOCK_DIAG)
    };
    if raw < 0 {
        return None;
    }
    let socket = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut kernel: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    kernel.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    let mut source = [0; 16];
    source[..4].copy_from_slice(&address.ip().octets());
    let request = Request {
        header: libc::nlmsghdr {
            nlmsg_len: size_of::<Request>() as u32,
            nlmsg_type: SOCK_DIAG_BY_FAMILY,
            nlmsg_flags: libc::NLM_F_REQUEST as u16,
            nlmsg_seq: 1,
            nlmsg_pid: 0,
        },
        family: libc::AF_INET as u8,
        protocol: libc::IPPROTO_TCP as u8,
        extensions: 0,
        pad: 0,
        states: 1 << LISTEN,
        id: SocketId {
            source_port: address.port().to_be(),
            destination_port: 0,
            source,
            destination: [0; 16],
            interface: 0,
            cookie: [u32::MAX; 2],
        },
    };
    let address_size = size_of::<libc::sockaddr_nl>() as libc::socklen_t;
    let sent = unsafe {
        libc::sendto(socket.as_raw_fd(), (&request as *const Request).cast(), size_of::<Request>(),
                     0, (&kernel as *const libc::sockaddr_nl).cast(), address_size)
    };
    if sent != size_of::<Request>() as isize {
        return None;
    }
    let mut reply: Reply = unsafe { std::mem::zeroed() };
    let mut sender: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    let mut sender_size = address_size;
    let received = unsafe {
        libc::recvfrom(socket.as_raw_fd(), (&mut reply as *mut Reply).cast(), size_of::<Reply>(), 0,
                       (&mut sender as *mut libc::sockaddr_nl).cast(), &mut sender_size)
    };
    (received == size_of::<Reply>() as isize
        && sender_size == address_size && sender.nl_pid == 0 && sender.nl_groups == 0
        && reply.header.nlmsg_type == SOCK_DIAG_BY_FAMILY && reply.header.nlmsg_seq == 1
        && reply.header.nlmsg_len as usize >= size_of::<Reply>()
        && reply.family == libc::AF_INET as u8 && reply.state == LISTEN
        && reply.id.source == request.id.source && reply.id.source_port == request.id.source_port
        && reply.id.destination_port == 0 && reply.inode != 0)
        .then_some(reply.inode)
}

fn local(field: &str) -> Option<SocketAddr> {
    let (host, port) = field.rsplit_once(':')?;
    let mut bytes = Vec::with_capacity(16);
    for word in host.as_bytes().chunks(8) {
        bytes.extend(u32::from_str_radix(std::str::from_utf8(word).ok()?, 16).ok()?.to_ne_bytes());
    }
    let ip = match <[u8; 4]>::try_from(bytes.as_slice()) {
        Ok(four) => IpAddr::V4(Ipv4Addr::from(four)),
        Err(_) => {
            let six = Ipv6Addr::from(<[u8; 16]>::try_from(bytes.as_slice()).ok()?);
            six.to_ipv4_mapped().map_or(IpAddr::V6(six), IpAddr::V4)
        }
    };
    Some(SocketAddr::new(ip, u16::from_str_radix(port, 16).ok()?))
}

pub(super) fn listening(pid: u32, address: SocketAddr) -> bool {
    thread_local! {static LAST_FD: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };}
    let directory = std::path::PathBuf::from(format!("/proc/{pid}/fd"));
    let listener = match address {
        SocketAddr::V4(ipv4) => ipv4_listener_inode(ipv4).map(|inode| format!("socket:[{inode}]")),
        SocketAddr::V6(_) => None,
    };
    if let (Some(target), Some(fd)) = (&listener, LAST_FD.get()) {
        if std::fs::read_link(directory.join(fd.to_string())).ok().as_deref() == Some(std::path::Path::new(target)) {
            return true;
        }
    }
    let Ok(entries) = std::fs::read_dir(directory) else {return false;};
    let mut sockets = Vec::new();
    for entry in entries.flatten() {
        let Ok(link) = std::fs::read_link(entry.path()) else {continue;};
        let Some(target) = link.to_str() else {continue;};
        if listener.as_deref() == Some(target) {
            LAST_FD.set(entry.file_name().to_str().and_then(|name| name.parse().ok()));
            return true;
        }
        if let Some(inode) = target.strip_prefix("socket:[").and_then(|s|s.strip_suffix(']')) {
            sockets.push(inode.to_owned());
        }
    }
    ["/proc/net/tcp", "/proc/net/tcp6"].iter().any(|table| {
        std::fs::read_to_string(table).is_ok_and(|rows| {
            rows.lines().any(|row| {
                let fields: Vec<&str> = row.split_ascii_whitespace().collect();
                fields.len() > 9
                    && u8::from_str_radix(fields[3], 16) == Ok(LISTEN)
                    && sockets.iter().any(|inode| inode == fields[9])
                    && local(fields[1]) == Some(address)
            })
        })
    })
}
