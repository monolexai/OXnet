use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

const SOCKET_INFO: libc::c_int = 3;
const REGION_FILES: libc::c_int = 22;
const REGION_ALL: libc::c_int = 8;
const SOCKET_BYTES: usize = 792;
const SOCKET_FAMILY: usize = 184;
const SOCKET_KIND: usize = 256;
const SOCKET_PORT: usize = 268;
const SOCKET_VERSIONS: usize = 288;
const SOCKET_ADDRESS: usize = 312;
const SOCKET_STATE: usize = 344;
const TCP: i32 = 2;
const LISTEN: i32 = 1;
const IPV4: u8 = 1;
const REGION_BYTES: usize = 1272;
const REGION_START: usize = 80;
const REGION_LENGTH: usize = 88;
const REGION_INODE: usize = 104;
const REGION_PATH: usize = 248;
const REGION_PATH_BYTES: usize = 1024;

fn word(bytes: &[u8], at: usize) -> i32 {
    i32::from_ne_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn long(bytes: &[u8], at: usize) -> u64 {
    u64::from_ne_bytes(bytes[at..at + 8].try_into().unwrap())
}

pub(super) fn listening(pid: u32, address: SocketAddr) -> bool {
    let Ok(pid) = libc::c_int::try_from(pid) else {
        return false;
    };
    let mut fds = vec![0u8; 512];
    let used = loop {
        let Ok(size) = libc::c_int::try_from(fds.len()) else {
            return false;
        };
        let used = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDLISTFDS, 0, fds.as_mut_ptr().cast(), size) };
        if used <= 0 {
            return false;
        }
        if (used as usize) < fds.len() {
            break used as usize;
        }
        fds.resize(fds.len() * 2, 0);
    };
    fds[..used]
        .chunks_exact(8)
        .any(|entry| word(entry, 4) == libc::PROX_FDTYPE_SOCKET && socket_listens(pid, word(entry, 0), address))
}

fn socket_listens(pid: libc::c_int, fd: i32, address: SocketAddr) -> bool {
    let mut info = [0u8; SOCKET_BYTES];
    let read = unsafe { libc::proc_pidfdinfo(pid, fd, SOCKET_INFO, info.as_mut_ptr().cast(), SOCKET_BYTES as libc::c_int) };
    if read != SOCKET_BYTES as libc::c_int || word(&info, SOCKET_KIND) != TCP || word(&info, SOCKET_STATE) != LISTEN {
        return false;
    }
    let raw = &info[SOCKET_ADDRESS..SOCKET_ADDRESS + 16];
    let four = IpAddr::V4(Ipv4Addr::new(raw[12], raw[13], raw[14], raw[15]));
    let local = match word(&info, SOCKET_FAMILY) {
        libc::AF_INET => four,
        libc::AF_INET6 if info[SOCKET_VERSIONS] & IPV4 != 0 => four,
        libc::AF_INET6 => IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(raw).unwrap())),
        _ => return false,
    };
    SocketAddr::new(local, u16::from_be(word(&info, SOCKET_PORT) as u16)) == address
}

pub(super) fn mapped(pid: u32, expected: &[(String, u64)]) -> io::Result<bool> {
    let pid = libc::c_int::try_from(pid).map_err(io::Error::other)?;
    let mut found = vec![false; expected.len()];
    let mut region = [0u8; REGION_BYTES];
    let mut flavor = REGION_FILES;
    let mut address = 0u64;
    loop {
        let read = unsafe { libc::proc_pidinfo(pid, flavor, address, region.as_mut_ptr().cast(), REGION_BYTES as libc::c_int) };
        if read != REGION_BYTES as libc::c_int {
            if address > 0 {
                return Ok(false);
            }
            if flavor == REGION_ALL {
                return Err(io::Error::last_os_error());
            }
            flavor = REGION_ALL;
            continue;
        }
        let path = &region[REGION_PATH..REGION_PATH + REGION_PATH_BYTES];
        let path = &path[..path.iter().position(|byte| *byte == 0).unwrap_or(path.len())];
        for (index, (want_path, want_inode)) in expected.iter().enumerate() {
            if path == want_path.as_bytes() && long(&region, REGION_INODE) == *want_inode {
                found[index] = true;
            }
        }
        if found.iter().all(|value| *value) {
            return Ok(true);
        }
        match long(&region, REGION_START).checked_add(long(&region, REGION_LENGTH)) {
            Some(next) if next > address => address = next,
            _ => return Ok(false),
        }
    }
}
