#[cfg(windows)]
pub fn refused(path:&std::path::Path)->bool {ox_native::refused(path)}

#[cfg(unix)]
use std::{os::{fd::{AsRawFd,FromRawFd,OwnedFd},unix::ffi::OsStrExt},path::Path,time::Duration};

#[cfg(unix)]
pub fn refused(path:&Path)->bool {
    (0..3).all(|attempt| {
        if attempt>0 {std::thread::sleep(Duration::from_millis(20));}
        connect_errno(path)==Some(libc::ECONNREFUSED)
    })
}
#[cfg(unix)]
fn connect_errno(path:&Path)->Option<i32> {
    let address=ox_native::SocketAddress::of(path);
    let bytes=address.path().as_os_str().as_bytes();
    let mut addr:libc::sockaddr_un=unsafe {std::mem::zeroed()};
    if bytes.is_empty() || bytes.len()>=addr.sun_path.len() {return None;}
    addr.sun_family=libc::AF_UNIX as libc::sa_family_t;
    for (slot,byte) in addr.sun_path.iter_mut().zip(bytes) {*slot=*byte as libc::c_char;}
    let raw=unsafe {libc::socket(libc::AF_UNIX,libc::SOCK_STREAM,0)};
    if raw<0 {return None;}
    let fd=unsafe {OwnedFd::from_raw_fd(raw)};
    let flags=unsafe {libc::fcntl(fd.as_raw_fd(),libc::F_GETFL)};
    if flags<0 || unsafe {libc::fcntl(fd.as_raw_fd(),libc::F_SETFL,flags|libc::O_NONBLOCK)}<0 {return None;}
    let size=std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
    let rc=unsafe {libc::connect(fd.as_raw_fd(),&addr as *const libc::sockaddr_un as *const libc::sockaddr,size)};
    if rc==0 {None} else {std::io::Error::last_os_error().raw_os_error()}
}
