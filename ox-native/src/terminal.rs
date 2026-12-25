use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::process::CommandExt,
    },
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

const LOOK: libc::c_int = 100;
const GRACE: Duration = Duration::from_secs(1);

pub struct Terminal {
    master: OwnedFd,
    program: Mutex<Child>,
    leader: libc::pid_t,
}

fn owned(raw: libc::c_int) -> io::Result<OwnedFd> {
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn pair() -> io::Result<(OwnedFd, OwnedFd)> {
    let master = owned(unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC | libc::O_NONBLOCK) })?;
    if unsafe { libc::grantpt(master.as_raw_fd()) } != 0 || unsafe { libc::unlockpt(master.as_raw_fd()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut name = [0 as libc::c_char; 128];
    #[cfg(target_os = "macos")]
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCPTYGNAME as libc::c_ulong, name.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    #[cfg(not(target_os = "macos"))]
    {
        let error = unsafe { libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) };
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
    }
    let inside = owned(unsafe { libc::open(name.as_ptr(), libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) })?;
    Ok((master, inside))
}

fn ready(master: &OwnedFd, events: libc::c_short) -> bool {
    let mut asked = libc::pollfd { fd: master.as_raw_fd(), events, revents: 0 };
    unsafe { libc::poll(&mut asked, 1, LOOK) > 0 }
}

impl Terminal {
    pub fn start(program: &OsStr, args: &[OsString], variables: &BTreeMap<OsString, OsString>, folder: &Path, rows: u16, cols: u16) -> io::Result<Self> {
        let (master, inside) = pair()?;
        let mut command = Command::new(program);
        command.args(args).env_clear().envs(variables).current_dir(folder)
            .stdin(Stdio::from(inside.try_clone()?)).stdout(Stdio::from(inside.try_clone()?)).stderr(Stdio::from(inside));
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 || libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        resize(&master, rows, cols)?;
        let program = command.spawn()?;
        Ok(Self { leader: program.id() as libc::pid_t, master, program: Mutex::new(program) })
    }

    pub fn read(&self, bytes: &mut [u8]) -> io::Result<usize> {
        loop {
            if !ready(&self.master, libc::POLLIN) {
                if self.ended().is_some() {
                    return Ok(0);
                }
                continue;
            }
            let count = unsafe { libc::read(self.master.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len()) };
            if let Ok(count) = usize::try_from(count) {
                return Ok(count);
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::EIO) => return Ok(0),
                Some(libc::EAGAIN | libc::EINTR) => {}
                _ => return Err(error),
            }
        }
    }

    pub fn write(&self, bytes: &[u8], limit: Duration) -> io::Result<usize> {
        let until = Instant::now() + limit;
        let mut written = 0;
        while written < bytes.len() && Instant::now() < until {
            if !ready(&self.master, libc::POLLOUT) {
                continue;
            }
            let count = unsafe { libc::write(self.master.as_raw_fd(), bytes[written..].as_ptr().cast(), bytes.len() - written) };
            match usize::try_from(count) {
                Ok(count) => written += count,
                Err(_) => {
                    let error = io::Error::last_os_error();
                    if !matches!(error.raw_os_error(), Some(libc::EAGAIN | libc::EINTR)) {
                        return Err(error);
                    }
                }
            }
        }
        Ok(written)
    }

    pub fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        resize(&self.master, rows, cols)
    }

    pub fn ended(&self) -> Option<ExitStatus> {
        self.program.lock().unwrap_or_else(|error| error.into_inner()).try_wait().ok().flatten()
    }

    pub fn end(&self) {
        let front = unsafe { libc::tcgetpgrp(self.master.as_raw_fd()) };
        for signal in [libc::SIGHUP, libc::SIGKILL] {
            if self.ended().is_some() {
                return;
            }
            for group in [self.leader, front].into_iter().filter(|group| *group > 1) {
                unsafe { libc::kill(-group, signal) };
            }
            let until = Instant::now() + GRACE;
            while self.ended().is_none() && Instant::now() < until {
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn resize(master: &OwnedFd, rows: u16, cols: u16) -> io::Result<()> {
    let size = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ as _, &size) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
