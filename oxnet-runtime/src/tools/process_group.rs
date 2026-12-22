use std::io;
use std::os::fd::{AsRawFd,FromRawFd,OwnedFd,RawFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus};
use std::thread;
use std::time::{Duration, Instant};

const DROP_GRACE: Duration = Duration::from_secs(2);

pub(super) enum LeaderObservation {
    Running,
    ExitedAnchored,
}

pub(super) struct ProcessGroupHandshake {
    read:OwnedFd,
    parent_write:Option<OwnedFd>,
    guardian:Option<GuardianHandshake>,
}

struct GuardianHandshake {
    read:Option<OwnedFd>,
    liveness:OwnedFd,
    ack_read:Option<OwnedFd>,
    ack_write:Option<OwnedFd>,
}

struct GuardianPipes {
    read:OwnedFd,
    write:OwnedFd,
    ack_read:OwnedFd,
    ack_write:OwnedFd,
    fd_limit:RawFd,
}

struct Guardian {
    pid:libc::pid_t,
    _liveness:OwnedFd,
}

impl ProcessGroupHandshake {
    pub(super) fn confirm(&mut self,grace:Duration)->io::Result<Option<(libc::pid_t,OwnedFd)>> {
        drop(self.parent_write.take());
        let deadline=Instant::now()+grace;
        let mut byte=0u8;
        loop {
            let result=unsafe {libc::read(self.read.as_raw_fd(),(&mut byte as *mut u8).cast(),1)};
            if result==1 {
                if byte!=b'G' {return Err(io::Error::other("invalid process-group handshake"));}
                break;
            }
            if result==0 {return Err(io::Error::other("process-group handshake closed before acknowledgement"));}
            let error=io::Error::last_os_error();
            if error.kind()==io::ErrorKind::Interrupted {continue;}
            if error.kind()!=io::ErrorKind::WouldBlock {return Err(error);}
            if Instant::now()>=deadline {return Err(io::Error::new(io::ErrorKind::TimedOut,"process-group handshake deadline"));}
            thread::sleep(Duration::from_millis(1));
        }
        let Some(mut guardian)=self.guardian.take() else {return Ok(None);};
        drop(guardian.read.take());
        drop(guardian.ack_read.take());
        drop(guardian.ack_write.take());
        let mut bytes=[0u8;std::mem::size_of::<libc::pid_t>()];
        read_exact_bounded(&self.read,&mut bytes,deadline)?;
        let pid=libc::pid_t::from_ne_bytes(bytes);
        if pid<=1 {return Err(io::Error::other("invalid guardian PID acknowledgement"));}
        Ok(Some((pid,guardian.liveness)))
    }
}

fn read_exact_bounded(fd:&OwnedFd,bytes:&mut [u8],deadline:Instant)->io::Result<()> {
    let mut offset=0;
    while offset<bytes.len() {
        let result=unsafe {libc::read(fd.as_raw_fd(),bytes[offset..].as_mut_ptr().cast(),bytes.len()-offset)};
        if result>0 {offset+=result as usize;continue;}
        if result==0 {return Err(io::Error::other("guardian acknowledgement closed early"));}
        let error=io::Error::last_os_error();
        if error.kind()==io::ErrorKind::Interrupted {continue;}
        if error.kind()!=io::ErrorKind::WouldBlock {return Err(error);}
        if Instant::now()>=deadline {return Err(io::Error::new(io::ErrorKind::TimedOut,"guardian acknowledgement deadline"));}
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn configure_guardian_pipes()->io::Result<GuardianPipes> {
    let mut limit:libc::rlimit=unsafe {std::mem::zeroed()};
    if unsafe {libc::getrlimit(libc::RLIMIT_NOFILE,&mut limit)}!=0 {return Err(io::Error::last_os_error());}
    let fd_limit=guardian_fd_limit(limit);
    fn pipe_cloexec()->io::Result<(OwnedFd,OwnedFd)> {
        let mut fds=[-1;2];
        if unsafe {libc::pipe(fds.as_mut_ptr())}!=0 {return Err(io::Error::last_os_error());}
        let read=unsafe {OwnedFd::from_raw_fd(fds[0])};
        let write=unsafe {OwnedFd::from_raw_fd(fds[1])};
        for fd in [read.as_raw_fd(),write.as_raw_fd()] {
            if unsafe {libc::fcntl(fd,libc::F_SETFD,libc::FD_CLOEXEC)}<0 {return Err(io::Error::last_os_error());}
        }
        Ok((read,write))
    }
    let (read,write)=pipe_cloexec()?;
    let (ack_read,ack_write)=pipe_cloexec()?;
    Ok(GuardianPipes {read,write,ack_read,ack_write,fd_limit})
}

#[cfg(target_os="linux")]
fn guardian_fd_limit(limit:libc::rlimit)->RawFd {
    RawFd::try_from(limit.rlim_max).unwrap_or(RawFd::MAX)
}

#[cfg(target_os="macos")]
fn guardian_fd_limit(limit:libc::rlimit)->RawFd {
    RawFd::try_from(limit.rlim_cur).unwrap_or(RawFd::MAX)
}

#[cfg(target_os="macos")]
fn listing_buffer()->Vec<std::mem::MaybeUninit<libc::proc_fdinfo>> {
    let needed=unsafe {libc::proc_pidinfo(libc::getpid(),libc::PROC_PIDLISTFDS,0,std::ptr::null_mut(),0)};
    Vec::with_capacity(usize::try_from(needed).unwrap_or(0)/std::mem::size_of::<libc::proc_fdinfo>()+64)
}

#[cfg(target_os="macos")]
unsafe fn close_listed(listing:&mut Vec<std::mem::MaybeUninit<libc::proc_fdinfo>>,keep:[RawFd;2],fd_limit:RawFd)->RawFd {
    let entry=std::mem::size_of::<libc::proc_fdinfo>();
    let bytes=libc::c_int::try_from(listing.capacity()*entry).unwrap_or(libc::c_int::MAX);
    let returned=libc::proc_pidinfo(libc::getpid(),libc::PROC_PIDLISTFDS,0,listing.as_mut_ptr().cast(),bytes);
    if returned<=0 {return 0;}
    let mut next=0;
    for index in 0..returned as usize/entry {
        let fd=listing.as_ptr().add(index).read().assume_init().proc_fd;
        if !keep.contains(&fd) {libc::close(fd);}
        next=next.max(fd.saturating_add(1));
    }
    if returned<bytes {fd_limit} else {next}
}

pub(super) struct OwnedProcessGroup {
    leader: libc::pid_t,
    armed: bool,
    leader_reaped: bool,
    guardian:Option<Guardian>,
}

impl OwnedProcessGroup {
    pub(super) fn configure(command: &mut Command) -> io::Result<ProcessGroupHandshake> {
        Self::configure_inner(command,false)
    }

    pub(super) fn configure_guarded(command: &mut Command) -> io::Result<ProcessGroupHandshake> {
        Self::configure_inner(command,true)
    }

    fn configure_inner(command: &mut Command,guarded:bool) -> io::Result<ProcessGroupHandshake> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let mut fds=[-1;2];
            if unsafe {libc::pipe(fds.as_mut_ptr())}!=0 {return Err(io::Error::last_os_error());}
            let read=unsafe {OwnedFd::from_raw_fd(fds[0])};
            let write=unsafe {OwnedFd::from_raw_fd(fds[1])};
            for fd in [read.as_raw_fd(),write.as_raw_fd()] {
                if unsafe {libc::fcntl(fd,libc::F_SETFD,libc::FD_CLOEXEC)}<0 {
                    return Err(io::Error::last_os_error());
                }
            }
            let flags=unsafe {libc::fcntl(read.as_raw_fd(),libc::F_GETFL)};
            if flags<0 || unsafe {libc::fcntl(read.as_raw_fd(),libc::F_SETFL,flags|libc::O_NONBLOCK)}<0 {
                return Err(io::Error::last_os_error());
            }
            let child_write=write.as_raw_fd();
            let guardian=if guarded {Some(configure_guardian_pipes()?)} else {None};
            let guardian_child=guardian.as_ref().map(|pipes|(
                pipes.read.as_raw_fd(),pipes.write.as_raw_fd(),
                pipes.ack_read.as_raw_fd(),pipes.ack_write.as_raw_fd(),pipes.fd_limit,
            ));
            #[cfg(target_os="macos")]
            let mut listing=if guarded {listing_buffer()} else {Vec::new()};
            unsafe {
                command.pre_exec(move || {
                    if libc::setpgid(0,0)!=0 {return Err(io::Error::last_os_error());}
                    let mut spawned_guardian=0;
                    if let Some((live_read,live_write,ack_read,ack_write,fd_limit))=guardian_child {
                        let guardian_pid=libc::fork();
                        if guardian_pid<0 {return Err(io::Error::last_os_error());}
                        if guardian_pid==0 {
                            #[cfg(target_os="macos")]
                            let mut fd=close_listed(&mut listing,[live_read,ack_write],fd_limit);
                            #[cfg(not(target_os="macos"))]
                            let mut fd=0;
                            while fd<fd_limit {
                                if fd!=live_read && fd!=ack_write {libc::close(fd);}
                                fd+=1;
                            }
                            let ready=b'R';
                            if libc::write(ack_write,(&ready as *const u8).cast(),1)!=1 {libc::_exit(126);}
                            libc::close(ack_write);
                            let mut command=0u8;
                            loop {
                                let n=libc::read(live_read,(&mut command as *mut u8).cast(),1);
                                if n<0 {
                                    #[cfg(target_os="macos")]
                                    let interrupted=*libc::__error()==libc::EINTR;
                                    #[cfg(target_os="linux")]
                                    let interrupted=*libc::__errno_location()==libc::EINTR;
                                    if interrupted {continue;}
                                }
                                libc::kill(0,libc::SIGKILL);
                                libc::_exit(127);
                            }
                        }
                        spawned_guardian=guardian_pid;
                        libc::close(live_read);
                        libc::close(live_write);
                        libc::close(ack_write);
                        let mut ready=0u8;
                        let mut pollfd=libc::pollfd {fd:ack_read,events:libc::POLLIN,revents:0};
                        let polled=libc::poll(&mut pollfd,1,-1);
                        if polled!=1 || libc::read(ack_read,(&mut ready as *mut u8).cast(),1)!=1 || ready!=b'R' {
                            libc::close(ack_read);
                            return Err(io::Error::from_raw_os_error(libc::EIO));
                        }
                        libc::close(ack_read);
                    }
                    let byte=b'G';
                    if libc::write(child_write,(&byte as *const u8).cast(),1)!=1 {
                        return Err(io::Error::last_os_error());
                    }
                    if spawned_guardian>0 {
                        let pid_bytes=spawned_guardian.to_ne_bytes();
                        if libc::write(child_write,pid_bytes.as_ptr().cast(),pid_bytes.len())!=pid_bytes.len() as isize {
                            return Err(io::Error::last_os_error());
                        }
                    }
                    Ok(())
                });
            }
            let guardian=guardian.map(|pipes|GuardianHandshake {
                read:Some(pipes.read),liveness:pipes.write,
                ack_read:Some(pipes.ack_read),ack_write:Some(pipes.ack_write),
            });
            Ok(ProcessGroupHandshake {read,parent_write:Some(write),guardian})
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = command;
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "tool process-group backend requires non-reaping waitid support",
            ))
        }
    }

    pub(super) fn new(child: &Child) -> io::Result<Self> {
        let leader = libc::pid_t::try_from(child.id())
            .map_err(|_| io::Error::other("invalid owned child ID"))?;
        if leader <= 1 {
            return Err(io::Error::other("refusing invalid process group"));
        }
        Ok(Self {
            leader,
            armed: true,
            leader_reaped: false,
            guardian:None,
        })
    }

    pub(super) fn install_guardian(&mut self,guardian:Option<(libc::pid_t,OwnedFd)>)->io::Result<()> {
        let Some((pid,liveness))=guardian else {return Ok(());};
        let group=unsafe {libc::getpgid(pid)};
        if group!=self.leader {return Err(if group<0 {io::Error::last_os_error()} else {io::Error::other("guardian is outside the owned process group")});}
        self.guardian=Some(Guardian {pid,_liveness:liveness});
        Ok(())
    }

    pub(super) fn has_guardian(&self)->bool {self.guardian.is_some()}

    pub(super) fn verify_identity(&self) -> io::Result<()> {
        let observed = unsafe { libc::getpgid(self.leader) };
        if observed < 0 {
            let error=io::Error::last_os_error();
            if error.raw_os_error()==Some(libc::ESRCH) {
                let deadline=Instant::now()+Duration::from_secs(2);
                loop {
                    if matches!(self.observe_leader()?,LeaderObservation::ExitedAnchored) {return Ok(());}
                    if Instant::now()>=deadline {return Err(error);}
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            return Err(error);
        }
        if observed != self.leader {
            return Err(io::Error::other(format!(
                "spawned tool leader {} has unexpected process group {observed}",
                self.leader
            )));
        }
        Ok(())
    }

    pub(super) fn terminate(&mut self) -> io::Result<bool> {
        if !self.armed {
            return Ok(false);
        }
        if self.leader_reaped {
            return Err(io::Error::other(
                "refusing to signal a process group after its identity anchor was reaped",
            ));
        }
        if unsafe { libc::kill(-self.leader, libc::SIGKILL) } == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(false)
        } else {
            Err(error)
        }
    }

    pub(super) fn present(&self) -> io::Result<bool> {
        if unsafe { libc::kill(-self.leader, 0) } == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(false)
        } else {
            Err(error)
        }
    }

    pub(super) fn observe_leader(&self) -> io::Result<LeaderObservation> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let id = libc::id_t::try_from(self.leader)
                .map_err(|_| io::Error::other("owned child ID does not fit waitid"))?;
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    id,
                    &mut info,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if result != 0 {
                return Err(io::Error::last_os_error());
            }
            let observed = unsafe { info.si_pid() };
            return if observed == 0 {
                Ok(LeaderObservation::Running)
            } else if observed == self.leader {
                Ok(LeaderObservation::ExitedAnchored)
            } else {
                Err(io::Error::other(format!(
                    "waitid observed unexpected child {observed} for leader {}",
                    self.leader
                )))
            };
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "non-reaping tool leader observation is unavailable",
            ))
        }
    }

    pub(super) fn has_other_members(&self) -> io::Result<Option<bool>> {
        #[cfg(target_os = "macos")]
        {
            let mut pids = [0 as libc::pid_t; 65];
            let returned = unsafe {
                libc::proc_listpgrppids(
                    self.leader,
                    pids.as_mut_ptr().cast(),
                    std::mem::size_of_val(&pids) as libc::c_int,
                )
            };
            if returned < 0 {
                return Err(io::Error::last_os_error());
            }
            let count = (returned as usize).min(pids.len());
            return Ok(Some(
                pids[..count]
                    .iter()
                    .any(|pid| *pid > 0 && *pid != self.leader && Some(*pid)!=self.guardian.as_ref().map(|g|g.pid)),
            ));
        }
        #[cfg(target_os = "linux")]
        {
            for entry in std::fs::read_dir("/proc")? {
                let entry = entry?;
                let Some(pid) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<libc::pid_t>().ok())
                else {
                    continue;
                };
                let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
                    continue;
                };
                let Some(after_name) = stat.rsplit_once(')').map(|(_, rest)| rest) else {
                    continue;
                };
                let mut fields = after_name.split_whitespace();
                let _state = fields.next();
                let _parent = fields.next();
                let group = fields
                    .next()
                    .and_then(|field| field.parse::<libc::pid_t>().ok());
                if group == Some(self.leader) && pid != self.leader && Some(pid)!=self.guardian.as_ref().map(|g|g.pid) {
                    return Ok(Some(true));
                }
            }
            return Ok(Some(false));
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            Ok(None)
        }
    }

    pub(super) fn verify_absent(&mut self, grace: Duration) -> io::Result<()> {
        super::group_verification::wait_absent(|| self.present(), grace)?;
        self.armed = false;
        Ok(())
    }

    pub(super) fn try_reap(&mut self, child: &mut Child) -> io::Result<Option<ExitStatus>> {
        let status = child.try_wait()?;
        if status.is_some() {
            self.leader_reaped = true;
        }
        Ok(status)
    }

    fn reap_leader_for_drop(&mut self) {
        let deadline = Instant::now() + DROP_GRACE;
        loop {
            let mut status = 0;
            let result = unsafe { libc::waitpid(self.leader, &mut status, libc::WNOHANG) };
            if result == self.leader
                || (result < 0
                    && matches!(
                        io::Error::last_os_error().raw_os_error(),
                        Some(libc::ECHILD) | Some(libc::ESRCH)
                    ))
            {
                self.leader_reaped = true;
                return;
            }
            if result < 0 || Instant::now() >= deadline {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for OwnedProcessGroup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if !self.leader_reaped {
            let _ = self.terminate();
            self.reap_leader_for_drop();
        }
        let _ = self.verify_absent(DROP_GRACE);
    }
}
