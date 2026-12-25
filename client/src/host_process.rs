use ox_native::UnixStream;
#[cfg(unix)]
use std::os::fd::AsRawFd;
use crate::{local::process_image, process_identity::sample, Result};
use serde_json::Value;
use std::{
    time::{Duration, Instant},
};

const WAKE: Duration = Duration::from_secs(2);
const SILENCE: Duration = Duration::from_secs(20);
const WORKING: Duration = Duration::from_millis(200);
const LEAVE: Duration = Duration::from_secs(5);

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Debug)]
pub(crate) struct HostProcess {
    pid: i32,
    birth: String,
}

#[derive(Debug)]
pub(crate) struct Hung(pub HostProcess);
impl std::fmt::Display for Hung {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "host process {} does not answer and does no work", self.0.pid)
    }
}
impl std::error::Error for Hung {}
pub(crate) fn hung(error: &(dyn std::error::Error + Send + Sync + 'static)) -> Option<HostProcess> {
    error.downcast_ref::<Hung>().map(|hung| hung.0.clone())
}

impl HostProcess {
    pub(crate) fn of(pid: i32) -> Option<Self> {
        Some(Self { pid, birth: sample(pid as u32).ok()? })
    }
    fn runtime(pid: i32) -> Option<Self> {
        let image = process_image(pid)?;
        let name = image.file_name()?.to_str()?;
        if !["oxnet-runtime", "oxv1-runtime", "ox-runtime"].iter().any(|own| name.starts_with(own)) {
            return None;
        }
        Self::of(pid)
    }
    pub(crate) fn recorded(ready: &Value) -> Option<Self> {
        let pid = ready["pid"].as_u64().and_then(|pid| i32::try_from(pid).ok()).filter(|pid| *pid > 1)?;
        Self::runtime(pid).filter(|host| ready["birth"].as_str().is_none_or(|birth| birth == host.birth))
    }
    pub(crate) fn alive(&self) -> bool {
        sample(self.pid as u32).is_ok_and(|birth| birth == self.birth)
    }
    fn leaves_within(&self, bound: Duration) -> bool {
        let deadline = Instant::now() + bound;
        while self.alive() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        true
    }
    pub(crate) fn end(&self) {
        if self.alive() {
            eprintln!("ending host process {}, which no longer answers", self.pid);
        }
        #[cfg(windows)]
        {
            if self.alive() {
                ox_native::end_process(self.pid as u32);
                self.leaves_within(LEAVE);
            }
        }
        #[cfg(unix)]
        for signal in [libc::SIGTERM, libc::SIGKILL] {
            if !self.alive() {
                return;
            }
            unsafe { libc::kill(self.pid, signal) };
            if self.leaves_within(LEAVE) {
                return;
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Stopping;
impl std::fmt::Display for Stopping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("host is stopping; not reusing it")
    }
}
impl std::error::Error for Stopping {}

pub(crate) fn outlast(mut error: Failure, recorded: Option<Value>, ask: impl Fn() -> Result<Value>) -> Option<Value> {
    let host = hung(error.as_ref()).or_else(|| HostProcess::recorded(&recorded?))?;
    let mut deadline = Instant::now() + SILENCE;
    let mut told = false;
    while host.alive() && hung(error.as_ref()).is_none() && Instant::now() < deadline {
        if error.is::<Stopping>() {
            deadline = Instant::now() + SILENCE;
            if !std::mem::replace(&mut told, true) {
                eprintln!("waiting for host process {} to finish stopping", host.pid);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
        error = match ask() {
            Ok(value) => return Some(value),
            Err(error) => error,
        };
    }
    host.end();
    None
}

pub(crate) struct Watch {
    host: HostProcess,
    since: Instant,
    worked: Duration,
    woken: bool,
}
impl Watch {
    pub(crate) fn new(socket: &UnixStream) -> Option<Self> {
        let host = HostProcess::runtime(peer(socket)?)?;
        let worked = worked(host.pid)?;
        Some(Self { host, since: Instant::now(), worked, woken: false })
    }
    pub(crate) fn silent(&mut self) -> Result<()> {
        let silent = self.since.elapsed();
        if !self.woken && silent >= WAKE {
            self.woken = true;
            #[cfg(unix)]
            unsafe { libc::kill(self.host.pid, libc::SIGCONT) };
        }
        if silent >= SILENCE {
            let Some(worked) = worked(self.host.pid) else { return Ok(()) };
            if worked.saturating_sub(self.worked) < WORKING {
                return Err(Box::new(Hung(self.host.clone())));
            }
            self.worked = worked;
            self.since = Instant::now();
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
fn peer(socket: &UnixStream) -> Option<i32> {
    let mut pid: libc::pid_t = 0;
    let mut size = std::mem::size_of_val(&pid) as libc::socklen_t;
    let read = unsafe { libc::getsockopt(socket.as_raw_fd(), 0, 2, (&mut pid as *mut libc::pid_t).cast(), &mut size) };
    (read == 0 && pid > 1).then_some(pid)
}
#[cfg(windows)]
fn peer(socket: &UnixStream) -> Option<i32> {
    i32::try_from(ox_native::peer_pid(socket)?).ok()
}
#[cfg(target_os = "linux")]
fn peer(socket: &UnixStream) -> Option<i32> {
    let mut peer: libc::ucred = unsafe { std::mem::zeroed() };
    let mut size = std::mem::size_of_val(&peer) as libc::socklen_t;
    let read = unsafe {
        libc::getsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED, (&mut peer as *mut libc::ucred).cast(), &mut size)
    };
    (read == 0 && peer.pid > 1).then_some(peer.pid)
}

#[cfg(target_os = "macos")]
#[allow(deprecated)]
fn worked(pid: i32) -> Option<Duration> {
    let mut task: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&task) as i32;
    let read = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTASKINFO, 0, (&mut task as *mut libc::proc_taskinfo).cast(), size) };
    let mut base = libc::mach_timebase_info { numer: 0, denom: 0 };
    if read != size || unsafe { libc::mach_timebase_info(&mut base) } != 0 {
        return None;
    }
    let ticks = u128::from(task.pti_total_user) + u128::from(task.pti_total_system);
    Some(Duration::from_nanos((ticks * u128::from(base.numer) / u128::from(base.denom)) as u64))
}
#[cfg(windows)]
fn worked(pid: i32) -> Option<Duration> {
    ox_native::process_work(u32::try_from(pid).ok()?)
}
#[cfg(target_os = "linux")]
fn worked(pid: i32) -> Option<Duration> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<_> = stat.rsplit_once(") ")?.1.split_whitespace().collect();
    let ticks = fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?;
    let second = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok().filter(|ticks| *ticks > 0)?;
    Some(Duration::from_millis(ticks * 1000 / second))
}
