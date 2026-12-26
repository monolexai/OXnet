use super::{actor::Actor, remote_startup::{RemoteStartup, RemoteStartupOptions}};
use crate::Error;
use ox_host_wire::{remote::EndpointRef, remote_broker::OriginalOperationRef};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Helper {
    socket: PathBuf,
    child: Option<Child>,
    next: Instant,
}
impl Helper {
    fn step(&mut self) {
        if let Some(child) = self.child.as_mut() {
            if matches!(child.try_wait(), Ok(None)) {
                return;
            }
            self.child = None;
            self.next = Instant::now() + Duration::from_secs(30);
        }
        if Instant::now() < self.next {
            return;
        }
        self.next = Instant::now() + Duration::from_secs(30);
        let Some(program) = program() else { return };
        let mut command = Command::new(program);
        command
            .args(["ox-remote", "links", "--socket"])
            .arg(&self.socket)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        self.child = ox_native::quiet(&mut command).spawn().ok();
    }
}
impl Drop for Helper {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
pub(super) fn program() -> Option<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let home = ox_native::home().map(|home| Path::new(&home).join(".openclis/bin"));
    std::env::split_paths(&path)
        .chain(home)
        .map(|folder| folder.join(format!("monosystem{}", std::env::consts::EXE_SUFFIX)))
        .find(|program| program.is_file())
}

pub(super) struct RemoteLinks {
    opener: Option<RemoteStartup>,
    live: Vec<RemoteStartup>,
    helper: Option<Helper>,
}
impl RemoteLinks {
    pub(super) fn new(opener: Option<RemoteStartup>, socket: Option<PathBuf>) -> Self {
        Self {
            opener,
            live: Vec::new(),
            helper: socket.map(|socket| Helper { socket, child: None, next: Instant::now() }),
        }
    }
    pub(super) fn opener(&self) -> Option<&RemoteStartup> {
        self.opener.as_ref()
    }
    pub(super) fn opener_mut(&mut self) -> Option<&mut RemoteStartup> {
        self.opener.as_mut()
    }
    fn all(&self) -> impl Iterator<Item = &RemoteStartup> {
        self.live.iter().chain(&self.opener)
    }
    fn all_mut(&mut self) -> impl Iterator<Item = &mut RemoteStartup> {
        self.live.iter_mut().chain(&mut self.opener)
    }
    pub(super) fn poll_fds(&self) -> impl Iterator<Item = ox_native::pollfd> + '_ {
        self.all().filter_map(RemoteStartup::poll_fd)
    }
    pub(super) fn close(&mut self, actor: &Actor) {
        self.helper = None;
        for link in self.all_mut() {
            link.close(actor);
        }
    }
    pub(super) fn step(&mut self, actor: &Actor) {
        for link in self.all_mut() {
            link.step(actor);
        }
        let (ended, live) = std::mem::take(&mut self.live).into_iter().partition(RemoteStartup::retired);
        self.live = live;
        for link in ended {
            if let Some(opener) = self.opener.as_mut() {
                opener.absorb(link);
            }
        }
        if let Some(helper) = self.helper.as_mut() {
            helper.step();
        }
    }
    pub(super) fn open(&mut self, actor: &Actor, options: RemoteStartupOptions, request_id: &str) {
        if self.opener.as_ref().is_some_and(|opener| opener.serves(&options.intent.expected_stable_identity)) {
            return;
        }
        for link in self.all_mut() {
            link.close(actor);
        }
        self.live.extend(self.opener.replace(RemoteStartup::fresh(actor, options, request_id)));
    }
    pub(super) fn renew(&mut self, actor: &Actor, request_id: &str) -> Result<(), Error> {
        let opener = self.opener.as_mut().ok_or_else(|| Error::Deny("native remote startup absent".into()))?;
        if opener.linked() {
            if let Some(next) = opener.next(actor, request_id) {
                self.live.push(std::mem::replace(opener, next));
            }
            return Ok(());
        }
        opener.renew(actor, request_id)
    }
    pub(super) fn close_link(&mut self, actor: &Actor, peer: &str) {
        for link in self.all_mut() {
            if link.peer().is_some_and(|endpoint| endpoint.endpoint_id == peer) {
                link.close(actor);
            }
        }
    }
    pub(super) fn request_original_query(&mut self, actor: &Actor, original: OriginalOperationRef) -> Result<String, Error> {
        let target = original.original_target.endpoint_id.clone();
        let named = |link: &RemoteStartup| link.peer().is_some_and(|peer: &EndpointRef| peer.endpoint_id == target);
        let link = match self.live.iter_mut().find(|link| named(link)) {
            Some(link) => Some(link),
            None => self.opener.as_mut(),
        };
        link.ok_or_else(|| Error::Deny("native remote startup absent".into()))?.request_original_query(actor, original)
    }
    pub(super) fn take_original_query(&mut self, request_id: &str) -> Option<ox_host_wire::remote_broker::BrokerToHost> {
        self.all_mut().find_map(|link| link.take_original_query(request_id))
    }
    pub(super) fn observation(&self) -> Option<serde_json::Value> {
        let mut state = self.opener.as_ref()?.observation();
        state["links"] = self.all().filter_map(|link| link.peer()).map(|peer| peer.endpoint_id.clone()).collect();
        Some(state)
    }
}
