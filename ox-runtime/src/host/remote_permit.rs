use crate::Error;
use ox_host_wire::remote_broker::{BrokerBootstrap, ChannelReady, ChannelRef, ClockSample};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard, TryLockError,
};

fn denied(reason: &str) -> Error {
    Error::Custody(format!("remote channel permit: {reason}"))
}

struct State {
    admitted: bool,
    revoked: bool,
    channel: Option<ChannelRef>,
    active: Option<Arc<ChannelReady>>,
    pair: Option<Arc<crate::journal::remote::pair::CurrentPairAdmission>>,
}
struct Inner {
    bootstrap: BrokerBootstrap,
    closing: AtomicBool,
    commit: Mutex<State>,
}

#[derive(Clone)]
pub(crate) struct ChannelGate(Arc<Inner>);

pub(crate) struct CheckedChannel {
    ready: ChannelReady,
    pair: Option<Arc<crate::journal::remote::pair::CurrentPairAdmission>>,
}

#[derive(Clone)]
pub(crate) struct ChannelPermit {
    gate: ChannelGate,
    ready: Arc<ChannelReady>,
    pair: Option<Arc<crate::journal::remote::pair::CurrentPairAdmission>>,
}
impl CheckedChannel {
    pub(super) fn from_pair(opened: super::remote_pair::NativePairOpened,
        current: crate::journal::remote::pair::CurrentPairAdmission,
        startup: &super::remote_ingress::StartupAuthority) -> Result<Self, Error> {
        let ready = opened.checked(&current, startup)?;
        Ok(Self { ready, pair: Some(Arc::new(current)) })
    }
}
impl std::fmt::Debug for ChannelPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelPermit")
            .field("bootstrap_id", &self.gate.0.bootstrap.bootstrap_id)
            .field("channel", &self.ready.channel)
            .finish_non_exhaustive()
    }
}

pub(crate) struct CommitGuard<'a> {
    _held: MutexGuard<'a, State>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CloseProgress {
    Pending,
    Revoked { channel: Option<ChannelRef> },
}

impl ChannelGate {
    pub(crate) fn new(bootstrap: BrokerBootstrap) -> Result<Self, Error> {
        bootstrap
            .validate()
            .map_err(|_| denied("invalid native bootstrap"))?;
        Ok(Self(Arc::new(Inner {
            bootstrap,
            closing: AtomicBool::new(false),
            commit: Mutex::new(State {
                admitted: false,
                revoked: false,
                channel: None,
                active: None,
                pair: None,
            }),
        })))
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, Error> {
        if !self.accepting() {
            return Err(denied("generation is closing"));
        }
        self.0
            .commit
            .lock()
            .map_err(|_| denied("commit gate poisoned"))
    }
    pub(crate) fn accepting(&self) -> bool {
        !self.0.closing.load(Ordering::Acquire)
    }
    fn live(&self, state: &State) -> Result<(), Error> {
        if self.0.closing.load(Ordering::Acquire) || state.revoked {
            return Err(denied("generation is closing or revoked"));
        }
        Ok(())
    }
    fn native_sample(&self) -> Result<ClockSample, Error> {
        let bootstrap = &self.0.bootstrap;
        if bootstrap.host_process.pid != std::process::id() {
            return Err(denied("bootstrap belongs to another native Host"));
        }
        for process in [&bootstrap.host_process, &bootstrap.broker_process] {
            let birth = super::process_identity::sample(process.pid)
                .map_err(|_| denied("native process birth unavailable"))?;
            if birth != process.start_identity {
                return Err(denied("native process incarnation changed"));
            }
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let namespace =
                std::fs::metadata(format!("/proc/{}/ns/time", bootstrap.broker_process.pid))?;
            let identity = format!("linux-time-ns:{}:{}", namespace.dev(), namespace.ino());
            if bootstrap.clock_domain.namespace_identity.as_deref() != Some(identity.as_str()) {
                return Err(denied("native helper clock namespace changed"));
            }
        }
        let sample = crate::continuous_clock::broker_sample()?;
        sample
            .validate()
            .map_err(|_| denied("native clock sample invalid"))?;
        if sample.domain != bootstrap.clock_domain {
            return Err(denied("native Host clock domain changed"));
        }
        Ok(sample)
    }

    pub(crate) fn admit(&self, checked: CheckedChannel) -> Result<ChannelPermit, Error> {
        checked
            .ready
            .validate_for(&self.0.bootstrap)
            .map_err(|_| denied("channel bootstrap or binding mismatch"))?;
        let mut state = self.lock()?;
        self.live(&state)?;
        if let (true, Some(ready)) = (state.admitted, state.active.clone()) {
            return Ok(ChannelPermit {
                gate: self.clone(),
                ready,
                pair: state.pair.clone(),
            });
        }
        checked
            .ready
            .lease
            .validate_at(&self.native_sample()?)
            .map_err(|_| denied("channel lease expired"))?;
        let ready = Arc::new(checked.ready);
        state.channel = Some(ready.channel.clone());
        state.active = Some(ready.clone());
        state.pair = checked.pair.clone();
        state.admitted = true;
        Ok(ChannelPermit {
            gate: self.clone(),
            ready,
            pair: checked.pair,
        })
    }

    pub(crate) fn validate_startup_after_lock(&self) -> Result<(), Error> {
        let state = self.lock()?;
        self.live(&state)?;
        self.native_sample()?;
        Ok(())
    }
    pub(crate) fn startup_commit_guard(&self) -> Result<CommitGuard<'_>, Error> {
        let state = self.lock()?;
        self.live(&state)?;
        self.native_sample()?;
        Ok(CommitGuard { _held: state })
    }

    pub(crate) fn begin_close(&self) {
        self.0.closing.store(true, Ordering::Release);
    }
    pub(crate) fn try_finalize_close(&self) -> Result<CloseProgress, Error> {
        if !self.0.closing.load(Ordering::Acquire) {
            return Err(denied("close has not begun"));
        }
        let mut state = match self.0.commit.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Ok(CloseProgress::Pending),
            Err(TryLockError::Poisoned(_)) => return Err(denied("commit gate poisoned")),
        };
        state.revoked = true;
        state.active = None;
        Ok(CloseProgress::Revoked {
            channel: state.channel.clone(),
        })
    }

}

impl ChannelPermit {
    pub(crate) fn require_current_pair_use(&self, db: &rusqlite::Connection) -> Result<(), Error> {
        match &self.pair {
            Some(pair) => crate::journal::remote::pair::require_current_pair_use(db, pair),
            None => Err(denied("channel lacks canonical pair admission")),
        }
    }
    pub(crate) fn ready(&self) -> &ChannelReady {
        &self.ready
    }
    pub(crate) fn bootstrap(&self) -> &BrokerBootstrap {
        &self.gate.0.bootstrap
    }
    pub(crate) fn accepting(&self) -> bool {
        self.gate.accepting()
    }
    fn live(&self, state: &State) -> Result<(), Error> {
        self.gate.live(state)?;
        if !state
            .active
            .as_ref()
            .is_some_and(|ready| Arc::ptr_eq(ready, &self.ready))
        {
            return Err(denied("queued channel generation is stale"));
        }
        self.gate.native_sample().map(|_| ())
    }
    pub(crate) fn validate_after_lock(&self) -> Result<(), Error> {
        let state = self.gate.lock()?;
        self.live(&state)
    }
    pub(crate) fn commit_guard(&self) -> Result<CommitGuard<'_>, Error> {
        let state = self.gate.lock()?;
        self.live(&state)?;
        Ok(CommitGuard { _held: state })
    }
}

