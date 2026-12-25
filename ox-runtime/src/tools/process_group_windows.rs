use ox_native::Job;
use std::{io, process::{Child, Command, ExitStatus}, time::Duration};

pub(super) enum LeaderObservation {
    Running,
    ExitedAnchored,
}

pub(super) struct ProcessGroupHandshake;

impl ProcessGroupHandshake {
    pub(super) fn confirm(&mut self, _: Duration) -> io::Result<Option<()>> {
        Ok(None)
    }
}

pub(super) struct OwnedProcessGroup {
    job: Job,
    leader: ox_native::Watched,
}

impl OwnedProcessGroup {
    pub(super) fn configure(command: &mut Command) -> io::Result<ProcessGroupHandshake> {
        Job::prepare(command);
        Ok(ProcessGroupHandshake)
    }

    pub(super) fn configure_guarded(command: &mut Command) -> io::Result<ProcessGroupHandshake> {
        Self::configure(command)
    }

    pub(super) fn new(child: &Child) -> io::Result<Self> {
        let leader = ox_native::watch(child)?;
        Ok(Self { job: Job::adopt(child)?, leader })
    }

    pub(super) fn install_guardian(&mut self, _: Option<()>) -> io::Result<()> {
        Ok(())
    }

    pub(super) fn verify_identity(&self) -> io::Result<()> {
        Ok(())
    }

    pub(super) fn terminate(&mut self) -> io::Result<bool> {
        let present = self.present()?;
        self.job.end()?;
        Ok(present)
    }

    pub(super) fn present(&self) -> io::Result<bool> {
        Ok(self.job.running()? > 0)
    }

    pub(super) fn observe_leader(&self) -> io::Result<LeaderObservation> {
        Ok(if self.leader.exited()? { LeaderObservation::ExitedAnchored } else { LeaderObservation::Running })
    }

    pub(super) fn release(self) {
        let _ = self.job.release();
    }

    pub(super) fn verify_absent(&mut self, grace: Duration) -> io::Result<()> {
        super::group_verification::wait_absent(|| self.present(), grace)
    }

    pub(super) fn try_reap(&mut self, child: &mut Child) -> io::Result<Option<ExitStatus>> {
        child.try_wait()
    }
}
