use ox_native::Job;
use std::{
    io::{self, Read, Write},
    path::Path,
    process::{Child, ChildStderr, ChildStdout, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

const KEPT: usize = 16 * 1024 * 1024;

pub(crate) enum End {
    Exited(Option<i32>),
    TimedOut,
    Cancelled,
    NotStarted(String),
}

pub(crate) struct Ended {
    pub end: End,
    pub stdout: String,
    pub stderr: String,
}

impl Ended {
    pub(crate) fn without_output(end: End) -> Self {
        Self { end, stdout: String::new(), stderr: String::new() }
    }
}

pub(crate) struct Running {
    child: Child,
    job: Job,
    stdout: ChildStdout,
    stderr: ChildStderr,
}

#[cfg(unix)]
fn shell(command: &str, _powershell: bool) -> Result<(String, Vec<String>), String> {
    Ok(("/bin/sh".into(), vec!["-c".into(), command.into()]))
}

#[cfg(windows)]
fn shell(command: &str, powershell: bool) -> Result<(String, Vec<String>), String> {
    match super::bash::shell() {
        Ok(bash) if !powershell => Ok((bash, vec!["-c".into(), command.into()])),
        _ => super::powershell::line(command),
    }
}

pub(crate) fn command(command: &str, args: Option<&[String]>, powershell: bool, cwd: &Path) -> Result<Command, String> {
    let folder = cwd.to_string_lossy();
    let filled = |text: &str| text.replace("${CLAUDE_PROJECT_DIR}", &folder);
    let (program, args) = match args {
        Some(args) => (filled(command), args.iter().map(|arg| filled(arg)).collect()),
        None => shell(command, powershell)?,
    };
    let mut command = super::sandbox::hook(&program, cwd)?;
    command.args(args).current_dir(cwd).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    super::configure_external_child_env(&mut command);
    command.env("CLAUDE_PROJECT_DIR", cwd);
    Ok(command)
}

pub(crate) fn start(mut command: Command, input: Vec<u8>) -> io::Result<Running> {
    Job::prepare(&mut command);
    let mut child = command.spawn()?;
    let mut stdin = child.stdin.take().expect("hook input pipe");
    let stdout = child.stdout.take().expect("hook output pipe");
    let stderr = child.stderr.take().expect("hook error pipe");
    let ready = Job::adopt(&child).and_then(|job| {
        ox_native::unblock(&stdout)?;
        ox_native::unblock(&stderr)?;
        Ok(job)
    });
    let job = match ready {
        Ok(job) => job,
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
    };
    let _ = thread::Builder::new().name("ox-hook-input".into()).spawn(move || {
        let _ = stdin.write_all(&input);
    });
    Ok(Running { child, job, stdout, stderr })
}

fn read(pipe: &mut (impl Read + ox_native::Pipe), kept: &mut Vec<u8>) {
    let mut bytes = [0u8; 65536];
    for _ in 0..64 {
        match ox_native::read_now(pipe, &mut bytes) {
            Ok(0) => return,
            Ok(n) if kept.len() < KEPT => kept.extend_from_slice(&bytes[..n]),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

fn leave(mut pipe: impl Read + ox_native::Pipe) {
    match ox_native::read_now(&mut pipe, &mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() != io::ErrorKind::WouldBlock => {}
        _ => ox_native::read_on(pipe),
    }
}

impl Running {
    pub(crate) fn finish(mut self, limit: Duration, stop: Option<&AtomicBool>) -> Ended {
        let started = Instant::now();
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        let end = loop {
            let status = self.child.try_wait();
            read(&mut self.stdout, &mut stdout);
            read(&mut self.stderr, &mut stderr);
            match status {
                Ok(Some(status)) => break End::Exited(status.code()),
                Ok(None) => {}
                Err(_) => break End::Exited(None),
            }
            if stop.is_some_and(|stop| stop.load(Ordering::SeqCst)) {
                self.end();
                break End::Cancelled;
            }
            if started.elapsed() >= limit {
                self.end();
                break End::TimedOut;
            }
            thread::sleep(Duration::from_millis(5));
        };
        let _ = self.job.release();
        if matches!(end, End::Exited(_)) {
            leave(self.stdout);
            leave(self.stderr);
        }
        Ended {
            end,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        }
    }

    fn end(&mut self) {
        let _ = self.job.end();
        let until = Instant::now() + Duration::from_secs(2);
        while Instant::now() < until && matches!(self.child.try_wait(), Ok(None)) {
            thread::sleep(Duration::from_millis(5));
        }
    }
}
