use super::output_accumulator::OutputAccumulator;
use super::process_group::{LeaderObservation, OwnedProcessGroup};
use super::truncate::{format_size, DEFAULT_MAX_BYTES};
use super::{ToolOutput, ToolStatus};
use serde_json::Value;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MAX_TIMEOUT_MS: f64 = 2_147_483_647.0;
const MAX_TIMEOUT_SECONDS: f64 = MAX_TIMEOUT_MS / 1000.0;
const STOP_DRAIN_GRACE: Duration = Duration::from_secs(2);

fn test_process_guard()->bool {false}

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

fn resolve_timeout_ms(timeout: Option<f64>) -> Result<Option<f64>, String> {
    let Some(timeout) = timeout else {
        return Ok(None);
    };
    if !timeout.is_finite() || timeout <= 0.0 {
        return Err("Supply a finite timeout value in seconds.".into());
    }
    let timeout_ms = timeout * 1000.0;
    if timeout_ms > MAX_TIMEOUT_MS {
        return Err(format!(
            "Invalid timeout: maximum is {MAX_TIMEOUT_SECONDS} seconds"
        ));
    }
    Ok(Some(timeout_ms))
}

fn format_output(acc: &mut OutputAccumulator, empty: &str) -> std::io::Result<ToolOutput> {
    let snapshot = acc.snapshot(true)?;
    acc.close_temp_file();
    let truncation = &snapshot.truncation;
    let mut text = snapshot.content;
    if text.is_empty() {append_text(&mut text,empty)?;}
    if truncation.truncated && snapshot.full_output_path.is_some() {
        let start_line = truncation
            .total_lines
            .saturating_sub(truncation.output_lines)
            + 1;
        let end_line = truncation.total_lines;
        let path = snapshot.full_output_path.as_deref().unwrap_or("");
        if truncation.last_line_partial {
            let last = format_size(acc.last_line_bytes());
            let suffix=format!(
                "\n\n[Showing last {} of line {end_line} (line is {last}). Full output: {path}]",
                format_size(truncation.output_bytes)
            );
            append_text(&mut text,&suffix)?;
        } else if truncation.truncated_by == Some("lines") {
            let suffix=format!(
                "\n\n[Showing lines {start_line}-{end_line} of {}. Full output: {path}]",
                truncation.total_lines
            );
            append_text(&mut text,&suffix)?;
        } else {
            let suffix=format!(
                "\n\n[Showing lines {start_line}-{end_line} of {} ({} limit). Full output: {path}]",
                truncation.total_lines,
                format_size(DEFAULT_MAX_BYTES)
            );
            append_text(&mut text,&suffix)?;
        }
    }
    let mut display=snapshot.display_content;
    if snapshot.display_truncated {
        if let Some(display)=&mut display {
            let suffix=match snapshot.full_output_path.as_deref() {
                Some(path)=>format!("\n\n[Output truncated for display. Full output: {path}]"),
                None=>"\n\n[Output truncated for display.]".to_owned(),
            };
            append_text(display,&suffix)?;
        }
    }
    Ok(ToolOutput {text,display_output:display,..ToolOutput::default()})
}

fn append_text(text:&mut monolex_ai::InputText,suffix:&str)->std::io::Result<()> {
    let maximum=text.len().checked_add(suffix.len()).ok_or_else(||std::io::Error::other("tool output length overflow"))?;
    text.try_append(suffix,maximum).map_err(std::io::Error::other)
}

fn append_status(mut out:ToolOutput,status:&str)->std::io::Result<ToolOutput> {
    let suffix=if out.text.is_empty(){status.to_owned()}else{format!("\n\n{status}")};
    append_text(&mut out.text,&suffix)?;
    if let Some(display)=&mut out.display_output {append_text(display,&suffix)?;}
    Ok(out)
}

fn output_failure(error:std::io::Error,status:ToolStatus,acc:&OutputAccumulator,exit_code:Option<i32>)->ToolOutput {
    let mut out=ToolOutput::with_status(format!("Output assembly failed: {error}. Command was executed; do not repeat the command to recover its output."),status);
    out.exit_code=exit_code;out.artifacts=acc.artifact().into_iter().collect();out
}

fn pump(
    acc: Arc<Mutex<OutputAccumulator>>,
    mut r: impl Read + AsRawFd,
    on_chunk: Option<&(dyn Fn(&str) + Send + Sync)>,
    drain_deadline: Arc<Mutex<Option<Instant>>>,
    publication: &Mutex<()>,
) -> std::io::Result<()> {
    let fd=r.as_raw_fd();
    let flags=unsafe { libc::fcntl(fd,libc::F_GETFL) };
    if flags<0 || unsafe { libc::fcntl(fd,libc::F_SETFL,flags|libc::O_NONBLOCK) }<0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut buf = [0u8; 8192];
    loop {
        let expired=drain_deadline.lock().unwrap_or_else(|e|e.into_inner()).is_some_and(|until|Instant::now()>=until);
        match r.read(&mut buf) {
            Ok(0) => break,
            Ok(_) | Err(_) if expired => return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,"tool output pipe did not close after stop")),
            Ok(n) => {
                let _publication=publication.lock().map_err(|_|std::io::Error::other("output publication poisoned"))?;
                if drain_deadline.lock().unwrap_or_else(|e|e.into_inner()).is_some_and(|until|Instant::now()>=until) {
                    return Err(std::io::Error::new(std::io::ErrorKind::TimedOut,"tool output pipe did not close after stop"));
                }
                let mut a = acc
                    .lock()
                    .map_err(|_| std::io::Error::other("output accumulator poisoned"))?;
                let text = a.append(&buf[..n]);
                drop(a);
                if let Some(callback)=on_chunk {
                    if !text.display().is_empty() {callback(text.display());}
                }
            }
            Err(e) if e.kind()==std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
            Err(e) if e.kind()==std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub(super) fn run_shell(
    program: &str,
    args: &[String],
    timeout_secs: Option<f64>,
    temp_prefix: &str,
    fail_spawn: &str,
    shell_name: &str,
) -> ToolOutput {
    run_shell_chunked(
        program,
        args,
        timeout_secs,
        temp_prefix,
        fail_spawn,
        shell_name,
        None,
    )
}

pub(crate) fn run_shell_chunked(
    program: &str,
    args: &[String],
    timeout_secs: Option<f64>,
    temp_prefix: &str,
    fail_spawn: &str,
    shell_name: &str,
    on_chunk: Option<&(dyn Fn(&str) + Send + Sync)>,
) -> ToolOutput {
    let timeout_ms = match resolve_timeout_ms(timeout_secs) {
        Ok(t) => t,
        Err(e) => return ToolOutput::failed(e),
    };
    let cwd = match crate::execution_context::current_dir() {
        Ok(p) if p.exists() => p,
        Ok(p) => {
            return ToolOutput::failed(format!(
                "Working directory does not exist: {}\nCannot execute {shell_name} commands.",
                p.display()
            ))
        }
        Err(e) => return ToolOutput::failed(format!("{fail_spawn}: {e}")),
    };
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(&cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let guarded=crate::host::worker::process_profile() || test_process_guard();
    let mut handshake=match if guarded {
        OwnedProcessGroup::configure_guarded(&mut cmd)
    } else {
        OwnedProcessGroup::configure(&mut cmd)
    } {
        Ok(handshake)=>handshake,
        Err(error)=>return ToolOutput::failed(format!("{fail_spawn}: {error}")),
    };
    super::configure_external_child_env(&mut cmd);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return ToolOutput::failed(format!("{fail_spawn}: {e}")),
    };
    let mut group = match OwnedProcessGroup::new(&child) {
        Ok(group) => group,
        Err(error) => {
            let stop=child.kill();
            let deadline=Instant::now()+STOP_DRAIN_GRACE;
            let reap=loop {
                match child.try_wait() {
                    Ok(Some(_))=>break Ok(()),
                    Ok(None) if Instant::now()<deadline=>thread::sleep(Duration::from_millis(5)),
                    Ok(None)=>break Err(std::io::Error::new(std::io::ErrorKind::TimedOut,"leader reap deadline")),
                    Err(error)=>break Err(error),
                }
            };
            return ToolOutput::with_status(
                format!("{fail_spawn}: process-group adoption failed: {error}; leader stop={stop:?}; reap={reap:?}"),
                ToolStatus::Uncertain,
            );
        }
    };
    let setup_error=match handshake.confirm(STOP_DRAIN_GRACE) {
        Ok(guardian)=>group.install_guardian(guardian).err()
            .or_else(||group.verify_identity().err()),
        Err(error)=>Some(error),
    };
    if let Some(identity_error)=setup_error {
        let group_stop=group.terminate();
        let leader_stop=child.kill();
        let deadline=Instant::now()+STOP_DRAIN_GRACE;
        let reap=loop {
            match group.try_reap(&mut child) {
                Ok(Some(_))=>break Ok(()),
                Ok(None) if Instant::now()<deadline=>thread::sleep(Duration::from_millis(5)),
                Ok(None)=>break Err(std::io::Error::new(std::io::ErrorKind::TimedOut,"leader reap deadline")),
                Err(error)=>break Err(error),
            }
        };
        let absence=if reap.is_ok(){group.verify_absent(STOP_DRAIN_GRACE)}else{Err(std::io::Error::other("absence unverified because leader was not reaped"))};
        return ToolOutput::with_status(
            format!("{fail_spawn}: process-group identity failed: {identity_error}; group stop={group_stop:?}; leader stop={leader_stop:?}; reap={reap:?}; absence={absence:?}"),
            ToolStatus::Uncertain,
        );
    }
    let acc = Arc::new(Mutex::new(OutputAccumulator::new(temp_prefix)));
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let start = Instant::now();
    let mut timed_out = false;
    let deadline = timeout_ms.map(|ms| Duration::from_millis(ms.max(1.0) as u64));
    let mut aborted = false;
    let mut bash_only = false;
    let mut leader_status: Option<ExitStatus> = None;
    let mut wait_error = None;
    let mut reap_error = None;
    let mut kill_error = None;
    let mut verify_error = None;
    let mut pump_error = None;
    let mut pump_panic: Option<Box<dyn std::any::Any + Send>> = None;
    let mut group_was_present = false;
    let mut group_cleanup_needed = true;
    let mut leader_exit_anchored = false;
    let drain_deadline = Arc::new(Mutex::new(None));
    let pump_failed = Arc::new(AtomicBool::new(false));
    let publication=Mutex::new(());
    thread::scope(|scope| {
        let mut pumps = Vec::new();
        let acc_out = acc.clone();
        let acc_err = acc.clone();
        if let Some(s) = stdout {
            let drain = drain_deadline.clone();
            let failed = pump_failed.clone();
            let publication=&publication;
            let spawn = thread::Builder::new().name("ox-tool-stdout".into()).spawn_scoped(scope, move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pump(acc_out, s, on_chunk, drain, publication)
                }));
                if !matches!(&result, Ok(Ok(()))) {
                    failed.store(true, Ordering::Release);
                }
                result
            });
            match spawn {
                Ok(handle) => pumps.push(handle),
                Err(error) => {
                    pump_error = Some(format!("stdout reader spawn failed: {error}"));
                    pump_failed.store(true, Ordering::Release);
                }
            }
        }
        if let Some(s) = stderr {
            let drain = drain_deadline.clone();
            let failed = pump_failed.clone();
            let publication=&publication;
            let spawn = thread::Builder::new().name("ox-tool-stderr".into()).spawn_scoped(scope, move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pump(acc_err, s, on_chunk, drain, publication)
                }));
                if !matches!(&result, Ok(Ok(()))) {
                    failed.store(true, Ordering::Release);
                }
                result
            });
            match spawn {
                Ok(handle) => pumps.push(handle),
                Err(error) => {
                    if pump_error.is_none() {
                        pump_error = Some(format!("stderr reader spawn failed: {error}"));
                    }
                    pump_failed.store(true, Ordering::Release);
                }
            }
        }
        loop {
            match group.observe_leader() {
                Ok(LeaderObservation::ExitedAnchored) => {
                    leader_exit_anchored = true;
                    match group.has_other_members() {
                        Ok(Some(has_other)) => {
                            group_was_present = has_other;
                            group_cleanup_needed = has_other || group.has_guardian();
                        }
                        Ok(None) => {
                            group_cleanup_needed = group.has_guardian();
                        }
                        Err(error) => {
                            wait_error = Some(format!(
                                "tool process-group membership observation failed: {error}"
                            ));
                            group_cleanup_needed = true;
                        }
                    }
                    break;
                }
                Ok(LeaderObservation::Running) => {}
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    wait_error = Some(format!("{fail_spawn}: waitid failed: {error}"));
                    break;
                }
            }
            if deadline.map(|d| start.elapsed() >= d).unwrap_or(false) {
                timed_out = true;
                break;
            }
            if super::abort_requested() || super::bash_abort_requested() {
                bash_only = super::bash_abort_requested() && !super::abort_requested();
                aborted = true;
                break;
            }
            if pump_failed.load(Ordering::Acquire) {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }

        if group_cleanup_needed {
            match group.terminate() {
                Ok(was_present) if !leader_exit_anchored => group_was_present = was_present,
                Ok(_) => {}
                Err(error) => kill_error = Some(error),
            }
        }
        *drain_deadline
            .lock()
            .unwrap_or_else(|error| error.into_inner()) =
            Some(Instant::now() + STOP_DRAIN_GRACE);

        if leader_status.is_none() && kill_error.is_none() {
            let reap_deadline = Instant::now() + STOP_DRAIN_GRACE;
            loop {
                match group.try_reap(&mut child) {
                    Ok(Some(status)) => {
                        leader_status = Some(status);
                        break;
                    }
                    Ok(None) if Instant::now() < reap_deadline => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Ok(None) => {
                        reap_error = Some("tool stop was not confirmed before deadline".into());
                        break;
                    }
                    Err(error) => {
                        reap_error = Some(format!("{fail_spawn}: {error}"));
                        break;
                    }
                }
            }
        }
        if leader_status.is_some() {
            verify_error = group.verify_absent(STOP_DRAIN_GRACE).err();
        }
        for handle in pumps {
            match handle.join() {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => {
                    if pump_error.is_none() {
                        pump_error = Some(format!("output read failed: {error}"));
                    }
                }
                Ok(Err(payload)) | Err(payload) => {
                    if pump_panic.is_none() {
                        pump_panic = Some(payload);
                    }
                }
            }
        }
    });

    if bash_only {
        super::clear_bash_abort();
    }
    let uncertain = |note: &str| {
        let mut acc = acc.lock().unwrap_or_else(|e| e.into_inner());
        acc.finish();
        match format_output(&mut acc, "(no output)").and_then(|text| append_status(text, note)) {
            Ok(mut out) => {out.status = ToolStatus::Uncertain; out.exit_code = None; out},
            Err(_) => ToolOutput::with_status(note.to_owned(), ToolStatus::Uncertain),
        }
    };
    if let Some(payload) = pump_panic {
        std::panic::resume_unwind(payload);
    }
    if let Some(error) = kill_error {
        return uncertain(&format!("{fail_spawn}: process-group termination failed: {error}"));
    }
    if let Some(error) = verify_error {
        return uncertain(&format!("tool process group stop verification failed: {error}"));
    }
    if let Some(error) = reap_error.or(wait_error) {
        return uncertain(&error);
    }
    if let Some(error) = pump_error {
        return uncertain(&format!("{error}; captured output is partial"));
    }
    let Some(status) = leader_status else {
        return uncertain("tool leader status unavailable after process-group cleanup");
    };
    if group_was_present && !aborted && !timed_out {
        return uncertain("tool process group outlived its leader and was terminated before return");
    }
    if aborted {
        let mut acc = acc.lock().unwrap_or_else(|e| e.into_inner());
        acc.finish();
        let text = format_output(&mut acc, "")
            .and_then(|text|append_status(text,"Command aborted"));
        return match text {Ok(mut out)=>{out.status=ToolStatus::Cancelled;out},Err(error)=>output_failure(error,ToolStatus::Cancelled,&acc,status.code())};
    }
    let mut acc = acc.lock().unwrap_or_else(|e| e.into_inner());
    acc.finish();
    if timed_out {
        let text = format_output(&mut acc, "")
            .and_then(|text|append_status(text,&format!("Command timed out after {} seconds",timeout_secs.unwrap_or(0.0))));
        return match text {Ok(mut out)=>{out.status=ToolStatus::TimedOut;out},Err(error)=>output_failure(error,ToolStatus::TimedOut,&acc,status.code())};
    }
    let empty = "(no output)";
    let mut out = match format_output(&mut acc, empty)
    {Ok(out)=>out,Err(error)=>return output_failure(error,ToolStatus::Failed,&acc,status.code())};
    if acc.persistence_failed() {
        let mut out=match append_status(out,"Output persistence failed; command was executed. Do not repeat the command to recover its output.") {Ok(out)=>out,Err(error)=>return output_failure(error,ToolStatus::Failed,&acc,status.code())};
        out.status=ToolStatus::Failed;
        out.exit_code=status.code();return out;
    }
    if !status.success() {
        let code = status
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| status.to_string());
        let mut out=match append_status(out,&format!("Command exited with code {code}")) {Ok(out)=>out,Err(error)=>return output_failure(error,ToolStatus::Failed,&acc,status.code())};
        out.status=ToolStatus::Failed;
        out.exit_code = status.code();
        out.artifacts=acc.artifact().into_iter().collect();
        return out;
    }
    out.exit_code = status.code();
    out.artifacts=acc.artifact().into_iter().collect();
    out
}

pub fn execute(raw: &str) -> ToolOutput {
    execute_chunked(raw, None)
}

pub(crate) fn execute_chunked(
    raw: &str,
    on_chunk: Option<&(dyn Fn(&str) + Send + Sync)>,
) -> ToolOutput {
    let v = args_json(raw);
    let Some(command) = v
        .get("command")
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("bash failed: command required");
    };
    let timeout_secs = v.get("timeout").and_then(|x| x.as_f64());
    if v.get("timeout")
        .is_some_and(|v| !v.is_null() && v.as_f64().is_none())
    {
        return ToolOutput::failed("Supply the timeout as a number in seconds.");
    }
    run_shell_chunked(
        "/bin/bash",
        &["-c".into(), command.into()],
        timeout_secs,
        "ox-bash",
        "bash failed",
        "bash",
        on_chunk,
    )
}
