use super::{hook_run::{self, End}, SessionEnv, ToolOutput, ToolStatus};
use crate::{access, execution_context::{self, CwdScope}, host::{limits::{self, Sandbox}, worker}, rewind};
use serde::{Deserialize, Serialize};
use std::{
    env, io,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

pub(crate) const FILE_TOOL: &str = "file-tool";
const LIMIT: Duration = Duration::from_secs(120);
const RULES: &str = concat!(
    include_str!("../../../vendor/codex/sandbox/seatbelt_base_policy.sbpl"),
    include_str!("../../../vendor/codex/sandbox/seatbelt_read_only_platform_defaults.sbpl")
);
const READ_ONLY: &str = "Not executed: this conversation is read-only (OX_SANDBOX=read_only), so no file can be changed. The person can lift that by opening it with OX_SANDBOX=off.";

#[derive(Serialize, Deserialize)]
struct Call {
    name: String,
    arguments: String,
    cwd: PathBuf,
    images: bool,
}

#[derive(Serialize, Deserialize)]
struct Done {
    output: ToolOutput,
    written: Vec<rewind::Written>,
}

pub(super) fn current() -> Option<Sandbox> {
    Some(limits::current().sandbox).filter(|sandbox| *sandbox != Sandbox::Off)
}

fn quoted(path: &Path) -> Result<String, String> {
    let text = path.to_str().filter(|text| !text.chars().any(char::is_control))
        .ok_or_else(|| format!("the sandbox cannot name {}", path.display()))?;
    Ok(format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"")))
}

fn protected(cwd: &Path) -> Vec<PathBuf> {
    let home = ox_native::home().map(PathBuf::from);
    [".ox", ".git"].iter().map(|name| cwd.join(name))
        .chain(home.iter().flat_map(|home| [".ox", ".oxv1", ".monolex/runtime/loop"].map(|name| home.join(name))))
        .chain(["OX_HOME", "OX_AUTH_DIR"].into_iter().filter_map(env::var_os).map(PathBuf::from))
        .chain(crate::runtime_root().ok())
        .flat_map(|path| path.canonicalize().ok().into_iter().chain([path])).collect()
}

fn real(path: &Path) -> Result<PathBuf, String> {
    path.canonicalize().map_err(|error| format!("{}: {error}", path.display()))
}

fn enclosed(rules: &str) -> Result<Command, String> {
    if !cfg!(target_os = "macos") {
        return Err("OX_SANDBOX needs macOS".into());
    }
    let mut command = Command::new("/usr/bin/sandbox-exec");
    command.arg("-p").arg(format!("{RULES}\n{rules}"));
    Ok(command)
}

pub(super) fn command(program: &Path, cwd: &Path, sandbox: Sandbox) -> Result<Command, String> {
    let (program, cwd) = (real(program)?, real(cwd)?);
    let folder = quoted(&cwd)?;
    let mut rules = format!("(allow file-read* (subpath {folder}))\n(allow file-read* file-map-executable (literal {}))\n", quoted(&program)?);
    if sandbox == Sandbox::WorkspaceWrite {
        rules.push_str(&format!("(allow file-write* (subpath {folder}))\n"));
    }
    for path in protected(&cwd) {
        rules.push_str(&format!("(deny file-read-data file-write* (subpath {}))\n", quoted(&path)?));
        for above in path.ancestors().skip(1).take_while(|above| above.starts_with(&cwd) && *above != cwd) {
            rules.push_str(&format!("(deny file-write* (literal {}))\n", quoted(above)?));
        }
    }
    let mut command = enclosed(&rules)?;
    command.arg(program).current_dir(cwd).env_clear().env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin").env("LANG", "en_US.UTF-8");
    Ok(command)
}

pub(super) fn hook(program: &str, cwd: &Path) -> Result<Command, String> {
    if current().is_none() {
        return Ok(Command::new(program));
    }
    let whole = worker::context_stamp().and_then(|stamp| stamp.folder);
    let folder = quoted(&real(whole.as_deref().unwrap_or(cwd))?)?;
    let mut command = enclosed(&format!("(allow file-read* file-test-existence file-map-executable)
(deny file-read-data file-write* file-map-executable process-exec (subpath {folder}))\n"))?;
    command.arg(program);
    Ok(command)
}

pub(super) fn file_tool(sandbox: Sandbox, name: &str, arguments: &str) -> ToolOutput {
    let writes = matches!(name, "write" | "edit");
    if writes && sandbox == Sandbox::ReadOnly {
        return ToolOutput::denied(READ_ONLY);
    }
    run(sandbox, name, arguments, writes).unwrap_or_else(|error| ToolOutput::failed(format!("{name} failed: {error}")))
}

fn run(sandbox: Sandbox, name: &str, arguments: &str, writes: bool) -> Result<ToolOutput, String> {
    let words = |error: io::Error| error.to_string();
    let cwd = execution_context::current_dir().map_err(words)?;
    let mut command = command(&env::current_exe().map_err(words)?, &cwd, sandbox)?;
    command.arg(FILE_TOOL).envs(ox_native::home().map(|home| ("HOME", home)))
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let images = super::session_env().is_some_and(|session| session.model_accepts_images);
    let call = Call { name: name.to_owned(), arguments: arguments.to_owned(), cwd, images };
    let input = serde_json::to_vec(&call).map_err(|error| error.to_string())?;
    let stop = if writes { None } else { super::abort_flag() };
    let ended = hook_run::start(command, input).map_err(words)?.finish(LIMIT, stop.as_deref());
    match ended.end {
        End::Cancelled => return Ok(ToolOutput::with_status("Cancelled", ToolStatus::Cancelled)),
        End::TimedOut => return Ok(ToolOutput::with_status(format!("{name} took longer than {} s", LIMIT.as_secs()), ToolStatus::TimedOut)),
        _ => {}
    }
    let done: Done = serde_json::from_str(&ended.stdout)
        .map_err(|_| ended.stderr.lines().next().unwrap_or("its process gave no answer").to_owned())?;
    rewind::keep(done.written);
    Ok(done.output)
}

pub(crate) fn serve() -> Result<String, String> {
    let call: Call = serde_json::from_reader(io::stdin().lock()).map_err(|error| error.to_string())?;
    let _cwd = CwdScope::here(call.cwd).map_err(|error| error.to_string())?;
    access::stay_in_the_folder();
    let session = SessionEnv { model_accepts_images: call.images, ..SessionEnv::default() };
    let (output, written) = rewind::told(|| super::with_session_env(session, || super::exec_validated(&call.name, &call.arguments)));
    serde_json::to_string(&Done { output, written }).map_err(|error| error.to_string())
}
