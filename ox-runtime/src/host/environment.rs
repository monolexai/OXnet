use crate::tools::{self, hook_run::{self, End}};
use std::{
    collections::BTreeMap,
    env,
    ffi::OsStr,
    process::{Command, Stdio},
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex, MutexGuard},
    thread,
    time::Duration,
};

pub(crate) type Variables = BTreeMap<String, String>;

#[derive(Clone, Debug, Default)]
pub(crate) struct Said {
    terminal: Option<Arc<Variables>>,
    program: Option<Arc<Variables>>,
}

pub(crate) const PRINT: &str = "environment";
const MARK: &str = "OX_ENVIRONMENT=";
const LIMIT: Duration = Duration::from_secs(30);
const LOGIN: &[&str] = &["HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "SSH_AUTH_SOCK",
    "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS", "DISPLAY", "WAYLAND_DISPLAY"];

static CONVERSATIONS: Mutex<BTreeMap<String, Said>> = Mutex::new(BTreeMap::new());
static NEW_TERMINAL: Mutex<Option<(Option<String>, Arc<Variables>)>> = Mutex::new(None);
static ASKING: AtomicBool = AtomicBool::new(false);

fn held<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

pub(crate) fn ours(name: &str) -> bool {
    name.eq_ignore_ascii_case("PATH") || ["OX_", "OXV1_", "OXNET_"].iter().any(|ours| name.starts_with(ours))
}

fn passed(name: &str) -> bool {
    !ours(name) && !name.starts_with('=') && !["PWD", "OLDPWD", "_", "NIIA_SESSION_ID"].contains(&name)
}

pub(super) fn keep(conversation: &str, mut variables: Variables) {
    variables.retain(|name, _| passed(name));
    let a_terminal = cfg!(windows) || variables.contains_key("TERM") && variables.contains_key("SHLVL");
    let variables = Some(Arc::new(variables));
    let mut conversations = held(&CONVERSATIONS);
    let said = conversations.entry(conversation.to_owned()).or_default();
    if a_terminal {
        *said = Said { terminal: variables, program: None };
    } else {
        said.program = variables;
    }
}

fn said_in(conversation: Option<&str>) -> Said {
    conversation.and_then(|conversation| held(&CONVERSATIONS).get(conversation).cloned()).unwrap_or_default()
}

fn conversation() -> Option<String> {
    super::worker::current()?.conversation.clone()
}

pub(crate) fn said() -> Said {
    said_in(conversation().as_deref())
}

pub(crate) fn current() -> Option<Arc<Variables>> {
    of(conversation().as_deref())
}

pub(super) fn of(conversation: Option<&str>) -> Option<Arc<Variables>> {
    let said = said_in(conversation);
    let terminal = said.terminal.or_else(|| held(&NEW_TERMINAL).as_ref().map(|(_, variables)| variables.clone()));
    match (terminal, said.program) {
        (Some(terminal), Some(program)) => {
            let mut all = (*terminal).clone();
            all.extend(program.iter().map(|(name, value)| (name.clone(), value.clone())));
            Some(Arc::new(all))
        }
        (terminal, program) => terminal.or(program),
    }
}

pub(super) fn new_search_path() -> Option<String> {
    held(&NEW_TERMINAL).as_ref()?.0.clone()
}

pub(super) fn ask_without_a_terminal(conversation: &str) {
    if said_in(Some(conversation)).terminal.is_none() {
        ask_a_new_terminal();
    }
}

pub(super) fn ask_a_new_terminal() {
    if ASKING.swap(true, Ordering::SeqCst) {
        return;
    }
    let asked = thread::Builder::new().name("ox-new-terminal".into()).spawn(|| {
        if let Some(mut variables) = a_new_terminal() {
            let path = variables.iter().find(|(name, _)| name.eq_ignore_ascii_case("PATH")).map(|(_, value)| value.clone());
            variables.retain(|name, _| passed(name));
            *held(&NEW_TERMINAL) = Some((path, Arc::new(variables)));
        }
        ASKING.store(false, Ordering::SeqCst);
    });
    if asked.is_err() {
        ASKING.store(false, Ordering::SeqCst);
    }
}

fn a_new_terminal() -> Option<Variables> {
    if cfg!(windows) {
        return ox_native::new_terminal();
    }
    let account = ox_native::account();
    let mut shells = vec![env::var_os("SHELL"), account.as_ref().map(|account| account.shell.clone()), Some("/bin/bash".into())];
    shells.dedup();
    for shell in shells.into_iter().flatten() {
        match answer(&shell, account.as_ref()) {
            Err(End::TimedOut) => return None,
            Err(_) => {}
            variables => return variables.ok(),
        }
    }
    None
}

fn answer(shell: &OsStr, account: Option<&ox_native::Account>) -> Result<Variables, End> {
    let own = env::current_exe().unwrap_or_default().to_string_lossy().replace('\'', r"'\''");
    let mut command = Command::new(shell);
    if env::var_os("SHLVL").is_some() {
        command.env_clear().envs(LOGIN.iter().filter_map(|name| Some((name, env::var_os(name)?))));
    }
    tools::remove_own_keys(&mut command);
    command.envs(account.iter().flat_map(|account| ["USER", "LOGNAME"].map(|name| (name, &account.name))));
    command.args(["-lic", &format!("'{own}' {PRINT}")])
        .env("SHELL", shell).env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin").current_dir(ox_native::home().unwrap_or("/".into()))
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let ended = hook_run::start(command, Vec::new()).map_err(|error| End::NotStarted(error.to_string()))?.finish(LIMIT, None);
    let line = ended.stdout.lines().rev().find_map(|line| line.strip_prefix(MARK));
    line.and_then(|line| serde_json::from_str(line).ok()).ok_or(ended.end)
}

pub(crate) fn line() -> String {
    let all: Variables = env::vars_os().filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?))).collect();
    format!("\n{MARK}{}\n", serde_json::json!(all))
}
