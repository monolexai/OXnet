use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Manager {
    #[default]
    Launchd,
    SystemdUser,
}
impl Manager {
    pub(super) fn legacy(&self) -> bool { *self == Self::Launchd }
    pub(super) fn current() -> Result<Self> {
        if cfg!(target_os = "macos") { Ok(Self::Launchd) }
        else if cfg!(target_os = "linux") { Ok(Self::SystemdUser) }
        else { Err(err("native resident service requires macOS launchd or Linux systemd user ownership")) }
    }
    pub(super) fn scope(self) -> &'static str {
        match self { Self::Launchd => "macos_user_login", Self::SystemdUser => "linux_systemd_user" }
    }
    pub(super) fn directory(self, home: &Path) -> PathBuf {
        match self { Self::Launchd => home.join("Library/LaunchAgents"), Self::SystemdUser => home.join(".config/systemd/user") }
    }
    pub(super) fn definition(self, home: &Path, label: &str) -> PathBuf {
        self.directory(home).join(format!("{label}.{}", if self == Self::Launchd { "plist" } else { "service" }))
    }
}

fn unit_name(m: &Manifest) -> String { format!("{}.service", m.label) }

fn quoted(value: &str) -> Result<String> {
    if value.chars().any(char::is_control) { return Err(err("service unit field contains a control character")); }
    Ok(format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\"").replace('%', "%%")))
}
fn literal_path(path:&Path)->Result<String> {
    let value=text(path)?;
    if !path.is_absolute() || value.chars().any(char::is_control) {return Err(err("invalid absolute service output path"));}
    Ok(value.replace('%',"%%"))
}

pub(super) fn render(m: &Manifest) -> Result<String> {
    if m.manager == Manager::Launchd { return plist(m); }
    let mut argv = vec!["/usr/bin/env".to_owned(), "-i".into()];
    for (key,value) in service_environment(m)? { argv.push(format!("{key}={value}")); }
    let runtime_dir = format!("/run/user/{}", m.uid);
    argv.push(format!("XDG_RUNTIME_DIR={runtime_dir}"));
    argv.push(format!("DBUS_SESSION_BUS_ADDRESS=unix:path={runtime_dir}/bus"));
    argv.extend(service_arguments(m)?);
    let command = format!("/usr/bin/env {}",argv.iter().skip(1).map(|arg|quoted(arg)).collect::<Result<Vec<_>>>()?.join(" "));
    Ok(format!("[Unit]\nDescription=OXv1 native resident {}\nAfter=network.target\nStartLimitIntervalSec=300\nStartLimitBurst=5\n\n[Service]\nType=exec\nExecStart=:{command}\nUMask=0077\nRestart=on-failure\nRestartSec=30s\nTimeoutStopSec=45s\nKillSignal=SIGTERM\nKillMode=control-group\nStandardOutput=append:{}\nStandardError=append:{}\n\n[Install]\nWantedBy=default.target\n",
        m.label,literal_path(&m.ready)?,literal_path(&m.stderr)?))
}

#[cfg(target_os = "linux")]
fn systemctl(m: &Manifest, args: &[&str]) -> Result<std::process::Output> {
    let runtime = PathBuf::from(format!("/run/user/{}", m.uid));
    fs::metadata(&runtime).map_err(|_| err("systemd user manager unavailable; establish the user's login/linger session explicitly"))?;
    fs::metadata(runtime.join("bus")).map_err(|_| err("systemd user bus unavailable; no service action performed"))?;
    let mut child = Command::new("/usr/bin/systemctl")
        .args(["--user","--no-pager","--no-ask-password"]).args(args)
        .env_clear().env("HOME",&m.home).env("PATH","/usr/bin:/bin")
        .env("XDG_RUNTIME_DIR",&runtime).env("DBUS_SESSION_BUS_ADDRESS",format!("unix:path={}/bus",runtime.display()))
        .env("LC_ALL","C").stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let mut pipe = child.stdout.take().ok_or_else(|| err("service manager output missing"))?;
    let reader = std::thread::spawn(move || {
        let mut output=Vec::new();pipe.by_ref().take(65537).read_to_end(&mut output).map(|_| output)
    });
    let deadline=Instant::now()+Duration::from_secs(10);
    let status=loop {
        if let Some(status)=child.try_wait()? { break status; }
        if Instant::now()>=deadline {
            let _=child.kill();let _=child.wait();let _=reader.join();
            return Err(err("systemd user request timed out; inspect exact unit state before retrying"));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let stdout=reader.join().map_err(|_|err("service manager output reader failed"))??;
    if stdout.len()>65536 { return Err(err("service manager output exceeded bound")); }
    Ok(std::process::Output{status,stdout,stderr:Vec::new()})
}
#[cfg(not(target_os = "linux"))]
fn systemctl(_: &Manifest, _: &[&str]) -> Result<std::process::Output> {
    Err(err("systemd service cannot be controlled from this platform"))
}

fn properties(raw: &[u8]) -> BTreeMap<String,String> {
    String::from_utf8_lossy(raw).lines().filter_map(|line|line.split_once('='))
        .map(|(key,value)|(key.to_owned(),value.to_owned())).collect()
}

pub(super) fn loaded(m: &Manifest) -> Result<bool> {
    if m.manager==Manager::Launchd { return launchd_loaded(m); }
    let unit=unit_name(m);
    let output=systemctl(m,&["show",&unit,"--property=LoadState,ActiveState,FragmentPath,DropInPaths,MainPID"])?;
    let p=properties(&output.stdout);
    let get=|key:&str|p.get(key).map(String::as_str).unwrap_or("");
    if get("LoadState")=="not-found" { return Ok(false); }
    if !output.status.success() { return Err(err("systemd user load state is unknown; no ownership inferred")); }
    Ok(matches!(get("ActiveState"),"active"|"activating"|"reloading"|"deactivating")
        || get("MainPID").parse::<u32>().is_ok_and(|pid|pid>0))
}

pub(super) fn crashed(m:&Manifest)->bool {
    if m.manager==Manager::Launchd { return false; }
    systemctl(m,&["show",&unit_name(m),"--property=LoadState,ActiveState,FragmentPath,DropInPaths,MainPID"])
        .ok().map(|output|properties(&output.stdout))
        .is_some_and(|p|p.get("ActiveState").is_some_and(|state|state=="failed") && p.get("MainPID").is_some_and(|pid|pid=="0"))
}

fn checked_systemctl(m: &Manifest,args:&[&str]) -> Result<std::process::Output> {
    let output=systemctl(m,args)?;
    if !output.status.success() { return Err(err("owned systemd user operation was not confirmed; inspect state without repeating it blindly")); }
    Ok(output)
}
pub(super) fn bootstrap(m: &Manifest) -> Result<std::process::Output> {
    if m.manager==Manager::Launchd { return launchctl(&["bootstrap",&domain(m),text(&m.plist)?]); }
    checked_systemctl(m,&["daemon-reload"])?;
    let _ = systemctl(m,&["reset-failed",&unit_name(m)]);
    checked_systemctl(m,&["enable",&unit_name(m)])?;
    checked_systemctl(m,&["start",&unit_name(m)])
}
pub(super) fn kickstart(m:&Manifest) -> Result<std::process::Output> {
    if m.manager==Manager::Launchd { launchctl(&["kickstart","-p",&target(m)]) }
    else { checked_systemctl(m,&["start",&unit_name(m)]) }
}
pub(super) fn bootout(m:&Manifest) -> Result<std::process::Output> {
    if m.manager==Manager::Launchd { launchctl(&["bootout",&target(m)]) }
    else { checked_systemctl(m,&["stop",&unit_name(m)]) }
}
pub(super) fn before_uninstall(m:&Manifest)->Result<()> {
    if m.manager==Manager::SystemdUser { checked_systemctl(m,&["disable",&unit_name(m)])?; }
    Ok(())
}
pub(super) fn after_uninstall(m:&Manifest)->Result<()> {
    if m.manager==Manager::SystemdUser { checked_systemctl(m,&["daemon-reload"])?; }
    Ok(())
}

