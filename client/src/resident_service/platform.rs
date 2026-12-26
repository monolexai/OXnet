use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Manager {
    #[default]
    Launchd,
    SystemdUser,
    ScheduledTask,
}
impl Manager {
    pub(super) fn legacy(&self) -> bool { *self == Self::Launchd }
    pub(super) fn current() -> Result<Self> {
        if cfg!(target_os = "macos") { Ok(Self::Launchd) }
        else if cfg!(target_os = "linux") { Ok(Self::SystemdUser) }
        else if cfg!(windows) { Ok(Self::ScheduledTask) }
        else { Err(err("native resident service requires macOS launchd or Linux systemd user ownership")) }
    }
    pub(super) fn scope(self) -> &'static str {
        match self { Self::Launchd => "macos_user_login", Self::SystemdUser => "linux_systemd_user", Self::ScheduledTask => "windows_user_task" }
    }
    pub(super) fn directory(self, home: &Path) -> PathBuf {
        match self { Self::Launchd => home.join("Library/LaunchAgents"), Self::SystemdUser => home.join(".config/systemd/user"),
            Self::ScheduledTask => home.join("AppData").join("Roaming").join("Monolex").join("services") }
    }
    pub(super) fn definition(self, home: &Path, label: &str) -> PathBuf {
        self.directory(home).join(format!("{label}.{}", match self { Self::Launchd => "plist", Self::SystemdUser => "service", Self::ScheduledTask => "cmd" }))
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
    if m.manager == Manager::ScheduledTask { return wrapper(m); }
    let mut argv = vec!["/usr/bin/env".to_owned(), "-i".into()];
    for (key,value) in service_environment(m)? { argv.push(format!("{key}={value}")); }
    let runtime_dir = format!("/run/user/{}", m.uid);
    argv.push(format!("XDG_RUNTIME_DIR={runtime_dir}"));
    argv.push(format!("DBUS_SESSION_BUS_ADDRESS=unix:path={runtime_dir}/bus"));
    argv.extend(service_arguments(m)?);
    let command = format!("/usr/bin/env {}",argv.iter().skip(1).map(|arg|quoted(arg)).collect::<Result<Vec<_>>>()?.join(" "));
    Ok(format!("[Unit]\nDescription=The service of OX {}\nAfter=network.target\nStartLimitIntervalSec=300\nStartLimitBurst=5\n\n[Service]\nType=exec\nExecStart=:{command}\nUMask=0077\nRestart=on-failure\nRestartSec=30s\nTimeoutStopSec=45s\nKillSignal=SIGTERM\nKillMode=process\nStandardOutput=append:{}\nStandardError=append:{}\n\n[Install]\nWantedBy=default.target\n",
        m.label,literal_path(&m.ready)?,literal_path(&m.stderr)?))
}

fn batch(value: &str) -> Result<String> {
    if value.chars().any(char::is_control) { return Err(err("service command field contains a control character")); }
    Ok(value.replace('%', "%%"))
}

fn wrapper(m: &Manifest) -> Result<String> {
    let mut lines = vec!["@echo off".to_owned(), "chcp 65001 >nul".into()];
    for (key, value) in service_environment(m)? { lines.push(format!("set \"{key}={}\"", batch(&value)?)); }
    lines.push(format!("cd /d \"{}\"", batch(text(&m.root)?)?));
    let command = service_arguments(m)?.iter().map(|arg| Ok(format!("\"{}\"", batch(arg)?.replace('"', "\\\""))))
        .collect::<Result<Vec<_>>>()?.join(" ");
    lines.push(":run".into());
    lines.push(format!("{command} >> \"{}\" 2>> \"{}\" && exit /b 0", batch(text(&m.ready)?)?, batch(text(&m.stderr)?)?));
    lines.push("if %errorlevel% equ 0 (\"%SystemRoot%\\System32\\ping.exe\" -n 2 127.0.0.1 >nul & goto run)".into());
    lines.push("\"%SystemRoot%\\System32\\ping.exe\" -n 31 127.0.0.1 >nul".into());
    lines.push("goto run".into());
    Ok(lines.join("\r\n") + "\r\n")
}

fn single(value: &str) -> String { format!("'{}'", value.replace('\'', "''")) }

fn powershell(script: &str) -> Result<std::process::Output> {
    use base64::Engine;
    let script = format!("$ErrorActionPreference='Stop';$ProgressPreference='SilentlyContinue';{script}");
    let encoded = base64::engine::general_purpose::STANDARD
        .encode(script.encode_utf16().flat_map(u16::to_le_bytes).collect::<Vec<_>>());
    let mut command = Command::new("powershell.exe");
    command.args(["-NoProfile", "-NonInteractive", "-EncodedCommand", &encoded]).stdin(Stdio::null());
    Ok(ox_native::quiet(&mut command).output()?)
}

const TASKS: &str = "\\Monolex\\";

fn task(m: &Manifest, missing: &str, work: &str) -> Result<std::process::Output> {
    powershell(&format!(
        "$s=New-Object -ComObject Schedule.Service;$s.Connect();\
         try{{$t=$s.GetFolder('\\').GetTask({})}}catch{{{missing}}};{work}", single(&format!("{TASKS}{}", m.label))))
}
fn task_state(m: &Manifest) -> Result<Option<(u32, u32)>> {
    let output = task(m, "exit 0", "\"$($t.State) $($t.LastTaskResult -band 4294967295)\"")?;
    if !output.status.success() { return Err(err("scheduled task state is unknown; no ownership inferred")); }
    let answer = String::from_utf8_lossy(&output.stdout);
    let mut numbers = answer.split_whitespace().map(|part| part.parse::<u32>());
    match (numbers.next(), numbers.next()) {
        (Some(Ok(state)), Some(Ok(result))) => Ok(Some((state, result))),
        (None, _) => Ok(None),
        _ => Err(err("scheduled task state is unknown; no ownership inferred")),
    }
}

const TASK_RUNNING: u32 = 4;
const TASK_NEVER_RAN: u32 = 0x41303;
const TASK_RUN: &str = "$null=$t.Run($null);";
const TASK_STOP: &str = "$own=@{};foreach($r in @($t.GetInstances(0))){if($r.EnginePID){$own[[uint32]$r.EnginePID]=1}};\
    $all=@(Get-CimInstance Win32_Process|Select-Object ProcessId,ParentProcessId,CreationDate);\
    $born=@{};foreach($p in $all){$born[$p.ProcessId]=$p.CreationDate};\
    do{$more=$false;foreach($p in $all){if($own[$p.ParentProcessId] -and -not $own[$p.ProcessId] \
    -and $p.CreationDate -ge $born[$p.ParentProcessId]){$own[$p.ProcessId]=1;$more=$true}}}while($more);\
    foreach($p in @($all|Where-Object{$own[$_.ProcessId]}|Sort-Object CreationDate))\
    {Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue};\
    foreach($n in 1..100){if($t.State -ne 4){break};Start-Sleep -Milliseconds 50};if($t.State -eq 4){$t.Stop(0)};";

fn register_task(m: &Manifest) -> Result<std::process::Output> {
    powershell(&format!(
        "$u=(whoami).Trim();\
         $a=New-ScheduledTaskAction -Execute {0};\
         $s=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries \
         -StartWhenAvailable -Priority 4 -ExecutionTimeLimit ([TimeSpan]::Zero);\
         $g=New-ScheduledTaskTrigger -AtLogOn -User $u;\
         $r=$false;\
         foreach($l in 'S4U','Interactive'){{if(-not $r){{try{{\
         $p=New-ScheduledTaskPrincipal -UserId $u -LogonType $l -RunLevel Limited;\
         Register-ScheduledTask -TaskPath '{TASKS}' -TaskName {1} -InputObject (New-ScheduledTask -Action $a -Principal $p \
         -Settings $s -Trigger $g) -Force|Out-Null;$r=$true}}catch{{$e=$_}}}}}}\
         if(-not $r){{throw $e}}",
        single(text(&m.plist)?), single(&m.label)))
}
pub(super) fn before_move(m: &Manifest) {
    if m.manager==Manager::ScheduledTask { let _=register_task(m); }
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
        let mut output=Vec::new();pipe.read_to_end(&mut output).map(|_| output)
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
    if m.manager==Manager::ScheduledTask { return Ok(task_state(m)?.is_some_and(|(state,_)|state==TASK_RUNNING)); }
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
    if m.manager==Manager::ScheduledTask {
        return matches!(task_state(m),Ok(Some((state,result))) if state!=TASK_RUNNING && result!=0 && result!=TASK_NEVER_RAN);
    }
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
    if m.manager==Manager::ScheduledTask {
        let again=task(m,"throw",TASK_RUN)?;
        if again.status.success() { return Ok(again); }
        let registered=register_task(m)?;
        return if registered.status.success() { task(m,"throw",TASK_RUN) } else { Ok(registered) };
    }
    checked_systemctl(m,&["daemon-reload"])?;
    let _ = systemctl(m,&["reset-failed",&unit_name(m)]);
    checked_systemctl(m,&["enable",&unit_name(m)])?;
    checked_systemctl(m,&["start",&unit_name(m)])
}
pub(super) fn kickstart(m:&Manifest) -> Result<std::process::Output> {
    if m.manager==Manager::ScheduledTask {
        let ended=if released(m).is_ok() {
            format!("if([IO.File]::GetLastWriteTime({}) -gt $t.LastRunTime){{{TASK_STOP}}};", single(text(&m.ready)?))
        } else { String::new() };
        return task(m,"throw",&format!("{ended}{TASK_RUN}"));
    }
    if m.manager==Manager::Launchd { return launchctl(&["kickstart","-p",&target(m)]); }
    let unit=unit_name(m);
    let waits=systemctl(m,&["show",&unit,"--property=SubState"])
        .is_ok_and(|output|properties(&output.stdout).get("SubState").is_some_and(|state|state=="auto-restart"));
    checked_systemctl(m,&[if waits {"restart"}else{"start"},&unit])
}
pub(super) fn bootout(m:&Manifest) -> Result<std::process::Output> {
    if m.manager==Manager::ScheduledTask {
        return task(m,"throw",TASK_STOP);
    }
    if m.manager==Manager::Launchd { launchctl(&["bootout",&target(m)]) }
    else { checked_systemctl(m,&["stop",&unit_name(m)]) }
}
pub(super) fn before_uninstall(m:&Manifest)->Result<()> {
    if m.manager==Manager::ScheduledTask {
        let output=powershell(&format!("Unregister-ScheduledTask -TaskPath '{TASKS}' -TaskName {} -Confirm:$false \
            -ErrorAction SilentlyContinue;exit 0", single(&m.label)))?;
        if !output.status.success() { return Err(err("scheduled task was not removed; installation retained")); }
    }
    if m.manager==Manager::SystemdUser { checked_systemctl(m,&["disable",&unit_name(m)])?; }
    Ok(())
}
pub(super) fn after_uninstall(m:&Manifest)->Result<()> {
    if m.manager==Manager::SystemdUser { checked_systemctl(m,&["daemon-reload"])?; }
    Ok(())
}

