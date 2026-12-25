use crate::{err, identity, local, Client, Result};
use serde_json::{json, Value};
use std::{path::{Path, PathBuf}, process::{Command, Stdio}, time::{Duration, Instant}};

const OLDER: &str = "older:";

pub(crate) fn session_profile(root: &Path, session: &str) -> Result<PathBuf> {
    if !identity(session) { return Err(err("host session must be an ID, not a file path")); }
    let directory = root.join("clients").join("by-session");
    local::private_dir(&directory)?;
    Ok(directory.join(format!("{session}.json")))
}

pub(crate) fn selection_profile(root:&Path,cwd:&Path)->Result<PathBuf> {
    let directory=root.join("clients/current-v2");
    local::private_dir(&directory)?;
    let legacy=local::profile(root,cwd);
    Ok(directory.join(legacy.file_name().ok_or_else(||err("workspace selector filename missing"))?))
}

pub(crate) fn set_aside(path:&Path) {
    let stamp=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d|d.as_millis()).unwrap_or(0);
    let mut aside=path.as_os_str().to_owned();aside.push(format!(".unreadable-{stamp}"));
    if let Err(error)=std::fs::rename(path,&aside) {
        eprintln!("ox: an unreadable selector {} could not be set aside: {error}",path.display());
    }
}

pub(crate) fn initial_selector(root:&Path,cwd:&Path)->Result<Value> {
    let selection=selection_profile(root,cwd)?;
    if selection.exists() {
        match local::read(&selection) {
            Ok(record) if record["cwd"]==json!(cwd) && record["session"].as_str().is_some_and(identity) =>
                return Ok(json!({"version":1,"session":record["session"],"pending":null})),
            _ => set_aside(&selection),
        }
    }
    let legacy=local::profile(root,cwd);
    if !legacy.exists() {return Ok(Value::Null);}
    match local::read(&legacy) {
        Ok(record) => Ok(record),
        Err(_) => {set_aside(&legacy);Ok(Value::Null)},
    }
}

pub(crate) fn pending_selector(profile:&Path,session:&str,prior:Value)->(Value,bool) {
    if profile.exists() {
        if let Ok(record)=local::read(profile) {
            if record["session"]==session {return (record,false);}
        }
        set_aside(profile);
        return (Value::Null,true);
    }
    let adopt=prior["session"]==session && prior["pending"].is_string();
    (prior,adopt)
}

fn publish_selection(selection:&Path,cwd:&Path,session:&str)->Result<()> {
    let _guard=local::Lock::acquire(&selection.with_extension("lock"))?;
    local::write(&selection,&json!({"version":2,"session":session,"cwd":cwd}))
}

fn profile_root(profile: &Path) -> Result<&Path> {
    let parent = profile.parent().ok_or_else(|| err("client selector parent missing"))?;
    let clients = if matches!(parent.file_name().and_then(|s| s.to_str()), Some("fresh" | "by-session")) {
        parent.parent().ok_or_else(|| err("client selector clients directory missing"))?
    } else { parent };
    clients.parent().ok_or_else(|| err("client selector root missing"))
}

fn project_catalog(page: &Value, current: &str) -> Value {
    let rows = page["sessions"].as_array().map(Vec::as_slice).unwrap_or_default();
    let mut projected = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(id) = row["session"].as_str().filter(|id| identity(id)) else { continue };
        let summary = &row["summary"];
        let title = summary["title"].as_str().filter(|name| !name.is_empty());
        let counted = summary.get("message_count").is_some();
        let name = if counted {
            title.filter(|_| summary["named"].as_bool().unwrap_or(true)).map(str::to_owned)
        } else {
            Some(title.map_or_else(|| format!("OX / {id}"), str::to_owned))
        };
        let updated = summary["activity_ms"].as_i64()
            .map_or_else(|| summary["updated_at"].clone(), |ms| json!(ms.to_string()));
        projected.push(json!({"id":id,"name":name,"cwd":summary["cwd"].as_str().unwrap_or(""),
            "updatedAt":updated,"current":id==current,
            "firstMessage":summary["first_message"].as_str(),"messageCount":summary["message_count"].as_u64(),
            "parentSession":summary["source_session"].as_str()}));
    }
    let next = if page["has_more"] == true {
        page["next_cursor"].as_str().filter(|next| identity(next))
    } else { None };
    json!({"sessions":projected,"nextAfter":next})
}

fn reconnect(announcement: &Value, session: &str, cwd: &Path) -> Result<Value> {
    let socket = announcement["socket"].as_str().filter(|s| Path::new(s).is_absolute())
        .ok_or_else(|| err("target root omitted its absolute socket"))?;
    if announcement["sessionId"] != session {
        return Err(err("target root announcement differs from canonical session"));
    }
    Ok(json!({"cancelled":false,"sessionId":session,"cwd":cwd,
        "reconnect":{"socketPath":socket,"sessionId":session}}))
}

fn configure_root_command(command:&mut Command,target:&str,cwd:&Path,endpoint:&Path,root:&Path,info:&Value)->Result<()> {
    command.args(["rpc", "--session", target]).current_dir(cwd)
        .env("OXV1_HOST_SOCKET", endpoint)
        .env("OXV1_HOST_ROOT", root).env("OXV1_RUNTIME_ROOT", root)
        .env("OX_ROOT_DETACH", "1").env_remove("OXV1_NEW_SESSION").env_remove("OX_ONCE")
        .env_remove("OX_AUTH_DIR").env_remove("OX_AUTH_BACKEND");
    for key in ["OX_AUTH_INVOCATION", "OX_AUTH_TARGET_SOCKET", "OX_AUTH_TARGET_SESSION_ID",
        "OX_AUTH_TARGET_HOST_NAME", "OX_AUTH_TARGET_HOST_GENERATION", "OX_AUTH_TARGET_CONTEXT"] {
        command.env_remove(key);
    }
    crate::auth::bind_context(command, &info["auth_context"]);
    Ok(())
}

impl Client {
    pub(crate) fn ui_confirm_selection(&self,session:&str)->Result<Value> {
        if session!=self.session {return Err(err("selection confirmation is for a different root session"));}
        let publication=self.publish_current_selection();
        let persisted=publication.as_ref().ok().map(|_|self.selection_profile.is_some());
        Ok(json!({"sessionId":session,"selected":true,"persisted":persisted,
            "preferenceStatus":if publication.is_err(){"unconfirmed"}else if persisted==Some(true){"stored"}else{"skipped"},
            "warning":publication.err().map(|_|"selection_preference_write_unconfirmed")}))
    }
    pub(crate) fn publish_current_selection(&self)->Result<()> {
        let Some(selection)=&self.selection_profile else {return Ok(());};
        publish_selection(selection,&self.cwd,&self.session)
    }
    pub(crate) fn ui_manage_session(&mut self, target:&str, name:Option<&str>) -> Result<Value> {
        if !identity(target) || target==self.session {
            return Err(err("choose an inactive native session ID; the current session cannot be managed from the catalog"));
        }
        let writer=self.writer()?;
        let command=match name {
            Some(name)=>json!({"type":"rename_inactive_session","writer":writer,"session":target,"name":name}),
            None=>json!({"type":"archive_inactive_session","writer":writer,"session":target}),
        };
        let result=self.wire.call(command)?;
        if result["sessionId"]!=target {return Err(err("catalog mutation returned a different session identity"));}
        Ok(result)
    }
    pub(crate) fn ui_sessions(&mut self, request: &Value) -> Result<Value> {
        let after = match request.get("after") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => Some(id.as_str()),
            _ => return Err(err("invalid native session cursor")),
        };
        let limit = match request.get("limit") {
            None => 100,
            Some(value) => value.as_u64().filter(|n| (1..=100).contains(n))
                .ok_or_else(|| err("native session page limit must be 1..100"))?,
        };
        if let Some(after) = after.and_then(|after| after.strip_prefix(OLDER)) {
            let after = Some(after).filter(|after| !after.is_empty());
            let page = match self.wire.call(json!({"type":"older_sessions","after":after,"limit":limit})) {
                Err(error) if crate::wire::lost(error.as_ref()) => return Err(error),
                page => page.unwrap_or_default(),
            };
            let mut catalog = project_catalog(&page, &self.session);
            if let Some(next) = catalog["nextAfter"].as_str() { catalog["nextAfter"] = json!(format!("{OLDER}{next}")); }
            return Ok(catalog);
        }
        let page = self.wire.call(json!({"type":"session_list","after":after,"limit":limit}))?;
        let mut catalog = project_catalog(&page, &self.session);
        if catalog["nextAfter"].is_null() { catalog["nextAfter"] = json!(OLDER); }
        Ok(catalog)
    }

    pub(crate) fn ui_session_name(&mut self) -> Result<Option<String>> {
        let snapshot = self.snapshot()?;
        Ok(snapshot["metadata"]["title"].as_str().filter(|s| !s.is_empty()).map(str::to_owned))
    }

    pub(crate) fn ui_new_session(&mut self) -> Result<Value> {
        let created = self.wire.call(json!({"type":"session_create","cwd":self.cwd}))?;
        let target = created["session"].as_str().filter(|s| identity(s))
            .ok_or_else(|| err("native session creation returned no session ID"))?;
        self.ui_switch_session(target).map_err(|error| err(format!(
            "created session {target}; reconnect failed: {error}; select this session explicitly, do not repeat creation")))
    }

    pub(crate) fn ui_switch_session(&mut self, target: &str) -> Result<Value> {
        if !identity(target) { return Err(err("native session selection requires an ID, not a journal path")); }
        if target == self.session { return Ok(json!({"cancelled":true,"sessionId":target})); }
        let endpoint = self.wire.endpoint()?;
        let mut observer = crate::wire::Wire::connect(&endpoint)?;
        observer.call(json!({"type":"hello"}))?;
        observer.call(json!({"type":"attach","session":target}))?;
        let snapshot = observer.call(json!({"type":"get_snapshot","session":target}))?;
        observer.call(json!({"type":"detach","session":target}))?;
        drop(observer);
        let cwd = snapshot["history_head"]["header"]["cwd"].as_str()
            .map_or_else(|| self.cwd.clone(), |recorded| ox_native::present(recorded.into()));
        let root = profile_root(&self.profile)?;
        #[cfg(unix)]
        let (mut output, child_output) = std::os::unix::net::UnixStream::pair()?;
        let mut command = Command::new(std::env::current_exe()?);
        configure_root_command(&mut command,target,&cwd,&endpoint,root,&self.info)?;
        #[cfg(unix)]
        command.stdout(Stdio::from(std::os::fd::OwnedFd::from(child_output)));
        #[cfg(windows)]
        command.stdout(Stdio::piped());
        command.stdin(Stdio::null()).stderr(Stdio::null());
        let mut child = ox_native::quiet(&mut command).spawn()?;
        drop(command);
        #[cfg(windows)]
        let output = child.stdout.take().expect("piped root output");
        std::thread::spawn(move || { let _ = child.wait(); });
        #[cfg(unix)]
        let line = crate::prompt_io::read_line_until(&mut output, Instant::now() + Duration::from_secs(15));
        #[cfg(windows)]
        let line = ox_native::first_line(output, Duration::from_secs(15));
        let announcement = match line
            .and_then(|raw| serde_json::from_slice(&raw).map_err(std::io::Error::other)) {
            Ok(announcement) => announcement,
            Err(error) => {
                let paths = crate::root_paths::Locations::configured(root)?;
                crate::root::living(&paths.socket(target)?, target)?
                    .ok_or_else(|| err(format!("root startup for {target} is unconfirmed: {error}")))?
            }
        };
        let opened = reconnect(&announcement, target, &cwd)?;
        self.switched_away = true;
        Ok(opened)
    }
}

