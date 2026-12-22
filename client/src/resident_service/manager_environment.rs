use super::{digest_file, text, LocalSnapshot};
use crate::{err, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, path::{Component, Path, PathBuf}, process::Command};

const KEYS: &[&str] = &[
    "PATH", "VI02_PROFILE", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
    "MONOHARNESS_CONFIG", "MONOHARNESS_SETTINGS_STATE_DIR", "NEWSPAPER_HOME",
    "PI_CODING_AGENT_DIR", "PI_CODING_AGENT_SESSION_DIR", "HERMES_HOME", "DSH_HOME",
    "CODEX_HOME", "CLAUDE_CONFIG_DIR", "OX_HOME", "OX_CODING_AGENT_DIR",
    "OX_CODING_AGENT_SESSION_DIR", "OX_AUTH_DIR", "OX_AUTH_BACKEND",
    "OX_RUNTIME_SOCKET_DIR", "OXV1_ROOT_SOCKET_DIR", "ZDOTDIR", "HISTFILE",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Binding {
    pub manager: LocalSnapshot,
    pub manager_home: PathBuf,
    pub target_sha256: String,
    pub chain_root: PathBuf,
    pub root: PathBuf,
    pub variables: BTreeMap<String, String>,
}

fn absolute(path: &Path) -> bool {
    path.is_absolute() && path.to_str().is_some_and(|s| !s.chars().any(char::is_control))
        && !path.components().any(|c| matches!(c, Component::ParentDir | Component::CurDir))
}

fn path(value: &Value, field: &str) -> Result<PathBuf> {
    let result = PathBuf::from(value[field].as_str().ok_or_else(|| err(format!("private target lacks {field}")))?);
    if !absolute(&result) { return Err(err(format!("invalid private target {field}"))); }
    Ok(result)
}

impl Binding {
    pub(super) fn validate(&self, root: &Path, auth: &Path, agent: &Path) -> Result<()> {
        if self.root != root || !absolute(root) || !absolute(&self.chain_root)
            || !root.starts_with(&self.chain_root) || root == self.chain_root
            || !absolute(&self.manager.path) || self.manager_home != self.chain_root.join("openclis")
            || self.variables.values().any(|value| value.len() > 32768 || value.chars().any(char::is_control))
            || self.variables.get("OX_AUTH_DIR").map(PathBuf::from).as_deref() != Some(auth)
            || self.variables.get("OX_CODING_AGENT_DIR").map(PathBuf::from).as_deref() != Some(agent)
            || self.variables.get("OX_AUTH_BACKEND").map(String::as_str) != Some("file")
        {
            return Err(err("private resident environment differs from its admitted root/resources"));
        }
        let search = self.variables.get("PATH").ok_or_else(|| err("private resident PATH missing"))?;
        let paths: Vec<_> = std::env::split_paths(search).collect();
        if paths.is_empty() || paths.iter().any(|value| !absolute(value))
            || !paths.contains(&self.manager_home.join("bin"))
        {
            return Err(err("private resident PATH must contain its own manager bin and absolute entries"));
        }
        for (key, value) in &self.variables {
            if !KEYS.contains(&key.as_str()) || matches!(key.as_str(), "PATH" | "OX_AUTH_BACKEND" | "OX_CODING_AGENT_SESSION_DIR") { continue; }
            if !absolute(Path::new(value)) { return Err(err(format!("private resident {key} must be absolute"))); }
            if !matches!(key.as_str(), "OX_RUNTIME_SOCKET_DIR" | "OXV1_ROOT_SOCKET_DIR")
                && !Path::new(value).starts_with(&self.chain_root)
            { return Err(err(format!("private resident {key} escapes its chain"))); }
        }
        if self.variables.get("OX_CODING_AGENT_SESSION_DIR").is_some_and(|value| !value.is_empty()) {
            return Err(err("private resident must not inherit a single-session selector"));
        }
        if serde_json::to_vec(self)?.len() > 8 * 1024 {
            return Err(err("private resident environment exceeds manifest allowance"));
        }
        Ok(())
    }

    pub(super) fn apply(&self, env: &mut Vec<(&'static str, String)>) -> Result<()> {
        for &key in KEYS {
            if let Some(value) = self.variables.get(key) {
                if let Some((_, current)) = env.iter_mut().find(|(name, _)| *name == key) {
                    *current = value.clone();
                } else { env.push((key, value.clone())); }
            }
        }
        env.push(("OPENCLIS_BIN", text(&self.manager.path)?.into()));
        env.push(("OPENCLIS_HOME", text(&self.manager_home)?.into()));
        Ok(())
    }
}

fn from_observation(root: &Path, manager: &Path, home: &Path, digest: &str,
    observed: &Value, caller: &BTreeMap<String, String>) -> Result<Binding>
{
    let target = &observed["target"];
    let spec = &target["spec"];
    let providers = &target["context"]["providers"];
    let chain = path(spec, "chainRoot")?;
    let target_hash = observed["targetSha256"].as_str().ok_or_else(|| err("private target digest absent"))?;
    if !observed["unavailableReason"].is_null()
        || target["uid"].as_u64() != Some(unsafe { libc::geteuid() } as u64)
        || path(&spec["driver"], "path")? != manager || spec["driver"]["sha256"] != digest
        || home != chain.join("openclis") || path(providers, "oxv1Root")? != root
    {
        return Err(err("native private target does not admit this manager/store/V1 root"));
    }
    let mut values = BTreeMap::new();
    let mut put = |key: &str, value: &Path| -> Result<()> {
        if !absolute(value) { return Err(err(format!("invalid private {key}"))); }
        values.insert(key.to_owned(), text(value)?.to_owned());
        Ok(())
    };
    put("VI02_PROFILE", &path(spec, "workspaceProfile")?)?;
    for (key, tail) in [("XDG_CONFIG_HOME", "config"), ("XDG_CACHE_HOME", "cache"),
        ("XDG_STATE_HOME", "state"), ("MONOHARNESS_CONFIG", "config/monoharness.json"),
        ("MONOHARNESS_SETTINGS_STATE_DIR", "state/monoharness"), ("NEWSPAPER_HOME", "apps/newspaper")]
    { put(key, &chain.join(tail))?; }
    for (key, field) in [("PI_CODING_AGENT_DIR", "piAgentDir"), ("PI_CODING_AGENT_SESSION_DIR", "piSessionDir"),
        ("HERMES_HOME", "hermesHome"), ("DSH_HOME", "dshHome"), ("CODEX_HOME", "codexHome"),
        ("CLAUDE_CONFIG_DIR", "claudeConfigDir")]
    { if !providers[field].is_null() { put(key, &path(providers, field)?)?; } }
    let ox = &providers["ox"];
    put("OX_HOME", &path(ox, "agentDir")?)?;
    put("OX_CODING_AGENT_DIR", &path(ox, "agentDir")?)?;
    put("OX_AUTH_DIR", &path(ox, "authDir")?)?;
    values.insert("OX_CODING_AGENT_SESSION_DIR".into(), String::new());
    values.insert("OX_AUTH_BACKEND".into(), "file".into());
    values.insert("PATH".into(), caller.get("PATH").ok_or_else(|| err("private resident PATH is not configured"))?.clone());
    for key in ["OX_RUNTIME_SOCKET_DIR", "OXV1_ROOT_SOCKET_DIR", "ZDOTDIR", "HISTFILE"] {
        if let Some(value) = caller.get(key) { values.insert(key.into(), value.clone()); }
    }
    Ok(Binding { manager: LocalSnapshot { path: manager.into(), sha256: digest.into() },
        manager_home: home.into(), target_sha256: target_hash.into(), chain_root: chain,
        root: root.into(), variables: values })
}

pub(super) fn capture(root: &Path, auth: &Path, agent: &Path) -> Result<Binding> {
    let selected = |name: &str| -> Result<PathBuf> {
        let value = std::env::var_os(name).filter(|value| !value.is_empty())
            .ok_or_else(|| err(format!("--bind-manager-environment requires {name}")))?;
        let path = PathBuf::from(value);
        if !absolute(&path) {
            return Err(err(format!("{name} must be a canonical absolute path")));
        }
        Ok(path)
    };
    let manager = selected("OPENCLIS_BIN")?;
    let home = selected("OPENCLIS_HOME")?;
    let caller: BTreeMap<_, _> = KEYS.iter().filter_map(|key| std::env::var(key).ok().map(|value| ((*key).into(), value))).collect();
    capture_selected(root, auth, agent, &manager, &home, &caller)
}

fn capture_selected(root: &Path, auth: &Path, agent: &Path, manager: &Path, home: &Path,
    caller: &BTreeMap<String, String>) -> Result<Binding>
{
    if !absolute(manager) || !absolute(home)
    { return Err(err("private manager/store path changed before observation")); }
    let digest = digest_file(&manager)?;
    let mut command = Command::new(&manager);
    command.args(["set", "target", "inspect"])
        .env("OPENCLIS_BIN", manager).env("OPENCLIS_HOME", home);
    let observed: Value = crate::auth::command_json(&mut command, "private manager target inspection refused; service not installed")
        .map_err(|error| err(format!("private manager observation failed: {error}")))?;
    let binding = from_observation(root, manager, home, &digest, &observed, caller)?;
    binding.validate(root, auth, agent)?;
    Ok(binding)
}

