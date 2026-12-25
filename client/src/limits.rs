use crate::{err, Result};
use serde_json::Value;
use std::collections::BTreeMap;

const LIMITS: [(&str, &str, &[&str]); 4] = [
    ("OX_SANDBOX", "sandbox", &["off", "read_only", "workspace_write"]),
    ("OX_APPROVAL", "approval", &["never", "ask_writes"]),
    ("OX_TOOL_POLICY", "tools", &["inherit", "read_only", "none"]),
    ("OX_CLEAN", "clean", &["0", "1"]),
];

pub(crate) fn variables() -> impl Iterator<Item = &'static str> {
    LIMITS.iter().map(|(name, _, _)| *name)
}

fn meant(value: &str) -> &str {
    match value {
        "false" => "0",
        "true" => "1",
        value => value,
    }
}

pub(crate) fn check() -> Result<()> {
    for (name, _, values) in LIMITS {
        let Some(value) = std::env::var_os(name).filter(|value| !value.is_empty()) else { continue };
        if !value.to_str().is_some_and(|value| values.contains(&meant(value))) {
            return Err(err(format!("{name} is one of {}, so nothing was started", values.join(", "))));
        }
        if name == "OX_SANDBOX" && value != "off" && !cfg!(target_os = "macos") {
            return Err(err("OX_SANDBOX needs macOS, so nothing was started. OX_TOOL_POLICY=read_only works on this system"));
        }
    }
    Ok(())
}

type Said<'a> = Option<&'a BTreeMap<String, String>>;

fn asked<'a>(said: Said<'a>, name: &str) -> Option<&'a str> {
    said?.get(name).map(String::as_str).filter(|value| !value.is_empty()).map(meant)
}

pub(crate) fn kept(attached: &Value, said: Said) -> Result<()> {
    for (name, key, values) in LIMITS {
        if asked(said, name).is_some_and(|value| value != values[0] && attached["limits"][key] != value) {
            return Err(err(format!("the service that is running does not keep {name}: it is older than this program. Run ox stop, then start again")));
        }
    }
    Ok(())
}

pub(crate) fn note(attached: &Value, said: Said) -> Option<String> {
    let (mut kept, mut free) = (Vec::new(), Vec::new());
    for (name, key, values) in LIMITS {
        if let Some(value) = attached["limits"][key].as_str().filter(|value| asked(said, name).is_none() && *value != values[0]) {
            kept.push(format!("{name}={value}"));
            free.push(format!("{name}={}", values[0]));
        }
    }
    (!kept.is_empty()).then(|| format!("This conversation keeps its limits: {}. To lift them, open it once in a terminal with {} set.",
        kept.join(" "), free.join(" ")))
}
