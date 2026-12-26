use super::bash::run_shell;
use super::ToolOutput;
use serde_json::Value;

const UTF8_OUTPUT_PREFIX: &str =
    "try { [Console]::OutputEncoding=[System.Text.Encoding]::UTF8 } catch {}\n";

fn args_json(raw: &str) -> Value {
    serde_json::from_str(raw.trim()).unwrap_or(serde_json::json!({}))
}

fn powershell_shell() -> Result<(String, Vec<String>), String> {
    if cfg!(not(windows)) {
        return Err("Run this PowerShell tool on a Windows host.".into());
    }
    let shell = ["pwsh.exe", "powershell.exe"]
        .into_iter()
        .find(|name| which(name).is_some())
        .ok_or_else(|| {
            "OX could not locate pwsh.exe or powershell.exe on PATH. Check your PowerShell installation."
                .to_string()
        })?;
    Ok((
        shell.to_string(),
        vec![
            "-NoProfile".into(),
            "-NonInteractive".into(),
            "-Command".into(),
        ],
    ))
}

#[cfg(windows)]
pub(super) fn line(command: &str) -> Result<(String, Vec<String>), String> {
    let (shell, mut args) = powershell_shell()?;
    args.push(format!("{UTF8_OUTPUT_PREFIX}{command}"));
    Ok((shell, args))
}

fn which(name: &str) -> Option<String> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate.display().to_string());
        }
    }
    None
}

pub fn execute(raw: &str) -> ToolOutput {
    let v = args_json(raw);
    let Some(command) = v
        .get("command")
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
    else {
        return ToolOutput::failed("powershell failed: command required");
    };
    let (shell, mut args) = match powershell_shell() {
        Ok(s) => s,
        Err(e) => return ToolOutput::failed(e),
    };
    let full = format!("{UTF8_OUTPUT_PREFIX}{command}");
    args.push(full);
    let timeout_secs = v.get("timeout").and_then(|x| x.as_f64());
    if v.get("timeout")
        .is_some_and(|v| !v.is_null() && v.as_f64().is_none())
    {
        return ToolOutput::failed("Supply the timeout as a number in seconds.");
    }
    run_shell(
        &shell,
        &args,
        timeout_secs,
        "ox-powershell",
        "Failed to run PowerShell",
        "PowerShell",
    )
}
