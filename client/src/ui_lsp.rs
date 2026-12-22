use crate::{err, Client, Result};
use ox_wire::language_server::Action;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::Read,
    path::Path,
    process::{Child, Command, Stdio},
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerConfig {
    id: String,
    program: String,
    #[serde(default)]
    args: Vec<String>,
    language_id: String,
    extensions: Vec<String>,
    #[serde(default)]
    environment: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct ConfigFile {
    servers: Vec<ServerConfig>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerStatus {
    server: String,
    operation_id: String,
    epoch: String,
    phase: String,
    finished: bool,
    reason: Option<String>,
}

struct OwnedServer {
    status: ServerStatus,
    child: Option<Child>,
}

impl Drop for OwnedServer {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[derive(Default)]
pub(crate) struct LspManager {
    servers: BTreeMap<String, OwnedServer>,
    operations: BTreeMap<String, ServerStatus>,
}

fn load_configured(agent_dir: &Path) -> std::result::Result<Vec<ServerConfig>, String> {
    let file = match std::fs::File::open(agent_dir.join("language-servers.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err("language-server configuration unavailable".into()),
    };
    let mut bytes = Vec::new();
    file.take(262_145)
        .read_to_end(&mut bytes)
        .map_err(|_| "language-server configuration read failed")?;
    if bytes.len() > 262_144 {
        return Err("language-server configuration exceeds 256 KiB".into());
    }
    let config: ConfigFile = serde_json::from_slice(&bytes)
        .map_err(|_| "invalid language-server configuration")?;
    Ok(config.servers)
}

impl LspManager {
    fn poll_children(&mut self) {
        for owned in self.servers.values_mut() {
            if let Some(child) = owned.child.as_mut() {
                if let Ok(Some(status)) = child.try_wait() {
                    owned.status.phase = "stopped".into();
                    owned.status.finished = true;
                    owned.status.reason = Some(format!("exited ({status})"));
                    owned.child = None;
                }
            }
        }
    }

    fn statuses(&mut self) -> Vec<ServerStatus> {
        self.poll_children();
        self.servers.values().map(|s| s.status.clone()).collect()
    }

    fn start(
        &mut self,
        operation_id: &str,
        config: &ServerConfig,
        cwd: &Path,
    ) -> std::result::Result<ServerStatus, String> {
        self.poll_children();
        if let Some(existing) = self.operations.get(operation_id) {
            return Ok(existing.clone());
        }
        if let Some(existing) = self.servers.get(&config.id).filter(|s| !s.status.finished) {
            return Ok(existing.status.clone());
        }
        let mut cmd = Command::new(&config.program);
        cmd.args(&config.args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (k, v) in &config.environment {
            cmd.env(k, v);
        }
        let child = cmd
            .spawn()
            .map_err(|e| format!("language-server start failed: {e}"))?;
        let status = ServerStatus {
            server: config.id.clone(),
            operation_id: operation_id.to_owned(),
            epoch: uuid::Uuid::new_v4().to_string(),
            phase: "warm".into(),
            finished: false,
            reason: None,
        };
        self.operations.insert(operation_id.to_owned(), status.clone());
        self.servers.insert(
            config.id.clone(),
            OwnedServer {
                status: status.clone(),
                child: Some(child),
            },
        );
        Ok(status)
    }

    fn stop(&mut self, server_id: &str, epoch: &str) -> std::result::Result<ServerStatus, String> {
        self.poll_children();
        let owned = self
            .servers
            .get_mut(server_id)
            .ok_or_else(|| "language-server id is not owned".to_owned())?;
        if owned.status.epoch != epoch {
            return Err("stale language-server epoch".into());
        }
        if let Some(mut child) = owned.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        owned.status.phase = "stopped".into();
        owned.status.finished = true;
        owned.status.reason = Some("stopped by operator".into());
        Ok(owned.status.clone())
    }
}

impl Client {
    pub(crate) fn lsp_command(&mut self, q: &Value) -> Result<Value> {
        let action: Action = serde_json::from_value(q["action"].clone())
            .map_err(|_| err("invalid language-server action"))?;
        action.validate().map_err(err)?;
        let agent_dir = ox_resources::Config::from_env(&self.cwd)
            .map(|c| c.agent_dir)
            .unwrap_or_else(|_| self.cwd.join(".ox"));
        match action {
            Action::Status {
                operation_id: Some(op),
            } => {
                self.lsp.poll_children();
                let status = self
                    .lsp
                    .operations
                    .get(&op)
                    .ok_or_else(|| err("language-server operation was not observed"))?;
                Ok(json!({ "operation": status }))
            }
            Action::Status { operation_id: None } => {
                let (servers, error) = match load_configured(&agent_dir) {
                    Ok(list) => (list, None),
                    Err(e) => (Vec::new(), Some(e)),
                };
                let configured: Vec<Value> = servers
                    .iter()
                    .map(|s| {
                        json!({
                            "id": s.id,
                            "program": s.program,
                            "languageId": s.language_id,
                            "extensions": s.extensions,
                            "argumentCount": s.args.len()
                        })
                    })
                    .collect();
                Ok(json!({
                    "configured": configured,
                    "servers": self.lsp.statuses(),
                    "configurationError": error
                }))
            }
            Action::Start {
                server_id,
                operation_id,
            } => {
                let servers = load_configured(&agent_dir).map_err(err)?;
                let config = servers
                    .iter()
                    .find(|s| s.id == server_id)
                    .ok_or_else(|| err("language-server id is not configured"))?;
                let status = self
                    .lsp
                    .start(&operation_id, config, &self.cwd)
                    .map_err(err)?;
                Ok(json!(status))
            }
            Action::Stop { server_id, epoch } => {
                let status = self.lsp.stop(&server_id, &epoch).map_err(err)?;
                Ok(json!(status))
            }
        }
    }
}
