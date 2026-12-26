use super::environment::Variables;
use crate::{mcp, tools::terminal, Error};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

const ASK: &str = super::ui_questions::NAME;
const HARMLESS: [&str; 12] = ["read", "ls", "find", "grep", "now", "pwd", "todo_write", "Capabilities", "Role", "Task", "Service", ASK];
const CHANGING: [&str; 7] = ["write", "edit", "bash", "powershell", "SendToAgent", terminal::NAME, mcp::CALL];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sandbox {
    #[default]
    Off,
    ReadOnly,
    WorkspaceWrite,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Approval {
    #[default]
    Never,
    AskWrites,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tools {
    #[default]
    Inherit,
    ReadOnly,
    None,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Clean {
    #[default]
    #[serde(rename = "0", alias = "false")]
    No,
    #[serde(rename = "1", alias = "true")]
    Yes,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub sandbox: Sandbox,
    pub approval: Approval,
    pub tools: Tools,
    pub clean: Clean,
}

fn said<T: DeserializeOwned>(value: Option<String>, kept: T, strictest: T) -> T {
    match value.filter(|value| !value.is_empty()) {
        Some(value) => serde_json::from_value(value.into()).unwrap_or(strictest),
        None => kept,
    }
}

impl Limits {
    pub(crate) fn none(&self) -> bool {
        *self == Self::default()
    }

    fn with(self, variable: impl Fn(&str) -> Option<String>) -> Self {
        Self {
            sandbox: said(variable("OX_SANDBOX"), self.sandbox, Sandbox::ReadOnly),
            approval: said(variable("OX_APPROVAL"), self.approval, Approval::AskWrites),
            tools: said(variable("OX_TOOL_POLICY"), self.tools, Tools::None),
            clean: said(variable("OX_CLEAN"), self.clean, Clean::Yes),
        }
    }

    pub(crate) fn offers(&self, tool: &str) -> bool {
        let policy = match self.tools {
            Tools::Inherit => true,
            Tools::ReadOnly => HARMLESS.contains(&tool) || tool == "Evidence",
            Tools::None => tool == ASK,
        };
        policy && (self.sandbox == Sandbox::Off || HARMLESS.contains(&tool) || matches!(tool, "write" | "edit" | "bash"))
            && !(self.bare() && matches!(tool, mcp::CALL | mcp::LOOK))
    }

    pub(crate) fn bare(&self) -> bool {
        self.clean == Clean::Yes
    }

    pub(crate) fn asks(&self, tool: &str) -> bool {
        self.approval == Approval::AskWrites && CHANGING.contains(&tool)
    }
}

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_limits(session TEXT PRIMARY KEY,limits TEXT NOT NULL)")?;
    Ok(())
}

pub(super) fn of(db: &Connection, session: &str) -> Result<Limits, Error> {
    let kept: Option<String> = db.prepare_cached("SELECT limits FROM host_limits WHERE session=?1")?
        .query_row([session], |row| row.get(0)).optional()?;
    Ok(kept.map(|kept| serde_json::from_str(&kept)).transpose()?.unwrap_or_default())
}

pub(super) fn keep(db: &Connection, session: &str, variables: Option<&Variables>) -> Result<Limits, Error> {
    let kept = of(db, session)?;
    let limits = kept.with(|name| variables?.get(name).cloned());
    if limits != kept {
        db.execute("INSERT INTO host_limits(session,limits) VALUES(?1,?2) ON CONFLICT(session) DO UPDATE SET limits=excluded.limits",
            params![session, serde_json::to_string(&limits)?])?;
    }
    Ok(limits)
}

pub(crate) fn current() -> Limits {
    match super::worker::current() {
        Some(config) => config.limits,
        None => Limits::default().with(|name| std::env::var(name).ok()),
    }
}
