use crate::Error;
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::atomic::{AtomicBool, Ordering}};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileScope {
    #[default]
    All,
    Folder,
}

impl FileScope {
    pub fn is_all(&self) -> bool {
        *self == Self::All
    }
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Folder => "folder",
        }
    }
    pub(crate) fn parse(value: &str) -> Result<Self, Error> {
        match value {
            "all" => Ok(Self::All),
            "folder" => Ok(Self::Folder),
            _ => Err(Error::Usage("file_scope is all or folder".into())),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RemoteAgents {
    #[default]
    Full,
    Folder,
    Off,
}

impl RemoteAgents {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Folder => "folder",
            Self::Off => "off",
        }
    }
    pub(crate) fn parse(value: &str) -> Result<Self, Error> {
        match value {
            "full" => Ok(Self::Full),
            "folder" => Ok(Self::Folder),
            "off" => Ok(Self::Off),
            _ => Err(Error::Usage("remote_agents is full, folder or off".into())),
        }
    }
    pub(crate) fn allows(self, tool: &str) -> bool {
        match self {
            Self::Full => true,
            Self::Folder => tool != "bash",
            Self::Off => false,
        }
    }
}

pub(crate) fn file_scope(root: &Path) -> FileScope {
    crate::read_settings(&root.join("settings.json")).map(|settings| settings.file_scope).unwrap_or_default()
}

pub(crate) fn remote_agents(root: &Path) -> RemoteAgents {
    crate::read_settings(&root.join("settings.json")).map_or(RemoteAgents::Off, |settings| settings.remote_agents)
}

pub(crate) fn remote_folder(root: &Path) -> Option<std::path::PathBuf> {
    crate::read_settings(&root.join("settings.json")).ok()?.remote_agents_folder
}

static ONE_FOLDER: AtomicBool = AtomicBool::new(false);

pub(crate) fn stay_in_the_folder() {
    ONE_FOLDER.store(true, Ordering::SeqCst);
}

pub(crate) fn current_file_scope() -> FileScope {
    if ONE_FOLDER.load(Ordering::SeqCst) {
        return FileScope::Folder;
    }
    match crate::host::worker::current() {
        Some(config) => config.file_scope,
        None => crate::runtime_root().map(|root| file_scope(&root)).unwrap_or_default(),
    }
}
