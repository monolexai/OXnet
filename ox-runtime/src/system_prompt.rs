use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub fn agent_dir() -> PathBuf {
    if let Ok(path) = std::env::var("OX_CODING_AGENT_DIR") {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    ox_resources::Config::default_agent_dir().unwrap_or_else(|| PathBuf::from(".ox"))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Inputs {
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rendered: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    custom: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    append: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    context: Vec<ox_resources::ContextFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    skills: Vec<ox_resources::system::CapturedSkill>,
}

impl Inputs {
    pub(crate) fn append_native(&mut self,text:&str){
        self.native=Some(text.to_owned());
    }
    pub(crate) fn append_role(&mut self,instructions:&str)->Result<(),crate::Error> {
        let native=self.native.take();let base=self.render(&[]);self.native=native;
        let mut rendered=base?;
        rendered.push_str("\n\nRole instructions:\n");rendered.push_str(instructions);
        self.rendered=Some(rendered);Ok(())
    }
    pub fn render(&self, _tool_names: &[&str]) -> Result<String, crate::Error> {
        let mut rendered = match &self.rendered {
            Some(rendered) => rendered.clone(),
            None => ox_resources::system::compose_captured(
                self.custom.as_deref(),
                self.append.as_deref(),
                _tool_names,
                &self.cwd,
                &self.context,
                &self.skills,
                "OX",
            )
            .map_err(resource_error)?,
        };
        if let Some(native)=&self.native {rendered.push_str(native);}
        Ok(rendered)
    }
}

pub fn for_turn(custom: Option<&str>, tool_names: &[&str]) -> Result<String, crate::Error> {
    let cwd = crate::execution_context::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    capture_inputs_for(custom, &cwd, &agent_dir(), tool_names, crate::host::limits::current().bare())?.render(tool_names)
}

fn own_opening(cwd: &Path, config: &ox_resources::Config) -> Result<Option<String>, String> {
    if ox_resources::trust::decision(cwd, config)? {
        if let Some(text) = ox_resources::read(&cwd.join(".ox/SYSTEM.md"))? {
            return Ok(Some(text));
        }
    }
    ox_resources::read(&config.agent_dir.join("SYSTEM.md"))
}

fn compose(
    custom: Option<&str>,
    cwd: &Path,
    config: &ox_resources::Config,
    tool_names: &[&str],
    bare: bool,
) -> Result<String, String> {
    let custom = custom.filter(|text| !text.is_empty());
    if bare {
        let opening = custom.map_or_else(|| ox_resources::default_prompt::build_for_runtime(tool_names, "OX"), str::to_owned);
        return Ok(format!("{opening}\nCurrent working directory: {}", cwd.display().to_string().replace('\\', "/")));
    }
    let own = if custom.is_none() { own_opening(cwd, config)? } else { None };
    let files = ox_resources::load_for_host(cwd, config)?;
    ox_resources::system::compose_for_host(custom.or(own.as_deref()), tool_names, cwd, config, &files, "OX")
}

pub fn capture_inputs_for(
    custom: Option<&str>,
    cwd: &Path,
    agent: &Path,
    tool_names: &[&str],
    bare: bool,
) -> Result<Inputs, crate::Error> {
    let agent = if agent.is_absolute() {
        agent.to_path_buf()
    } else {
        cwd.join(agent)
    };
    let config = ox_resources::Config { agent_dir: agent };
    let rendered = compose(custom, cwd, &config, tool_names, bare).map_err(resource_error)?;
    Ok(Inputs {
        cwd: cwd.to_path_buf(),
        rendered: Some(rendered),
        native: None,
        custom: None,
        append: None,
        context: Vec::new(),
        skills: Vec::new(),
    })
}

pub(crate) fn read_text(path: &Path) -> Result<Option<String>, crate::Error> {
    ox_resources::read(path).map_err(resource_error)
}

fn resource_error(error: String) -> crate::Error {
    if error.contains("exceed") || error.contains("budget") || error.contains("limit") {
        crate::Error::Budget(error)
    } else {
        crate::Error::Usage(error)
    }
}

