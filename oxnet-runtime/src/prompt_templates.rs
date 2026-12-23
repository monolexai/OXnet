use std::path::{Path, PathBuf};

pub fn expand_user(text: &str) -> Result<String, crate::Error> {
    let cwd = crate::execution_context::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    expand_user_in(
        text,
        &crate::system_prompt::agent_dir(),
        &cwd,
    )
}

pub(crate) fn expand_user_in(
    text: &str,
    agent: &Path,
    cwd: &Path,
) -> Result<String, crate::Error> {
    let agent = if agent.is_absolute() {
        agent.to_path_buf()
    } else {
        cwd.join(agent)
    };
    let config = ox_resources::Config { agent_dir: agent };
    let expanded =
        ox_resources::skills::expand_command(text, cwd, &config)
            .map_err(resource_error)?;
    ox_resources::templates::expand_for_host(&expanded, cwd, &config)
        .map_err(resource_error)
}

fn resource_error(error: String) -> crate::Error {
    if error.contains("exceed") || error.contains("budget") || error.contains("limit") {
        crate::Error::Budget(error)
    } else {
        crate::Error::Usage(error)
    }
}
