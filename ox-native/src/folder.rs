use std::path::{Component, PathBuf};

pub fn present(recorded: PathBuf) -> PathBuf {
    if recorded.is_dir() { return recorded; }
    let Some(home) = crate::home().map(PathBuf::from) else { return recorded };
    let mut names = recorded.components().filter(|part| matches!(part, Component::Normal(_)));
    let of_an_account = names.next().is_some_and(|homes| matches!(homes.as_os_str().to_str(), Some("Users" | "home")))
        && names.next().is_some();
    let here = if of_an_account { names.fold(home, |folder, name| folder.join(name)) } else { home };
    here.ancestors().find(|folder| folder.is_dir()).map_or(recorded, PathBuf::from)
}
