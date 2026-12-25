use crate::Error;
use rusqlite::{params, Connection, OptionalExtension};
use std::{collections::HashSet, env, path::PathBuf};

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_search_paths(session TEXT PRIMARY KEY,path TEXT NOT NULL)")?;
    Ok(())
}

pub(super) fn keep(db: &Connection, session: &str, terminal: &str) -> Result<(), Error> {
    if joined(terminal).is_some() {
        db.execute("INSERT INTO host_search_paths(session,path) VALUES(?1,?2)
            ON CONFLICT(session) DO UPDATE SET path=excluded.path WHERE path!=excluded.path", params![session, terminal])?;
    }
    Ok(())
}

pub(super) fn of(db: &Connection, session: &str) -> Result<Option<String>, Error> {
    Ok(db.query_row("SELECT path FROM host_search_paths WHERE session=?1", [session], |row| row.get(0)).optional()?)
}

pub(crate) fn current() -> Option<String> {
    let terminal = super::worker::current().and_then(|config| config.search_path.clone());
    joined(&terminal.or_else(super::environment::new_search_path)?)
}

fn joined(terminal: &str) -> Option<String> {
    let mut folders: Vec<PathBuf> = env::split_paths(&env::var_os("PATH")?).collect();
    let own = folders.len();
    let mut seen = HashSet::new();
    let theirs: Vec<PathBuf> = env::split_paths(terminal).filter(|folder| seen.insert(folder.clone())).collect();
    let mut place = own;
    for folder in theirs.iter().rev() {
        match folders.iter().position(|known| known == folder) {
            Some(at) if at < place => place = folders[..at].iter().rposition(|known| theirs.contains(known)).map_or(0, |before| before + 1),
            Some(_) => {}
            None => folders.insert(place, folder.clone()),
        }
    }
    if folders.len() == own {
        return None;
    }
    env::join_paths(folders).ok()?.into_string().ok()
}
