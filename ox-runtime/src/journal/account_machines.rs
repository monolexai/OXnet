use super::*;
use ox_host_wire::{remote::EndpointRef, remote_management::Machine};

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS account_machines(
    endpoint_id TEXT PRIMARY KEY,name TEXT NOT NULL,endpoint TEXT NOT NULL,seen_at INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS account_machine_hosts(endpoint_id TEXT PRIMARY KEY,host_name TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS account_machines_named(endpoint_id TEXT PRIMARY KEY,until INTEGER NOT NULL)";
const NAMED_FOR_MS: u64 = 30_000;

pub(crate) fn remember_in(tx: &Transaction<'_>, endpoint: &EndpointRef, now: u64) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO account_machines(endpoint_id,name,endpoint,seen_at) VALUES(?1,?2,?3,?4)
        ON CONFLICT(endpoint_id) DO UPDATE SET endpoint=excluded.endpoint,seen_at=excluded.seen_at",
        params![endpoint.endpoint_id, endpoint.device_id, serde_json::to_string(endpoint)?, now],
    )?;
    Ok(())
}

pub(crate) fn replace_in(tx: &Transaction<'_>, machines: &[Machine], now: u64) -> Result<(), Error> {
    tx.execute("DELETE FROM account_machines", [])?;
    tx.execute("DELETE FROM account_machine_hosts", [])?;
    for machine in machines {
        tx.execute(
            "INSERT OR REPLACE INTO account_machines(endpoint_id,name,endpoint,seen_at) VALUES(?1,?2,?3,?4)",
            params![machine.endpoint.endpoint_id, machine.name, serde_json::to_string(&machine.endpoint)?, now],
        )?;
        if let Some(host_name) = &machine.host_name {
            tx.execute("INSERT OR REPLACE INTO account_machine_hosts(endpoint_id,host_name) VALUES(?1,?2)",
                params![machine.endpoint.endpoint_id, host_name])?;
        }
    }
    Ok(())
}

pub(crate) fn list(db: &Connection) -> Result<Vec<(String, EndpointRef)>, Error> {
    let mut query = db.prepare_cached("SELECT name,endpoint FROM account_machines ORDER BY seen_at DESC,endpoint_id")?;
    let rows = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
    let Some(own) = super::remote::endpoint(db)?.map(|binding| binding.endpoint) else { return Ok(Vec::new()) };
    let mut machines = Vec::new();
    for row in rows {
        let (name, endpoint) = row?;
        let endpoint: EndpointRef = serde_json::from_str(&endpoint)?;
        if endpoint.account_subject == own.account_subject && endpoint.endpoint_id != own.endpoint_id {
            machines.push((name, endpoint));
        }
    }
    Ok(machines)
}

pub(crate) fn named_in(db: &Connection, text: &str, now: u64) -> Result<(), Error> {
    let text = text.to_lowercase();
    let mut query = db.prepare_cached("SELECT endpoint_id,name FROM account_machines UNION SELECT endpoint_id,host_name FROM account_machine_hosts")?;
    let known = query.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?.collect::<Result<Vec<_>, _>>()?;
    for (endpoint, _) in known.iter().filter(|(_, name)| has_word(&text, &name.to_lowercase())) {
        db.execute("INSERT OR REPLACE INTO account_machines_named(endpoint_id,until) VALUES(?1,?2)", params![endpoint, now + NAMED_FOR_MS])?;
    }
    Ok(())
}

fn has_word(text: &str, word: &str) -> bool {
    let inside = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    text.match_indices(word).any(|(at, _)| {
        !text[..at].ends_with(inside) && !text[at + word.len()..].starts_with(inside)
    })
}

pub(crate) fn name(db: &Connection, endpoint: &EndpointRef) -> Result<String, Error> {
    Ok(db.query_row("SELECT name FROM account_machines WHERE endpoint_id=?1", [&endpoint.endpoint_id], |row| row.get(0))
        .optional()?.unwrap_or_else(|| endpoint.device_id.clone()))
}

pub(crate) fn find(db: &Connection, name: &str) -> Result<Option<EndpointRef>, Error> {
    let named = list(db)?;
    let taken = named.iter().any(|(known, _)| known.eq_ignore_ascii_case(name));
    let host: Option<String> = db.query_row("SELECT endpoint_id FROM account_machine_hosts WHERE host_name=?1 COLLATE NOCASE", [name], |row| row.get(0)).optional()?;
    Ok(named
        .into_iter()
        .find(|(known, endpoint)| {
            known.eq_ignore_ascii_case(name) || endpoint.endpoint_id == name || endpoint.device_id == name
                || (host.as_ref() == Some(&endpoint.endpoint_id) && !taken)
        })
        .map(|(_, endpoint)| endpoint))
}
