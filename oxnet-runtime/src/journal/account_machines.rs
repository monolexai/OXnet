use super::*;
use oxv1_wire::{remote::EndpointRef, remote_management::Machine};

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS account_machines(
    endpoint_id TEXT PRIMARY KEY,name TEXT NOT NULL,endpoint TEXT NOT NULL,seen_at INTEGER NOT NULL)";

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
    for machine in machines {
        tx.execute(
            "INSERT OR REPLACE INTO account_machines(endpoint_id,name,endpoint,seen_at) VALUES(?1,?2,?3,?4)",
            params![machine.endpoint.endpoint_id, machine.name, serde_json::to_string(&machine.endpoint)?, now],
        )?;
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

pub(crate) fn find(db: &Connection, name: &str) -> Result<Option<EndpointRef>, Error> {
    Ok(list(db)?
        .into_iter()
        .find(|(known, endpoint)| {
            known.eq_ignore_ascii_case(name) || endpoint.endpoint_id == name || endpoint.device_id == name
        })
        .map(|(_, endpoint)| endpoint))
}
