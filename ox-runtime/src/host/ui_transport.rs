use crate::Error;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(super) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_ui_transport(session TEXT PRIMARY KEY,transport TEXT,http_idle_timeout_ms INTEGER)")?;
    Ok(())
}
pub(super) fn default_settings() -> monolex_ai::request_settings::Settings {
    monolex_ai::request_settings::Settings {transport:"auto".into(),http_idle_timeout_ms:Some(300_000)}
}
fn settings(db: &Connection, session: &str) -> Result<monolex_ai::request_settings::Settings, Error> {
    let row: Option<(Option<String>, Option<u64>)> = db.query_row(
        "SELECT transport,http_idle_timeout_ms FROM host_ui_transport WHERE session=?1", params![session],
        |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let (transport, http_idle_timeout_ms) = row.unwrap_or_default();
    let defaults=default_settings();
    let settings = monolex_ai::request_settings::Settings { transport: transport.unwrap_or(defaults.transport), http_idle_timeout_ms: http_idle_timeout_ms.or(defaults.http_idle_timeout_ms) };
    Ok(settings)
}
fn effective_transport<'a>(preference: &'a str, supported: &[&str]) -> &'a str {
    if supported.contains(&preference) { preference } else { "auto" }
}
pub(super) fn read(db: &Connection, session: &str, provider: &str, model: &str) -> Result<Value, Error> {
    let settings = settings(db, session)?;
    let supported = monolex_ai::request_settings::supported_transports(provider,model);
    let transport = effective_transport(&settings.transport,supported);
    Ok(json!({"transport":transport,"httpIdleTimeoutMs":settings.http_idle_timeout_ms.filter(|ms|*ms!=0),
        "supportedTransports":supported,"appliesTo":"next_request"}))
}
pub(super) fn set(db: &Connection, session: &str, transport: Option<String>, http_idle_timeout_ms: Option<u64>, provider: &str, model: &str) -> Result<(), Error> {
    if transport.is_none() && http_idle_timeout_ms.is_none() { return Err(Error::Usage("empty transport setting update".into())); }
    if http_idle_timeout_ms.is_some_and(|ms| ms > i64::MAX as u64) { return Err(Error::Usage("HTTP idle timeout exceeds supported range".into())); }
    if let Some(transport) = &transport {
        monolex_ai::request_settings::Settings { transport:transport.clone(),http_idle_timeout_ms }.validate_for(provider,model)?;
    }
    db.execute("INSERT INTO host_ui_transport(session,transport,http_idle_timeout_ms) VALUES(?1,?2,?3)
        ON CONFLICT(session) DO UPDATE SET transport=COALESCE(excluded.transport,host_ui_transport.transport),
        http_idle_timeout_ms=COALESCE(excluded.http_idle_timeout_ms,host_ui_transport.http_idle_timeout_ms)",
        params![session,transport,http_idle_timeout_ms])?;
    Ok(())
}
pub(super) fn apply(db: &Connection, session: &str, config: &mut super::worker::Config) -> Result<(), Error> {
    let mut settings = settings(db, session)?;
    let supported = monolex_ai::request_settings::supported_transports(&config.provider,&config.model);
    settings.transport = effective_transport(&settings.transport,supported).to_owned();
    config.request_settings = settings;
    Ok(())
}

