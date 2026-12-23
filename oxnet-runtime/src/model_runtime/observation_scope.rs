use super::{Config, Error, Readiness};
use serde::{Deserialize, Serialize};

pub(super) const ABI: &str = "linux-proc-maps-v1";
pub(super) const SCHEMA: &str = "oxv1.local-readiness-observation.v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Backend {
    pub pid: u32,
    pub start_ticks: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Scope {
    pub verifier_abi: String,
    pub os_boot: String,
    pub host_boot: String,
    pub backend: Option<Backend>,
}
impl Scope {
    fn valid(&self) -> bool {
        !self.verifier_abi.is_empty()
            && self.verifier_abi.len() <= 64
            && self
                .verifier_abi
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            && canonical_uuid(&self.os_boot)
            && canonical_uuid(&self.host_boot)
            && self.backend.as_ref().is_none_or(|backend| backend.pid > 0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Context {
    Legacy,
    Local(Option<Scope>),
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    schema: String,
    scope: Option<Scope>,
    readiness: Readiness,
}

fn malformed() -> Error {
    Error::Custody("cached model readiness provenance is malformed".into())
}

fn canonical_uuid(value: &str) -> bool {
    value.len() == 36
        && uuid::Uuid::parse_str(value)
            .ok()
            .is_some_and(|id| id.to_string() == value)
}

pub(super) fn decode(raw: &str, context: &Context) -> Result<Option<Readiness>, Error> {
    if let Ok(readiness) = serde_json::from_str::<Readiness>(raw) {
        return Ok(matches!(context, Context::Legacy).then_some(readiness));
    }
    let envelope: Envelope = serde_json::from_str(raw).map_err(|_| malformed())?;
    if envelope.schema != SCHEMA
        || !envelope.scope.as_ref().is_none_or(Scope::valid)
        || (envelope.scope.is_none() && !matches!(envelope.readiness, Readiness::Waiting { .. }))
    {
        return Err(malformed());
    }
    Ok(match context {
        Context::Local(scope) if envelope.scope == *scope => Some(envelope.readiness),
        _ => None,
    })
}

pub(super) fn encode(context: &Context, readiness: &Readiness) -> Result<String, Error> {
    Ok(match context {
        Context::Legacy => serde_json::to_string(readiness)?,
        Context::Local(Some(scope)) if scope.valid() => serde_json::to_string(&Envelope {
            schema: SCHEMA.into(),
            scope: Some(scope.clone()),
            readiness: readiness.clone(),
        })?,
        Context::Local(None) if matches!(readiness, Readiness::Waiting { .. }) => {
            serde_json::to_string(&Envelope {
                schema: SCHEMA.into(),
                scope: None,
                readiness: readiness.clone(),
            })?
        }
        Context::Local(_) => return Err(malformed()),
    })
}

pub(super) fn project(raw: &str, current: Option<(&str, &str)>) -> Result<Readiness, Error> {
    let envelope: Envelope = serde_json::from_str(raw).map_err(|_| malformed())?;
    let Some(scope) = envelope.scope else {
        return Err(malformed());
    };
    if envelope.schema != SCHEMA || !scope.valid() {
        return Err(malformed());
    }
    if current != Some((&scope.os_boot, &scope.host_boot)) || scope.verifier_abi != ABI {
        return Err(malformed());
    }
    Ok(envelope.readiness)
}

#[cfg(target_os = "linux")]
pub(super) fn current_boots(db: &rusqlite::Connection) -> Result<Option<(String, String)>, Error> {
    use rusqlite::OptionalExtension;
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='host_incarnation')",
        [],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let host: Option<String> = db
        .query_row(
            "SELECT CASE WHEN typeof(boot)='text' AND length(CAST(boot AS BLOB))=36 THEN boot ELSE '' END FROM host_incarnation WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(host) = host.filter(|host| canonical_uuid(host)) else {
        return Ok(None);
    };
    let Ok(os) = super::linux_maps::boot_id() else {
        return Ok(None);
    };
    if !canonical_uuid(&os) {
        return Ok(None);
    }
    Ok(Some((os, host)))
}

pub(super) fn capture(db: &rusqlite::Connection, config: &Config) -> Result<Context, Error> {
    #[cfg(target_os = "linux")]
    if let Some(local) = &config.local_runtime {
        use std::io::Read;
        let Some((os_boot, host_boot)) = current_boots(db)? else {
            return Ok(Context::Local(None));
        };
        let backend = (|| {
            let file = std::fs::File::open(&local.runtime_owner.pid_file).ok()?;
            let mut raw = String::new();
            file.take(33).read_to_string(&mut raw).ok()?;
            if raw.len() > 32 {
                return None;
            }
            let pid = raw.strip_suffix('\n').unwrap_or(&raw).parse().ok()?;
            if pid == 0 {
                return None;
            }
            Some(Backend {
                pid,
                start_ticks: super::linux_maps::process_start_ticks(pid).ok()?,
            })
        })();
        return Ok(Context::Local(Some(Scope {
            verifier_abi: ABI.into(),
            os_boot,
            host_boot,
            backend,
        })));
    }
    let _ = (db, config);
    Ok(Context::Legacy)
}

