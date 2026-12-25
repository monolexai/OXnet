use crate::Error;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS host_ui_settings(session TEXT PRIMARY KEY,auto_retry INTEGER,auto_compact INTEGER)")?;
    let known: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('host_ui_settings') WHERE name='auto_thinking')", [], |r| r.get(0))?;
    if !known {
        db.execute_batch("ALTER TABLE host_ui_settings ADD COLUMN auto_thinking INTEGER")?;
    }
    Ok(())
}

pub(super) fn read(db: &Connection, session: &str, retry: bool, compact: bool) -> Result<Value, Error> {
    let row: Option<(Option<bool>, Option<bool>, Option<bool>)> = db.query_row(
        "SELECT auto_retry,auto_compact,auto_thinking FROM host_ui_settings WHERE session=?1",
        params![session], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?;
    let (retry_override, compact_override, thinking) = row.unwrap_or_default();
    Ok(json!({"autoRetryEnabled":retry_override.unwrap_or(retry),"autoThinking":thinking.unwrap_or(false),
        "autoCompactionEnabled":compact_override.unwrap_or(compact),"appliesTo":"next_request","settingsPersistence":"session"}))
}

pub(super) fn write(db: &Connection, session: &str, retry: Option<bool>, compact: Option<bool>) -> Result<(), Error> {
    db.execute("INSERT INTO host_ui_settings(session,auto_retry,auto_compact) VALUES(?1,?2,?3)
        ON CONFLICT(session) DO UPDATE SET auto_retry=COALESCE(excluded.auto_retry,host_ui_settings.auto_retry),
        auto_compact=COALESCE(excluded.auto_compact,host_ui_settings.auto_compact)", params![session,retry,compact])?;
    Ok(())
}

pub(crate) fn think_automatically(db: &Connection, session: &str, automatically: bool) -> Result<(), Error> {
    db.execute(if automatically {
        "INSERT INTO host_ui_settings(session,auto_thinking) VALUES(?1,1) ON CONFLICT(session) DO UPDATE SET auto_thinking=1"
    } else {
        "UPDATE host_ui_settings SET auto_thinking=NULL WHERE session=?1 AND auto_thinking=1"
    }, [session])?;
    Ok(())
}
