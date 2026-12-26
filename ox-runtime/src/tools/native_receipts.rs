use crate::{
    host::{context::Stamp, worker::Config},
    Error,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

pub(super) const PREFIX: &str = "ox-operation:";
const WINDOW: usize = 128;
fn exists(db: &Connection, name: &str) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )?)
}
fn namespace(db: &Connection) -> Result<String, Error> {
    let id = crate::journal::remote::store_identity(db)?;
    Ok(format!("{}/{}", id.root_store_id, id.store_incarnation))
}
fn same_workspace(stamp: &Stamp, raw: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    value["cwd"] == json!(stamp.cwd) && value["root_identity"] == json!(stamp.root_identity)
}
fn boot(db: &Connection, expected: &str) -> Result<(), Error> {
    let actual: String = db.query_row(
        "SELECT boot FROM host_incarnation WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    if actual != expected {
        return Err(Error::Conflict("native evidence Host changed".into()));
    }
    Ok(())
}
fn connection(config: &Config) -> Result<Connection, Error> {
    let path = crate::tape::path(&config.root);
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.busy_timeout(Duration::from_millis(250))?;
    db.execute_batch("BEGIN DEFERRED")?;
    boot(&db, &crate::host::worker::current_work()?.boot)?;
    Ok(db)
}
fn received_result(raw: Option<&str>, recorded: bool) -> (Value, &'static str) {
    let Some(value) = raw.and_then(|v| serde_json::from_str::<Value>(v).ok()) else {
        return (
            Value::Null,
            if recorded {
                "recorded_but_unavailable"
            } else {
                "not_recorded"
            },
        );
    };
    if value["schema"] != "ox.remote.child-result.v1" {
        return (Value::Null, "recorded_unknown_schema");
    }
    let text = value["text"].as_str().unwrap_or_default();
    (
        json!({"schema":value["schema"],"target_execution":value["target_execution"],"terminal":value["terminal"],
        "final_usage":value["final_usage"],"http_requests":value["http_requests"],"result_revision":value["result_revision"],
        "unsettled_effects":value["unsettled_effects"],"text_excerpt":text.chars().take(512).collect::<String>(),
        "text_truncated":text.chars().count()>512,"text_digest":value["text_digest"]}),
        "retained_authenticated_child_result",
    )
}
fn content(
    db: &Connection,
    stamp: &Stamp,
    session: &str,
    operation: &str,
) -> Result<Option<Value>, Error> {
    let row:Option<(u64,String,Option<String>,Option<String>,Option<String>)>=db.query_row(
        "SELECT a.seq,a.state,a.execution_id,
        CASE WHEN json_valid(a.payload) THEN substr(json_extract(a.payload,'$.text'),1,2048) END,
        c.stamp
        FROM admissions a JOIN host_admission_context c ON c.session_id=a.session_id AND c.operation_id=a.id
        WHERE a.session_id=?1 AND a.id=?2 AND a.state IN ('completed','stopped','cancelled','failed')",
        params![session,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((seq, state, execution, request, context)) = row else {
        return Ok(None);
    };
    if !context
        .as_deref()
        .is_some_and(|raw| same_workspace(stamp, raw))
    {
        return Ok(None);
    }
    let mut tools = Vec::<String>::new();
    let mut tool_states = Vec::new();
    let mut local = Vec::new();
    let mut remote = Vec::new();
    let mut answer: Option<String> = None;
    let mut outcome = Value::Null;
    if let Some(ex) = &execution {
        if exists(db, "tool_plans")? {
            let mut q = db.prepare(
                "SELECT DISTINCT name,state FROM tool_plans WHERE operation_id=?1 ORDER BY name,state LIMIT 65",
            )?;
            let rows = q
                .query_map([ex], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (name, state) in rows.into_iter().take(64) {
                if !tools.contains(&name) {
                    tools.push(name.clone());
                }
                tool_states.push(json!({"name":name,"state":state}));
            }
        }
        if exists(db, "model_attempts")? {
            answer = db
                .query_row(
                    "SELECT CASE WHEN json_valid(outcome)
                THEN substr(json_extract(outcome,'$.text'),1,4096) END FROM model_attempts
                WHERE operation_id=?1 AND outcome IS NOT NULL ORDER BY rowid DESC LIMIT 1",
                    [ex],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
        }
        if exists(db, "execution_outcomes")? {
            let value: Option<(String, Option<String>)> = db
                .query_row(
                    "SELECT kind,cause FROM execution_outcomes WHERE operation_id=?1",
                    [ex],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((kind, cause)) = value {
                outcome = json!({"kind":kind,"cause":cause});
            }
        }
        if exists(db, "execution_children")? {
            let mut q=db.prepare("SELECT child_session,kind,state FROM execution_children WHERE parent_execution=?1 ORDER BY ordinal LIMIT 33")?;
            local=q.query_map([ex],|r|Ok(json!({"session":r.get::<_,String>(0)?,"kind":r.get::<_,String>(1)?,"state":r.get::<_,String>(2)?})))?.collect::<Result<Vec<_>,_>>()?;
        }
        if exists(db, "family_remote_child_relations")? {
            let mut q=db.prepare("SELECT child_id,state,result_digest,
                CASE WHEN json_valid(proposal) THEN json_extract(proposal,'$.contract.placement.target.device_id') END,
                CASE WHEN json_valid(result) THEN json_extract(result,'$.terminal') END,
                result,result IS NOT NULL
                FROM family_remote_child_relations WHERE parent_execution=?1 ORDER BY ordinal LIMIT 33")?;
            remote=q.query_map([ex],|r|{
                let raw:Option<String>=r.get(5)?;let (result,status)=received_result(raw.as_deref(),r.get(6)?);
                Ok(json!({"child_id":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?,"result_digest":r.get::<_,Option<String>>(2)?,
                    "target_device":r.get::<_,Option<String>>(3)?,"terminal":r.get::<_,Option<String>>(4)?,"result_body_status":status,"received_result":result}))
            })?.collect::<Result<Vec<_>,_>>()?;
        }
    }
    let truncated = local.len() > 32 || remote.len() > 32;
    local.truncate(32);
    remote.truncate(32);
    let scope = namespace(db)?;
    Ok(Some(
        json!({"schema":"ox.workspace.operation-evidence.v1","path":format!("{PREFIX}{scope}/{session}/{operation}"),
        "workspace":stamp.cwd,"session":session,"operation":operation,"execution":execution,"admission_seq":seq,
        "state":state,"outcome":outcome,"request_excerpt":request,"response_excerpt":answer,"text_is_bounded_excerpt":true,
        "tools":tools,"tool_plan_states":tool_states,"local_children":local,"remote_children":remote,"children_truncated":truncated,
        "verification":"native_journal_observation; model_text_is_not_independent_goal_proof","execution_authority":"none"}),
    ))
}
fn public_record(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.remove("request_excerpt");
    }
    value
}
fn digest(value: &Value) -> Result<String, Error> {
    Ok(format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(value)?)
    ))
}
fn read_in(
    db: &Connection,
    stamp: &Stamp,
    path: &str,
) -> Result<Value, Error> {
    let relative = path
        .strip_prefix(PREFIX)
        .ok_or_else(|| Error::Usage("invalid native evidence reference".into()))?;
    let parts: Vec<_> = relative.split('/').collect();
    if parts.len() != 4
        || parts.iter().any(|s| s.is_empty() || s.len() > 256)
        || format!("{}/{}", parts[0], parts[1]) != namespace(db)?
    {
        return Err(Error::Deny(
            "native evidence reference belongs to another store or incarnation".into(),
        ));
    }
    let mut value =
        public_record(content(db, stamp, parts[2], parts[3])?.ok_or_else(|| {
            Error::Deny("no terminal execution in this admitted workspace".into())
        })?);
    let actual = digest(&value)?;
    value["digest"] = json!(actual);
    Ok(value)
}
pub(super) fn read(
    config: &Config,
    stamp: &Stamp,
    path: &str,
) -> Result<Value, Error> {
    read_in(&connection(config)?, stamp, path)
}
fn search_in(
    db: &Connection,
    stamp: &Stamp,
    query: Option<&str>,
    offset: usize,
    limit: usize,
) -> Result<Value, Error> {
    let mut q =
        db.prepare("SELECT session_id,id FROM admissions ORDER BY seq DESC LIMIT ?1 OFFSET ?2")?;
    let refs = q
        .query_map(params![WINDOW as i64, offset as i64], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let scanned = refs.len();
    let terms = query
        .map(super::native_discovery::words)
        .unwrap_or_default();
    let mut found = Vec::new();
    for (session, operation) in refs {
        let Some(value) = content(db, stamp, &session, &operation)? else {
            continue;
        };
        let has_remote = value["remote_children"]
            .as_array()
            .is_some_and(|v| !v.is_empty());
        let hay = format!(
            "{} {} {} {} {} {} {} {} {}",
            value["session"],
            value["operation"],
            value["execution"],
            value["remote_children"],
            value["local_children"],
            value["request_excerpt"].as_str().unwrap_or_default(),
            value["response_excerpt"].as_str().unwrap_or_default(),
            value["tools"],
            if has_remote {
                "remote distributed 원격 머신 Task"
            } else {
                ""
            }
        )
        .to_lowercase();
        let mut score = terms
            .iter()
            .filter(|term| hay.contains(term.as_str()))
            .count();
        if has_remote
            && query.is_some_and(|q| {
                value["remote_children"]
                    .to_string()
                    .to_lowercase()
                    .contains(&q.to_lowercase())
            })
        {
            score += 4;
        } else if has_remote
            && terms
                .iter()
                .any(|t| matches!(t.as_str(), "remote" | "원격" | "머신" | "distributed"))
        {
            score += 2;
        }
        if !terms.is_empty() && score == 0 {
            continue;
        }
        let value = public_record(value);
        let hash = digest(&value)?;
        let seq = value["admission_seq"].as_u64().unwrap_or(0);
        let mut remote_summary = value["remote_children"].clone();
        if let Some(rows) = remote_summary.as_array_mut() {
            for row in rows {
                if let Some(object) = row.as_object_mut() {
                    object.remove("received_result");
                }
            }
        }
        found.push((score,seq,json!({"path":value["path"],"digest":hash,"state":value["state"],"outcome":value["outcome"],"has_native_remote_relation":has_remote,"tools":value["tools"],"remote_children":remote_summary,"local_children":value["local_children"],"snippet":value["response_excerpt"].as_str().unwrap_or_default().chars().take(400).collect::<String>()})));
    }
    found.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let matched = found.len();
    found.truncate(limit);
    Ok(
        json!({"schema":"ox.workspace.operation-search.v1","scope":"this_host_terminal_admissions_in_same_workspace_identity","scanned_admissions":scanned,
        "matches":found.into_iter().map(|v|v.2).collect::<Vec<_>>(),"matches_clipped":matched>limit,
        "read_with":"Evidence operation=read using the returned path and digest","coverage":"bounded_recent_window; not_all_sessions_or_providers","next_offset":(scanned==WINDOW).then_some(offset+WINDOW),
        "pagination":"fresh_read_snapshot_each_call","negative_claim":"No match is not proof that the work never happened."}),
    )
}
pub(super) fn search(
    config: &Config,
    stamp: &Stamp,
    query: Option<&str>,
    offset: usize,
    limit: usize,
) -> Result<Value, Error> {
    search_in(&connection(config)?, stamp, query, offset, limit)
}

