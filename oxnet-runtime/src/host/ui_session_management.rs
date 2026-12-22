use crate::Error;
use oxv1_wire::host::Writer;
use rusqlite::{Connection, TransactionBehavior, params};
use serde_json::{Value, json};
use std::path::Path;

pub(super) fn mutate(root:&Path,writer:&Writer,session:&str,name:Option<&str>,clock:impl FnOnce()->u64,
    custody:impl Fn(&str)->Result<bool,Error>)->Result<Value,Error> {
    if !super::runtime::identity(session) || writer.session==session {
        return Err(Error::Usage("catalog mutation requires an inactive native session ID".into()));
    }
    let name=name.map(str::trim);
    if name.is_some_and(|name| name.is_empty() || name.chars().any(char::is_control)) {
        return Err(Error::Usage("session name must be nonempty without controls".into()));
    }
    let _lease=crate::execution_lease::ExecutionLease::acquire_admin(root,session)?;
    let mut db=Connection::open(crate::tape::path(root))?;
    db.execute_batch("PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL;")?;
    let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now=clock();
    super::store::check_writer(&tx,writer,now)?;
    let held:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_writers WHERE session_id=?1 AND boot=?2 AND expires>?3)",
        params![session,writer.boot,now],|row|row.get(0))?;
    let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",
        [session],|row|row.get(0))?;
    let child:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_children WHERE child_session=?1)",
        [session],|row|row.get(0))?;
    if held || active || child {return Err(Error::Custody("inactive catalog mutation blocked by writer, admission, or child custody".into()));}
    let descendants=descendants(&tx,session)?;
    for descendant in &descendants {
        let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",
            [descendant],|row|row.get(0))?;
        if active || custody(descendant)? {return Err(Error::Custody("inactive catalog mutation blocked by unsettled child custody".into()));}
        crate::execution_lease::check_admin_state(&tx,descendant)?;
    }
    if remote_child_waiting(&tx,session,&descendants)? {
        return Err(Error::Custody("inactive catalog mutation blocked by unsettled remote child custody".into()));
    }
    let raw:String=tx.query_row("SELECT metadata FROM session_heads WHERE thread_id=?1",
        [session],|row|row.get(0))?;
    let mut metadata:Value=serde_json::from_str(&raw)?;
    if !metadata.is_object() {
        return Err(Error::Custody("catalog mutation requires a canonical root session".into()));
    }
    let timestamp=crate::session::iso_now();
    metadata["updated_at"]=json!(timestamp);
    let (history_revision,document):(i64,String)=tx.query_row("SELECT revision,document FROM session_documents WHERE session_id=?1",
            [session],|row|Ok((row.get(0)?,row.get(1)?)))?;
    let mut document:Value=serde_json::from_str(&document)?;
    if !document["header"].is_object() {
        return Err(Error::Custody("catalog mutation requires root history".into()));
    }
    let response=if let Some(name)=name {
        let next=history_revision.checked_add(1).ok_or_else(||Error::Custody("history revision exhausted".into()))?;
        document["header"]["name"]=json!(name);
        tx.execute("UPDATE session_documents SET revision=?2,document=?3 WHERE session_id=?1",params![session,next,document.to_string()])?;
        tx.execute("INSERT INTO history_commits(session_id,revision) VALUES(?1,?2)",params![session,next])?;
        metadata["title"]=json!(name);
        json!({"sessionId":session,"name":name,"renamed":true,"currentSession":false})
    } else {
        metadata["catalogArchived"]=json!({"at":timestamp,"bySession":writer.session,"boot":writer.boot});
        json!({"sessionId":session,"archived":true,"deleted":false,
            "message":"Session archived; history and effects retained for audit"})
    };
    let revision=crate::tape::update_snapshot_metadata_in(&tx,session,&metadata.to_string())?;
    tx.commit()?;
    crate::project_envelope_metadata(session,root,&crate::session::jsonl_path(&root.join("sessions"),session).with_file_name("envelope.json"),revision)?;
    Ok(response)
}

const MAX_DESCENDANT_DEPTH:i64=64;
fn table(db:&Connection,name:&str)->Result<bool,Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",[name],|row|row.get(0))?)
}
fn descendants(db:&Connection,session:&str)->Result<Vec<String>,Error> {
    let family=table(db,"admission_families")? && table(db,"family_graph_policies")?;
    let family=if family {"UNION SELECT f.session_id,1 FROM family_graph_policies g JOIN admission_families f ON f.family=g.family
        WHERE g.root_session=?1 AND f.depth>0 AND f.session_id<>?1"} else {""};
    let mut query=db.prepare(&format!("WITH RECURSIVE d(session_id,depth) AS (
        SELECT c.child_session,1 FROM execution_children c JOIN operations o ON o.id=c.parent_execution WHERE o.session_id=?1
        UNION SELECT c.child_session,d.depth+1 FROM d JOIN operations o ON o.session_id=d.session_id
            JOIN execution_children c ON c.parent_execution=o.id WHERE d.depth<?2)
        SELECT session_id,MAX(depth) FROM (SELECT session_id,depth FROM d {family}) GROUP BY session_id"))?;
    let rows=query.query_map(params![session,MAX_DESCENDANT_DEPTH],|row|Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?)))?;
    let mut found=Vec::new();
    for row in rows {
        let (descendant,depth)=row?;
        if depth>=MAX_DESCENDANT_DEPTH {
            return Err(Error::Custody("inactive catalog mutation blocked: descendant custody unknown beyond its bound".into()));
        }
        found.push(descendant);
    }
    Ok(found)
}
fn remote_child_waiting(db:&Connection,session:&str,descendants:&[String])->Result<bool,Error> {
    if !table(db,"family_remote_child_relations")? {return Ok(false);}
    let settled=if table(db,"family_remote_child_credit")? {"AND NOT EXISTS(SELECT 1 FROM family_remote_child_credit k
        WHERE k.family=r.family AND k.child_id=r.child_id AND k.state='settled')"} else {""};
    let mut query=db.prepare(&format!("SELECT EXISTS(SELECT 1 FROM family_remote_child_relations r JOIN operations o
        ON o.id=r.parent_execution WHERE o.session_id=?1 AND r.state<>'joined' {settled})"))?;
    for owner in std::iter::once(session).chain(descendants.iter().map(String::as_str)) {
        if query.query_row([owner],|row|row.get::<_,bool>(0))? {return Ok(true);}
    }
    Ok(false)
}

