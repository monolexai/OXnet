use crate::Error;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

struct AdmissionView {
    id:String,state:String,execution:Option<String>,prompt:Option<String>,outcome:Option<String>,
    provider:Option<String>,model:Option<String>,thinking:Option<String>,
}
fn admission(db:&Connection,session:&str,running:bool)->Result<Option<AdmissionView>,Error> {
    Ok(db.query_row("SELECT a.id,a.state,a.execution_id,substr(json_extract(a.payload,'$.text'),1,512),x.kind,
        CASE WHEN json_type(a.payload,'$.config.provider')='text' AND length(json_extract(a.payload,'$.config.provider'))<=512 THEN json_extract(a.payload,'$.config.provider') END,
        CASE WHEN json_type(a.payload,'$.config.model')='text' AND length(json_extract(a.payload,'$.config.model'))<=512 THEN json_extract(a.payload,'$.config.model') END,
        CASE WHEN json_type(a.payload,'$.config.thinking')='text' AND length(json_extract(a.payload,'$.config.thinking'))<=512 THEN json_extract(a.payload,'$.config.thinking') END
        FROM admissions a LEFT JOIN execution_outcomes x ON x.operation_id=a.execution_id
        WHERE a.session_id=?1 AND (NOT ?2 OR a.state='running')
        ORDER BY CASE WHEN ?2 THEN a.seq END ASC,a.seq DESC LIMIT 1",
        params![session,running],|r|Ok(AdmissionView {id:r.get(0)?,state:r.get(1)?,execution:r.get(2)?,prompt:r.get(3)?,outcome:r.get(4)?,provider:r.get(5)?,model:r.get(6)?,thinking:r.get(7)?})).optional()?)
}
fn model_observation(displayed:Option<&AdmissionView>,metadata:&Value)->Value {
    let clean=|v:Option<&str>|v.filter(|s|!s.is_empty() && s.chars().count()<=512 && !s.chars().any(char::is_control)).map(str::to_owned);
    let configured=json!({"provider":clean(metadata["provider"].as_str()),"model":clean(metadata["model"].as_str()),"thinking":clean(metadata["thinking"].as_str())});
    match displayed {
        Some(a)=>{
            let selected=json!({"provider":clean(a.provider.as_deref()),"model":clean(a.model.as_deref()),"thinking":clean(a.thinking.as_deref())});
            let complete=["provider","model","thinking"].iter().all(|key|selected[key].is_string());
            json!({"source":if complete {"admission"}else{"unavailable"},"admission_id":a.id,
                "selected":if complete {selected}else{Value::Null},"configured":configured})
        },
        None=>json!({"source":"session_preference","admission_id":null,"selected":configured,"configured":configured}),
    }
}

pub(super) fn summary(db: &Connection, session: &str) -> Result<Value, Error> {
    if !super::runtime::identity(session) { return Err(Error::Usage("invalid management session".into())); }
    let row: Option<(i64,Option<String>,Option<String>)> = db.query_row(
        "SELECT s.revision, s.metadata, CASE WHEN h.format_version>=2 THEN h.document END
        FROM session_heads s LEFT JOIN session_documents h ON h.session_id=s.thread_id WHERE s.thread_id=?1",
        [session], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let (revision, metadata, head)=row.ok_or_else(||Error::Conflict("management session missing".into()))?;
    let metadata:Value=metadata.and_then(|s|serde_json::from_str(&s).ok()).filter(Value::is_object).unwrap_or(Value::Null);
    let head:Value=head.and_then(|s|serde_json::from_str(&s).ok()).unwrap_or(Value::Null);
    let clip=|v:&Value|v.as_str().map(|s|s.chars().filter(|c|!c.is_control()).take(512).collect::<String>());
    let boot:String=db.query_row("SELECT boot FROM host_incarnation WHERE singleton=1",[],|r|r.get(0))?;
    let gate=super::lifecycle::state(db,session)?;
    let parent:Option<String>=db.query_row("SELECT o.session_id FROM execution_children c JOIN operations o ON o.id=c.parent_execution WHERE c.child_session=?1",[session],|r|r.get(0)).optional()?;
    let latest=admission(db,session,false)?;
    let running=admission(db,session,true)?;
    let displayed=running.as_ref().or(latest.as_ref());
    let model_observation=model_observation(displayed,&metadata);
    let (usage,usage_unavailable_reason)=match displayed {
        Some(admission)=>crate::journal::Journal::management_attempt_usage(db,session,&admission.id,admission.execution.as_deref())?,
        None=>(Value::Null,Some("session has no displayed admission")),
    };
    let queued:u64=db.query_row("SELECT COUNT(*) FROM admissions WHERE session_id=?1 AND state='queued'",[session],|r|r.get(0))?;
    let active:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions WHERE session_id=?1 AND state IN ('queued','running'))",[session],|r|r.get(0))?;
    let waiting:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM execution_children c JOIN operations o ON o.id=c.parent_execution WHERE o.session_id=?1 AND c.state='waiting')",[session],|r|r.get(0))?;
    let quarantine:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM host_verification_quarantine WHERE session_id=?1) OR EXISTS(SELECT 1 FROM admissions a JOIN execution_outcomes x ON x.operation_id=a.execution_id WHERE a.session_id=?1 AND x.kind='uncertain')",[session],|r|r.get(0))?;
    let prior_boot:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admissions a JOIN execution_segments e ON e.operation_id=a.execution_id WHERE a.session_id=?1 AND a.state='running' AND e.boot!=?2)",params![session,boot],|r|r.get(0))?;
    let child_attention:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM admission_families root
        JOIN admission_families child ON child.family=root.family AND child.depth>root.depth
        JOIN admissions a ON a.session_id=child.session_id AND a.id=child.admission_id
        JOIN approval_requests p ON p.operation_id=a.execution_id
        WHERE root.session_id=?1 AND p.decision='pending')",[session],|r|r.get(0))?;
    let approvals:u64=db.query_row("SELECT COUNT(*) FROM approval_requests a JOIN operations o ON o.id=a.operation_id WHERE o.session_id=?1 AND a.decision='pending'",[session],|r|r.get(0))?;
    let attention=approvals+crate::journal::questions::attention(db,session)?.len() as u64;
    let result:Option<String>=db.query_row("SELECT substr(text,1,512) FROM messages WHERE thread_id=?1 AND role='assistant' ORDER BY seq DESC LIMIT 1",[session],|r|r.get(0)).optional()?;
    let HistoryFacts {first:first_message,count:message_count,activity}=history_facts(db,session,&head["header"])?;
    let title=clip(&metadata["title"]).filter(|title|!title.is_empty());
    let named=title.as_deref().is_some_and(|title|first_message.as_deref()
        .is_none_or(|first|title!=first.lines().next().unwrap_or("").trim().chars().take(72).collect::<String>()));
    let source=head["header"]["parentSession"].as_str().filter(|id|super::runtime::identity(id)).map(str::to_owned);
    let status=if attention>0 || quarantine || child_attention {"needs_you"}else if prior_boot {"unknown"}else if active || waiting {"working"}else {"unknown"};
    Ok(json!({"version":2,"session":session,"revision":revision,"boot":boot,"gate":gate,
        "model":model_observation["selected"]["model"],"provider":model_observation["selected"]["provider"],"model_observation":model_observation,"title":clip(&metadata["title"]),
        "cwd":clip(&head["header"]["cwd"]),"updated_at":clip(&metadata["updated_at"]),
        "parent_session":parent,"operation":running.as_ref().map(|v|&v.id),"latest_admission":latest.as_ref().map(|v|&v.id),"queued_count":queued,"admission_state":displayed.map(|v|&v.state),
        "execution":displayed.and_then(|v|v.execution.as_ref()),"prompt":displayed.and_then(|v|v.prompt.as_ref()),
        "result":result,"outcome":displayed.and_then(|v|v.outcome.as_ref()),"status":status,
        "idle":!active && !waiting && !quarantine && !prior_boot,"waiting_children":waiting,
        "child_attention":child_attention,"attention_count":attention,"integrity_unknown":quarantine,
        "usage":usage,"usage_unavailable_reason":usage_unavailable_reason,
        "first_message":first_message.map(|first|first.chars().filter(|c|!c.is_control()||*c=='\n').take(512).collect::<String>()),
        "message_count":message_count,"named":named,"source_session":source,"activity_ms":activity,
        "loaded":null,"observation_only":true,"summary_source":"canonical_admission_and_tape","metadata_available":!metadata.is_null()}))
}

#[derive(Default)]
struct HistoryFacts { first:Option<String>, count:Option<u32>, activity:Option<i64> }

fn history_facts(db:&Connection,session:&str,header:&Value)->Result<HistoryFacts,Error> {
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_nodes')",[],|r|r.get(0))?;
    if !exists {return Ok(HistoryFacts::default());}
    let count:u32=db.query_row("SELECT COUNT(*) FROM history_nodes WHERE session_id=?1 AND kind='message'",[session],|r|r.get(0))?;
    let payload:Option<Vec<u8>>=db.query_row("SELECT payload FROM history_nodes WHERE session_id=?1 AND kind='message'
        AND CASE WHEN json_valid(CAST(payload AS TEXT)) THEN json_extract(CAST(payload AS TEXT),'$.message.role') END='user'
        ORDER BY seq LIMIT 1",[session],|r|r.get(0)).optional()?;
    let first=payload.and_then(|raw|serde_json::from_slice::<Value>(&raw).ok())
        .map(|entry|crate::session::entry_user_text(&entry));
    let latest:Option<i64>=db.query_row("SELECT CASE WHEN json_type(p,'$.message.timestamp') IN ('integer','real')
            THEN CAST(json_extract(p,'$.message.timestamp') AS INTEGER)
            ELSE CAST(ROUND((julianday(json_extract(p,'$.timestamp'))-2440587.5)*86400000) AS INTEGER) END
        FROM (SELECT seq, CAST(payload AS TEXT) AS p FROM history_nodes
            WHERE session_id=?1 AND kind='message')
        WHERE json_valid(p) AND json_extract(p,'$.message.role') IN ('user','assistant')
        ORDER BY seq DESC LIMIT 1",[session],|r|r.get::<_,Option<i64>>(0)).optional()?.flatten();
    let began:Option<i64>=match header["timestamp"].as_str() {
        Some(timestamp)=>db.query_row("SELECT CAST(ROUND((julianday(?1)-2440587.5)*86400000) AS INTEGER)",[timestamp],|r|r.get(0))?,
        None=>None,
    };
    Ok(HistoryFacts {first,count:Some(count),activity:latest.or(began)})
}

const PAGE:usize=32;

pub(super) fn detail(db:&Connection,session:&str,cursor:Option<&str>,approvals_only:bool)->Result<Value,Error> {
    let tx=db.unchecked_transaction()?;
    let mut result=if approvals_only {
        if !super::runtime::identity(session) {return Err(Error::Usage("invalid management session".into()));}
        let boot:String=tx.prepare_cached("SELECT boot FROM host_incarnation JOIN session_heads ON thread_id=?1 WHERE singleton=1")?
            .query_row([session],|r|r.get(0)).optional()?.ok_or_else(||Error::Conflict("management session missing".into()))?;
        json!({"session":session,"boot":boot})
    } else {
        let mut full=summary(&tx,session)?;
        attach_role(&tx,session,&mut full)?;
        full
    };
    let (stage,after)=match cursor.and_then(|cursor|cursor.split_once(':')) {
        Some(("a",after))=>(1,after),
        Some(("q",after))=>(2,after),
        Some(("c",after))=>(0,after),
        _=>(0,""),
    };
    let mut room=PAGE+1;
    let mut ids=Vec::new();
    if stage==0 && !approvals_only {
        let mut stmt=tx.prepare("SELECT c.child_session FROM execution_children c JOIN operations o ON o.id=c.parent_execution WHERE o.session_id=?1 AND c.child_session>?2 ORDER BY c.child_session LIMIT ?3")?;
        ids=stmt.query_map(params![session,after,room],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
        room-=ids.len();
    }
    let mut attention=Vec::new();
    if stage<=1 && room>0 {
        let after=if stage==1 {after}else{""};
        let mut stmt=tx.prepare_cached("SELECT substr(a.id,1,128),substr(a.operation_id,1,128),substr(a.call_id,1,1024),a.expires_ms,substr(json_extract(a.writer,'$.boot') || ':' || json_extract(a.writer,'$.connection') || ':' || json_extract(a.writer,'$.epoch'),1,256) FROM approval_requests a JOIN operations o ON o.id=a.operation_id WHERE o.session_id=?1 AND a.decision='pending' AND substr(a.id,1,128)>?2 ORDER BY substr(a.id,1,128) LIMIT ?3")?;
        attention=stmt.query_map(params![session,after,room],|r|Ok(json!({"kind":"approval","request":r.get::<_,String>(0)?,"execution":r.get::<_,String>(1)?,"call":r.get::<_,String>(2)?,"expires_ms":r.get::<_,u64>(3)?,"connection":r.get::<_,String>(4)?})))?.collect::<Result<Vec<_>,_>>()?;
        if !approvals_only {
            attention.extend(crate::journal::questions::attention(&tx,session)?.into_iter().filter(|row|row["request"].as_str().is_some_and(|request|request>after)));
            attention.sort_by(|a,b|a["request"].as_str().cmp(&b["request"].as_str()));
            attention.truncate(room);
        }
        room-=attention.len();
    }
    let mut queued=Vec::new();
    if room>0 && !approvals_only {
        let after=if stage==2 {after.parse::<i64>().unwrap_or(0)}else{0};
        let mut stmt=tx.prepare("SELECT seq,id,substr(json_extract(payload,'$.text'),1,512) FROM admissions WHERE session_id=?1 AND state='queued' AND seq>?2 ORDER BY seq LIMIT ?3")?;
        queued=stmt.query_map(params![session,after,room],|r|Ok((r.get::<_,i64>(0)?,json!({"id":r.get::<_,String>(1)?,"preview":r.get::<_,Option<String>>(2)?}))))?.collect::<Result<Vec<_>,_>>()?;
        room-=queued.len();
    }
    let next=(room==0).then(||{
        if queued.pop().is_none() && attention.pop().is_none() {ids.pop();}
        queued.last().map(|(seq,_)|format!("q:{seq}"))
            .or_else(||attention.last().map(|row|format!("a:{}",row["request"].as_str().unwrap_or(""))))
            .or_else(||ids.last().map(|id|format!("c:{id}")))
    }).flatten();
    result["attention"]=json!(attention);
    result["next_cursor"]=json!(next);
    if approvals_only {tx.commit()?;return Ok(result);}
    let children=ids.iter().filter_map(|id|{let mut value=summary(&tx,id).ok()?;attach_role(&tx,id,&mut value).ok()?;Some(value)}).collect::<Vec<_>>();
    result["children"]=json!(children);
    result["queued_admissions"]=json!(queued.into_iter().map(|(_,row)|row).collect::<Vec<_>>());
    tx.commit()?;result["continuation"]=crate::journal::adoption::observation(db,session)?;Ok(result)
}
fn attach_role(db:&Connection,session:&str,value:&mut Value)->Result<(),Error> {
    let displayed=value["operation"].as_str().or(value["latest_admission"].as_str()).map(str::to_owned);
    value["role_observation"]=match displayed.map(|operation|super::role_observation::read(db,session,&operation)).transpose() {
        Ok(observation)=>serde_json::to_value(observation.flatten())?,
        Err(error @ (Error::Sqlite(_)|Error::Io(_)|Error::Transaction(_)))=>return Err(error),
        Err(_)=>Value::Null,
    };
    Ok(())
}

pub(super) fn older(db:&Connection,after:Option<String>,limit:u16)->Result<Value,Error> {
    use crate::session::ox_record;
    let mut kept=db.prepare_cached("SELECT 1 FROM session_heads WHERE thread_id=?1")?;
    let (mut rows,mut last,mut more)=(Vec::new(),None,false);
    for (id,(modified,path)) in ox_record::listed() {
        if after.as_ref().is_some_and(|after|id<=*after) || kept.exists([&id])? {continue;}
        if rows.len()>=usize::from(limit.clamp(1,100)) {more=true;break;}
        if let Some(summary)=ox_record::summary(modified,&path) {rows.push(json!({"session":id,"summary":summary}));}
        last=Some(id);
    }
    Ok(json!({"sessions":rows,"has_more":more,"next_cursor":last}))
}
pub(super) fn catalog(db:&Connection,after:Option<String>,limit:u16)->Result<Value,Error> {
    let limit=limit.clamp(1,100);
    let after=after.filter(|s|super::runtime::identity(s));
    let tx=db.unchecked_transaction()?;
    let mut stmt=tx.prepare("SELECT thread_id FROM session_heads s
        WHERE thread_id>?1 AND CASE WHEN json_valid(s.metadata) THEN json_type(s.metadata,'$.catalogArchived') IS NULL ELSE 1 END
        AND NOT EXISTS(SELECT 1 FROM execution_children c WHERE c.child_session=s.thread_id)
        ORDER BY thread_id LIMIT ?2")?;
    let mut ids=stmt.query_map(params![after.unwrap_or_default(),u32::from(limit)+1],|r|r.get::<_,Option<String>>(0))?.collect::<Result<Vec<_>,_>>()?.into_iter().flatten().collect::<Vec<_>>();
    let mut more=ids.len()>usize::from(limit);ids.truncate(usize::from(limit));drop(stmt);
    let mut rows=Vec::with_capacity(ids.len());
    let mut bytes=0;let mut last:Option<&String>=None;
    for id in &ids {
        let summary=match summary(&tx,id) {
            Ok(summary)=>summary,
            Err(error @ (Error::Sqlite(_)|Error::Io(_)|Error::Transaction(_)))=>return Err(error),
            Err(error)=>json!({"session":id,"title":"summary unreadable","unreadable":error.to_string()}),
        };
        if summary["message_count"]==0 && summary["latest_admission"].is_null() && summary["title"].as_str().is_none_or(str::is_empty) {last=Some(id);continue;}
        let row=json!({"session":id,"revision":summary["revision"],"summary":summary});
        let size=serde_json::to_vec(&row)?.len();
        if !rows.is_empty() && bytes+size>512*1024 {more=true;break;}
        bytes+=size;rows.push(row);last=Some(id);
    }
    tx.commit()?;
    Ok(json!({"sessions":rows,"after":last,"has_more":more,"next_cursor":if more {last}else{None},
        "scope":"canonical_root_sessions","total":null,"observation_only":true,"summary_version":2}))
}

