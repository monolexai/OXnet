use crate::{Error, journal::segment::Lease};
use ox_host_wire::remote_child::{Contract, Credit, CreditTicket, Policy};
use rusqlite::{params, Connection, Transaction};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_RECORD: usize = 40 * 1024;
const SCHEMA: &str = "family-remote-child-credit-v1";

fn custody(message: &str) -> Error { Error::Custody(format!("remote child credit: {message}")) }
fn digest(raw: &[u8]) -> String { format!("sha256:{:x}", Sha256::digest(raw)) }

pub(crate) fn init(db: &Connection) -> Result<(), Error> {
    let tx = db.unchecked_transaction()?;
    let tables: Vec<String> = tx.prepare("SELECT name FROM sqlite_master WHERE type='table'
        AND name IN ('family_remote_credit_schema','family_remote_child_credit') ORDER BY name")?
        .query_map([], |row| row.get(0))?.collect::<Result<_, _>>()?;
    if !tables.is_empty() {
        tx.commit()?;
        return Ok(());
    }
    tx.execute_batch("CREATE TABLE family_remote_credit_schema(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,contract TEXT NOT NULL);
        CREATE TABLE family_remote_child_credit(
        family TEXT NOT NULL,child_id TEXT NOT NULL UNIQUE,reservation_id TEXT NOT NULL UNIQUE,
        contract_digest TEXT NOT NULL,contract TEXT NOT NULL,ticket TEXT NOT NULL,
        http_requests INTEGER NOT NULL CHECK(http_requests>0),
        state TEXT NOT NULL CHECK(state IN('reserved','dispatched_unknown','settled')),
        result_digest TEXT,final_usage TEXT,final_http INTEGER CHECK(final_http>=0),
        PRIMARY KEY(family,child_id),
        CHECK((state='settled' AND result_digest IS NOT NULL AND final_usage IS NOT NULL AND final_http IS NOT NULL)
           OR (state!='settled' AND result_digest IS NULL AND final_usage IS NULL AND final_http IS NULL)));
        CREATE INDEX family_remote_credit_family ON family_remote_child_credit(family);")?;
    tx.execute("INSERT INTO family_remote_credit_schema VALUES(1,1,?1)", [SCHEMA])?;
    tx.commit()?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State { Reserved, DispatchedUnknown, Settled }
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Reservation {
    pub family: String,
    pub contract: Contract,
    pub ticket: CreditTicket,
    pub http_requests: u64,
    pub state: State,
    pub result_digest: Option<String>,
    pub final_usage: Option<Credit>,
    pub final_http: Option<u64>,
}

fn text(row: &rusqlite::Row<'_>, index: usize, max: usize) -> rusqlite::Result<String> {
    match row.get_ref(index)? {
        rusqlite::types::ValueRef::Text(value) if value.len() <= max =>
            std::str::from_utf8(value).map(str::to_owned).map_err(|_| rusqlite::Error::InvalidQuery),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}
fn optional_text(row: &rusqlite::Row<'_>, index: usize, max: usize) -> rusqlite::Result<Option<String>> {
    if row.get_ref(index)? == rusqlite::types::ValueRef::Null { Ok(None) } else { text(row,index,max).map(Some) }
}
pub(crate) fn observe(db: &Connection, family: &str) -> Result<Vec<Reservation>, Error> {
    if family.is_empty() || family.len()>128 { return Err(custody("invalid family")); }
    let mut stmt = db.prepare_cached("SELECT child_id,reservation_id,contract_digest,contract,ticket,http_requests,state,
        result_digest,final_usage,final_http FROM family_remote_child_credit WHERE family=?1 ORDER BY child_id")?;
    let mut rows = stmt.query([family])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let contract = Contract::from_slice(text(row,3,MAX_RECORD)?.as_bytes()).map_err(|_|custody("invalid retained contract"))?;
        let ticket: CreditTicket = ox_host_wire::remote::decode_request(text(row,4,MAX_RECORD)?.as_bytes()).map_err(|_|custody("invalid retained ticket"))?;
        let http_requests: u64 = row.get(5)?;
        let state = match text(row,6,32)?.as_str() { "reserved"=>State::Reserved,
            "dispatched_unknown"=>State::DispatchedUnknown,"settled"=>State::Settled,_=>return Err(custody("invalid credit state")) };
        let result_digest = optional_text(row,7,71)?;
        let final_usage = optional_text(row,8,2048)?.map(|raw|
            ox_host_wire::remote::decode_request::<Credit>(raw.as_bytes()).map_err(|_|custody("invalid usage"))).transpose()?;
        let final_http: Option<u64> = row.get(9)?;
        out.push(Reservation { family:family.into(),contract,ticket,http_requests,state,result_digest,final_usage,final_http });
    }
    Ok(out)
}

fn policy(db: &Connection, family: &str) -> Result<Policy, Error> {
    super::family::graph_policy(db,family)?.0.remote.ok_or_else(||custody("accepted family has no remote policy"))
}

fn used(rows: &[Reservation]) -> Result<(Credit,u64,usize),Error> {
    let mut credit=Credit::default(); let mut http=0u64; let mut held=0;
    for row in rows {
        let (amount,calls)=if row.state==State::Settled {
            (row.final_usage.ok_or_else(||custody("final credit missing"))?,row.final_http.ok_or_else(||custody("final HTTP missing"))?)
        } else {
            held+=1;
            (row.contract.credit,if row.contract.schema.account().is_some(){0}else{row.http_requests})
        };
        credit=credit.checked_add(amount).map_err(|_|custody("aggregate credit overflow"))?;
        http=http.checked_add(calls).ok_or_else(||custody("HTTP aggregate overflow"))?;
    }
    Ok((credit,http,held))
}

pub(crate) fn reserve_in(tx: &Transaction<'_>, lease: &Lease,
    contract: &Contract, http_requests: u64) -> Result<Reservation,Error> {
    crate::journal::segment::source(tx,lease)?;
    let (family,depth):(String,u32)=tx.query_row("SELECT family,depth FROM admission_families
        WHERE session_id=?1 AND admission_id=?2",params![lease.work.session,lease.work.operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if contract.schema.account().is_some() {
        contract.validate().map_err(|_|custody("invalid child contract"))?;
        if let Some(old)=observe(tx,&family)?.into_iter().find(|row|row.contract.child_id==contract.child_id) {return Ok(old);}
        return record_in(tx,&family,contract,http_requests);
    }
    if depth!=0 && policy(tx,&family)?.schema.descendant_depth().is_none() { return Err(Error::Deny("remote delegation is root-only in the leaf profile".into())); }
    let endpoint=crate::journal::remote::registered_endpoint(tx,&contract.parent.endpoint)?;
    let raw:String=tx.query_row("SELECT json_extract(payload,'$.config')
        FROM admissions WHERE session_id=?1 AND id=?2 AND execution_id=?3 AND state='running'",
        params![lease.work.session,lease.work.operation,lease.execution],|r|r.get(0))?;
    let config:super::worker::Config=serde_json::from_str(&raw)?;
    config.validate()?;
    let (schema,_,_)=super::remote_descendants::terms(tx,lease,&config)?;
    let remote_policy=config.graph.remote.as_ref().ok_or_else(||Error::Deny("remote policy absent".into()))?;
    let scope_matches=match (remote_policy.schema.continuous(),contract.schema.hosts()) {
        (false,None)=>contract.schema==schema,
        (true,Some(hosts))=>hosts.source_host_boot==lease.work.boot && hosts.source_placement_epoch==endpoint.placement_epoch && contract.schema.unscoped()==schema
            && remote_policy.destinations.iter().any(|d|d.placement==contract.placement && d.grant==contract.receiver_grant
                && d.target_host_boot.as_deref()==Some(hosts.target_host_boot.as_str()) && d.target_placement_epoch==hosts.target_placement_epoch),
        _=>false,
    };
    if !scope_matches {
        return Err(Error::Deny("remote contract differs from native descendant authority".into()));
    }
    let resources=super::resources::load(tx,&lease.work.session,&lease.work.operation)?;
    let names=resources.tool_names.as_deref().ok_or_else(||self::custody("accepted tool snapshot absent"))?;
    if !names.iter().any(|name|name=="Task") { return Err(Error::Deny("parent has no accepted Task authority".into())); }
    super::delegation::grant(&config,names,Some(&contract.tools))?;
    if contract.tools.iter().any(|name|!matches!(name.as_str(),"read"|"ls"|"find"|"grep"|"write"|"edit"|"bash")
        && !(name=="Task" && contract.schema.descendants().is_some())) {
        return Err(Error::Deny("remote contract exceeds the leaf tool profile".into()));
    }
    let model=crate::model_runtime::remote_child_identity(&config)?;
    if contract.model!=model || contract.thinking!=config.thinking
        || contract.role_digest!=digest(&serde_json::to_vec(&resources.role)?) {
        return Err(Error::Deny("remote contract differs from accepted model/role".into()));
    }
    if !observe(tx,&family)?.iter().any(|row|row.contract.child_id==contract.child_id){
        super::remote_target::check_descendant_reservation(tx,&lease.execution,contract)?;
    }
    reserve_terms(tx,&family,contract,http_requests)
}

fn reserve_terms(tx:&Transaction<'_>,family:&str,contract:&Contract,http_requests:u64)->Result<Reservation,Error> {
    contract.validate().map_err(|_|custody("invalid child contract"))?;
    if http_requests==0 {
        return Err(Error::Deny("remote execution requires a digest-bound HTTP request ceiling".into()));
    }
    let rows=observe(tx,family)?;
    if let Some(old)=rows.iter().find(|row|row.contract.child_id==contract.child_id || row.contract.reservation_id==contract.reservation_id) {
        return if old.contract==*contract && old.http_requests==http_requests {Ok(old.clone())}
            else {Err(Error::Conflict("remote child reservation replay changed".into()))};
    }
    let cap=policy(tx,family)?;
    let (_,root_session,root_admission)=super::family::graph_policy(tx,family)?;
    if (cap.schema.descendant_depth().is_none() && (contract.parent.session_id!=root_session || contract.parent.admission_id!=root_admission))
        || !cap.targets.contains(&contract.placement.target) { return Err(Error::Deny("child differs from frozen parent policy".into())); }
    let (allocated,_,held)=used(&rows)?;
    if held as u64>=cap.max_children.0
        || allocated.checked_add(contract.credit).and_then(|sum|sum.within(cap.ceiling))!=Ok(true) {
        return Err(Error::Budget("remote child disjoint credit exhausted".into()));
    }
    record_in(tx,family,contract,http_requests)
}
fn record_in(tx:&Transaction<'_>,family:&str,contract:&Contract,http_requests:u64)->Result<Reservation,Error> {
    let ticket=CreditTicket::terms(contract).map_err(|_|custody("invalid ticket"))?;
    let raw=serde_json::to_string(contract)?; let ticket_raw=serde_json::to_string(&ticket)?;
    if raw.len()>MAX_RECORD || ticket_raw.len()>MAX_RECORD { return Err(Error::Budget("credit record exceeds byte bound".into())); }
    tx.execute("INSERT INTO family_remote_child_credit(family,child_id,reservation_id,contract_digest,contract,ticket,http_requests,state)
        VALUES(?1,?2,?3,?4,?5,?6,?7,'reserved')",params![family,contract.child_id,contract.reservation_id,contract.digest().map_err(|_|custody("digest"))?,raw,ticket_raw,http_requests])?;
    Ok(Reservation {family:family.into(),contract:contract.clone(),ticket,http_requests,state:State::Reserved,
        result_digest:None,final_usage:None,final_http:None})
}


pub(crate) fn mark_dispatched_in(tx:&Transaction<'_>,family:&str,child:&str,expected_digest:&str)->Result<Reservation,Error> {
    let has_relations:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='family_remote_child_relations')",[],|r|r.get(0))?;
    if has_relations {
        let cancelled:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_relations WHERE family=?1 AND child_id=?2 AND (cancellation_requested=1 OR state='joined'))",params![family,child],|r|r.get(0))?;
        if cancelled{return Err(Error::Deny("remote child dispatch was fenced by native cancellation or join".into()));}
    }
    let mut record=observe(tx,family)?.into_iter().find(|record|record.contract.child_id==child)
        .ok_or_else(||custody("dispatch has no original reservation"))?;
    if record.contract.digest().map_err(|_|custody("invalid original digest"))?!=expected_digest {
        return Err(Error::Conflict("remote dispatch changed the original contract".into()));
    }
    if record.state==State::Settled{return Err(custody("settled child cannot be dispatched"));}
    if record.state==State::Reserved {
        if tx.execute("UPDATE family_remote_child_credit SET state='dispatched_unknown'
            WHERE family=?1 AND child_id=?2 AND state='reserved' AND contract_digest=?3",
            params![family,child,expected_digest])?!=1 { return Err(custody("dispatch reservation changed")); }
        record.state=State::DispatchedUnknown;
    }
    Ok(record)
}

fn optional_reservations(db:&Connection,family:&str)->Result<Vec<Reservation>,Error> {
    match observe(db,family) {
        Ok(rows)=>Ok(rows),
        Err(error)=>{
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='family_remote_child_credit')",[],|r|r.get(0))?;
            if exists {Err(error)} else {Ok(Vec::new())}
        }
    }
}
pub(crate) fn allocated(db:&Connection,family:&str)->Result<(Credit,u64,usize),Error>{used(&observe(db,family)?)}
pub(crate) fn held(db:&Connection,family:&str)->Result<bool,Error>{
    Ok(optional_reservations(db,family)?.iter().any(|r|r.state!=State::Settled))
}
pub(crate) fn settle_joined_in(tx:&Transaction<'_>,family:&str,child:&str)->Result<(),Error>{
    let (digest,usage,http)=crate::journal::remote_children::joined_evidence(tx,child)?;
    let (raw,state):(String,String)=tx.query_row(
        "SELECT contract,state FROM family_remote_child_credit WHERE family=?1 AND child_id=?2",
        params![family,child],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let contract=Contract::from_slice(raw.as_bytes()).map_err(|_|custody("settlement contract invalid"))?;
    if contract.schema.account().is_none() && usage.within(contract.credit)!=Ok(true) {return Err(custody("settlement exceeds original reservation"));}
    let encoded=serde_json::to_string(&usage)?;
    if state=="settled" {return Ok(());}
    tx.execute("UPDATE family_remote_child_credit SET state='settled',result_digest=?3,final_usage=?4,final_http=?5
        WHERE family=?1 AND child_id=?2 AND state=?6",params![family,child,digest,encoded,http,state])?;
    Ok(())
}

