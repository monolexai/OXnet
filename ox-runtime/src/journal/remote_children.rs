use super::*;
use super::segment::Lease;
use crate::host::{remote_permit::ChannelPermit,remote_target::part};
use ox_host_wire::{remote::{self,EndpointRef},remote_child::{Contract,Credit},
    remote_child_execution::{Proposal,PromptPart,Submit,Acceptance,ChildResult,Terminal,PreviewReceipt}};
use ox_host_wire::remote_child_channel::{ChildRequest,ChildReply,ChildResponse,SubmitRefusal};
use serde::{Serialize,Deserialize};
use serde_json::json;
use sha2::{Digest,Sha256};

const MAX_RECORD:usize=remote::MAX_REQUEST_BYTES;
fn custody(reason:&str)->Error {Error::Custody(format!("remote child relation: {reason}"))}
fn hash(bytes:&[u8])->String {format!("sha256:{:x}",Sha256::digest(bytes))}
fn encode(value:&impl Serialize)->Result<String,Error>{crate::bounded_json::encode(value,MAX_RECORD,false)}
fn decode<T:serde::de::DeserializeOwned>(raw:&str)->Result<T,Error>{
    remote::decode_request(raw.as_bytes()).map_err(|_|custody("invalid retained record"))
}
pub(crate) fn init(db:&Connection)->Result<(),Error>{
    let tx=db.unchecked_transaction()?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS family_remote_child_delivery(
        child_id TEXT PRIMARY KEY, accepted INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS family_remote_child_answers(
        child_id TEXT PRIMARY KEY, whole INTEGER NOT NULL, text TEXT NOT NULL DEFAULT '');
        CREATE TABLE IF NOT EXISTS family_remote_child_prompts(
        child_id TEXT PRIMARY KEY, text TEXT NOT NULL, held INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS family_remote_child_aborts(child_id TEXT PRIMARY KEY,receipt TEXT NOT NULL,digest TEXT NOT NULL);
        CREATE TRIGGER IF NOT EXISTS family_remote_child_prompts_aborted AFTER INSERT ON family_remote_child_aborts
        BEGIN DELETE FROM family_remote_child_prompts WHERE child_id=NEW.child_id; END;")?;
    tx.execute_batch(super::account_machines::SCHEMA)?;
    let count:u64=tx.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN
        ('family_remote_child_schema','family_remote_child_prepared','family_remote_child_relations','family_remote_child_aborts','family_remote_child_refusals')",[],|row|row.get(0))?;
    if count==5 {
        tx.commit()?;return Ok(())
    }
    tx.execute_batch("CREATE TABLE family_remote_child_schema(singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL,contract TEXT NOT NULL,
        scan_execution TEXT NOT NULL DEFAULT '',scan_ordinal INTEGER NOT NULL DEFAULT -1,scan_child TEXT NOT NULL DEFAULT '');
        INSERT INTO family_remote_child_schema(singleton,version,contract) VALUES(1,1,'native-source-remote-child-v1');
        CREATE TABLE family_remote_child_prepared(
        parent_execution TEXT NOT NULL,call_id TEXT NOT NULL,parent_revision INTEGER NOT NULL,
        arguments TEXT NOT NULL,proposal TEXT NOT NULL,digest TEXT NOT NULL,
        PRIMARY KEY(parent_execution,call_id));
        CREATE TABLE IF NOT EXISTS family_remote_child_relations(
        parent_execution TEXT NOT NULL,call_id TEXT NOT NULL,parent_revision INTEGER NOT NULL,
        attempt_id TEXT NOT NULL,ordinal INTEGER NOT NULL,child_id TEXT NOT NULL UNIQUE,
        family TEXT NOT NULL,proposal TEXT NOT NULL,contract_digest TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN('waiting','joined')),
        submit TEXT,acceptance TEXT,result TEXT,result_digest TEXT,
        cancellation_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancellation_requested IN(0,1)),
        PRIMARY KEY(parent_execution,call_id),
        CHECK((result IS NULL AND result_digest IS NULL) OR (result IS NOT NULL AND result_digest IS NOT NULL)));
        CREATE TABLE IF NOT EXISTS family_remote_child_refusals(child_id TEXT PRIMARY KEY,receipt TEXT NOT NULL,digest TEXT NOT NULL);")?;
    tx.commit()?;Ok(())
}
pub(crate) fn identities(execution:&str,call:&str)->(String,String){
    let id=|domain:&str|{
        let mut h=Sha256::new();h.update(domain);h.update([0]);
        h.update((execution.len() as u64).to_le_bytes());h.update(execution);
        h.update((call.len() as u64).to_le_bytes());h.update(call);
        let hash=h.finalize();let mut bytes=[0;16];bytes.copy_from_slice(&hash[..16]);
        bytes[6]=(bytes[6]&15)|0x40;bytes[8]=(bytes[8]&63)|0x80;
        uuid::Uuid::from_bytes(bytes).to_string()
    };
    (id("ox.remote.child-id.v1"),id("ox.remote.reservation-id.v1"))
}
pub(crate) fn requested(call:&monolex_ai::ToolCall)->Result<bool,Error>{
    let args:Value=serde_json::from_str(&call.arguments)?;
    Ok(args.get("remote").is_some())
}
pub(crate) fn machine(args:&Value)->Option<&str>{args["remote"]["machine"].as_str()}
pub(crate) fn undeliverable(db:&Connection,call:&monolex_ai::ToolCall)->Result<Option<String>,Error>{
    if call.name!="Task" {return Ok(None);}
    let args:Value=serde_json::from_str(&call.arguments)?;
    let Some(machine)=machine(&args) else {return Ok(None)};
    if super::account_machines::find(db,machine)?.is_none() {
        let known=super::account_machines::list(db)?.into_iter().map(|(name,_)|name).collect::<Vec<_>>().join(", ");
        return Ok(Some(format!("No machine named {machine} is connected to this account. Connected machines: {known}")));
    }
    Ok(None)
}
fn opening(prompt:&str)->(String,Option<remote::DecimalU64>){
    if part(prompt,ox_host_wire::remote_child_execution::MAX_PROMPT).len()==prompt.len() {return (prompt.into(),None);}
    (part(prompt,1024).into(),Some((prompt.len() as u64).into()))
}
fn unsent(tx:&Transaction<'_>,child:&str)->Result<Option<PromptPart>,Error>{
    let row:Option<(String,usize)>=tx.query_row("SELECT text,held FROM family_remote_child_prompts WHERE child_id=?1",[child],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    Ok(row.and_then(|(text,held)|text.get(held..).filter(|rest|!rest.is_empty()).map(|rest|
        PromptPart{after:(held as u64).into(),text:part(rest,ox_host_wire::remote_child_execution::MAX_PROMPT).into()})))
}
fn planned(tx:&Transaction<'_>,lease:&Lease,call:&monolex_ai::ToolCall)->Result<(Value,String,i64),Error>{
    if call.name!="Task" {return Err(Error::Deny("remote placement requires a model Task".into()));}
    let stamp=crate::host::context::load(tx,&lease.work.session,&lease.work.operation)?;
    crate::tools::validate_arguments_for_stamp("Task",&call.arguments,&stamp).map_err(|_|Error::Deny("invalid remote Task".into()))?;
    let args:Value=serde_json::from_str(&call.arguments)?;
    if machine(&args).is_none() && (args.get("remote").is_none() || (args["parallel"]==true && !stamp.mixed())
        || args["kind"]=="service" || args["adapter"]=="history_search"
        || args.get("context").is_some_and(|v|v!="fresh")
        || ["role","cwd","model","thinking","limits","max_turns"].iter().any(|k|args.get(*k).is_some())) {
        return Err(Error::Deny("remote Task requires the serial fresh leaf profile and prepared native terms".into()));
    }
    let (attempt,ordinal):(String,i64)=tx.query_row("SELECT attempt_id,ordinal FROM tool_plans
        WHERE operation_id=?1 AND call_id=?2 AND name='Task' AND arguments=?3 AND state='planned'",
        params![lease.execution,call.id,args.to_string()],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if stamp.mixed() {super::children::mixed::prefix(tx,lease,&attempt,ordinal)?;}
    Ok((args,attempt,ordinal))
}
fn native_proposal(tx:&Transaction<'_>,lease:&Lease,args:&Value)->Result<Proposal,Error>{
    use ox_host_wire::remote_child::{Cancellation,ResultSchema};
    if let Some(machine)=machine(args) {return account_proposal(tx,lease,args,machine);}
    let selection:ox_host_wire::remote_child::Selection=serde_json::from_value(args["remote"].clone())?;
    selection.validate().map_err(|_|custody("invalid destination selection"))?;
    let raw:String=tx.query_row("SELECT json_extract(payload,'$.config') FROM admissions
        WHERE session_id=?1 AND id=?2 AND execution_id=?3 AND state='running'",
        params![lease.work.session,lease.work.operation,lease.execution],|r|r.get(0))?;
    let config:crate::host::worker::Config=serde_json::from_str(&raw)?;config.validate()?;
    let policy=config.graph.remote.as_ref().ok_or_else(||Error::Deny("accepted remote destination catalog absent".into()))?;
    let destination=policy.destinations.iter().find(|d|d.name==selection.destination).ok_or_else(||Error::Deny("remote destination is not in the accepted catalog".into()))?;
    if selection.credit.within(destination.max_credit)!=Ok(true) {return Err(Error::Budget("remote selection exceeds prepared destination".into()));}
    let resources=crate::host::resources::load(tx,&lease.work.session,&lease.work.operation)?;
    let names=resources.tool_names.as_deref().ok_or_else(||custody("accepted tool names absent"))?;
    let selected=args.get("tools").map(|v|serde_json::from_value::<Vec<String>>(v.clone())).transpose()?;
    let selected=selected.as_deref().unwrap_or(&destination.tools);
    if selected.iter().any(|name|!destination.tools.contains(name)) {return Err(Error::Deny("Task requests an unprepared remote tool".into()));}
    let tools=crate::host::delegation::grant(&config,names,Some(selected))?;
    let parent_model=crate::model_runtime::remote_child_identity(&config)?;
    if destination.model!=parent_model {return Err(Error::Deny("prepared destination differs from parent model contract".into()));}
    if destination.role_digest!=hash(&serde_json::to_vec(&resources.role)?) {return Err(Error::Deny("prepared destination differs from parent role contract".into()));}
    let endpoint=super::remote::endpoint(tx)?.ok_or_else(||custody("source endpoint is not registered"))?;
    let (prompt,whole)=opening(args["prompt"].as_str().ok_or_else(||custody("prompt absent"))?);
    let (mut schema,remote_depth,parent_policy_digest)=crate::host::remote_descendants::terms(tx,lease,&config)?;
    if policy.schema.continuous() {
        schema=ox_host_wire::remote_child::Schema::V3(Box::new(ox_host_wire::remote_child::ContinuousContract {
            hosts:ox_host_wire::remote_child_scope::HostScope {source_host_boot:lease.work.boot.clone(),
                target_host_boot:destination.target_host_boot.clone().ok_or_else(||custody("prepared target Host boot absent"))?,
                source_placement_epoch:endpoint.placement_epoch,target_placement_epoch:destination.target_placement_epoch},
            descendants:schema.descendants().cloned(),
        }));
    }
    Ok(Proposal{contract:Contract{schema,child_id:String::new(),reservation_id:String::new(),
        parent:remote::WorkRef{endpoint:endpoint.endpoint,session_id:lease.work.session.clone(),admission_id:lease.work.operation.clone()},
        parent_execution:lease.execution.clone(),parent_policy_digest,
        role_digest:destination.role_digest.clone(),tool_contract_digest:destination.tool_contract_digest.clone(),
        tools,approval_exclusions:config.approval.as_ref().map(|p|p.tools.clone()).unwrap_or_default(),
        placement:destination.placement.clone(),receiver_grant:destination.grant.clone(),model:parent_model,thinking:config.thinking,
        prompt_digest:remote::payload_digest(&prompt),context_manifest_digest:ox_host_wire::remote_child_execution::fresh_context_digest(),
        credit:selection.credit,http_requests:Some(selection.http_requests),remote_depth:remote_depth.into(),cancellation:Cancellation::ContinueBounded,result_schema:ResultSchema::V1},prompt,whole})
}
fn account_proposal(tx:&Transaction<'_>,lease:&Lease,args:&Value,machine:&str)->Result<Proposal,Error>{
    use ox_host_wire::remote_child::{AccountContract,Cancellation,Executor,Model,Placement,ResultSchema,Schema};
    let raw:String=tx.query_row("SELECT json_extract(payload,'$.config') FROM admissions
        WHERE session_id=?1 AND id=?2 AND execution_id=?3 AND state='running'",
        params![lease.work.session,lease.work.operation,lease.execution],|r|r.get(0))?;
    let config:crate::host::worker::Config=serde_json::from_str(&raw)?;
    let family:String=tx.query_row("SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
        params![lease.work.session,lease.work.operation],|r|r.get(0))?;
    if tx.query_row("SELECT cancelled FROM execution_families WHERE id=?1",[&family],|r|r.get(0))? {
        return Err(Error::Cancelled("child family cancelled"));
    }
    let (graph,_,_)=crate::host::family::graph_policy(tx,&family)?;
    let mut target=super::account_machines::find(tx,machine)?.ok_or_else(||Error::Deny(format!("No machine named {machine} is connected to this account")))?;
    let mut endpoint=super::remote::endpoint(tx)?.ok_or_else(||custody("source endpoint is not registered"))?;
    target.registration_revision=1.into();
    endpoint.endpoint.registration_revision=1.into();
    let resources=crate::host::resources::load(tx,&lease.work.session,&lease.work.operation)?;
    let names=resources.tool_names.as_deref().ok_or_else(||custody("accepted tool names absent"))?;
    let selected=args.get("tools").map(|v|serde_json::from_value::<Vec<String>>(v.clone())).transpose()?;
    let mut tools=crate::host::delegation::grant(&config,names,None)?;
    tools.retain(|name|crate::host::remote_target::LEAF_TOOLS.contains(&name.as_str())
        && selected.as_ref().is_none_or(|selected|selected.contains(name)));
    let cloud=|provider:&str,model:&str|Model::Cloud{provider:provider.into(),model:model.into(),request_profile_digest:String::new()};
    let model=match args["model"].as_str() {
        Some(name)=>match crate::models::named_pair(&config.provider,name) {
            Some((provider,model))=>cloud(&provider,&model),
            None=>cloud(&config.provider,name),
        },
        None if config.local_runtime.is_some()=>crate::model_runtime::remote_child_identity(&config)?,
        None=>cloud(&config.provider,&config.model),
    };
    let thinking=args["thinking"].as_str().and_then(|level|crate::rpc::parse_thinking_level(level).ok()).unwrap_or(config.thinking);
    let (prompt,whole)=opening(args["prompt"].as_str().ok_or_else(||custody("prompt absent"))?);
    Ok(Proposal{contract:Contract{schema:Schema::Account(AccountContract{cwd:args["cwd"].as_str().map(str::to_owned)}),
        child_id:String::new(),reservation_id:String::new(),
        parent:remote::WorkRef{endpoint:endpoint.endpoint,session_id:lease.work.session.clone(),admission_id:lease.work.operation.clone()},
        parent_execution:lease.execution.clone(),parent_policy_digest:hash(&serde_json::to_vec(&graph)?),
        role_digest:ox_host_wire::remote_child_execution::no_role_digest(),
        tool_contract_digest:format!("sha256:{}",crate::host::context::Profile::Remote.digest()?),
        tools,approval_exclusions:Vec::new(),
        placement:Placement{target,workspace_binding_digest:String::new(),artifact_manifest_digest:String::new(),executor:Executor::InProcess},
        receiver_grant:remote::GrantBinding{grant_id:String::new(),revision:1.into()},model,thinking,
        prompt_digest:remote::payload_digest(&prompt),context_manifest_digest:ox_host_wire::remote_child_execution::fresh_context_digest(),
        credit:Credit::default(),http_requests:None,remote_depth:1.into(),cancellation:Cancellation::ContinueBounded,result_schema:ResultSchema::V1},prompt,whole})
}
pub(crate) fn prepare_in(tx:&Transaction<'_>,lease:&Lease,
    call:&monolex_ai::ToolCall,proposal:&Proposal)->Result<(),Error>{
    super::segment::source(tx,lease)?;
    let (args,_,_)=planned(tx,lease,call)?;
    proposal.validate().map_err(|_|self::custody("invalid prepared proposal"))?;
    let raw=encode(proposal)?;let digest=hash(raw.as_bytes());
    let previous:Option<(String,String)>=tx.query_row("SELECT arguments,proposal FROM family_remote_child_prepared
        WHERE parent_execution=?1 AND call_id=?2",params![lease.execution,call.id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some(old)=previous {return if old==(args.to_string(),raw){Ok(())}else{Err(Error::Conflict("prepared remote Task changed".into()))};}
    tx.execute("INSERT INTO family_remote_child_prepared VALUES(?1,?2,?3,?4,?5,?6)",
        params![lease.execution,call.id,lease.revision,args.to_string(),raw,digest])?;Ok(())
}
pub(crate) fn create_in(tx:&Transaction<'_>,lease:&Lease,call:&monolex_ai::ToolCall)->Result<(),Error>{
    let (args,attempt,ordinal)=planned(tx,lease,call)?;
    let mut proposal=native_proposal(tx,lease,&args)?;
    (proposal.contract.child_id,proposal.contract.reservation_id)=identities(&lease.execution,&call.id);
    prepare_in(tx,lease,call,&proposal)?;
    let raw:String=tx.query_row("SELECT proposal
        FROM family_remote_child_prepared WHERE parent_execution=?1 AND call_id=?2",
        params![lease.execution,call.id],|r|r.get(0))?;
    let proposal:Proposal=decode(&raw)?;proposal.validate().map_err(|_|self::custody("prepared proposal is invalid"))?;
    let c=&proposal.contract;
    let http=c.http_requests.map_or(u64::from(u32::MAX),|n|n.0);
    if crate::host::context::load(tx,&lease.work.session,&lease.work.operation)?.mixed() {
        let family:String=tx.query_row("SELECT family FROM admission_families WHERE session_id=?1 AND admission_id=?2",
            params![lease.work.session,lease.work.operation],|r|r.get(0))?;
        super::children::mixed::capacity(tx,&family)?;
    }
    let credit=crate::host::remote_credit::reserve_in(tx,lease,c,http)?;
    crate::host::remote_target::before_tool_in(tx,&lease.execution,&call.id,"Task",&args)?;
    let required:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM admissions a,json_each(a.payload,'$.config.approval.tools') tool
        WHERE a.session_id=?1 AND a.id=?2 AND tool.value='Task')",params![lease.work.session,lease.work.operation],|r|r.get(0))?;
    if required {
        let host=crate::host::worker::approval_host().ok_or_else(||self::custody("source Task approval owner absent"))?;
        let clock=||host.clock_ms();
        super::approval::consume(tx,&lease.execution,&call.id,Some(&clock))?;
    }else{super::approval::consume(tx,&lease.execution,&call.id,None)?;}
    tx.execute("INSERT INTO family_remote_child_relations(parent_execution,call_id,parent_revision,attempt_id,ordinal,child_id,family,proposal,contract_digest,state)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'waiting')",params![lease.execution,call.id,lease.revision,attempt,ordinal,c.child_id,credit.family,raw,c.digest().map_err(|_|self::custody("contract digest"))?])?;
    if proposal.whole.is_some() {
        tx.execute("INSERT INTO family_remote_child_prompts(child_id,text) VALUES(?1,?2)",params![c.child_id,args["prompt"].as_str()])?;
    }
    let intent=json!({"name":"Task","arguments":args,"dispatch":"started","effect_kind":"remote_child",
        "child_id":c.child_id,"contract_digest":c.digest().map_err(|_|self::custody("contract digest"))?});
    tx.execute("INSERT INTO effects(operation_id,call_id,intent) VALUES(?1,?2,?3)",params![lease.execution,call.id,intent.to_string()])?;
    if tx.execute("UPDATE tool_plans SET state='dispatched' WHERE operation_id=?1 AND call_id=?2 AND state='planned'",params![lease.execution,call.id])?!=1 {return Err(self::custody("Task plan changed"));}
    Journal::event(tx,&lease.execution,"effect_intent",&json!({"call_id":call.id,"intent":intent}).to_string())?;
    Ok(())
}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub(crate) struct AbortReceipt {
    version:u32,
    #[serde(default,skip_serializing_if="Option::is_none")] lease:Option<Lease>,
    child_id:String,reservation_id:String,contract_digest:String,
    #[serde(default,skip_serializing_if="Option::is_none")] source_boot:Option<String>,
    #[serde(default,skip_serializing_if="Option::is_none")] failure:Option<SourceFailure>,
    #[serde(default,skip_serializing_if="Option::is_none")] reason:Option<String>,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
enum SourceFailure {RegistrationChanged,PreviewUnavailable}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub(crate) struct Relation {pub execution:String,pub call:String,pub revision:u64,pub attempt:String,pub ordinal:i64,
    pub family:String,pub proposal:Proposal,pub state:String,pub submit:Option<Submit>,pub acceptance:Option<Acceptance>,
    pub result:Option<ChildResult>,pub result_digest:Option<String>,pub cancellation_requested:bool,pub abort:Option<AbortReceipt>,pub refusal:Option<SubmitRefusal>,
    pub answer:Option<Answer>,pub machine:String}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub(crate) struct Answer {whole:u64,text:String}
impl Answer {fn complete(&self)->bool {self.text.len() as u64>=self.whole}}
pub(crate) fn relation(db:&Connection,execution:&str,call:&str)->Result<Option<Relation>,Error>{
    let row=db.query_row("SELECT parent_revision,attempt_id,ordinal,family,proposal,state,submit,acceptance,result,result_digest,cancellation_requested,child_id
        FROM family_remote_child_relations WHERE parent_execution=?1 AND call_id=?2",params![execution,call],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,String>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,Option<String>>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,Option<String>>(8)?,r.get::<_,Option<String>>(9)?,r.get::<_,bool>(10)?,r.get::<_,String>(11)?))).optional()?;
    let Some((revision,attempt,ordinal,family,raw,state,s,a,r,result_digest,cancellation_requested,child_id))=row else{return Ok(None)};
    let proposal:Proposal=decode(&raw)?;proposal.validate().map_err(|_|custody("invalid relation proposal"))?;
    let submit:Option<Submit>=s.as_deref().map(decode).transpose()?;
    let acceptance:Option<Acceptance>=a.as_deref().map(decode).transpose()?;
    let result:Option<ChildResult>=r.as_deref().map(decode).transpose()?;
    if let Some(submit)=&submit {submit.validate().map_err(|_|custody("invalid retained submit"))?;}
    let abort:Option<AbortReceipt>=db.query_row("SELECT receipt FROM family_remote_child_aborts WHERE child_id=?1",[&child_id],|row|row.get::<_,String>(0)).optional()?
        .map(|raw|decode(&raw)).transpose()?;
    let refusal:Option<SubmitRefusal>=db.query_row("SELECT receipt FROM family_remote_child_refusals WHERE child_id=?1",[&child_id],|row|row.get::<_,String>(0)).optional()?
        .map(|raw|decode(&raw)).transpose()?;
    let answer=db.query_row("SELECT whole,text FROM family_remote_child_answers WHERE child_id=?1",[&child_id],|row|Ok(Answer{whole:row.get(0)?,text:row.get(1)?})).optional()?;
    let machine=super::account_machines::name(db,&proposal.contract.placement.target)?;
    Ok(Some(Relation{execution:execution.into(),call:call.into(),revision,attempt,ordinal,family,proposal,state,submit,acceptance,result,result_digest,cancellation_requested,abort,refusal,answer,machine}))
}
pub(crate) fn waiting(db:&Connection,execution:&str,revision:u64)->Result<bool,Error>{
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_relations WHERE parent_execution=?1 AND parent_revision=?2 AND state='waiting')",params![execution,revision],|r|r.get(0))?)
}
pub(crate) fn verify_wait(db:&Connection,lease:&Lease,call:&str)->Result<bool,Error>{
    let Some(r)=relation(db,&lease.execution,call)? else{return Ok(false)};
    Ok(r.state=="waiting")
}
pub(crate) fn verify_retained_wait(db:&Connection,execution:&str,call:&str)->Result<bool,Error>{
    let Some(r)=relation(db,execution,call)? else{return Ok(false)};
    let lease:Option<Lease>=db.query_row("SELECT session_id,boot,generation,dispatch,revision,lease_epoch FROM execution_segments
        WHERE operation_id=?1 AND state IN('yielded','returned')",[execution],|row|Ok(Lease{
        work:ox_host_wire::host::Work{session:row.get(0)?,boot:row.get(1)?,generation:row.get(2)?,dispatch:row.get(3)?,operation:r.proposal.contract.parent.admission_id.clone()},
        execution:execution.into(),revision:row.get(4)?,epoch:row.get(5)?})).optional()?;
    match lease {Some(lease)=>verify_wait(db,&lease,call),None=>Ok(false)}
}
fn checked_channel<'a>(_tx:&Transaction<'_>,permit:&'a ChannelPermit,r:&Relation)->Result<(&'a remote::HostBinding,&'a remote::HostBinding),Error>{
    permit.validate_after_lock()?;
    let original=ox_host_wire::remote_child_channel::original(&r.proposal.contract).map_err(|_|custody("invalid original child"))?;
    let (source,target)=ox_host_wire::remote_child_channel::endpoints(&permit.ready().source,&permit.ready().target,&original)
        .map_err(|_|custody("reply is from another native pair"))?;
    if &permit.bootstrap().host!=source || (source!=&permit.ready().source && !r.proposal.contract.schema.follows_registration()) {
        return Err(custody("child direction differs from native source ownership"));
    }
    Ok((source,target))
}
fn coordinates(db:&Connection,child:&str)->Result<(String,String),Error>{
    Ok(db.query_row("SELECT parent_execution,call_id FROM family_remote_child_relations WHERE child_id=?1",[child],|row|Ok((row.get(0)?,row.get(1)?)))?)
}
pub(crate) fn preview_in(tx:&Transaction<'_>,permit:&ChannelPermit,child:&str,preview:&PreviewReceipt)->Result<(),Error>{
    let (op,call)=coordinates(tx,child)?;let r=relation(tx,&op,&call)?.ok_or_else(||custody("preview relation absent"))?;
    let (source,target)=checked_channel(tx,permit,&r)?;
    permit.require_current_pair_use(tx)?;
    if r.state!="waiting" || r.acceptance.is_some() || r.cancellation_requested || r.abort.is_some() || r.refusal.is_some() {return Ok(());}
    if !r.proposal.contract.source_matches(source) || !r.proposal.contract.target_matches(target) || *target!=preview.target {return Err(custody("new preview changed exact current target"));}
    let contract=&r.proposal.contract;
    let preview_digest=preview.digest_for(contract).map_err(|_|custody("preview differs from frozen proposal"))?;
    let credit=crate::host::remote_credit::observe(tx,&r.family)?.into_iter().find(|v|v.contract.child_id==child).ok_or_else(||custody("preview has no reservation"))?;
    let submit=Submit{proposal:r.proposal.clone(),ticket:credit.ticket,preview:preview.clone(),preview_digest};
    submit.validate().map_err(|_|custody("preview cannot form bounded submit"))?;
    if let Some(old)=r.submit {
        if old==submit {return Ok(())}
        if !contract.schema.follows_registration() || credit.state!=crate::host::remote_credit::State::Reserved
            || old.preview.target==submit.preview.target || !contract.target_matches(&old.preview.target)
            || !ox_host_wire::remote_child_scope::advances(&old.preview.target.endpoint,&submit.preview.target.endpoint) {
            return Err(Error::Conflict("reviewed remote preview changed".into()));
        }
        tx.execute("UPDATE family_remote_child_relations SET submit=?3 WHERE parent_execution=?1 AND call_id=?2",params![op,call,encode(&submit)?])?;
        return Ok(());
    }
    tx.execute("UPDATE family_remote_child_relations SET submit=?3 WHERE parent_execution=?1 AND call_id=?2 AND submit IS NULL",params![op,call,encode(&submit)?])?;
    Ok(())
}
pub(crate) fn mark_dispatch_in(tx:&Transaction<'_>,permit:&ChannelPermit,child:&str)->Result<Option<Submit>,Error>{
    let (op,call)=coordinates(tx,child)?;let r=relation(tx,&op,&call)?.ok_or_else(||custody("dispatch relation absent"))?;
    let (source,target)=checked_channel(tx,permit,&r)?;
    permit.require_current_pair_use(tx)?;
    let Some(submit)=r.submit else {return Ok(None)};
    if r.state!="waiting" || r.cancellation_requested || r.abort.is_some() || r.refusal.is_some() {return Ok(None);}
    if !r.proposal.contract.source_matches(source) || !r.proposal.contract.target_matches(target) || *target!=submit.preview.target {return Err(custody("dispatch exact target changed"));}
    crate::host::remote_credit::mark_dispatched_in(tx,&r.family,child,&r.proposal.contract.digest().map_err(|_|custody("digest"))?)?;
    Ok(Some(submit))
}
pub(crate) fn accept_child_in(tx:&Transaction<'_>,permit:&ChannelPermit,child:&str,accepted:&Acceptance)->Result<(),Error>{
    let (op,call)=coordinates(tx,child)?;acceptance_in(tx,permit,&op,&call,accepted)
}
pub(crate) fn result_child_in(tx:&Transaction<'_>,permit:&ChannelPermit,child:&str,result:&ChildResult)->Result<(),Error>{
    let (op,call)=coordinates(tx,child)?;result_in(tx,permit,&op,&call,result).map(|_| ())
}
#[derive(Debug,Clone,Serialize)]
#[serde(rename_all="snake_case")]
pub(crate) enum ActionKind {Preview,Submit,Query,Cancel,DeliverResult}
#[derive(Debug,Clone,Serialize)]
pub(crate) struct Action {pub kind:ActionKind,pub child_id:String}
pub(crate) fn cancellation_id(child:&str)->String{identities("ox.remote.child-cancel.v1",child).0}
fn source_abort_in(tx:&Transaction<'_>,permit:&ChannelPermit,r:&Relation,failure:Option<SourceFailure>,reason:Option<String>)->Result<(),Error>{
    permit.require_current_pair_use(tx)?;
    let state:String=tx.query_row("SELECT state FROM family_remote_child_credit WHERE family=?1 AND child_id=?2",params![r.family,r.proposal.contract.child_id],|row|row.get(0))?;
    if r.abort.is_some() || state!="reserved" || r.acceptance.is_some() || r.result.is_some() || r.refusal.is_some(){return Ok(());}
    let receipt=AbortReceipt {version:2,lease:None,child_id:r.proposal.contract.child_id.clone(),reservation_id:r.proposal.contract.reservation_id.clone(),
        contract_digest:r.proposal.contract.digest().map_err(|_|custody("source refusal contract invalid"))?,source_boot:Some(permit.bootstrap().host.host_boot.clone()),failure:if r.cancellation_requested {None}else{failure},reason};
    let raw=encode(&receipt)?;
    tx.execute("INSERT INTO family_remote_child_aborts VALUES(?1,?2,?3)",params![r.proposal.contract.child_id,raw,hash(raw.as_bytes())])?;
    Ok(())
}
pub(crate) fn prepare_action_in(tx:&Transaction<'_>,permit:&ChannelPermit,child:&str,kind:&ActionKind)->Result<Option<ChildRequest>,Error>{
    if matches!(kind, ActionKind::DeliverResult) {
        return crate::host::remote_target::prepare_result_delivery(tx,permit,child);
    }
    let (op,call)=coordinates(tx,child)?;let r=relation(tx,&op,&call)?.ok_or_else(||custody("action relation absent"))?;
    let (source,target)=checked_channel(tx,permit,&r)?;
    if r.state!="waiting" || terminal(&r)?.is_some(){return Ok(None)}
    let state:String=tx.query_row("SELECT state FROM family_remote_child_credit WHERE family=?1 AND child_id=?2",params![r.family,child],|row|row.get(0))?;
    if state=="reserved" && !r.cancellation_requested &&
        (!r.proposal.contract.source_matches(source) || !r.proposal.contract.target_matches(target)) {
        source_abort_in(tx,permit,&r,Some(SourceFailure::RegistrationChanged),None)?;
        return Ok(None);
    }
    let request=match kind {
        ActionKind::Preview if state=="reserved" && !r.cancellation_requested && r.submit.is_none()=>{
            permit.require_current_pair_use(tx)?;ChildRequest::Preview{proposal:r.proposal,part:unsent(tx,child)?}
        },
        ActionKind::Submit if state=="reserved" && !r.cancellation_requested=>{
            if r.submit.is_none() || (r.proposal.contract.schema.follows_registration() && r.submit.as_ref().is_some_and(|s|s.preview.target!=*target)) {
                permit.require_current_pair_use(tx)?;ChildRequest::Preview{proposal:r.proposal,part:unsent(tx,child)?}
            }else{
                let earlier:bool=r.proposal.contract.schema.account().is_none() && tx.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_credit WHERE family=?1 AND child_id!=?2 AND state='dispatched_unknown')",params![r.family,child],|row|row.get(0))?;
                if earlier {return Ok(None);}
                let Some(submit) = mark_dispatch_in(tx,permit,child)? else {return Ok(None)};
                let deliver_result = permit.ready().result_delivery;
                if deliver_result {
                    tx.execute("INSERT OR IGNORE INTO family_remote_child_delivery(child_id) VALUES(?1)",[child])?;
                }
                ChildRequest::Submit{submit,deliver_result}
            }
        },
        ActionKind::Query if state=="dispatched_unknown"=>ChildRequest::Query{contract:r.proposal.contract,
            after:r.answer.filter(|answer|!answer.complete()).map(|answer|(answer.text.len() as u64).into())},
        ActionKind::Cancel if state=="dispatched_unknown" && r.cancellation_requested && r.acceptance.is_some()=>
            ChildRequest::Cancel{contract:r.proposal.contract,cancellation_id:cancellation_id(child)},
        _=>return Ok(None),
    };
    request.validate_for_channel(permit.ready(),&permit.ready().channel).map_err(|_|custody("prepared child action differs from channel"))?;
    Ok(Some(request))
}
pub(crate) fn retry_unadmitted_in(tx:&Transaction<'_>,permit:&ChannelPermit,submit:&Submit)->Result<(),Error>{
    let child=&submit.proposal.contract.child_id;
    let (op,call)=coordinates(tx,child)?;
    let Some(r)=relation(tx,&op,&call)? else {return Ok(())};
    if r.state!="waiting" || r.submit.as_ref()!=Some(submit) || r.acceptance.is_some() || r.result.is_some()
        || r.abort.is_some() || r.refusal.is_some() { return Ok(()); }
    checked_channel(tx,permit,&r)?;
    let changed = tx.execute("UPDATE family_remote_child_credit SET state='reserved'
        WHERE family=?1 AND child_id=?2 AND state='dispatched_unknown'",params![r.family,child])?;
    if changed == 1 {
        tx.execute("UPDATE family_remote_child_relations SET submit=NULL WHERE child_id=?1",[child])?;
        if r.cancellation_requested { source_abort_in(tx,permit,&r,None,None)?; }
    }
    Ok(())
}
pub(crate) fn record_response_in(tx:&Transaction<'_>,permit:&ChannelPermit,response:&ChildResponse)->Result<(),Error>{
    response.validate_for_channel(permit.ready()).map_err(|_|custody("child response differs from authenticated channel"))?;
    if response.request_kind == ox_host_wire::remote_broker::OriginalRequestKind::DeliverResult {
        return crate::host::remote_target::record_delivery_receipt(tx,permit,response);
    }
    let child=&response.original.operation_id;let (op,call)=coordinates(tx,child)?;
    let r=relation(tx,&op,&call)?.ok_or_else(||custody("response source relation absent"))?;checked_channel(tx,permit,&r)?;
    if ox_host_wire::remote_child_channel::original(&r.proposal.contract).map_err(|_|custody("original child contract invalid"))?!=response.original {
        return Err(custody("child response changed original contract"));
    }
    match response.outcome.for_contract(&r.proposal.contract).map_err(|_|custody("child reply scope differs from original contract"))? {
        ChildReply::Scoped{..}=>return Err(custody("nested child reply scope")),
        ChildReply::PromptHeld{held}=>{
            tx.execute("UPDATE family_remote_child_prompts SET held=?2 WHERE child_id=?1",params![child,held.0])?;
        },
        ChildReply::Preview{..} if unsent(tx,child)?.is_some()=>{
            source_abort_in(tx,permit,&r,Some(SourceFailure::PreviewUnavailable),
                Some("a prompt over 64 KiB needs OX 0.1.87 and monosystem 0.5.186 on both machines. Update with: openclis update ox monosystem".into()))?;
        },
        ChildReply::Preview{receipt}=>{preview_in(tx,permit,child,receipt)?;},
        ChildReply::Accepted{acceptance,deliver_result}=>{
            accept_child_in(tx,permit,child,acceptance)?;
            tx.execute("UPDATE family_remote_child_delivery SET accepted=?2 WHERE child_id=?1",
                params![child,*deliver_result && permit.ready().result_delivery])?;
        },
        ChildReply::ResultRecorded{..}=>return Err(custody("result receipt has no delivery request")),
        ChildReply::Result{acceptance,result,whole}=>{
            accept_child_in(tx,permit,child,acceptance)?;
            if !awaits_rest_in(tx,&r,*whole)? {result_child_in(tx,permit,child,result)?;}
        },
        ChildReply::ResultPart{after,text}=>{
            if text.is_empty() {
                tx.execute("UPDATE family_remote_child_answers SET whole=length(CAST(text AS BLOB)) WHERE child_id=?1",[child])?;
            } else {
                tx.execute("UPDATE family_remote_child_answers SET text=text||?3 WHERE child_id=?1 AND length(CAST(text AS BLOB))=?2",params![child,after.0,text])?;
            }
        },
        ChildReply::SubmitRefused{receipt}=>{
            receipt.validate_for(r.submit.as_ref().ok_or_else(||custody("refusal precedes original submit"))?).map_err(|_|custody("refusal changed submit digest or namespace"))?;
            let state:String=tx.query_row("SELECT state FROM family_remote_child_credit WHERE family=?1 AND child_id=?2",params![r.family,child],|row|row.get(0))?;
            if r.acceptance.is_some() || r.result.is_some() || r.abort.is_some() || (state!="dispatched_unknown" && state!="settled") {
                return Ok(());
            }
            if let Some(old)=r.refusal {if old!=*receipt{return Err(Error::Conflict("recorded submit refusal changed".into()))}}
            else {let raw=encode(receipt)?;tx.execute("INSERT INTO family_remote_child_refusals VALUES(?1,?2,?3)",params![child,raw,hash(raw.as_bytes())])?;}
        },
        ChildReply::CancelRequested{cancellation_id:observed}=>{
            if !r.cancellation_requested || *observed!=cancellation_id(child){return Err(custody("cancellation acknowledgement changed native intent"))}
        },
        ChildReply::Failure{knowledge:ox_host_wire::remote_broker::Knowledge::NotDispatchedThisAttempt,..}
            if response.request_kind==ox_host_wire::remote_broker::OriginalRequestKind::ChildPreview=>{},
        ChildReply::Failure{reason,..} if response.request_kind==ox_host_wire::remote_broker::OriginalRequestKind::ChildPreview=>{
            source_abort_in(tx,permit,&r,Some(SourceFailure::PreviewUnavailable),reason.clone())?;
        },
        ChildReply::NotObserved{receipt:Some(receipt)} if response.request_kind==ox_host_wire::remote_broker::OriginalRequestKind::ChildQuery=>{
            if let Some(submit)=r.submit.as_ref().filter(|submit|receipt.follows(&submit.preview)) {
                retry_unadmitted_in(tx,permit,submit)?;
            }
        },
        ChildReply::NotObserved{..}|ChildReply::Failure{..}=>{},
    }Ok(())
}
pub(crate) fn replaced_in(tx:&Transaction<'_>,machines:&[ox_host_wire::remote_management::Machine])->Result<(),Error>{
    let waiting:Vec<String>=tx.prepare("SELECT r.child_id FROM family_remote_child_relations r
        JOIN family_remote_child_credit c ON c.family=r.family AND c.child_id=r.child_id
        WHERE r.state='waiting' AND c.state='reserved' AND r.cancellation_requested=0
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_aborts a WHERE a.child_id=r.child_id)")?
        .query_map([],|row|row.get(0))?.collect::<Result<_,_>>()?;
    for child in waiting {
        let (op,call)=coordinates(tx,&child)?;let Some(r)=relation(tx,&op,&call)? else{continue};
        let contract=&r.proposal.contract;let target=&contract.placement.target;
        if contract.schema.account().is_none() || machines.iter().any(|machine|machine.endpoint.endpoint_id==target.endpoint_id)
            || !machines.iter().any(|machine|machine.endpoint.device_id==target.device_id) {continue;}
        let receipt=AbortReceipt {version:2,lease:None,child_id:child.clone(),reservation_id:contract.reservation_id.clone(),
            contract_digest:contract.digest().map_err(|_|custody("source refusal contract invalid"))?,source_boot:None,
            failure:Some(SourceFailure::PreviewUnavailable),reason:Some("OX was set up again on that machine. Give it the task again.".into())};
        let raw=encode(&receipt)?;
        tx.execute("INSERT INTO family_remote_child_aborts VALUES(?1,?2,?3)",params![child,raw,hash(raw.as_bytes())])?;
    }
    Ok(())
}
pub(crate) fn pending_endpoints(db: &Connection,now:u64) -> Result<Vec<String>,Error> {
    let mut stmt = db.prepare("SELECT json_extract(r.proposal,'$.contract.placement.target.endpoint_id')
        FROM family_remote_child_relations r LEFT JOIN family_remote_child_delivery d ON d.child_id=r.child_id
        WHERE r.state='waiting' AND r.result IS NULL AND (r.cancellation_requested OR r.acceptance IS NULL OR coalesce(d.accepted,0)=0)
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_aborts x WHERE x.child_id=r.child_id)
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_refusals x WHERE x.child_id=r.child_id)
        UNION SELECT d.parent_endpoint FROM host_remote_child_result_delivery d
        JOIN host_remote_child_target_admissions a ON a.child_id=d.child_id
        JOIN admissions i ON i.session_id=a.target_session AND i.id=a.target_admission
        WHERE d.recorded_digest IS NULL AND (a.result IS NOT NULL OR i.state IN ('completed','cancelled','stopped'))
        UNION SELECT json_extract(intent,'$.target.endpoint_id') FROM remote_outbox
        WHERE state IN ('queued','dispatched_unknown')
        UNION SELECT endpoint_id FROM account_machines_named WHERE until>?1")?;
    let endpoints = stmt.query_map([now],|row| row.get::<_,Option<String>>(0))?
        .collect::<Result<Vec<_>,_>>()?.into_iter().flatten().collect();
    Ok(endpoints)
}
pub(crate) type ScanKey=(String,i64,String);
pub(crate) fn next_actions(db:&Connection,peer:&str,limit:usize,start:&ScanKey,push_enabled:bool)->Result<(Vec<Action>,ScanKey),Error>{
    let initial=ScanKey::default();
    let read=|after:&ScanKey|->Result<Vec<(String,String,String,i64,String)>,Error>{Ok(db.prepare("SELECT r.parent_execution,r.call_id,c.state,r.ordinal,r.child_id FROM family_remote_child_relations r
        JOIN family_remote_child_credit c ON c.family=r.family AND c.child_id=r.child_id
        WHERE r.state='waiting' AND r.result IS NULL AND NOT EXISTS(SELECT 1 FROM family_remote_child_aborts a WHERE a.child_id=r.child_id)
        AND NOT EXISTS(SELECT 1 FROM family_remote_child_refusals f WHERE f.child_id=r.child_id)
        AND (?5=0 OR r.cancellation_requested!=0 OR r.acceptance IS NULL OR NOT EXISTS(
          SELECT 1 FROM family_remote_child_delivery d WHERE d.child_id=r.child_id AND d.accepted=1))
        AND (r.parent_execution,r.ordinal,r.child_id)>(?2,?3,?4)
        AND json_extract(r.proposal,'$.contract.placement.target.endpoint_id')=?6
        ORDER BY r.parent_execution,r.ordinal,r.child_id LIMIT ?1")?
        .query_map(params![limit,after.0,after.1,after.2,push_enabled,peer],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)))?.collect::<Result<_,_>>()?)};
    let mut keys=read(start)?;if keys.is_empty() && start!=&initial{keys=read(&initial)?;}
    let last=keys.last().map(|(op,_,_,ordinal,child)|(op.clone(),*ordinal,child.clone())).unwrap_or_default();
    let mut out=Vec::new();for (op,call,state,_,_) in keys {
        let Ok(Some(r))=relation(db,&op,&call) else {continue};
        let kind=if r.cancellation_requested && r.acceptance.is_some(){ActionKind::Cancel}
            else if state=="dispatched_unknown"{ActionKind::Query}
            else if state=="reserved" && !r.cancellation_requested {if r.submit.is_some(){ActionKind::Submit}else{ActionKind::Preview}}
            else {continue};
        out.push(Action{kind,child_id:r.proposal.contract.child_id});
    }Ok((out,last))
}
pub(crate) fn acceptance_in(tx:&Transaction<'_>,permit:&ChannelPermit,execution:&str,call:&str,accepted:&Acceptance)->Result<(),Error>{
    let r=relation(tx,execution,call)?.ok_or_else(||custody("acceptance relation absent"))?;checked_channel(tx,permit,&r)?;
    if r.abort.is_some() || r.refusal.is_some(){return Ok(())}
    accepted.validate_for(r.submit.as_ref().ok_or_else(||custody("acceptance precedes submit"))?).map_err(|_|custody("acceptance differs from original submit"))?;
    let sent:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM family_remote_child_credit WHERE family=?1 AND child_id=?2 AND state IN('dispatched_unknown','settled'))",params![r.family,r.proposal.contract.child_id],|row|row.get(0))?;
    if !sent{crate::host::remote_credit::mark_dispatched_in(tx,&r.family,&r.proposal.contract.child_id,&r.proposal.contract.digest().map_err(|_|custody("digest"))?)?;}
    if let Some(old)=r.acceptance {return if old==*accepted{Ok(())}else{Err(Error::Conflict("remote acceptance changed".into()))};}
    tx.execute("UPDATE family_remote_child_relations SET acceptance=?3 WHERE parent_execution=?1 AND call_id=?2",params![execution,call,encode(accepted)?])?;
    tx.execute("DELETE FROM family_remote_child_prompts WHERE child_id=?1",[&r.proposal.contract.child_id])?;Ok(())
}
pub(crate) fn result_in(tx:&Transaction<'_>,permit:&ChannelPermit,execution:&str,call:&str,result:&ChildResult)->Result<Option<String>,Error>{
    let r=relation(tx,execution,call)?.ok_or_else(||custody("result relation absent"))?;checked_channel(tx,permit,&r)?;
    if r.abort.is_some() || r.refusal.is_some(){return Ok(None)}
    let digest=result.digest_for(r.submit.as_ref().ok_or_else(||custody("result has no submit"))?,r.acceptance.as_ref().ok_or_else(||custody("result has no acceptance"))?).map_err(|_|custody("result differs from accepted child"))?;
    if let Some(old)=r.result {return if old==*result && r.result_digest.as_ref()==Some(&digest){Ok(Some(digest))}else{Err(Error::Conflict("remote terminal result changed".into()))};}
    tx.execute("UPDATE family_remote_child_relations SET result=?3,result_digest=?4 WHERE parent_execution=?1 AND call_id=?2",params![execution,call,encode(result)?,digest])?;Ok(Some(digest))
}
fn awaits_rest_in(tx:&Transaction<'_>,r:&Relation,whole:Option<remote::DecimalU64>)->Result<bool,Error>{
    let Some(whole)=whole.filter(|_|r.result.is_none() && !r.answer.as_ref().is_some_and(Answer::complete)) else {return Ok(false)};
    let child=&r.proposal.contract.child_id;
    tx.execute("INSERT OR IGNORE INTO family_remote_child_answers(child_id,whole) VALUES(?1,?2)",params![child,whole.0])?;
    tx.execute("UPDATE family_remote_child_delivery SET accepted=0 WHERE child_id=?1",[child])?;
    Ok(true)
}
pub(crate) fn receive_result_in(tx: &Transaction<'_>, permit: &ChannelPermit, contract: &Contract,
    acceptance: &Acceptance, result: &ChildResult, whole: Option<remote::DecimalU64>) -> Result<ChildReply, Error> {
    let (execution, call) = coordinates(tx, &contract.child_id)?;
    let parent = relation(tx, &execution, &call)?.ok_or_else(|| custody("original parent missing"))?;
    checked_channel(tx, permit, &parent)?;
    permit.require_current_pair_use(tx)?;
    if !permit.ready().result_delivery || parent.proposal.contract != *contract
        || tx.execute("UPDATE family_remote_child_delivery SET accepted=1 WHERE child_id=?1", [&contract.child_id])? == 0 {
        return Err(custody("result does not belong to this parent's submitted delivery"));
    }
    acceptance_in(tx, permit, &execution, &call, acceptance)?;
    if awaits_rest_in(tx, &parent, whole)? {
        let submit = parent.submit.as_ref().ok_or_else(|| custody("result has no submit"))?;
        let result_digest = result.digest_for(submit, acceptance).map_err(|_| custody("result differs from accepted child"))?;
        return Ok(ChildReply::ResultRecorded { result_digest });
    }
    let result_digest = result_in(tx, permit, &execution, &call, result)?
        .ok_or_else(|| custody("parent did not record the delivered result"))?;
    Ok(ChildReply::ResultRecorded { result_digest })
}
pub(crate) fn request_cancel_in(tx:&Transaction<'_>,lease:&Lease)->Result<Vec<Relation>,Error>{
    let calls:Vec<String>=tx.prepare("SELECT call_id FROM family_remote_child_relations WHERE parent_execution=?1 AND parent_revision=?2 AND state='waiting' ORDER BY ordinal")?
        .query_map(params![lease.execution,lease.revision],|r|r.get(0))?.collect::<Result<_,_>>()?;
    let mut out=Vec::new();for call in calls{
        tx.execute("UPDATE family_remote_child_relations SET cancellation_requested=1 WHERE parent_execution=?1 AND call_id=?2 AND cancellation_requested=0",params![lease.execution,call])?;
        abort_before_dispatch_in(tx,lease,&call)?;
        out.push(relation(tx,&lease.execution,&call)?.ok_or_else(||custody("cancel relation disappeared"))?);
    }Ok(out)
}
fn abort_before_dispatch_in(tx:&Transaction<'_>,lease:&Lease,call:&str)->Result<(),Error>{
    let r=relation(tx,&lease.execution,call)?.ok_or_else(||custody("cancel source relation absent"))?;
    if r.abort.is_some(){return Ok(())}
    let state:String=tx.query_row("SELECT state FROM family_remote_child_credit WHERE family=?1 AND child_id=?2",params![r.family,r.proposal.contract.child_id],|row|row.get(0))?;
    if state!="reserved" {return Ok(())}
    if !r.cancellation_requested || r.acceptance.is_some() || r.result.is_some(){return Ok(())}
    let receipt=AbortReceipt{version:1,lease:Some(lease.clone()),source_boot:None,failure:None,reason:None,child_id:r.proposal.contract.child_id.clone(),
        reservation_id:r.proposal.contract.reservation_id.clone(),contract_digest:r.proposal.contract.digest().map_err(|_|custody("abort contract digest"))?};
    let raw=encode(&receipt)?;
    tx.execute("INSERT INTO family_remote_child_aborts VALUES(?1,?2,?3)",params![r.proposal.contract.child_id,raw,hash(raw.as_bytes())])?;
    Ok(())
}
fn outcome(r:&Relation,result:&ChildResult)->Value{
    let contract=&r.proposal.contract;
    let answer=r.answer.as_ref().filter(|answer|answer.complete()).map_or(&result.text,|answer|&answer.text);
    let asked=match &contract.model {
        ox_host_wire::remote_child::Model::Cloud{provider,model,..}=>format!("{provider}/{model}"),
        ox_host_wire::remote_child::Model::Local{..}=>"the local model of this machine".into(),
    };
    let text=match &result.model {
        Some(used) if *used!=asked=>format!("{}\n\n[{} ran this with {used}; {asked} is not available there.]",answer,r.machine),
        _=>answer.clone(),
    };
    match result.terminal {Terminal::Succeeded=>crate::tools::ToolOutput::text(text).into_record(),
        Terminal::Failed=>crate::tools::ToolOutput::failed(text).into_record(),
        Terminal::Cancelled=>crate::tools::ToolOutput::with_status(text,crate::tools::ToolStatus::Cancelled).into_record()}
}
fn terminal(r:&Relation)->Result<Option<(Value,String,Credit,u64)>,Error>{
    if let Some(result)=&r.result {
        return Ok(Some((outcome(r,result),r.result_digest.clone().ok_or_else(||custody("result digest absent"))?,result.final_usage,result.http_requests.0)));
    }
    if let Some(abort)=&r.abort {
        let output=match &abort.failure {
            Some(SourceFailure::RegistrationChanged)=>crate::tools::ToolOutput::failed("Remote child registration or Host incarnation changed before dispatch; refresh its prepared destination and grant").into_record(),
            Some(SourceFailure::PreviewUnavailable)=>crate::tools::ToolOutput::failed(match &abort.reason {
                Some(reason)=>format!("Not started on {}: {reason}",r.machine),
                None=>"Remote child preview unavailable; no submission was dispatched".into(),
            }).into_record(),
            None=>crate::tools::ToolOutput::with_status("Child cancelled before remote dispatch",crate::tools::ToolStatus::Cancelled).into_record(),
        };
        return Ok(Some((output,hash(encode(abort)?.as_bytes()),Credit::default(),0)));
    }
    if let Some(refusal)=&r.refusal {
        let output=crate::tools::ToolOutput::failed(match &refusal.reason {
            Some(reason)=>format!("Not started on {}: {reason}",r.machine),
            None=>format!("Remote child refused before acceptance: {:?}",refusal.code),
        }).into_record();
        return Ok(Some((output,hash(encode(refusal)?.as_bytes()),Credit::default(),0)));
    }
    Ok(None)
}
pub(crate) fn record_join_in(tx:&Transaction<'_>,op:&str,call:&str,
    quota:Option<std::sync::Arc<ox_memory::Quota>>)->Result<Option<crate::bounded_json::ReservedJson>,Error>{
    let Some(r)=relation(tx,op,call)? else{return Ok(None)};
    if r.state!="waiting" {return Ok(None)}
    terminal(&r)?.ok_or_else(||custody("remote Task has no native terminal evidence"))?;
    tx.execute("UPDATE family_remote_child_relations SET state='joined' WHERE parent_execution=?1 AND call_id=?2 AND state='waiting'",params![op,call])?;
    crate::host::remote_credit::settle_joined_in(tx,&r.family,&r.proposal.contract.child_id)?;
    super::segment::refresh_join(tx,op,r.revision,quota).map(Some)
}
pub(crate) fn joined_evidence(db:&Connection,child:&str)->Result<(String,Credit,u64),Error>{
    let (op,call):(String,String)=db.query_row("SELECT parent_execution,call_id FROM family_remote_child_relations WHERE child_id=?1",[child],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let r=relation(db,&op,&call)?.ok_or_else(||custody("joined relation absent"))?;
    let (_,digest,usage,http)=terminal(&r)?.ok_or_else(||custody("joined native terminal evidence absent"))?;
    if r.state!="joined" {return Err(custody("credit has no native join"));}
    Ok((digest,usage,http))
}
pub(super) fn join_outcome(db: &Connection, execution: &str, call: &str) -> Result<Option<Value>, Error> {
    let child = relation(db, execution, call)?.ok_or_else(|| custody("join relation disappeared"))?;
    Ok(terminal(&child)?.map(|(output, _, _, _)| output))
}

