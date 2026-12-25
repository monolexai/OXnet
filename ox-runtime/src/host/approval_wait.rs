use super::worker::ApprovalPoll;
use crate::Error;
use ox_core::ApprovalVerdict;

#[derive(Clone,Debug,PartialEq,serde::Serialize,serde::Deserialize)]
pub(crate) struct Policy {pub tools:Vec<String>,pub timeout_ms:u64,pub max_args_bytes:usize}
impl Policy {
    pub(crate) fn selected(tools:Vec<String>,timeout_ms:Option<u64>,max_args_bytes:usize)->Result<Option<Self>,Error> {
        if tools.is_empty() {
            if timeout_ms.is_some() || max_args_bytes!=65536 {return Err(Error::Usage("approval bounds require --approve-tool".into()));}
            return Ok(None);
        }
        let catalog=crate::tools::specs();
        if timeout_ms==Some(0) || tools.iter().any(|name|!catalog.iter().any(|tool|&tool.name==name)) {
            return Err(Error::Usage("invalid approval tools or timeout".into()));
        }
        Ok(Some(Self {tools,timeout_ms:timeout_ms.unwrap_or(u64::MAX),max_args_bytes}))
    }
}
pub(crate) enum Gate {
    NotRequired,
    Approved {host:super::worker::ApprovalHost,ticket:String,expires_ms:u64},
    Refused {output:crate::tools::ToolOutput,decision:Option<&'static str>},
    Postponed,
}
pub(crate) fn prepare(journal:&mut crate::journal::Journal,operation:&str,call:&str,name:&str,args:&serde_json::Value,asked:Option<bool>)->Result<Gate,Error> {
    let policy=super::worker::approval_policy();
    let command=name==crate::tools::terminal::NAME && crate::tools::terminal::types(args);
    let required=policy.as_ref().is_some_and(|policy|policy.tools.iter().any(|tool|tool==name || command && matches!(tool.as_str(),"bash"|"powershell")));
    if !asked.unwrap_or(required) {return Ok(Gate::NotRequired);}
    if !required && (super::worker::approval_host().is_none() || super::worker::delegated()) {
        return Ok(Gate::Refused {output:crate::tools::ToolOutput::denied("Not executed: nobody can be asked here"),decision:None});
    }
    let host=super::worker::approval_host().ok_or_else(||Error::Custody("approval requires the native host context".into()))?;
    let resident=journal.resident_work(operation)?;
    let postponed=||resident && super::worker::quiesce_requested() && !crate::abort_requested();
    let (writer,ttl)=match writer_before_request(policy.map_or(u64::MAX,|policy|policy.timeout_ms),&||host.clock_ms(),&||crate::abort_requested() || postponed(),
        &||host.writer(),&mut |ms|std::thread::sleep(std::time::Duration::from_millis(ms))) {
        Err(Error::Cancelled(_)) if postponed()=>return Ok(Gate::Postponed),
        found=>found?,
    };
    let ticket=journal.request_approval(&writer,operation,call,ttl,||host.clock_ms())?;
    let bound=journal.approval_snapshot(operation,call,host.work(),||host.clock_ms())?
        .ok_or_else(||Error::Custody("required approval disappeared before observation".into()))?;
    crate::emit_tool(serde_json::json!({"type":"approval_required","approvalId":ticket,"toolCallId":call,"toolName":name,"args":args}));
    let verdict=host.wait(journal,operation,call,&ticket,ttl,&||crate::abort_requested() || postponed())?;
    if verdict==ApprovalVerdict::Cancelled && postponed() {return Ok(Gate::Postponed);}
    let decision=match verdict {
        ApprovalVerdict::Approved=>return Ok(Gate::Approved {host,ticket,expires_ms:bound.expires_ms}),
        ApprovalVerdict::Denied=>"denied",ApprovalVerdict::Expired=>"expired",
        ApprovalVerdict::Cancelled=>"cancelled",ApprovalVerdict::Stale=>"stale",
        ApprovalVerdict::Waiting=>return Err(Error::Custody("approval wait returned pending state".into())),
    };
    Ok(Gate::Refused {output:crate::tools::ToolOutput::with_status(format!("Not executed: approval {decision}"),
        if verdict==ApprovalVerdict::Cancelled {crate::tools::ToolStatus::Cancelled}else{crate::tools::ToolStatus::Denied}),decision:Some(decision)})
}

fn writer_before_request(limit_ms:u64,clock:&dyn Fn()->u64,aborted:&dyn Fn()->bool,
    control:&dyn Fn()->Result<ox_host_wire::host::Writer,ox_host_wire::host::Failure>,
    pause:&mut dyn FnMut(u64))->Result<(ox_host_wire::host::Writer,u64),Error> {
    if aborted() {return Err(Error::Cancelled("approval cancelled before request"));}
    let deadline=clock().saturating_add(limit_ms);
    let remaining=|| {
        if aborted() {return Err(Error::Cancelled("approval cancelled before request"));}
        let now=clock();
        let ttl=deadline.saturating_sub(now);
        if ttl==0 {return Err(Error::Budget("approval deadline expired before request".into()));}
        Ok(ttl)
    };
    loop {
        remaining()?;
        match control() {
            Ok(writer)=>return Ok((writer,remaining()?)),
            Err(ox_host_wire::host::Failure::Busy)=>pause(remaining()?.min(20)),
            Err(_)=>pause(remaining()?.min(250)),
        }
    }
}

#[derive(Debug,PartialEq,Eq)]
pub(crate) enum Dispatch {Committed,Refused(ApprovalVerdict)}

pub(crate) fn dispatch(host:&super::worker::ApprovalHost,
    ticket:&str,expires_ms:u64,journal:&mut crate::journal::Journal,operation:&str,call:&str,name:&str,args:&serde_json::Value)->Result<Dispatch,Error> {
    dispatch_with(journal,operation,call,name,args,host.work(),ticket,expires_ms,&||host.clock_ms(),&crate::abort_requested)
}
fn dispatch_with(journal:&mut crate::journal::Journal,operation:&str,call:&str,name:&str,args:&serde_json::Value,
    work:&ox_host_wire::host::Work,ticket:&str,expires:u64,clock:&dyn Fn()->u64,aborted:&dyn Fn()->bool)->Result<Dispatch,Error> {
    if aborted() {return Ok(Dispatch::Refused(ApprovalVerdict::Cancelled));}
    let snapshot=journal.approval_snapshot(operation,call,work,clock)?
        .ok_or_else(||Error::Custody("approved ticket disappeared before dispatch".into()))?;
    if clock()>=expires {return Ok(Dispatch::Refused(ApprovalVerdict::Expired));}
    if snapshot.id!=ticket {return Ok(Dispatch::Refused(ApprovalVerdict::Stale));}
    match snapshot.verdict {
        ApprovalVerdict::Approved=>{},
        ApprovalVerdict::Waiting=>return Err(Error::Custody("approved decision reverted to pending".into())),
        verdict=>return Ok(Dispatch::Refused(verdict)),
    }
    let refused=std::cell::Cell::new(None);
    let attempt=journal.try_dispatch_plan_with_approval(operation,call,name,args,clock,&|| {
        if aborted() {
            refused.set(Some(ApprovalVerdict::Cancelled));
            return Err(Error::Cancelled("approval cancelled before intent"));
        }
        if clock()>=expires {
            refused.set(Some(ApprovalVerdict::Expired));
            return Err(Error::Deny("approval clock no longer permits dispatch".into()));
        }
        Ok(true)
    });
    match attempt {
        Ok(_)=>Ok(Dispatch::Committed),
        Err(error @ (Error::Deny(_)|Error::Cancelled(_)))=>{
            if let Some(verdict)=refused.get() {return Ok(Dispatch::Refused(verdict));}
            let current=journal.approval_snapshot(operation,call,work,clock)?
                .ok_or_else(||Error::Custody("required approval disappeared during dispatch".into()))?;
            if current.id!=ticket {return Ok(Dispatch::Refused(ApprovalVerdict::Stale));}
            match current.verdict {
                ApprovalVerdict::Approved|ApprovalVerdict::Waiting=>Err(error),
                verdict=>Ok(Dispatch::Refused(verdict)),
            }
        },
        Err(error)=>Err(error),
    }
}

pub(super) fn wait(
    ticket:&str,limit_ms:u64,
    mut clock:impl FnMut()->u64,
    mut aborted:impl FnMut()->bool,
    mut poll:impl FnMut()->Result<ApprovalPoll,Error>,
    mut pause:impl FnMut(u64),
)->Result<ApprovalVerdict,Error> {
    if ticket.is_empty() || ticket.len()>128 {
        return Err(Error::Usage("invalid approval wait identity or bound".into()));
    }
    let deadline=clock().saturating_add(limit_ms);
    let mut expires=deadline;
    loop {
        if aborted() {return Ok(ApprovalVerdict::Cancelled);}
        let now=clock();
        if now>=expires {return Ok(ApprovalVerdict::Expired);}
        match poll()? {
            ApprovalPoll::Missing=>return Err(Error::Custody("required approval disappeared while waiting".into())),
            ApprovalPoll::Snapshot(snapshot)=>{
                if snapshot.id!=ticket {return Ok(ApprovalVerdict::Stale);}
                expires=deadline.min(snapshot.expires_ms);
                match snapshot.verdict {
                    ApprovalVerdict::Waiting=>{},
                    ApprovalVerdict::Approved=>{
                        if aborted() {return Ok(ApprovalVerdict::Cancelled);}
                        let now=clock();
                        return Ok(if now>=expires {ApprovalVerdict::Expired}else{ApprovalVerdict::Approved});
                    },
                    other=>return Ok(other),
                }
            },
        }
        let now=clock();
        if now>=expires {return Ok(ApprovalVerdict::Expired);}
        pause((expires-now).min(20));
    }
}

