use super::*;
pub(crate) fn create_batch(tx:&Transaction<'_>,lease:&Lease,first:&monolex_ai::ToolCall)->Result<Vec<monolex_ai::ToolCall>,Error> {
    let args:Value=serde_json::from_str(&first.arguments)?;
    let parallel=first.name=="Task" && args["parallel"]==true;
    let raw:String=tx.query_row("SELECT json_extract(payload,'$.config') FROM admissions WHERE session_id=?1 AND id=?2",
        params![lease.work.session,lease.work.operation],|r|r.get(0))?;
    let config:crate::host::worker::Config=serde_json::from_str(&raw)?;
    if !parallel || config.approval.as_ref().is_some_and(|p|p.tools.iter().any(|n|n=="Task")) {
        create(tx,lease,first)?;
        return Ok(vec![first.clone()]);
    }
    if args["kind"]=="service" || args["adapter"]=="history_search" {
        return Err(Error::Deny("parallel Task batches require model tasks".into()));
    }
    let (attempt,start):(String,i64)=tx.query_row("SELECT attempt_id,ordinal FROM tool_plans WHERE operation_id=?1 AND call_id=?2 AND state='planned'",
        params![lease.execution,first.id],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut query=tx.prepare("SELECT call_id,name,arguments FROM tool_plans WHERE operation_id=?1 AND attempt_id=?2 AND ordinal>=?3 AND state='planned' ORDER BY ordinal")?;
    let mut rows=query.query(params![lease.execution,attempt,start])?;
    let mut calls=Vec::new();
    while let Some(row)=rows.next()? {
        let call=monolex_ai::ToolCall{id:row.get(0)?,name:row.get(1)?,arguments:row.get(2)?};
        let args:Value=serde_json::from_str(&call.arguments)?;
        if call.name!="Task" || args["parallel"]!=true || super::super::remote_children::machine(&args).is_some() {break;}
        crate::tools::validate_arguments("Task",&call.arguments).map_err(|_|Error::Deny("invalid parallel Task arguments".into()))?;
        if args["kind"]=="service" || args["adapter"]=="history_search" {return Err(Error::Deny("parallel Task batches require model tasks".into()));}
        calls.push(call);
    }
    for call in &calls {create(tx,lease,call)?;}
    if config.graph.sibling_mail {
        let mut peers=Vec::new();
        for call in &calls {
            let child:String=tx.query_row("SELECT child_session FROM execution_children WHERE parent_execution=?1 AND call_id=?2 AND parent_revision=?3",
                params![lease.execution,call.id,lease.revision],|r|r.get(0))?;
            let selected:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM host_admission_resources r,json_each(r.snapshot,'$.tool_names') n
                WHERE r.session_id=?1 AND r.operation_id='child' AND n.value='Peer')",[&child],|r|r.get(0))?;
            if selected {peers.push(ox_host_wire::host::PeerRef{session:child,operation:"child".into()});}
        }
        if config.peer.max_peers.is_some_and(|most|peers.len().saturating_sub(1)>most) {return Err(Error::Budget("sibling batch exceeds accepted peer-link count".into()));}
        for i in 0..peers.len() {for j in i+1..peers.len() {
            super::super::peers::link(tx,&lease.work.boot,&peers[i],&peers[j],true,0)?;
        }}
    }
    Ok(calls)
}
