use super::*;

pub(crate) fn group(
    db: &Connection,
    lease: &Lease,
    first: &monolex_ai::ToolCall,
) -> Result<Option<Vec<monolex_ai::ToolCall>>, Error> {
    let stamp = crate::host::context::load(db, &lease.work.session, &lease.work.operation)?;
    if !stamp.batches_remote() || first.name != "Task" {
        return Ok(None);
    }
    let args: Value = serde_json::from_str(&first.arguments)?;
    if args["parallel"] != true {
        return Ok(None);
    }
    let (attempt,start):(String,i64)=db.query_row("SELECT attempt_id,ordinal FROM tool_plans WHERE operation_id=?1 AND call_id=?2 AND state='planned'",
        params![lease.execution,first.id],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let mut q = db.prepare(
        "SELECT call_id,name,arguments FROM tool_plans WHERE operation_id=?1
        AND attempt_id=?2 AND ordinal>=?3 AND state='planned' ORDER BY ordinal",
    )?;
    let mut rows = q.query(params![lease.execution, attempt, start])?;
    let mut calls = Vec::new();
    let mut remotes = 0;
    while let Some(row) = rows.next()? {
        let call = monolex_ai::ToolCall {
            id: row.get(0)?,
            name: row.get(1)?,
            arguments: row.get(2)?,
        };
        let args: Value = serde_json::from_str(&call.arguments)?;
        if call.name != "Task" || args["parallel"] != true {
            break;
        }
        let valid = crate::tools::validate_arguments_for_stamp("Task", &call.arguments, &stamp);
        if !stamp.mixed() && (valid.is_err() || args["kind"] == "service" || args["adapter"] == "history_search"
            || super::super::remote_children::undeliverable(db, &call)?.is_some()) {
            break;
        }
        valid
            .map_err(|_| Error::Deny("invalid mixed Task arguments".into()))?;
        if args["kind"] == "service" || args["adapter"] == "history_search" {
            return Err(Error::Deny("mixed batch requires model Tasks".into()));
        }
        remotes += usize::from(args.get("remote").is_some());
        calls.push(call);
    }
    if remotes == 0 {
        return Ok(None);
    }
    if stamp.mixed() && remotes != 1 {
        return Err(Error::Deny("mixed batch permits one remote leaf".into()));
    }
    let (raw,depth):(String,u32)=db.query_row("SELECT json_extract(a.payload,'$.config'),f.depth
        FROM admissions a JOIN admission_families f ON f.session_id=a.session_id AND f.admission_id=a.id
        WHERE a.session_id=?1 AND a.id=?2",params![lease.work.session,lease.work.operation],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let config: crate::host::worker::Config = serde_json::from_str(&raw)?;
    config.validate()?;
    if !stamp.mixed() {
        let serial = config.graph.sibling_mail
            || config.approval.as_ref().is_some_and(|p| p.tools.iter().any(|n| n == "Task"));
        return Ok((!serial).then_some(calls));
    }
    if depth != 0
        || !config
            .graph
            .remote
            .as_ref()
            .is_some_and(|p| p.allow_local_overlap)
        || config.graph.sibling_mail
        || config
            .approval
            .as_ref()
            .is_some_and(|p| p.tools.iter().any(|n| n == "Task"))
    {
        return Err(Error::Deny(
            "mixed remote batch requires opted-in root without Task approval or sibling mail"
                .into(),
        ));
    }
    Ok(Some(calls))
}

pub(crate) fn prefix(
    db: &Connection,
    lease: &Lease,
    attempt: &str,
    ordinal: i64,
) -> Result<(), Error> {
    let pending:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM tool_plans p WHERE p.operation_id=?1
        AND p.state IN('planned','dispatched') AND (p.attempt_id!=?2 OR p.ordinal<?3) AND NOT (
        p.attempt_id=?2 AND p.name='Task' AND p.state='dispatched' AND COALESCE(json_extract(p.arguments,'$.parallel')=1,0)
        AND ((EXISTS(SELECT 1 FROM execution_children c WHERE c.parent_execution=p.operation_id AND c.call_id=p.call_id
            AND c.parent_revision=?4 AND c.attempt_id=p.attempt_id AND c.ordinal=p.ordinal AND c.state='waiting'
            AND json_type(p.arguments,'$.remote') IS NULL))
        OR (EXISTS(SELECT 1 FROM family_remote_child_relations r WHERE r.parent_execution=p.operation_id AND r.call_id=p.call_id
            AND r.parent_revision=?4 AND r.attempt_id=p.attempt_id AND r.ordinal=p.ordinal AND r.state='waiting'
            AND json_type(p.arguments,'$.remote')='object')))))",params![lease.execution,attempt,ordinal,lease.revision],|r|r.get(0))?;
    if pending {
        return Err(Error::Custody(
            "mixed Task requires settled earlier frontier or original dispatched siblings".into(),
        ));
    }
    Ok(())
}

pub(crate) fn capacity(db: &Connection, family: &str) -> Result<(), Error> {
    let (graph, _, _) = crate::host::family::graph_policy(db, family)?;
    let records = crate::host::remote_credit::observe(db, family)?;
    let relations: u64 = db.query_row(
        "SELECT count(*) FROM family_remote_child_relations WHERE family=?1",
        [family],
        |r| r.get(0),
    )?;
    let mut remote_pending = 0;
    for record in &records {
        let call: String = db.query_row(
            "SELECT call_id FROM family_remote_child_relations WHERE child_id=?1 AND family=?2",
            params![record.contract.child_id, family],
            |r| r.get(0),
        )?;
        let Some(relation) =
            super::super::remote_children::relation(db, &record.contract.parent_execution, &call)?
        else {
            continue;
        };
        remote_pending += u64::from(relation.state == "waiting");
    }
    let (local_pending,local_retained):(u64,u64)=db.query_row("SELECT COALESCE(sum(c.state='waiting'),0),count(*)
        FROM execution_children c JOIN admission_families f ON f.session_id=c.child_session AND f.admission_id='child'
        WHERE f.family=?1",[family],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if graph.max_pending_children.is_some_and(|most| local_pending + remote_pending >= u64::from(most))
        || graph.max_retained_children.is_some_and(|most| local_retained + relations >= u64::from(most))
    {
        return Err(Error::Budget(
            "combined local and remote family child limit".into(),
        ));
    }
    Ok(())
}

