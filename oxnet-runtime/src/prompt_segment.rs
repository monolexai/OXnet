use crate::{
    journal::{execution::SegmentExit, segment::Lease, Journal},
    Error,
};
pub(crate) enum Exit {
    Completed(String),
    Yielded(Lease),
}
pub(crate) fn refuse_before_scope(prior:&Lease,error:Error)->Result<Exit,Error> {
    if crate::abort_requested() {return resume(prior,None);}
    let config=crate::host::worker::current().ok_or_else(||Error::Custody("resume config missing".into()))?;
    let mut journal=Journal::open(&config.root)?;
    match journal.resume_segment(prior) {
        Ok(Some(_))=>{},Ok(None)=>return Ok(Exit::Yielded(prior.clone())),
        Err(limit @ (Error::Budget(_)|Error::Cancelled(_)))=>return settle_refused_resume(&mut journal,&prior.execution,limit),
        Err(other)=>return Err(other),
    }
    settle_refused_resume(&mut journal,&prior.execution,error)
}

pub(crate) fn resume(prior: &Lease, kept: Option<&mut Journal>) -> Result<Exit, Error> {
    let config = crate::host::worker::current()
        .ok_or_else(|| Error::Custody("resume config missing".into()))?;
    let mut fresh = None;
    let mut journal = match kept {
        Some(journal) => journal,
        None => fresh.insert(Journal::open(&config.root)?),
    };
    if crate::abort_requested() {
        journal.cancel_segment(prior)?;
        let result = journal.execute_segment::<crate::completion::Completion, ()>(
            &prior.execution,
            |_| Err(Error::Cancelled("suspended execution cancelled")),
            |_, _| Ok(()),
            |_, _| Ok(()),
        );
        return match result {
            Err(error) => Err(error),
            Ok(_) => unreachable!(),
        };
    }
    let (lease, saved) = match journal.resume_segment(prior) {
        Ok(Some(value)) => value,
        Ok(None) => return Ok(Exit::Yielded(prior.clone())),
        Err(error @ (Error::Budget(_) | Error::Cancelled(_))) => {
            return settle_refused_resume(&mut journal, &prior.execution, error)
        }
        Err(error) => return Err(error),
    };
    let _peer_segment = crate::host::worker::bind_peer_segment(Some(lease.clone()));
    let _cwd =crate::host::worker::enter_cwd(Some(&lease.work.session))?;
    let mut active_history=crate::host::worker::history_range(&lease.work.session);
    let env = crate::load_execution_envelope_with(&lease.work.session,active_history.as_mut().map(|h|&mut h.views))?;
    let resources = crate::host::worker::resources()
        .ok_or_else(|| Error::Custody("resume resources missing".into()))?;
    let policy = oxv1_kernel::LoopPolicy::restore(saved.policy().snapshot());
    let tail=journal.frontier_tools(prior)?;
    let response = saved.response_attempt().map(|attempt| journal.committed_reply(&lease.execution, attempt)).transpose()?;
    let files=(!crate::host::worker::process_profile() && config.local_runtime.is_none() && resources.room_prefix.is_none() && lease.work.operation!="child")
        .then(||crate::completion::FilePublisher::new(journal.connection(),&lease.work.session,active_history.as_ref())).flatten();
    let _file_scope=crate::completion::FilePublisher::bind(files.as_ref());
    let result = journal.execute_segment(
        &lease.execution,
        |journal| {
            crate::run_loop_segment(
                &lease.work.session,
                &config.model,
                env,
                journal,
                &lease.execution,
                resources.as_id.clone(),
                &resources.mouths,
                resources.room_prefix.is_some(),
                false,
                true,
                policy,
                true,
                tail,
                response,
                crate::host::worker::terminal_root_work(true).is_some(),
                None,
                active_history.as_mut().map(|h|(&mut h.views.model,&h.views.execution)),
                None,
            )
        },
        |journal, yielded| {
            journal.yield_with_task(&lease, &yielded.policy,yielded.task.as_ref())?;
            Ok(())
        },
        |tx, completion| completion.commit(tx, &lease.execution),
    )?;
    match result {
        SegmentExit::Yielded(_) => Ok(Exit::Yielded(lease)),
        SegmentExit::Terminal(completion) => {
            let env = completion.publish_with(journal.connection(),active_history.as_mut().map(|h|&mut h.views),files)?;
            if resources.room_prefix.is_some() {
                if let Some(as_id) = resources.as_id.as_deref() {
                    crate::fanout_home(
                        &env.id,
                        &env.title,
                        as_id,
                        env.messages.iter().rev().find(|m| m.role == "user"),
                        env.messages.iter().rev().find(|m| m.role == "assistant"),
                    )?;
                }
            }
            Ok(Exit::Completed(lease.work.session))
        }
    }
}
fn settle_refused_resume(
    journal: &mut Journal,
    execution: &str,
    error: Error,
) -> Result<Exit, Error> {
    match journal.execute_segment::<(), ()>(execution, |_| Err(error), |_, _| Ok(()), |_, _| Ok(()))
    {
        Err(error) => Err(error),
        Ok(_) => unreachable!(),
    }
}
