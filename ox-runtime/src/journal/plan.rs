use super::*;
use serde_json::json;

pub(super) fn init(conn: &Connection) -> Result<(), Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS tool_plans (
        operation_id TEXT NOT NULL, call_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL, name TEXT NOT NULL, arguments TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('planned','dispatched','settled','nonexecuted')),
        PRIMARY KEY(operation_id,call_id));
        CREATE INDEX IF NOT EXISTS tool_plans_planned ON tool_plans(operation_id) WHERE state='planned';
        CREATE TABLE IF NOT EXISTS response_history_links (
        attempt_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, session_id TEXT NOT NULL,
        history_revision INTEGER NOT NULL, entry_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS human_tool_plans (
        operation_id TEXT NOT NULL, call_id TEXT NOT NULL, session_id TEXT NOT NULL,
        admission_id TEXT NOT NULL, request TEXT NOT NULL,
        PRIMARY KEY(operation_id,call_id));
        CREATE TABLE IF NOT EXISTS hook_answers (
        operation_id TEXT NOT NULL, about TEXT NOT NULL, answer TEXT NOT NULL,
        PRIMARY KEY(operation_id,about));",
    )?;
    Ok(())
}

pub(super) fn hook_answer_in(db: &Connection, op: &str, about: &str) -> Result<Option<Value>, Error> {
    let raw: Option<String> = db.prepare_cached("SELECT answer FROM hook_answers WHERE operation_id=?1 AND about=?2")?
        .query_row(params![op, about], |r| r.get(0)).optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(Error::from)).transpose()
}

impl Journal {
    pub(crate) fn claim_human_bash(&mut self,work:&ox_host_wire::host::Work,op:&str,payload:&Value)->Result<bool,Error> {
        self.claim_transaction(&work.session,op,payload,&[AdmissionRef{session_id:work.session.clone(),id:work.operation.clone()}],|_| {
            Ok(None)
        }, |_| Ok(())).map(|claimed| claimed.is_some())
    }

    pub(crate) fn plan_human_bash(&mut self,work:&ox_host_wire::host::Work,op:&str,call:&str,
        request:&crate::host::human_bash::Request,args:&Value)->Result<(),Error> {
        let tx=self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let raw=serde_json::to_string(request)?;
        tx.execute("INSERT INTO tool_plans(operation_id,call_id,attempt_id,ordinal,name,arguments,state)
            VALUES(?1,?2,'',0,'bash',?3,'planned')",params![op,call,args.to_string()])?;
        tx.execute("INSERT INTO human_tool_plans VALUES(?1,?2,?3,?4,?5)",params![op,call,work.session,work.operation,raw])?;
        Self::event(&tx,op,"tool_plan_committed",&json!({"origin":"human","admission_id":work.operation,"count":1,"call_id":call}).to_string())?;
        tx.commit()?;Ok(())
    }

    pub(crate) fn human_bash_plan(&self,op:&str,call:&str)->Result<Option<crate::host::human_bash::Request>,Error> {
        let raw:Option<String>=self.0.query_row("SELECT h.request FROM human_tool_plans h JOIN tool_plans p USING(operation_id,call_id)
            WHERE h.operation_id=?1 AND h.call_id=?2 AND p.name='bash' AND p.attempt_id=''",
            params![op,call],|r|r.get(0)).optional()?;
        raw.map(|raw|serde_json::from_str(&raw).map_err(Error::from)).transpose()
    }

    pub(crate) fn plan_with_history(
        &mut self,
        op: &str,
        attempt: &str,
        session: &str,
        calls: &[monolex_ai::ToolCall],
        dispatch: Option<&Value>,
        write: impl FnOnce(&Transaction<'_>) -> Result<(i64, String), Error>,
    ) -> Result<(), Error> {
        if dispatch.is_some() {crate::host::portable::require_native_execution(&self.0)?;}
        let reply = self.1.take();
        let result = self.plan_in(op, attempt, session, calls, dispatch, reply.as_ref(), write);
        if result.is_err() {
            self.1 = reply;
        }
        result
    }

    fn plan_in(
        &mut self,
        op: &str,
        attempt: &str,
        session: &str,
        calls: &[monolex_ai::ToolCall],
        dispatch: Option<&Value>,
        reply: Option<&attempt::FinalReply>,
        write: impl FnOnce(&Transaction<'_>) -> Result<(i64, String), Error>,
    ) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(reply) = reply {
            reply.write_in(&tx)?;
        }
        for (ordinal, call) in calls.iter().enumerate() {
            let arguments = match dispatch.filter(|_|ordinal==0) {
                Some(args)=>args.to_string(),
                None=>serde_json::from_str::<Value>(&call.arguments)?.to_string(),
            };
            tx.prepare_cached("INSERT INTO tool_plans(operation_id,call_id,attempt_id,ordinal,name,arguments,state)
                VALUES(?1,?2,?3,?4,?5,?6,'planned')")?.execute(params![op,call.id,attempt,ordinal as i64,call.name,arguments])?;
        }
        let (revision, entry) = write(&tx)?;
        tx.prepare_cached("INSERT INTO response_history_links(attempt_id,operation_id,session_id,history_revision,entry_id)
            VALUES(?1,?2,?3,?4,?5)")?.execute(params![attempt,op,session,revision,entry])?;
        Self::event(
            &tx,
            op,
            "tool_plan_committed",
            &json!({"attempt_id":attempt,"count":calls.len(),
            "history_revision":revision,"entry_id":entry})
            .to_string(),
        )?;
        super::committed::report(super::committed::tools(&tx, op, Some(attempt)));
        if let Some(args)=dispatch {
            let call=&calls[0];
            Self::dispatch_in(&tx,op,&call.id,&call.name,args,None)?;
        }
        super::wal_io::commit(&tx, self.2, crate::host::worker::context_memory())?;
        Ok(())
    }

    pub(crate) fn hook_answer(&self, op: &str, about: &str) -> Result<Option<Value>, Error> {
        hook_answer_in(&self.0, op, about)
    }

    pub(crate) fn record_hook_answer(&mut self, op: &str, about: &str, answer: &Value, arguments: Option<&str>) -> Result<(), Error> {
        let tx = self.0.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut event = json!({"about":about,"answer":answer});
        if let Some(arguments) = arguments {
            let given: String = tx.query_row("SELECT arguments FROM tool_plans WHERE operation_id=?1 AND call_id=?2",
                params![op, about], |r| r.get(0))?;
            event["given"] = serde_json::from_str(&given)?;
            tx.execute("UPDATE tool_plans SET arguments=?3 WHERE operation_id=?1 AND call_id=?2 AND state='planned'",
                params![op, about, arguments])?;
        }
        tx.execute("INSERT OR REPLACE INTO hook_answers(operation_id,about,answer) VALUES(?1,?2,?3)",
            params![op, about, answer.to_string()])?;
        Self::event(&tx, op, "hook_answer", &event.to_string())?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn dispatch_plan(
        &mut self,
        op: &str,
        call: &str,
        name: &str,
        args: &Value,
    ) -> Result<(), Error> {
        self.dispatch_plan_authorized(op,call,name,args,None,&||Ok(true)).map(|_|())
    }
    pub(crate) fn dispatch_plan_with_approval(&mut self,op:&str,call:&str,name:&str,args:&Value,
        clock:&dyn Fn()->u64)->Result<(),Error> {
        self.dispatch_plan_authorized(op,call,name,args,Some(clock),&||Ok(true)).map(|_|())
    }
    pub(crate) fn dispatch_plan_with_approval_checked(&mut self,op:&str,call:&str,name:&str,args:&Value,
        clock:&dyn Fn()->u64,check:&dyn Fn()->Result<(),Error>)->Result<(),Error> {
        self.dispatch_plan_authorized(op,call,name,args,Some(clock),&||check().map(|()|true)).map(|_|())
    }
    pub(crate) fn try_dispatch_plan_with_approval(&mut self,op:&str,call:&str,name:&str,args:&Value,
        clock:&dyn Fn()->u64,ready:&dyn Fn()->Result<bool,Error>)->Result<bool,Error> {
        self.dispatch_plan_authorized(op,call,name,args,Some(clock),ready)
    }
    fn dispatch_plan_authorized(&mut self,op:&str,call:&str,name:&str,args:&Value,
        authority:Option<&dyn Fn()->u64>,check:&dyn Fn()->Result<bool,Error>)->Result<bool,Error> {
        crate::host::portable::require_native_execution(&self.0)?;
        if call.is_empty() {
            return Err(Error::Custody("effect dispatch ID is empty".into()));
        }
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        match check() {
            Ok(true)=>{},
            Ok(false)=>{tx.rollback()?;return Ok(false);},
            Err(error)=>{tx.rollback()?;return Err(error);},
        }
        Self::dispatch_in(&tx,op,call,name,args,authority)?;
        tx.commit()?;
        Ok(true)
    }

    fn dispatch_in(tx:&Transaction<'_>,op:&str,call:&str,name:&str,args:&Value,
        authority:Option<&dyn Fn()->u64>) -> Result<(),Error> {
        super::approval::consume(tx,op,call,authority)?;
        crate::host::remote_target::before_tool_in(tx,op,call,name,args)?;
        let changed = tx.prepare_cached(
            "UPDATE tool_plans SET state='dispatched'
            WHERE operation_id=?1 AND call_id=?2 AND name=?3 AND arguments=?4 AND state='planned'
            AND EXISTS(SELECT 1 FROM operations WHERE id=?1 AND state='admitted')")?
            .execute(params![op, call, name, args.to_string()])?;
        if changed != 1 {
            return Err(Error::Custody(
                "tool dispatch requires an unchanged pending plan".into(),
            ));
        }
        let intent = json!({"name":name,"arguments":args,"dispatch":"started"}).to_string();
        tx.prepare_cached("INSERT INTO effects(operation_id,call_id,intent) VALUES(?1,?2,?3)")?
            .execute(params![op, call, intent])?;
        Self::event(
            tx,
            op,
            "effect_intent",
            &format!("{{\"call_id\":{},\"intent\":{intent}}}",serde_json::to_string(call)?),
        )?;
        Ok(())
    }
}

pub(super) fn prepare_nonexecution(
    tx: &Transaction<'_>,
    op: &str,
    call: &str,
    outcome: crate::tools::OutcomeView<'_>,
) -> Result<(), Error> {
    if !matches!(outcome.status(),Some("cancelled"|"denied")) {
        return Ok(());
    }
    let plan: Option<(String, String)> = tx
        .query_row(
            "SELECT name,arguments FROM tool_plans
        WHERE operation_id=?1 AND call_id=?2 AND state='planned'",
            params![op, call],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((name, args)) = plan {
        let intent = json!({"name":name,"arguments":serde_json::from_str::<Value>(&args)?,"dispatch":"not_started"});
        tx.execute(
            "INSERT INTO effects(operation_id,call_id,intent) VALUES(?1,?2,?3)",
            params![op, call, intent.to_string()],
        )?;
        tx.execute(
            "UPDATE tool_plans SET state='nonexecuted' WHERE operation_id=?1 AND call_id=?2",
            params![op, call],
        )?;
        Journal::event(
            tx,
            op,
            "effect_nonexecution",
            &json!({"call_id":call,"reason":outcome.status()}).to_string(),
        )?;
    }
    Ok(())
}

