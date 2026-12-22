use crate::{Error, journal::{Journal, questions::Poll}, tools::{ToolOutput,ToolStatus}};
use ox_wire::management::{Question,ResponseForm,response_form::FORM_SCHEMA};
use serde::Deserialize;
use serde_json::{json,Value};

pub(crate) const NAME:&str="request_user_input";
pub(crate) const DESCRIPTION:&str="Ask the human one bounded form containing up to eight questions. Waits for explicit answers or refusal. Native host only; a delegated child asks the operator of its root task. Do not request secrets. No default is selected. IDs must be unique within this request.";

#[derive(Deserialize)]
pub(crate) struct Arguments {
    pub questions:Vec<Question>,
    #[serde(default="default_timeout")]
    pub timeout_ms:u64,
}
fn default_timeout()->u64 {120_000}

pub(crate) fn definition()->Value {
    let choices=json!({"type":"object","additionalProperties":false,"required":["kind","options","multiple"],"properties":{
        "kind":{"const":"choices"},"multiple":{"type":"boolean"},"options":{"type":"array","minItems":1,"maxItems":16,
        "items":{"type":"object","additionalProperties":false,"required":["id","label"],"properties":{"id":{"type":"string"},"label":{"type":"string","maxLength":512}}}}}});
    let text=json!({"type":"object","additionalProperties":false,"required":["kind","secret"],"properties":{
        "kind":{"const":"text"},"secret":{"const":false}}});
    json!({"type":"function","function":{"name":NAME,
        "description":DESCRIPTION,
        "parameters":{"type":"object","additionalProperties":false,"required":["questions"],"properties":{
            "timeout_ms":{"type":"integer","minimum":1000,"maximum":120000},
            "questions":{"type":"array","minItems":1,"maxItems":8,"items":{"type":"object","additionalProperties":false,
                "required":["id","prompt","required","input"],"properties":{"id":{"type":"string"},"prompt":{"type":"string","maxLength":512},
                    "required":{"type":"boolean"},"input":{"oneOf":[choices,text]}}}}}}}})
}

pub(crate) fn validate_arguments(raw:&str)->Result<(),ToolOutput> {
    parse(raw).map(|_|()).map_err(|error|ToolOutput::denied(error.to_string()))
}

fn parse(raw:&str)->Result<Arguments,Error> {
    let args:Arguments=serde_json::from_str(raw).map_err(|_|Error::Usage("invalid structured human question arguments".into()))?;
    let form=ResponseForm {schema:FORM_SCHEMA.into(),request_id:"validation".into(),expires_at_ms:1,questions:args.questions.clone()};
    form.validate().map_err(|error|Error::Usage(error.into()))?;
    Ok(args)
}

pub(crate) fn run(journal:&mut Journal,execution:&str,call:&str,args:&Value)->Result<ToolOutput,Error> {
    let parsed=parse(&serde_json::to_string(args)?)?;
    let Some(host)=super::worker::approval_host() else {return Ok(ToolOutput::denied("Human questions require a native host execution"));};
    let operator=match journal.question_operator(host.work()) {
        Ok(operator)=>operator,
        Err(Error::Deny(reason)|Error::Custody(reason)|Error::Conflict(reason))=>return Ok(ToolOutput::denied(reason)),
        Err(error)=>return Err(error),
    };
    let start=host.clock_ms();
    let deadline=start.checked_add(parsed.timeout_ms).ok_or_else(||Error::Custody("human question clock unavailable".into()))?;
    let writer=loop {
        if crate::abort_requested() {return Ok(ToolOutput::with_status("Human question cancelled before request",ToolStatus::Cancelled));}
        let now=host.clock_ms();
        if now<start || now>=deadline {return Ok(ToolOutput::denied("Human question expired before writer became available"));}
        match host.question_writer(&operator.session,operator.generation) {
            Ok(writer)=>break writer,
            Err(oxv1_wire::host::Failure::Busy)=>std::thread::sleep(std::time::Duration::from_millis(10)),
            Err(_)=>return Ok(ToolOutput::denied("Human question writer is unavailable")),
        }
    };
    let remaining=deadline.saturating_sub(host.clock_ms());
    if remaining==0 {return Ok(ToolOutput::denied("Human question expired before request"));}
    let request=match journal.request_question(&writer,host.work(),execution,call,parsed.questions,remaining,||host.clock_ms()) {
        Ok(request)=>request,
        Err(Error::Deny(reason)|Error::Custody(reason)|Error::Conflict(reason))=>
            return Ok(ToolOutput::denied(format!("Human question was not requested: {reason}"))),
        Err(error)=>return Err(error),
    };
    crate::emit_tool(json!({"type":"human_input_requested","requestId":request,"toolCallId":call}));
    loop {
        let authority=host.question_writer(&operator.session,operator.generation);
        let cancelled=crate::abort_requested()
            || !matches!(&authority,Ok(current) if current==&writer) && !matches!(authority,Err(oxv1_wire::host::Failure::Busy));
        if !cancelled && matches!(authority,Err(oxv1_wire::host::Failure::Busy)) && host.clock_ms()<deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));continue;
        }
        match journal.poll_question(host.work(),execution,call,||host.clock_ms(),||cancelled || crate::abort_requested())? {
            Poll::Pending=>std::thread::sleep(std::time::Duration::from_millis(20)),
            Poll::Answer(answer)=>return Ok(ToolOutput::text(serde_json::to_string(&answer)?)),
            Poll::Finished(state)=>return Ok(ToolOutput::with_status(format!("Human question {state}; no answer was consumed"),
                if state=="cancelled" {ToolStatus::Cancelled}else {ToolStatus::Denied})),
        }
    }
}

