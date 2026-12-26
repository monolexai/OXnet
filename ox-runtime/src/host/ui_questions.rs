use crate::{Error, journal::{Journal, questions::Poll}, tools::{ToolOutput,ToolStatus}};
use ox_wire::management::{Question,ResponseForm,response_form::FORM_SCHEMA};
use std::time::Duration;
use serde::Deserialize;
use serde_json::{json,Value};

pub(crate) const NAME:&str="request_user_input";
pub(crate) const DESCRIPTION:&str="Ask the human one bounded form containing up to eight questions. Waits for explicit answers or refusal. Native host only; a delegated child asks the operator of its root task. Do not request secrets. No default is selected. IDs must be unique within this request.";

#[derive(Deserialize)]
pub(crate) struct Arguments {
    pub questions:Vec<Question>,
    pub timeout_ms:Option<u64>,
}

pub(crate) fn definition()->Value {
    let choices=json!({"type":"object","additionalProperties":false,"required":["kind","options","multiple"],"properties":{
        "kind":{"const":"choices"},"multiple":{"type":"boolean"},"options":{"type":"array","minItems":1,"maxItems":16,
        "items":{"type":"object","additionalProperties":false,"required":["id","label"],"properties":{"id":{"type":"string"},"label":{"type":"string","maxLength":512}}}}}});
    let text=json!({"type":"object","additionalProperties":false,"required":["kind","secret"],"properties":{
        "kind":{"const":"text"},"secret":{"const":false}}});
    json!({"type":"function","function":{"name":NAME,
        "description":DESCRIPTION,
        "parameters":{"type":"object","additionalProperties":false,"required":["questions"],"properties":{
            "timeout_ms":{"type":"integer","description":"Omit it to wait until the human answers."},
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
    loop {
        if crate::abort_requested() {return Ok(ToolOutput::with_status("Human question cancelled before request",ToolStatus::Cancelled));}
        match host.question_writer(&operator.session,operator.generation) {
            Ok(_)=>break,
            Err(ox_host_wire::host::Failure::Busy)=>std::thread::sleep(Duration::from_millis(10)),
            Err(_) if host.attended(&operator.session)=>break,
            Err(_)=>return Ok(ToolOutput::denied("Human question writer is unavailable")),
        }
    }
    let request=match journal.request_question(host.work(),execution,call,parsed.questions,parsed.timeout_ms,||host.clock_ms()) {
        Ok(request)=>request,
        Err(Error::Deny(reason)|Error::Custody(reason)|Error::Conflict(reason))=>
            return Ok(ToolOutput::denied(format!("Human question was not requested: {reason}"))),
        Err(error)=>return Err(error),
    };
    crate::emit_tool(json!({"type":"human_input_requested","requestId":request,"toolCallId":call}));
    loop {
        match journal.poll_question(host.work(),execution,call,||host.clock_ms(),crate::abort_requested)? {
            Poll::Pending=>std::thread::sleep(Duration::from_millis(100)),
            Poll::Answer(answer)=>return Ok(ToolOutput::text(serde_json::to_string(&answer)?)),
            Poll::Finished(state)=>return Ok(ToolOutput::with_status(format!("Human question {state}; no answer was consumed"),
                if state=="cancelled" {ToolStatus::Cancelled}else {ToolStatus::Denied})),
        }
    }
}

