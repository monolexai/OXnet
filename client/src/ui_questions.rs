use crate::{err,Client,Result,Sink};
use ox_wire::management::{self as m,response_form::{Decision,RESPONSE_SCHEMA},Response,ResponseForm};
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};

#[derive(Serialize,Deserialize)]
struct Binding { call:String }

fn text(value:&Value,key:&str)->String {
    value[key].as_str().unwrap_or_default().to_owned()
}

pub(crate) fn attention(target:&m::Target,row:&Value)->Result<m::Attention> {
    let form:ResponseForm=serde_json::from_value(row["response_form"].clone())?;
    let delegated=row["session"].as_str().is_some_and(|session|session!=target.session_id);
    let preview=if delegated {"A delegated task asks for human answers"}else{"Human answers required"};
    let binding=Binding {call:text(row,"call")};
    Ok(m::Attention {target:target.clone(),request_id:text(row,"request"),connection_id:serde_json::to_string(&binding)?,
        turn_id:Some(text(row,"execution")),kind:"human_input".into(),preview:preview.into(),response_form:Some(form)})
}

impl Client {
    pub(crate) fn ui_question_response(&mut self,action:&m::Action)->Result<Value> {
        let captured=action.attention.as_ref().ok_or_else(||err("captured human question required"))?;
        let binding:Binding=serde_json::from_str(&captured.connection_id)?;
        let execution=captured.turn_id.as_deref().ok_or_else(||err("human question execution missing"))?;
        let raw=action.text.as_deref().ok_or_else(||err("structured human response required"))?;
        let response=Response::decode(raw).map_err(err)?;
        let form=captured.response_form.as_ref().ok_or_else(||err("human question form missing"))?;
        form.validate_response(&response,form.expires_at_ms.saturating_sub(1)).map_err(err)?;
        let current=self.writer.clone().ok_or_else(||err("human reply needs current writer"))?;
        let result=self.wire.call(json!({"type":"reply_question","writer":current,"execution":execution,
            "call":binding.call,"request":captured.request_id,"response":raw}))?;
        Ok(serde_json::to_value(m::Receipt {target:action.target.clone(),action:action.action,outcome:m::Outcome::Accepted,
            message:"Human response durably accepted; tool consumption is separate".into(),owner_receipt:Some(result.to_string())})?)
    }

    pub(crate) fn refuse_questions(&mut self,sink:&mut Sink)->Result<()> {
        let summary=self.wire.call(json!({"type":"get_management","session":self.session}))?;
        for row in summary["attention"].as_array().map(Vec::as_slice).unwrap_or_default() {
            if row["kind"]!="human_input" {continue;}
            let response=Response {schema:RESPONSE_SCHEMA.into(),request_id:text(row,"request"),
                response_id:uuid::Uuid::new_v4().to_string(),decision:Decision::Refuse}.encode().map_err(err)?;
            let writer=self.writer()?;
            let refused=self.wire.call(json!({"type":"reply_question","writer":writer,"execution":row["execution"],
                "call":row["call"],"request":row["request"],"response":response}));
            self.note_once(sink,match refused {
                Ok(_)=>"The question was refused: --once cannot ask you".into(),
                Err(error) if crate::wire::lost(error.as_ref())=>return Err(error),
                Err(error)=>format!("A question could not be refused yet: {error}; trying again"),
            })?;
        }
        Ok(())
    }
}

