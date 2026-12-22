use super::{Journal,segment::Lease};
use crate::Error;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(tag="operation",rename_all="snake_case")]
pub(crate) enum Request {Catalog{},ChildPreview{role_id:String,task:Value}}
impl Journal {
    pub(crate) fn role_tool(&self,lease:&Lease,call:&monolex_ai::ToolCall)->Result<Value,Error> {
        let request:Request=serde_json::from_str(&call.arguments).map_err(|_|Error::Usage("invalid role discovery operation".into()))?;
        let tx=self.0.unchecked_transaction()?;
        let work=&lease.work;
        let result=match request {
            Request::Catalog{}=>crate::host::roles::catalog_for_admission(&tx,&work.session,&work.operation)?,
            Request::ChildPreview{role_id,task}=>super::children::preview_role(&tx,&work.session,&work.operation,&role_id,task)?,
        };
        tx.commit()?;Ok(result)
    }
}
