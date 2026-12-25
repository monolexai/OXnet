use crate::Error;
use std::io::Write;
use super::portable::NativeOwner;
use std::path::PathBuf;
use ox_host_wire::remote_placement::{Command,SignedReceipt};

#[derive(clap::Subcommand)]
pub(crate) enum Action {
    Enroll {#[arg(long)] root:PathBuf,#[arg(long)] account:String,#[arg(long)] device:String,
        #[arg(long)] endpoint:String,#[arg(long)] agent:String,#[arg(long)] authority_key:String,#[arg(long)] operation:String},
    AllocateTarget {#[arg(long)] root:PathBuf,#[arg(long)] account:String,#[arg(long)] device:String,
        #[arg(long)] endpoint:String,#[arg(long)] agent:String,#[arg(long)] authority_key:String},
    Transition {#[arg(long)] root:PathBuf,#[arg(long)] request:PathBuf,#[arg(long)] snapshot:Option<PathBuf>},
    Accept {#[arg(long)] root:PathBuf,#[arg(long)] request:PathBuf,#[arg(long)] receipt:PathBuf},
    Query {#[arg(long)] root:PathBuf,#[arg(long)] operation:String},
    Activate {#[arg(long)] root:PathBuf,#[arg(long)] request:PathBuf,#[arg(long)] receipt:PathBuf,
        #[arg(long)] snapshot:PathBuf,#[arg(long)] provider:String,#[arg(long)] model:String,#[arg(long)] thinking:String},
}
pub(crate) fn run(action:Action)->Result<(),Error> {
    let value=match action {
        Action::Enroll{root,account,device,endpoint,agent,authority_key,operation}=>
            serde_json::to_value(NativeOwner::open(&root)?.enroll(&account,&device,&endpoint,&agent,&authority_key,&operation)?)?,
        Action::AllocateTarget{root,account,device,endpoint,agent,authority_key}=>
            serde_json::to_value(NativeOwner::allocate_target(&root,&account,&agent,&device,&endpoint,&authority_key)?)?,
        Action::Transition{root,request,snapshot}=>{
            let command:Command=crate::read_transfer_request(&request)?;
            let mut owner=NativeOwner::open(&root)?;
            serde_json::to_value(match snapshot {Some(path)=>owner.transition_with_snapshot(command,&path)?,None=>owner.transition(command)?})?
        },
        Action::Accept{root,request,receipt}=>{
            let command:Command=crate::read_transfer_request(&request)?;let receipt:SignedReceipt=crate::read_transfer_request(&receipt)?;
            NativeOwner::open(&root)?.accept(&command,receipt)?;
            serde_json::json!({"operation_id":command.operation_id,"state":"recorded"})
        },
        Action::Query{root,operation}=>{
            let owner=NativeOwner::open(&root)?;
            let original=owner.original(&operation)?.ok_or_else(||Error::Usage("original native placement operation absent".into()))?;
            serde_json::to_value(owner.query_command(&original.command)?)?
        },
        Action::Activate{root,request,receipt,snapshot,provider,model,thinking}=>{
            let command:Command=crate::read_transfer_request(&request)?;let receipt:SignedReceipt=crate::read_transfer_request(&receipt)?;
            super::remote_fork::prepare_move_workspace(&snapshot,&root)?;
            let settings=super::remote_fork::MoveSettings{provider,model,thinking};
            NativeOwner::open(&root)?.activate(&command,receipt,&snapshot,|tx,archive,command,proof|{
                super::remote_fork::import_move_in(tx,archive,command,proof,&settings).map(|_|())
            })?;
            serde_json::to_value(super::remote_fork::move_query(&root,&command.operation_id)?)?
        },
    };
    writeln!(std::io::stdout().lock(),"{}",serde_json::to_string(&value)?)?;
    Ok(())
}
