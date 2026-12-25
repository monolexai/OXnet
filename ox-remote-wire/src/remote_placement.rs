use ed25519_dalek::{Signature,Signer,SigningKey,VerifyingKey};
use serde::{Deserialize,Serialize};
use serde_json::Value;
use sha2::{Digest,Sha256};

pub const MAX_BYTES:usize=32768;
pub const SCHEMA:&str="ox.placement.command.v1";
const COMMAND_DOMAIN:&[u8]=b"ox.placement.command.v1\0";
const RECEIPT_DOMAIN:&[u8]=b"ox.placement.receipt.v1\0";
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub struct Invalid;
impl std::fmt::Display for Invalid {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{f.write_str("invalid portable placement evidence")}}
impl std::error::Error for Invalid {}

pub fn uuid(s:&str)->bool {
    s.len()==36 && s.bytes().enumerate().all(|(i,c)|if [8,13,18,23].contains(&i){c==b'-'}else{c.is_ascii_digit()||(b'a'..=b'f').contains(&c)})
        && s!="00000000-0000-0000-0000-000000000000"
}
pub fn account(s:&str)->bool{!s.is_empty()&&s.len()<=256&&!s.chars().any(|c|c.is_control()||c.is_whitespace())}
pub fn decimal(s:&str)->bool {s.parse::<u64>().is_ok_and(|n|n>0&&n.to_string()==s)}
pub fn hex(s:&str,n:usize)->bool{s.len()==n&&s.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))}
pub fn digest(s:&str)->bool{s.strip_prefix("sha256:").is_some_and(|s|hex(s,64))}
fn ascii(s:&str,max:usize)->bool{!s.is_empty()&&s.len()<=max}
pub fn hash(bytes:&[u8])->String{format!("sha256:{:x}",Sha256::digest(bytes))}
fn canonical(value:&Value)->Result<String,Invalid>{match value {
    Value::String(s)=>serde_json::to_string(s).map_err(|_|Invalid),
    Value::Bool(v)=>Ok(v.to_string()),Value::Null=>Ok("null".into()),
    Value::Object(m)=>{let mut names=m.keys().collect::<Vec<_>>();names.sort();let mut parts=Vec::new();for name in names {
        parts.push(format!("{}:{}",serde_json::to_string(name).map_err(|_|Invalid)?,canonical(&m[name])?));}Ok(format!("{{{}}}",parts.join(",")))},
    _=>Err(Invalid),
}}
pub fn bytes<T:Serialize>(domain:&[u8],value:&T)->Result<Vec<u8>,Invalid>{let mut result=domain.to_vec();
    result.extend(canonical(&serde_json::to_value(value).map_err(|_|Invalid)?)?.as_bytes());if result.len()>MAX_BYTES{return Err(Invalid);}Ok(result)}
fn unhex<const N:usize>(s:&str)->Result<[u8;N],Invalid>{if !hex(s,N*2){return Err(Invalid);}let mut out=[0;N];
    for (i,b) in out.iter_mut().enumerate(){*b=u8::from_str_radix(&s[i*2..i*2+2],16).map_err(|_|Invalid)?;}Ok(out)}
fn encoded(bytes:&[u8])->String{bytes.iter().map(|b|format!("{b:02x}")).collect()}
pub struct OwnerKey(SigningKey);
impl OwnerKey {
    pub fn from_secret(secret:&[u8;32])->Self{Self(SigningKey::from_bytes(secret))}
    pub fn public_key(&self)->String{encoded(self.0.verifying_key().as_bytes())}
    pub fn sign(&self,command:Command)->Result<SignedCommand,Invalid>{SignedCommand::sign(command,&self.0)}
}

#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct Placement {
    pub device_id:String,pub endpoint_id:String,pub root_store_id:String,pub root_path:String,
    pub root_device:String,pub root_inode:String,pub host_boot_id:String,pub owner_key:String,
}
impl Placement {
    pub fn validate(&self)->Result<(),Invalid>{if !ascii(&self.device_id,128)||!hex(&self.owner_key,64)
        ||!ascii(&self.root_path,4096){return Err(Invalid);}Ok(())}
    pub fn same_root(&self,other:&Self)->bool{self.device_id==other.device_id&&self.endpoint_id==other.endpoint_id
        &&self.root_store_id==other.root_store_id&&self.root_path==other.root_path&&self.root_device==other.root_device
        &&self.root_inode==other.root_inode&&self.owner_key==other.owner_key}
}
#[derive(Debug,Clone,Copy,Serialize,Deserialize,PartialEq,Eq)]
#[serde(rename_all="snake_case")]
pub enum Action {Enroll,Boot,Reserve,Prepare,Release,Commit,AbortSource,AbortTarget,Activate,Query}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct Command {
    pub schema:String,pub action:Action,pub operation_id:String,pub account_id:String,pub agent_id:String,
    pub expected_epoch:String,pub expected_revision:String,pub source:Placement,pub target:Option<Placement>,
    pub transfer_id:Option<String>,pub reservation_id:Option<String>,pub snapshot_digest:Option<String>,
    pub native_receipt_digest:Option<String>,
}
impl Command {
    pub fn validate(&self)->Result<(),Invalid>{self.source.validate()?;if self.account_id.is_empty()||self.account_id.len()>256{return Err(Invalid);}
        match self.action {
            Action::Enroll|Action::Query=>{},
            Action::Boot=>{let target=self.target.as_ref().ok_or(Invalid)?;target.validate()?;
                if !self.source.same_root(target){return Err(Invalid);}},
            _=>{self.target.as_ref().ok_or(Invalid)?.validate()?;if self.transfer_id.is_none()
                ||self.reservation_id.is_none()||self.snapshot_digest.is_none(){return Err(Invalid);}},
        }Ok(())}
    pub fn digest(&self)->Result<String,Invalid>{self.validate()?;Ok(hash(&bytes(COMMAND_DOMAIN,self)?))}
    pub fn signer(&self)->&Placement{match self.action{Action::Reserve|Action::Commit|Action::AbortTarget|Action::Activate=>self.target.as_ref().unwrap_or(&self.source),_=>&self.source}}
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct SignedCommand {pub command:Command,pub signature:String}
impl SignedCommand {
    pub fn sign(command:Command,key:&SigningKey)->Result<Self,Invalid>{command.validate()?;
        if encoded(key.verifying_key().as_bytes())!=command.signer().owner_key{return Err(Invalid);}
        let signature=encoded(&key.sign(&bytes(COMMAND_DOMAIN,&command)?).to_bytes());Ok(Self{command,signature})}
    pub fn verify(&self)->Result<(),Invalid>{self.command.validate()?;let key=VerifyingKey::from_bytes(&unhex(&self.command.signer().owner_key)?).map_err(|_|Invalid)?;
        key.verify_strict(&bytes(COMMAND_DOMAIN,&self.command)?,&Signature::from_bytes(&unhex(&self.signature)?)).map_err(|_|Invalid)}
}
#[derive(Debug,Clone,Copy,Serialize,Deserialize,PartialEq,Eq)]
#[serde(rename_all="snake_case")]
pub enum Phase {Owned,MovePrepared,Released,Committed,ActivatedPaused}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct Record {pub account_id:String,pub agent_id:String,pub epoch:String,pub revision:String,pub current:Placement,
    pub phase:Phase,pub source:Option<Placement>,pub target:Option<Placement>,pub transfer_id:Option<String>,
    pub reservation_id:Option<String>,pub snapshot_digest:Option<String>,pub source_release_digest:Option<String>,
    pub source_aborted:bool,pub target_aborted:bool}
impl Record {pub fn validate(&self)->Result<(),Invalid>{self.current.validate()?;
    if self.account_id.is_empty()||self.account_id.len()>256{return Err(Invalid);}
    if let Some(source)=&self.source{source.validate()?;}if let Some(target)=&self.target{target.validate()?;}Ok(())}}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct Receipt {pub schema:String,pub authority_id:String,pub operation_id:String,pub command_digest:String,pub record:Record}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub struct SignedReceipt {pub receipt:Receipt,pub authority_key:String,pub signature:String}
pub struct VerifiedReceipt(SignedReceipt);
impl VerifiedReceipt {
    pub fn verify(value:SignedReceipt,command:&Command,pinned_key:&str)->Result<Self,Invalid>{command.validate()?;value.receipt.record.validate()?;
        if value.authority_key!=pinned_key||!hex(pinned_key,64)
            ||value.receipt.authority_id!=format!("ox-placement-v1:{}:{}",command.account_id,command.agent_id)
            ||value.receipt.operation_id!=command.operation_id||value.receipt.command_digest!=command.digest()?
            ||value.receipt.record.account_id!=command.account_id||value.receipt.record.agent_id!=command.agent_id{return Err(Invalid);}
        let key=VerifyingKey::from_bytes(&unhex(pinned_key)?).map_err(|_|Invalid)?;
        key.verify_strict(&bytes(RECEIPT_DOMAIN,&value.receipt)?,&Signature::from_bytes(&unhex(&value.signature)?)).map_err(|_|Invalid)?;Ok(Self(value))}
    pub fn receipt(&self)->&Receipt{&self.0.receipt}
    pub fn signed(&self)->&SignedReceipt{&self.0}
}
