use serde::{Deserialize,Serialize};
use std::path::PathBuf;

#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct Settings {
    pub provider:String,pub model:String,pub thinking:Option<String>,
    pub agent_dir:PathBuf,pub auth_dir:PathBuf,pub session_dir:PathBuf,
}
#[derive(Debug,Clone,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct Descriptor {
    pub schema:String,pub operation_id:String,pub request_digest:String,pub flavor:String,
    pub expected_cwd:PathBuf,pub settings:Settings,pub publication_path:PathBuf,
}
impl Descriptor {
    pub fn validate(&self)->Result<(),String> {
        if self.flavor!="ox-v1" || !valid_key(&self.operation_id) || !valid_digest(&self.request_digest)
            || !valid_path(&self.expected_cwd) || !valid_path(&self.publication_path) {return Err("invalid explicit V1 fresh-root descriptor".into());}
        self.settings.validate()
    }
}
impl Settings {
    pub fn validate(&self)->Result<(),String> {
        if self.provider.is_empty() || self.provider.len()>128 || self.model.is_empty() || self.model.len()>256
            || self.provider.chars().any(char::is_control) || self.model.chars().any(char::is_control)
            || self.thinking.as_ref().is_some_and(|s|s.len()>32 || s.chars().any(char::is_control)) || [&self.agent_dir,&self.auth_dir,&self.session_dir].iter().any(|p|!valid_path(p)) {
            return Err("invalid native settings scope".into());
        }Ok(())
    }
}
pub fn valid_path(path:&std::path::Path)->bool {path.is_absolute() && path.to_str().is_some_and(|s|s.len()<=4096 && !s.chars().any(char::is_control))}
pub fn valid_key(value:&str)->bool {!value.is_empty() && value.len()<=128 && value.bytes().all(|b|b.is_ascii_alphanumeric() || b"-_.:".contains(&b)) && value!="." && value!=".."}
pub fn valid_digest(value:&str)->bool {value.strip_prefix("sha256:").is_some_and(|s|s.len()==64 && s.bytes().all(|b|b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))}
pub fn canonical_bytes(value:&serde_json::Value)->Result<Vec<u8>,serde_json::Error> {
    fn sorted(value:&serde_json::Value)->serde_json::Value {
        match value {
            serde_json::Value::Object(map)=>{
                let mut keys:Vec<_>=map.keys().collect();keys.sort();
                serde_json::Value::Object(keys.into_iter().map(|k|(k.clone(),sorted(&map[k]))).collect())
            },
            serde_json::Value::Array(items)=>serde_json::Value::Array(items.iter().map(sorted).collect()),
            other=>other.clone(),
        }
    }
    serde_json::to_vec(&sorted(value))
}

