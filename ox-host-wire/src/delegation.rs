use serde::{Deserialize,Serialize};

pub const MAX_TOOLS:usize=11;
pub const DEFAULT_TOOLS:[&str;8]=["read","ls","find","grep","Peer","Task","Role","request_user_input"];

pub fn known_tool(name:&str)->bool {
    DEFAULT_TOOLS.contains(&name) || writable_tool(name)
}
pub fn writable_tool(name:&str)->bool {matches!(name,"write"|"edit"|"bash")}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
pub struct Policy {pub tools:Vec<String>}
impl Default for Policy {
    fn default()->Self {Self {tools:DEFAULT_TOOLS.iter().map(|name|(*name).into()).collect()}}
}
impl Policy {
    pub fn interactive()->Self {
        let mut policy=Self::default();
        policy.tools.extend(["write","edit","bash"].map(String::from));
        policy
    }

    pub fn is_default(&self)->bool {self==&Self::default()}
    pub fn validate(&self)->Result<(),String> {
        if self.tools.len()>MAX_TOOLS {return Err("native delegation tools exceed the bounded profile".into());}
        Ok(())
    }
}

