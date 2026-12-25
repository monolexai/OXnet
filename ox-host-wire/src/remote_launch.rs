use crate::remote::{self, EndpointRef};
use serde::{Deserialize, Serialize};

pub const MAX_TEMPLATE_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Schema {
    #[serde(rename = "ox.remote.launch-template.v1")]
    V1,
}

#[derive(Clone,Copy,Debug,Default,PartialEq,Eq,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub enum GrantStorage { #[default] Native, File }
impl GrantStorage {pub fn is_native(&self)->bool{matches!(self,Self::Native)}}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Template {
    pub schema: Schema,
    pub helper: String,
    pub helper_sha256: String,
    pub admission_ref: String,
    pub expected_endpoint: EndpointRef,
    #[serde(default,skip_serializing_if="GrantStorage::is_native")]
    pub grant_storage: GrantStorage,
}

impl Template {
    pub fn validate(&self) -> Result<(), String> {
        self.expected_endpoint.validate().map_err(|_| "invalid template endpoint")?;
        if !self.helper.starts_with('/') || self.helper.len() > 4096
            || self.helper.chars().any(char::is_control)
            || self.helper.split('/').any(|part| part == "." || part == "..")
            || self.helper_sha256.len() != 64
            || !self.helper_sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.admission_ref.is_empty() || self.admission_ref.len() > 256
            || self.admission_ref.chars().any(char::is_control)
        {
            return Err("invalid bounded native remote launch template".into());
        }
        Ok(())
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, String> {
        if bytes.is_empty() || bytes.len() > MAX_TEMPLATE_BYTES {
            return Err("remote launch template exceeds byte bound".into());
        }
        let value: Self = remote::decode_request(bytes)
            .map_err(|_| "invalid remote launch template JSON".to_owned())?;
        value.validate()?;
        Ok(value)
    }
}

