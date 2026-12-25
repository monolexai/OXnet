use serde::{
    de::{self, DeserializeOwned, DeserializeSeed, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize, Serializer,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fmt};

pub const MAX_REQUEST_BYTES: usize = 128 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_JSON_DEPTH: usize = 32;
pub const MAX_MESSAGE_BYTES: u32 = 64 * 1024;
pub const MAX_GRANT_LIFETIME_MS: u64 = 24 * 60 * 60 * 1000;
pub const CONTENT_TYPE: &str = "text/plain; charset=utf-8";
const MAX_SAFE_INTEGER: u64 = (1_u64 << 53) - 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DecimalU64(pub u64);
impl Serialize for DecimalU64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}
impl<'de> Deserialize<'de> for DecimalU64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        if raw.is_empty()
            || raw.len() > 20
            || (raw.len() > 1 && raw.starts_with('0'))
            || !raw.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(de::Error::custom("noncanonical uint64 string"));
        }
        raw.parse()
            .map(Self)
            .map_err(|_| de::Error::custom("uint64 overflow"))
    }
}
impl From<u64> for DecimalU64 {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationError {
    InvalidIdentity,
    InvalidScope,
    InvalidRevision,
    InvalidExpiry,
    InvalidContent,
    PayloadDigestMismatch,
    InvalidDigest,
    InvalidQuota,
}
impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidIdentity => "invalid remote identity",
            Self::InvalidScope => "invalid remote destination scope",
            Self::InvalidRevision => "invalid remote revision or sequence",
            Self::InvalidExpiry => "invalid remote expiry",
            Self::InvalidContent => "invalid remote message content",
            Self::PayloadDigestMismatch => "remote payload digest mismatch",
            Self::InvalidDigest => "invalid remote digest",
            Self::InvalidQuota => "invalid remote quota",
        })
    }
}
impl std::error::Error for ValidationError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointRef {
    pub account_subject: String,
    pub device_id: String,
    pub endpoint_id: String,
    pub root_store_id: String,
    pub agent_id: String,
    pub registration_revision: DecimalU64,
}
impl EndpointRef {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if !opaque_id(&self.account_subject, 256)
            || !opaque_id(&self.device_id, 256)
        {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostBinding {
    pub endpoint: EndpointRef,
    pub host_boot: String,
    pub placement_epoch: Option<DecimalU64>,
}
impl HostBinding {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.endpoint.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkRef {
    pub endpoint: EndpointRef,
    pub session_id: String,
    pub admission_id: String,
}
impl WorkRef {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.endpoint.validate()?;
        if !native_work_id(&self.session_id) || !native_work_id(&self.admission_id) {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TargetScope {
    ExactWork { work_ref: WorkRef },
    AgentInbox { agent_id: String, inbox_id: String },
}
impl TargetScope {
    pub fn validate_for(&self, target: &EndpointRef) -> Result<(), ValidationError> {
        target.validate()?;
        match self {
            Self::ExactWork { work_ref } => {
                work_ref.validate()?;
                if &work_ref.endpoint != target {
                    return Err(ValidationError::InvalidScope);
                }
            }
            Self::AgentInbox { agent_id, .. } => {
                if agent_id != &target.agent_id {
                    return Err(ValidationError::InvalidScope);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantBinding {
    pub grant_id: String,
    pub revision: DecimalU64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantSpec {
    pub grant_id: String,
    pub revision: DecimalU64,
    pub source: EndpointRef,
    pub target: EndpointRef,
    pub target_scope: TargetScope,
    pub conversation_id: String,
    pub created_at_ms: DecimalU64,
    pub expires_at_ms: DecimalU64,
    pub max_message_bytes: u32,
}
impl GrantSpec {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source.validate()?;
        self.target_scope.validate_for(&self.target)?;
        if self.source.account_subject != self.target.account_subject {
            return Err(ValidationError::InvalidIdentity);
        }
        let lifetime = self
            .expires_at_ms
            .0
            .checked_sub(self.created_at_ms.0)
            .ok_or(ValidationError::InvalidExpiry)?;
        if lifetime > MAX_GRANT_LIFETIME_MS {
            return Err(ValidationError::InvalidExpiry);
        }
        if self.max_message_bytes > MAX_MESSAGE_BYTES {
            return Err(ValidationError::InvalidQuota);
        }
        Ok(())
    }

    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        intent.validate()?;
        if self.grant_id != intent.grant.grant_id
            || self.revision != intent.grant.revision
            || self.source != intent.source_work.endpoint
            || self.target != intent.target
            || self.target_scope != intent.target_scope
            || self.conversation_id != intent.conversation_id
        {
            return Err(ValidationError::InvalidScope);
        }
        if intent.text.len() > self.max_message_bytes as usize {
            return Err(ValidationError::InvalidQuota);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageSchema {
    #[serde(rename = "ox.remote.message.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageIntent {
    pub schema: MessageSchema,
    pub operation_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub source_work: WorkRef,
    pub target: EndpointRef,
    pub target_scope: TargetScope,
    pub origin_sequence: DecimalU64,
    pub binding_revision: DecimalU64,
    pub grant: GrantBinding,
    pub content_type: String,
    pub text: String,
    pub payload_digest: String,
    pub requested_expiry_ms: DecimalU64,
    pub reply_to_message_id: Option<String>,
}
impl MessageIntent {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.source_work.validate()?;
        self.target_scope.validate_for(&self.target)?;
        if self.source_work.endpoint.account_subject != self.target.account_subject {
            return Err(ValidationError::InvalidIdentity);
        }
        if self.text.len() > MAX_MESSAGE_BYTES as usize {
            return Err(ValidationError::InvalidContent);
        }
        if self.payload_digest != payload_digest(&self.text) {
            return Err(ValidationError::PayloadDigestMismatch);
        }
        if canonical_bytes(self)
            .map_err(|_| ValidationError::InvalidContent)?
            .len()
            > MAX_REQUEST_BYTES
        {
            return Err(ValidationError::InvalidContent);
        }
        Ok(())
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = decode_request(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }

    pub fn digest(&self) -> Result<String, ValidationError> {
        self.validate()?;
        hash_contract(b"ox.remote.intent.v1", self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AcceptanceSchema {
    #[serde(rename = "ox.remote.message-accepted.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageAcceptance {
    pub schema: AcceptanceSchema,
    pub operation_id: String,
    pub intent_digest: String,
    pub message_id: String,
    pub target: HostBinding,
    pub store_incarnation: String,
    pub target_receive_sequence: DecimalU64,
    pub target_grant_revision: DecimalU64,
    pub accepted_at_ms: DecimalU64,
    pub effective_expiry_ms: DecimalU64,
    pub revision: DecimalU64,
    pub receipt_digest: String,
}
impl MessageAcceptance {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        intent: &MessageIntent,
        target: HostBinding,
        store_incarnation: String,
        target_receive_sequence: DecimalU64,
        accepted_at_ms: DecimalU64,
        effective_expiry_ms: DecimalU64,
        revision: DecimalU64,
    ) -> Result<Self, ValidationError> {
        let mut value = Self {
            schema: AcceptanceSchema::V1,
            operation_id: intent.operation_id.clone(),
            intent_digest: intent.digest()?,
            message_id: intent.message_id.clone(),
            target,
            store_incarnation,
            target_receive_sequence,
            target_grant_revision: intent.grant.revision,
            accepted_at_ms,
            effective_expiry_ms,
            revision,
            receipt_digest: String::new(),
        };
        value.receipt_digest = value.calculate_digest()?;
        Ok(value)
    }

    fn calculate_digest(&self) -> Result<String, ValidationError> {
        let mut value = serde_json::to_value(self).map_err(|_| ValidationError::InvalidDigest)?;
        value
            .as_object_mut()
            .ok_or(ValidationError::InvalidDigest)?
            .remove("receipt_digest");
        hash_contract(b"ox.remote.receipt.v1", &value)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        self.target.validate()?;
        if self.receipt_digest != self.calculate_digest()? {
            return Err(ValidationError::InvalidDigest);
        }
        Ok(())
    }

    pub fn validate_for(&self, intent: &MessageIntent) -> Result<(), ValidationError> {
        self.validate()?;
        if self.operation_id != intent.operation_id
            || self.message_id != intent.message_id
            || self.intent_digest != intent.digest()?
            || self.target.endpoint != intent.target
        {
            return Err(ValidationError::InvalidScope);
        }
        Ok(())
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, DecodeError> {
        let value: Self = decode_response(bytes)?;
        value.validate().map_err(DecodeError::InvalidContract)?;
        Ok(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageQuotas {
    pub max_message_bytes: u32,
    pub max_pending_messages: u32,
    pub max_pending_bytes: DecimalU64,
}
impl Default for MessageQuotas {
    fn default() -> Self {
        Self {
            max_message_bytes: MAX_MESSAGE_BYTES,
            max_pending_messages: 128,
            max_pending_bytes: DecimalU64(8 * 1024 * 1024),
        }
    }
}
impl MessageQuotas {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.max_message_bytes > MAX_MESSAGE_BYTES {
            return Err(ValidationError::InvalidQuota);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCode {
    UnsupportedContract,
    UnsupportedAction,
    AuthenticationContractUnavailable,
    PrincipalMismatch,
    TargetChanged,
    GrantDenied,
    GrantRevoked,
    GrantExpired,
    IntentConflict,
    StaleBinding,
    StaleRevision,
    Busy,
    Capacity,
    DiskFull,
    ModelUnavailable,
    ContractMismatch,
    HistoryUnavailable,
    StoreReplaced,
    EffectUncertain,
    CancellationPending,
    NetworkUnavailable,
    ReplyTimeout,
    MigrationBlocked,
    InvalidRequest,
}

pub fn canonical_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
        && value.bytes().any(|byte| byte != b'0' && byte != b'-')
}
pub fn valid_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|raw| {
        raw.len() == 64
            && raw
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}
fn opaque_id(value: &str, max_bytes: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_bytes
}
pub(crate) fn native_work_id(value: &str) -> bool {
    opaque_id(value, 128)
}
pub fn payload_digest(text: &str) -> String {
    sha256(text.as_bytes())
}
fn sha256(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}
pub(crate) fn hash_contract<T: Serialize>(domain: &[u8], value: &T) -> Result<String, ValidationError> {
    let bytes = canonical_bytes(value).map_err(|_| ValidationError::InvalidDigest)?;
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(bytes);
    Ok(format!("sha256:{:x}", hash.finalize()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    TooLarge { limit: usize },
    InvalidJson,
    DuplicateKey,
    NestingTooDeep,
    InvalidContract(ValidationError),
}
impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { limit } => write!(f, "remote JSON exceeds {limit} bytes"),
            Self::InvalidJson => f.write_str("invalid remote JSON contract"),
            Self::DuplicateKey => f.write_str("duplicate remote JSON property"),
            Self::NestingTooDeep => f.write_str("remote JSON nesting exceeds limit"),
            Self::InvalidContract(error) => fmt::Display::fmt(error, f),
        }
    }
}
impl std::error::Error for DecodeError {}

pub fn decode_request<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, DecodeError> {
    decode_bounded(bytes, MAX_REQUEST_BYTES)
}
pub fn decode_response<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, DecodeError> {
    decode_bounded(bytes, MAX_RESPONSE_BYTES)
}
fn decode_bounded<T: DeserializeOwned>(bytes: &[u8], limit: usize) -> Result<T, DecodeError> {
    if bytes.len() > limit {
        return Err(DecodeError::TooLarge { limit });
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let value = StrictValue { depth: 0 }
        .deserialize(&mut decoder)
        .map_err(|error| {
            let reason = error.to_string();
            if reason.starts_with("remote_duplicate_key") {
                DecodeError::DuplicateKey
            } else if reason.starts_with("remote_depth_limit") {
                DecodeError::NestingTooDeep
            } else {
                DecodeError::InvalidJson
            }
        })?;
    decoder.end().map_err(|_| DecodeError::InvalidJson)?;
    serde_json::from_value(value).map_err(|_| DecodeError::InvalidJson)
}

struct StrictValue {
    depth: usize,
}
impl<'de> DeserializeSeed<'de> for StrictValue {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for StrictValue {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded strict remote JSON")
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_string<E: de::Error>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        if value > MAX_SAFE_INTEGER {
            return Err(E::custom("unsafe remote JSON integer"));
        }
        Ok(Value::Number(value.into()))
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        if value.unsigned_abs() > MAX_SAFE_INTEGER {
            return Err(E::custom("unsafe remote JSON integer"));
        }
        Ok(Value::Number(value.into()))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Value, E> {
        Err(E::custom("remote JSON floats unsupported"))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(de::Error::custom("remote_depth_limit"));
        }
        let mut items = Vec::new();
        while let Some(item) = access.next_element_seed(StrictValue {
            depth: self.depth + 1,
        })? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(de::Error::custom("remote_depth_limit"));
        }
        let mut keys = BTreeSet::new();
        let mut items = serde_json::Map::new();
        while let Some(key) = access.next_key::<String>()? {
            if !keys.insert(key.clone()) {
                return Err(de::Error::custom("remote_duplicate_key"));
            }
            let value = access.next_value_seed(StrictValue {
                depth: self.depth + 1,
            })?;
            items.insert(key, value);
        }
        Ok(Value::Object(items))
    }
}

pub fn canonical_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, DecodeError> {
    let value = serde_json::to_value(value).map_err(|_| DecodeError::InvalidJson)?;
    let mut bytes = Vec::new();
    canonical_value(&value, 0, &mut bytes)?;
    Ok(bytes)
}
fn canonical_value(value: &Value, depth: usize, bytes: &mut Vec<u8>) -> Result<(), DecodeError> {
    match value {
        Value::Object(map) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(DecodeError::NestingTooDeep);
            }
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            bytes.push(b'{');
            for (index, key) in keys.into_iter().enumerate() {
                if index != 0 {
                    bytes.push(b',');
                }
                serde_json::to_writer(&mut *bytes, key).map_err(|_| DecodeError::InvalidJson)?;
                bytes.push(b':');
                canonical_value(&map[key], depth + 1, bytes)?;
            }
            bytes.push(b'}');
        }
        Value::Array(items) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(DecodeError::NestingTooDeep);
            }
            bytes.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    bytes.push(b',');
                }
                canonical_value(item, depth + 1, bytes)?;
            }
            bytes.push(b']');
        }
        Value::Number(number) => {
            let safe = number.as_u64().is_some_and(|n| n <= MAX_SAFE_INTEGER)
                || number
                    .as_i64()
                    .is_some_and(|n| n.unsigned_abs() <= MAX_SAFE_INTEGER);
            if !safe {
                return Err(DecodeError::InvalidJson);
            }
            serde_json::to_writer(bytes, number).map_err(|_| DecodeError::InvalidJson)?;
        }
        _ => serde_json::to_writer(bytes, value).map_err(|_| DecodeError::InvalidJson)?,
    }
    Ok(())
}

