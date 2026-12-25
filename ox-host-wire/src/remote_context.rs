use crate::remote::ValidationError;
use serde::{Deserialize, Serialize};

pub const MAX_SELECTED_MESSAGES: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxSelection {
    pub inbox_id: String,
    pub message_ids: Vec<String>,
}
impl InboxSelection {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.inbox_id.is_empty()
            || self.inbox_id.len() > 36
            || self.message_ids.is_empty()
            || self.message_ids.len() > MAX_SELECTED_MESSAGES
        {
            return Err(ValidationError::InvalidScope);
        }
        if self
            .message_ids
            .iter()
            .any(|id| id.is_empty() || id.len() > 36)
        {
            return Err(ValidationError::InvalidIdentity);
        }
        Ok(())
    }
}

