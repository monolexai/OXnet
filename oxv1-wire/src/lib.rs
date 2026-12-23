#![forbid(unsafe_code)]
pub mod budget;
pub mod delegation;
pub mod host;
pub mod fresh;
pub mod resident_transfer;
pub mod remote_snapshot;
pub mod remote_launch;
pub use oxnet_remote_wire::{remote, remote_continuation, remote_decision, remote_broker};
pub use oxnet_remote_wire::{remote_pair, remote_peer_control};
pub use oxnet_remote_wire::remote_child;
pub use oxnet_remote_wire::remote_child_scope;
pub use oxnet_remote_wire::remote_child_execution;
pub use oxnet_remote_wire::{remote_child_channel,remote_placement};
pub use oxnet_remote_wire::remote_artifact;
pub mod remote_context;
pub mod remote_admin;
pub mod remote_management;

use serde::Serialize;
use std::error::Error;
use std::fmt::{Display, Formatter};

#[derive(Debug, PartialEq, Eq)]
pub enum JsonlError {
    InvalidUtf8(String),
    Serialize(String),
    FrameTooLarge(usize),
}

impl Display for JsonlError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameTooLarge(limit) => write!(formatter, "JSONL record exceeds {limit} bytes"),
            Self::InvalidUtf8(error) => write!(formatter, "invalid UTF-8 JSONL record: {error}"),
            Self::Serialize(error) => {
                write!(formatter, "could not serialize JSONL record: {error}")
            }
        }
    }
}

impl Error for JsonlError {}

pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Default)]
pub struct JsonlDecoder {
    pending: Vec<u8>,
}

impl JsonlDecoder {
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<String>, JsonlError> {
        let mut lines = Vec::new();
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            let complete = part.last() == Some(&b'\n');
            let fragment = if complete {
                &part[..part.len() - 1]
            } else {
                part
            };
            self.pending.extend_from_slice(fragment);
            if !complete {
                continue;
            }
            let mut line = std::mem::take(&mut self.pending);
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            lines.push(
                String::from_utf8(line)
                    .map_err(|error| JsonlError::InvalidUtf8(error.to_string()))?,
            );
        }
        Ok(lines)
    }

    pub fn finish(&mut self) -> Result<Vec<String>, JsonlError> {
        if self.pending.is_empty() {
            return Ok(Vec::new());
        }
        let mut line = std::mem::take(&mut self.pending);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        Ok(vec![String::from_utf8(line).map_err(|error| {
            JsonlError::InvalidUtf8(error.to_string())
        })?])
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

pub fn serialize_json_line<T: Serialize>(value: &T) -> Result<String, JsonlError> {
    serialize_json_line_with_limit(value, usize::MAX)
}

pub fn serialize_json_line_with_limit<T: Serialize>(
    value: &T,
    limit: usize,
) -> Result<String, JsonlError> {
    ox_jsonl::serialize_json_line_with_limit(value, limit).map_err(|error| match error {
        ox_jsonl::EncodeError::Serialize(error) => JsonlError::Serialize(error),
        ox_jsonl::EncodeError::FrameTooLarge(limit) => JsonlError::FrameTooLarge(limit),
    })
}

