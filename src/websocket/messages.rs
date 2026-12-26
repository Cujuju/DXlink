//! Wire message envelope.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One dxLink frame: `type`, `channel`, and the remaining members.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WireMessage {
    /// Wire `type` member.
    #[serde(rename = "type")]
    pub message_type: String,
    /// Channel id; 0 is the connection itself.
    pub channel: u64,
    /// Remaining members.
    #[serde(flatten)]
    pub payload: Map<String, Value>,
}

impl WireMessage {
    /// Creates a message from its parts.
    pub fn new(message_type: impl Into<String>, channel: u64, payload: Map<String, Value>) -> Self {
        Self {
            message_type: message_type.into(),
            channel,
            payload,
        }
    }
}
