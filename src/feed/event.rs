//! Untyped feed event.

use std::sync::Arc;

use serde_json::{Map, Value};

/// One market event as received. Events of a COMPACT batch share their field names.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedEvent {
    event_type: Arc<str>,
    names: Arc<[String]>,
    values: Vec<Value>,
}

impl FeedEvent {
    /// Creates an event from parallel `names` and `values`.
    pub fn new(event_type: Arc<str>, names: Arc<[String]>, values: Vec<Value>) -> Self {
        Self {
            event_type,
            names,
            values,
        }
    }

    /// Returns the event type.
    pub fn event_type(&self) -> &str {
        &self.event_type
    }

    /// Returns a field by its wire name.
    pub fn get(&self, name: &str) -> Option<&Value> {
        let position = self.names.iter().position(|n| n == name)?;
        self.values.get(position)
    }

    /// Iterates over the received fields in wire order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.names.iter().map(String::as_str).zip(&self.values)
    }
}

impl From<Map<String, Value>> for FeedEvent {
    /// Converts a FULL-format event object. A missing `eventType` becomes an empty type.
    fn from(map: Map<String, Value>) -> Self {
        let event_type = map.get("eventType").and_then(Value::as_str).unwrap_or("");
        let event_type = Arc::from(event_type);
        let (names, values): (Vec<String>, Vec<Value>) = map.into_iter().unzip();
        Self::new(event_type, names.into(), values)
    }
}
