//! Decoding helpers, error types, and the event definition macro.

use std::fmt;

use serde_json::Value;

use crate::feed::FeedEvent;
use crate::feed::event::{value_as_f64, value_as_i64};

/// Error returned when parsing an unknown [`EventType`](super::EventType) wire name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseEventTypeError(pub String);

impl fmt::Display for ParseEventTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown event type: {}", self.0)
    }
}

impl std::error::Error for ParseEventTypeError {}

/// Failure when decoding a [`FeedEvent`] into a typed market event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventDecodeError {
    /// Event type is not one of the known market event types.
    UnknownType(String),
    /// A required field is missing or a field has an incompatible JSON value.
    InvalidField {
        /// Event type being decoded.
        event_type: String,
        /// Wire name of the offending field.
        field: &'static str,
        /// Expected value kind.
        expected: &'static str,
    },
}

impl fmt::Display for EventDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownType(name) => write!(f, "unknown event type: {name}"),
            Self::InvalidField {
                event_type,
                field,
                expected,
            } => write!(f, "{event_type}.{field}: expected {expected}"),
        }
    }
}

impl std::error::Error for EventDecodeError {}

pub(super) fn check_event_type(
    event: &FeedEvent,
    expected: &'static str,
) -> Result<(), EventDecodeError> {
    if event.event_type() == expected {
        Ok(())
    } else {
        Err(EventDecodeError::InvalidField {
            event_type: event.event_type().to_owned(),
            field: "eventType",
            expected,
        })
    }
}

pub(super) fn decode_required_str(
    event: &FeedEvent,
    event_type: &'static str,
    wire: &'static str,
) -> Result<String, EventDecodeError> {
    match event.get(wire) {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(EventDecodeError::InvalidField {
            event_type: event_type.to_owned(),
            field: wire,
            expected: "string",
        }),
    }
}

fn decode_opt<T>(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
    expected: &'static str,
    parse: fn(&Value) -> Option<T>,
) -> Result<Option<T>, EventDecodeError> {
    for &wire in wires {
        if let Some(value) = event.get(wire)
            && !value.is_null()
        {
            return parse(value)
                .map(Some)
                .ok_or_else(|| EventDecodeError::InvalidField {
                    event_type: event_type.to_owned(),
                    field: wire,
                    expected,
                });
        }
    }
    Ok(None)
}

pub(super) fn decode_opt_f64(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
) -> Result<Option<f64>, EventDecodeError> {
    decode_opt(event, event_type, wires, "f64", value_as_f64)
}

pub(super) fn decode_opt_i64(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
) -> Result<Option<i64>, EventDecodeError> {
    decode_opt(event, event_type, wires, "i64", value_as_i64)
}

pub(super) fn decode_opt_str(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
) -> Result<Option<String>, EventDecodeError> {
    decode_opt(event, event_type, wires, "string", |v| {
        v.as_str().map(str::to_owned)
    })
}

pub(super) fn decode_opt_bool(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
) -> Result<Option<bool>, EventDecodeError> {
    decode_opt(event, event_type, wires, "bool", Value::as_bool)
}

pub(super) fn decode_opt_value(
    event: &FeedEvent,
    event_type: &'static str,
    wires: &[&'static str],
) -> Result<Option<Value>, EventDecodeError> {
    decode_opt(event, event_type, wires, "value", |v| Some(v.clone()))
}

/// Defines a typed market event struct, its wire field list, and its `TryFrom<&FeedEvent>` decoder.
macro_rules! define_event {
    (
        $(#[$meta:meta])*
        pub struct $name:ident ($event_type:literal) {
            $(
                $(#[$fmeta:meta])*
                $field:ident : $kind:ident => $($wire:literal)|+
            ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Default)]
        pub struct $name {
            /// Symbol identifying the instrument for this event.
            pub event_symbol: String,
            $(
                $(#[$fmeta])*
                pub $field: define_event!(@ty $kind),
            )*
        }

        impl $name {
            /// Wire field names for this event type.
            pub const FIELDS: &'static [&'static str] = &[
                "eventType",
                "eventSymbol",
                $($($wire),+),*
            ];
        }

        impl TryFrom<&crate::feed::FeedEvent> for $name {
            type Error = crate::feed::events::EventDecodeError;

            fn try_from(event: &crate::feed::FeedEvent) -> Result<Self, Self::Error> {
                crate::feed::events::decode::check_event_type(event, $event_type)?;
                Ok(Self {
                    event_symbol: crate::feed::events::decode::decode_required_str(
                        event,
                        $event_type,
                        "eventSymbol",
                    )?,
                    $(
                        $field: define_event!(@decode $kind, event, $event_type, &[$($wire),+])?,
                    )*
                })
            }
        }
    };

    (@ty f64) => { Option<f64> };
    (@ty i64) => { Option<i64> };
    (@ty str) => { Option<String> };
    (@ty bool) => { Option<bool> };
    (@ty value) => { Option<serde_json::Value> };

    (@decode f64, $ev:expr, $et:expr, $wires:expr) => {
        crate::feed::events::decode::decode_opt_f64($ev, $et, $wires)
    };
    (@decode i64, $ev:expr, $et:expr, $wires:expr) => {
        crate::feed::events::decode::decode_opt_i64($ev, $et, $wires)
    };
    (@decode str, $ev:expr, $et:expr, $wires:expr) => {
        crate::feed::events::decode::decode_opt_str($ev, $et, $wires)
    };
    (@decode bool, $ev:expr, $et:expr, $wires:expr) => {
        crate::feed::events::decode::decode_opt_bool($ev, $et, $wires)
    };
    (@decode value, $ev:expr, $et:expr, $wires:expr) => {
        crate::feed::events::decode::decode_opt_value($ev, $et, $wires)
    };
}

pub(super) use define_event;
