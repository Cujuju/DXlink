//! Public types for the FEED service.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::LogLevel;

/// Default batching window for subscription changes.
pub(crate) const DEFAULT_BATCH_SUBSCRIPTIONS_TIME: Duration = Duration::from_millis(100);

/// Default approximate serialized byte limit per `FEED_SUBSCRIPTION` frame.
pub(crate) const DEFAULT_MAX_SEND_SUBSCRIPTION_CHUNK_SIZE: usize = 8192;

/// Feed channel contract type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FeedContract {
    /// Server chooses the contract based on the event type.
    Auto,
    /// Latest event snapshot per symbol; drops `fromTime` and `source`.
    Ticker,
    /// Time-series events with `fromTime`.
    History,
    /// Raw event stream without conflation.
    Stream,
}

impl FeedContract {
    /// Returns the wire representation of the contract.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "AUTO",
            Self::Ticker => "TICKER",
            Self::History => "HISTORY",
            Self::Stream => "STREAM",
        }
    }
}

/// Wire format of `FEED_DATA` payloads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FeedDataFormat {
    /// Array of JSON objects, one per event.
    #[default]
    Full,
    /// Interleaved `[eventType, [values...], ...]` pairs.
    Compact,
}

impl FeedDataFormat {
    /// Returns the wire representation of the data format.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Full => "FULL",
            Self::Compact => "COMPACT",
        }
    }

    /// Parses a wire data format string, returning `None` if unknown.
    pub(crate) fn from_wire(s: &str) -> Option<Self> {
        match s {
            "FULL" => Some(Self::Full),
            "COMPACT" => Some(Self::Compact),
            _ => None,
        }
    }
}

/// Options for opening a [`super::DXLinkFeed`] channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedOptions {
    /// Optional server-side feed space name.
    pub space: Option<String>,
    /// Optional server-side feed name.
    pub feed: Option<String>,
    /// Delay used to batch subscription changes before sending.
    pub batch_subscriptions_time: Duration,
    /// Approximate byte limit for each `FEED_SUBSCRIPTION` frame.
    pub max_send_subscription_chunk_size: usize,
    /// Minimum log level for feed diagnostics.
    pub log_level: LogLevel,
}

impl Default for FeedOptions {
    fn default() -> Self {
        Self {
            space: None,
            feed: None,
            batch_subscriptions_time: DEFAULT_BATCH_SUBSCRIPTIONS_TIME,
            max_send_subscription_chunk_size: DEFAULT_MAX_SEND_SUBSCRIPTION_CHUNK_SIZE,
            log_level: LogLevel::Warn,
        }
    }
}

/// Client-accepted feed configuration sent in `FEED_SETUP`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FeedAcceptConfig {
    /// Requested aggregation period in seconds.
    pub accept_aggregation_period: Option<f64>,
    /// Requested wire data format.
    pub accept_data_format: Option<FeedDataFormat>,
    /// Requested wire fields per event type.
    pub accept_event_fields: Option<BTreeMap<String, Vec<String>>>,
}

/// Server-confirmed feed configuration received in `FEED_CONFIG`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FeedConfig {
    /// Active aggregation period in seconds, if reported.
    pub aggregation_period: Option<f64>,
    /// Active wire data format (`Full` until the server reports otherwise).
    pub data_format: FeedDataFormat,
    /// Active wire field layout per event type.
    pub event_fields: BTreeMap<String, Vec<String>>,
}

/// Subscription entry for a feed event type and symbol.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FeedSubscription {
    /// Event type name (e.g. `"Quote"`, `"Candle"`, `"Order"`).
    #[serde(rename = "type")]
    pub event_type: String,
    /// Instrument symbol.
    pub symbol: String,
    /// Start timestamp in epoch milliseconds for time-series subscriptions.
    #[serde(rename = "fromTime", skip_serializing_if = "Option::is_none")]
    pub from_time: Option<i64>,
    /// Order source for indexed subscriptions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl FeedSubscription {
    /// Creates a subscription for `event_type` and `symbol`.
    pub fn new(event_type: impl Into<String>, symbol: impl Into<String>) -> Self {
        Self {
            event_type: event_type.into(),
            symbol: symbol.into(),
            from_time: None,
            source: None,
        }
    }

    /// Creates a time-series subscription starting at `from_time` (epoch milliseconds).
    pub fn time_series(
        event_type: impl Into<String>,
        symbol: impl Into<String>,
        from_time: i64,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            symbol: symbol.into(),
            from_time: Some(from_time),
            source: None,
        }
    }

    /// Creates an indexed subscription for the given `source`.
    pub fn indexed(
        event_type: impl Into<String>,
        symbol: impl Into<String>,
        source: impl Into<String>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            symbol: symbol.into(),
            from_time: None,
            source: Some(source.into()),
        }
    }
}

/// Backpressure policy for [`super::FeedEventStream`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StreamPolicy {
    /// Buffer all incoming batches without dropping.
    Unbounded,
    /// Buffer at most `capacity` batches (0 is treated as 1), dropping the oldest when full.
    Bounded(usize),
}
