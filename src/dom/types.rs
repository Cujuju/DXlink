use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::core::{ChannelMessage, LogLevel, wire_num};

/// Parameters used to open a DOM channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomParameters {
    /// Market symbol to subscribe to.
    pub symbol: String,
    /// Order book sources.
    pub sources: Vec<String>,
}

/// Options for constructing a [`super::DXLinkDepthOfMarket`] service.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DomOptions {
    /// Optional space parameter for the DOM channel.
    pub space: Option<String>,
    /// Optional feed parameter for the DOM channel.
    pub feed: Option<String>,
    /// Minimum log level for service diagnostics.
    pub log_level: LogLevel,
}

/// Wire data format for DOM snapshots.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DomDataFormat {
    /// Full JSON object representation per order.
    #[default]
    #[serde(rename = "FULL")]
    Full,
}

/// Client-side accepted configuration sent in `DOM_SETUP`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DomAcceptConfig {
    /// Preferred aggregation period in seconds.
    pub accept_aggregation_period: Option<f64>,
    /// Maximum number of price levels per side.
    pub accept_depth_limit: Option<u32>,
    /// Preferred data format.
    pub accept_data_format: Option<DomDataFormat>,
    /// Order fields to include in snapshots.
    pub accept_order_fields: Option<Vec<String>>,
}

impl DomAcceptConfig {
    pub(crate) fn to_setup_message(&self) -> ChannelMessage {
        let mut payload = Map::new();
        if let Some(period) = self.accept_aggregation_period
            && let Ok(val) = serde_json::to_value(period)
        {
            payload.insert("acceptAggregationPeriod".to_owned(), val);
        }
        if let Some(limit) = self.accept_depth_limit {
            payload.insert("acceptDepthLimit".to_owned(), Value::from(limit));
        }
        if let Some(format) = self.accept_data_format
            && let Ok(val) = serde_json::to_value(format)
        {
            payload.insert("acceptDataFormat".to_owned(), val);
        }
        if let Some(fields) = &self.accept_order_fields {
            payload.insert(
                "acceptOrderFields".to_owned(),
                Value::Array(fields.iter().cloned().map(Value::String).collect()),
            );
        }
        ChannelMessage::new("DOM_SETUP", payload)
    }
}

/// Server-negotiated configuration received in `DOM_CONFIG`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DomConfig {
    /// Negotiated aggregation period in seconds, if provided.
    pub aggregation_period: Option<f64>,
    /// Negotiated depth limit, if provided.
    pub depth_limit: Option<u32>,
    /// Negotiated data format.
    pub data_format: DomDataFormat,
    /// Negotiated order fields.
    pub order_fields: Vec<String>,
}

/// Single order level in a DOM snapshot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DomOrder {
    /// Price of the order level.
    #[serde(default, with = "wire_num::opt_f64")]
    pub price: Option<f64>,
    /// Size of the order level.
    #[serde(default, with = "wire_num::opt_f64")]
    pub size: Option<f64>,
    /// Additional requested order fields.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DomConfigMessage {
    #[serde(default, with = "wire_num::opt_f64")]
    pub(crate) aggregation_period: Option<f64>,
    #[serde(default, with = "wire_num::opt_u32")]
    pub(crate) depth_limit: Option<u32>,
    #[serde(default)]
    pub(crate) data_format: Option<DomDataFormat>,
    #[serde(default)]
    pub(crate) order_fields: Option<Vec<String>>,
}

#[derive(Deserialize)]
pub(crate) struct DomSnapshotMessage {
    #[serde(with = "wire_num::i64")]
    pub(crate) time: i64,
    #[serde(default)]
    pub(crate) bids: Vec<DomOrder>,
    #[serde(default)]
    pub(crate) asks: Vec<DomOrder>,
}
