use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::core::{ChannelMessage, wire_num};

/// Source code definition of an indicator passed when opening an `INDICHART` channel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndiChartIndicator {
    /// Script language identifier.
    pub lang: String,
    /// Script source content.
    pub content: String,
}

/// Wire data format for INDICHART messages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IndiChartDataFormat {
    /// Full JSON object representation.
    #[default]
    #[serde(rename = "FULL")]
    Full,
}

/// Client-side accepted configuration sent in `INDICHART_SETUP`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndiChartAcceptConfig {
    /// Preferred aggregation period in seconds.
    pub accept_aggregation_period: Option<f64>,
    /// Preferred data format.
    pub accept_data_format: Option<IndiChartDataFormat>,
    /// Candle fields to include.
    pub accept_candle_fields: Option<Vec<String>>,
}

impl IndiChartAcceptConfig {
    pub(crate) fn to_setup_message(&self) -> ChannelMessage {
        let mut payload = Map::new();
        if let Some(period) = self.accept_aggregation_period
            && let Ok(val) = serde_json::to_value(period)
        {
            payload.insert("acceptAggregationPeriod".to_owned(), val);
        }
        if let Some(format) = self.accept_data_format
            && let Ok(val) = serde_json::to_value(format)
        {
            payload.insert("acceptDataFormat".to_owned(), val);
        }
        if let Some(fields) = &self.accept_candle_fields {
            payload.insert(
                "acceptCandleFields".to_owned(),
                Value::Array(fields.iter().cloned().map(Value::String).collect()),
            );
        }
        ChannelMessage::new("INDICHART_SETUP", payload)
    }
}

/// Server-negotiated configuration received in `INDICHART_CONFIG`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndiChartConfig {
    /// Negotiated aggregation period in seconds, if provided.
    pub aggregation_period: Option<f64>,
    /// Negotiated data format.
    pub data_format: IndiChartDataFormat,
    /// Negotiated candle fields.
    pub candle_fields: Vec<String>,
}

/// Candle subscription specification for INDICHART.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndiChartSubscription {
    /// Candle symbol (e.g. `"AAPL{=1d}"`).
    pub symbol: String,
    /// Optional historical start timestamp in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_time: Option<i64>,
}

/// Parameter value sent to an indicator in `INDICHART_SUBSCRIPTION`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IndicatorParameterValue {
    /// Boolean parameter value.
    Bool(bool),
    /// Numeric parameter value.
    Number(#[serde(with = "wire_num::f64")] f64),
    /// String parameter value.
    String(String),
}

/// Map of indicator name to parameter name-value pairs.
pub type IndicatorsParameters = BTreeMap<String, BTreeMap<String, IndicatorParameterValue>>;

/// Candle bar delivered by INDICHART.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndiChartCandle {
    /// Candle symbol.
    pub event_symbol: Option<String>,
    /// Unique candle index.
    #[serde(with = "wire_num::opt_i64")]
    pub index: Option<i64>,
    /// Candle timestamp in milliseconds.
    #[serde(with = "wire_num::opt_i64")]
    pub time: Option<i64>,
    /// Open price.
    #[serde(with = "wire_num::opt_f64")]
    pub open: Option<f64>,
    /// High price.
    #[serde(with = "wire_num::opt_f64")]
    pub high: Option<f64>,
    /// Low price.
    #[serde(with = "wire_num::opt_f64")]
    pub low: Option<f64>,
    /// Close price.
    #[serde(with = "wire_num::opt_f64")]
    pub close: Option<f64>,
    /// Volume.
    #[serde(with = "wire_num::opt_f64")]
    pub volume: Option<f64>,
}

/// Color value used in indicator parameters and plot points.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IndiChartColor {
    /// Color string (for example a hex color code).
    pub value: String,
    /// Optional alpha channel.
    #[serde(
        default,
        with = "wire_num::opt_f64",
        skip_serializing_if = "Option::is_none"
    )]
    pub alpha: Option<f64>,
}
