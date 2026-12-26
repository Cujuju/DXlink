use serde::de;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::core::wire_num;

use super::types::IndiChartColor;

/// Option entry for a `DOUBLE` indicator parameter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DoubleOption {
    /// Numeric option value.
    Number(#[serde(with = "wire_num::f64")] f64),
    /// Textual option value.
    Text(String),
}

/// Metadata for a `DOUBLE` indicator parameter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DoubleParameterMeta {
    /// Parameter name.
    pub name: String,
    /// Default value.
    #[serde(default, with = "wire_num::opt_f64")]
    pub default_value: Option<f64>,
    /// Current value.
    #[serde(default, with = "wire_num::opt_f64")]
    pub value: Option<f64>,
    /// Allowed options (numbers or text).
    #[serde(default)]
    pub options: Option<Vec<DoubleOption>>,
    /// Minimum allowed value.
    #[serde(default, with = "wire_num::opt_f64")]
    pub min: Option<f64>,
    /// Maximum allowed value.
    #[serde(default, with = "wire_num::opt_f64")]
    pub max: Option<f64>,
    /// Step increment.
    #[serde(default, with = "wire_num::opt_f64")]
    pub step: Option<f64>,
}

/// Metadata for a `STRING`, `SOURCE`, or `ENUM` indicator parameter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StringParameterMeta {
    /// Parameter name.
    pub name: String,
    /// Default value.
    #[serde(default)]
    pub default_value: Option<String>,
    /// Current value.
    #[serde(default)]
    pub value: Option<String>,
    /// Allowed textual options.
    #[serde(default)]
    pub options: Option<Vec<String>>,
}

/// Metadata for a `SESSION` indicator parameter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionParameterMeta {
    /// Parameter name.
    pub name: String,
    /// Default value.
    #[serde(default)]
    pub default_value: Option<String>,
    /// Current value.
    #[serde(default)]
    pub value: Option<String>,
    /// Allowed session options.
    #[serde(default)]
    pub options: Option<Vec<String>>,
    /// Session time zone.
    #[serde(default)]
    pub time_zone: Option<String>,
}

/// Metadata for a `BOOL` indicator parameter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoolParameterMeta {
    /// Parameter name.
    pub name: String,
    /// Default value.
    #[serde(default)]
    pub default_value: Option<bool>,
    /// Current value.
    #[serde(default)]
    pub value: Option<bool>,
}

/// Metadata for a `COLOR` indicator parameter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColorParameterMeta {
    /// Parameter name.
    pub name: String,
    /// Default value.
    #[serde(default)]
    pub default_value: Option<IndiChartColor>,
    /// Current value.
    #[serde(default)]
    pub value: Option<IndiChartColor>,
}

/// Indicator parameter metadata, tagged by `type` on the wire.
#[derive(Clone, Debug, PartialEq)]
pub enum IndicatorParameterMeta {
    /// Numeric `DOUBLE` parameter.
    Double(DoubleParameterMeta),
    /// Text `STRING` parameter.
    String(StringParameterMeta),
    /// Boolean `BOOL` parameter.
    Bool(BoolParameterMeta),
    /// Color `COLOR` parameter.
    Color(ColorParameterMeta),
    /// Source `SOURCE` parameter.
    Source(StringParameterMeta),
    /// Session `SESSION` parameter.
    Session(SessionParameterMeta),
    /// Enumeration `ENUM` parameter.
    Enum(StringParameterMeta),
    /// Parameter with an unknown `type` tag, preserving the raw JSON value.
    Unknown(Value),
}

impl<'de> Deserialize<'de> for IndicatorParameterMeta {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let Some(tag) = value.get("type").and_then(Value::as_str) else {
            return Err(de::Error::missing_field("type"));
        };
        fn parse<T: serde::de::DeserializeOwned, E: de::Error>(v: Value) -> Result<T, E> {
            serde_json::from_value(v).map_err(E::custom)
        }
        match tag {
            "DOUBLE" => parse(value).map(Self::Double),
            "STRING" => parse(value).map(Self::String),
            "BOOL" => parse(value).map(Self::Bool),
            "COLOR" => parse(value).map(Self::Color),
            "SOURCE" => parse(value).map(Self::Source),
            "SESSION" => parse(value).map(Self::Session),
            "ENUM" => parse(value).map(Self::Enum),
            _ => Ok(Self::Unknown(value)),
        }
    }
}

/// Single frame in an indicator script stack trace.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ScriptStackFrame {
    /// Function name.
    pub function_name: Option<String>,
    /// Line number.
    #[serde(with = "wire_num::opt_i64")]
    pub line: Option<i64>,
    /// Column number.
    #[serde(with = "wire_num::opt_i64")]
    pub column: Option<i64>,
}

/// Script error reported for a disabled indicator.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndicatorScriptError {
    /// Error type name.
    #[serde(rename = "type")]
    pub error_type: Option<String>,
    /// Human-readable error message.
    pub message: Option<String>,
    /// Name of the script that failed.
    pub script_name: Option<String>,
    /// Start line of the error span.
    #[serde(with = "wire_num::opt_i64")]
    pub start_line: Option<i64>,
    /// Start column of the error span.
    #[serde(with = "wire_num::opt_i64")]
    pub start_column: Option<i64>,
    /// End line of the error span.
    #[serde(with = "wire_num::opt_i64")]
    pub end_line: Option<i64>,
    /// End column of the error span.
    #[serde(with = "wire_num::opt_i64")]
    pub end_column: Option<i64>,
    /// Stack trace frames.
    pub script_stack: Vec<ScriptStackFrame>,
}

/// State of a single indicator reported in `INDICHART_INDICATORS`.
#[derive(Clone, Debug, PartialEq)]
pub enum IndicatorState {
    /// Indicator compiled and is active.
    Enabled {
        /// Input parameter definitions.
        in_parameters: Vec<IndicatorParameterMeta>,
        /// Output parameter definitions.
        out_parameters: Vec<IndicatorParameterMeta>,
    },
    /// Indicator failed or is disabled.
    Disabled {
        /// Script error details, if any.
        script_error: Option<IndicatorScriptError>,
        /// Internal error message, if any.
        internal_error_message: Option<String>,
    },
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct RawIndicatorState {
    enabled: bool,
    in_parameters: Vec<IndicatorParameterMeta>,
    out_parameters: Vec<IndicatorParameterMeta>,
    script_error: Option<IndicatorScriptError>,
    internal_error_message: Option<String>,
}

impl<'de> Deserialize<'de> for IndicatorState {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawIndicatorState::deserialize(deserializer)?;
        if raw.enabled {
            Ok(Self::Enabled {
                in_parameters: raw.in_parameters,
                out_parameters: raw.out_parameters,
            })
        } else {
            Ok(Self::Disabled {
                script_error: raw.script_error,
                internal_error_message: raw.internal_error_message,
            })
        }
    }
}
