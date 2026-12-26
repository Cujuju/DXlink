use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::core::wire_num;

use super::meta::IndicatorState;
use super::types::{IndiChartCandle, IndiChartColor, IndiChartDataFormat};

macro_rules! wire_enum {
    ($(#[$meta:meta])* pub enum $name:ident { $($(#[$vmeta:meta])* $variant:ident => $wire:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// Unknown wire value preserved verbatim.
            Other(String),
        }

        impl $name {
            /// Returns the wire string representation.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Other(s) => s.as_str(),
                }
            }

            /// Parses a wire string into this enum.
            pub fn from_wire(s: &str) -> Self {
                match s {
                    $($wire => Self::$variant,)+
                    other => Self::Other(other.to_owned()),
                }
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                String::deserialize(deserializer).map(|s| Self::from_wire(&s))
            }
        }
    };
}

wire_enum! {
    /// Visual style of a spline plot point.
    pub enum SplineStyle {
        /// Continuous line.
        Line => "LINE",
        /// Step line.
        Stepline => "STEPLINE",
        /// Histogram bars.
        Histogram => "HISTOGRAM",
        /// Cross markers.
        Cross => "CROSS",
        /// Filled area.
        Area => "AREA",
        /// Columns.
        Columns => "COLUMNS",
        /// Circle markers.
        Circles => "CIRCLES",
        /// Line with breaks.
        LineBreak => "LINE_BREAK",
        /// Filled area with breaks.
        AreaBreak => "AREA_BREAK",
        /// Step line with breaks.
        SteplineBreak => "STEPLINE_BREAK",
    }
}

wire_enum! {
    /// Visual style of a shape marker.
    pub enum ShapeStyle {
        /// Tag marker.
        Tag => "TAG",
        /// Upward arrow.
        ArrowUp => "ARROW_UP",
        /// Downward arrow.
        ArrowDown => "ARROW_DOWN",
        /// Diagonal cross.
        Xcross => "XCROSS",
        /// Plus cross.
        Cross => "CROSS",
        /// Beacon marker.
        Beacon => "BEACON",
        /// Circle marker.
        Circle => "CIRCLE",
    }
}

wire_enum! {
    /// Placement location of a shape marker relative to a bar or pane.
    pub enum ShapeLocation {
        /// Above the bar.
        AboveBar => "ABOVE_BAR",
        /// Below the bar.
        BelowBar => "BELOW_BAR",
        /// Top of the pane.
        Top => "TOP",
        /// Bottom of the pane.
        Bottom => "BOTTOM",
        /// Absolute price coordinate.
        Absolute => "ABSOLUTE",
    }
}

/// Named series map for indicator results (series name -> nullable points).
pub type Series<T> = BTreeMap<String, Vec<Option<T>>>;

/// Single point in a spline series.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SplinePoint {
    /// Point value.
    #[serde(with = "wire_num::opt_f64")]
    pub value: Option<f64>,
    /// Plot style.
    pub style: Option<SplineStyle>,
    /// Bar offset.
    #[serde(with = "wire_num::opt_i64")]
    pub offset: Option<i64>,
    /// Series title.
    pub title: Option<String>,
    /// Point color.
    pub color: Option<IndiChartColor>,
    /// Whether the plot overlays the main price chart.
    pub overlay: Option<bool>,
}

/// Single point in a background or bar color series.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ColorPoint {
    /// Color to apply (nullable).
    pub color: Option<IndiChartColor>,
    /// Bar offset.
    #[serde(with = "wire_num::opt_i64")]
    pub offset: Option<i64>,
    /// Series title.
    pub title: Option<String>,
    /// Number of trailing bars affected.
    #[serde(with = "wire_num::opt_i64")]
    pub number_of_last: Option<i64>,
    /// Whether the color overlays the main price chart.
    pub overlay: Option<bool>,
}

/// Single point in a shape marker series.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ShapePoint {
    /// Point value.
    #[serde(with = "wire_num::opt_f64")]
    pub value: Option<f64>,
    /// Shape color.
    pub color: Option<IndiChartColor>,
    /// Label text color.
    pub text_color: Option<IndiChartColor>,
    /// Label text.
    pub text: Option<String>,
    /// Shape style.
    pub style: Option<ShapeStyle>,
    /// Bar offset.
    #[serde(with = "wire_num::opt_i64")]
    pub offset: Option<i64>,
    /// Series title.
    pub title: Option<String>,
    /// Shape placement location.
    pub location: Option<ShapeLocation>,
    /// Whether the shape overlays the main price chart.
    pub overlay: Option<bool>,
}

/// Calculation results for one indicator.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndicatorResults {
    /// Numeric output series keyed by series name.
    #[serde(with = "wire_num::series_f64")]
    pub output: Option<Series<f64>>,
    /// Spline plot series keyed by series name.
    pub spline: Option<Series<SplinePoint>>,
    /// Background color series keyed by series name.
    pub background_color: Option<Series<ColorPoint>>,
    /// Bar color series keyed by series name.
    pub bar_color: Option<Series<ColorPoint>>,
    /// Shape marker series keyed by series name.
    pub shape: Option<Series<ShapePoint>>,
}

/// Incremental `INDICHART_UPDATE` payload.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndiChartUpdate {
    /// Updated candles.
    pub candles: Vec<IndiChartCandle>,
    /// Updated indicator results keyed by indicator name.
    pub indicators: BTreeMap<String, IndicatorResults>,
    /// Whether more frames belong to the same transaction.
    pub pending: bool,
}

/// `INDICHART_CANDLE_SNAPSHOT` payload.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndiChartCandleSnapshot {
    /// Snapshot candles.
    pub candles: Vec<IndiChartCandle>,
    /// Whether previous candles should be discarded.
    pub reset: bool,
    /// Whether more frames belong to the same snapshot.
    pub pending: bool,
}

/// `INDICHART_INDICATORS_SNAPSHOT` payload.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct IndiChartIndicatorsSnapshot {
    /// Indicator results keyed by indicator name.
    pub indicators: BTreeMap<String, IndicatorResults>,
    /// Whether more frames belong to the same snapshot.
    pub pending: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct IndiChartConfigMessage {
    #[serde(with = "wire_num::opt_f64")]
    pub(crate) aggregation_period: Option<f64>,
    pub(crate) data_format: Option<IndiChartDataFormat>,
    pub(crate) candle_fields: Option<Vec<String>>,
}

#[derive(Deserialize)]
pub(crate) struct IndiChartIndicatorsMessage {
    #[serde(default)]
    pub(crate) indicators: BTreeMap<String, IndicatorState>,
}
