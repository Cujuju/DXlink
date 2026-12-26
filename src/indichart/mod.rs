//! INDICHART service.

mod inner;
mod meta;
mod results;
mod service;
mod types;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod types_tests;

pub use meta::{
    BoolParameterMeta, ColorParameterMeta, DoubleOption, DoubleParameterMeta,
    IndicatorParameterMeta, IndicatorScriptError, IndicatorState, ScriptStackFrame,
    SessionParameterMeta, StringParameterMeta,
};
pub use results::{
    ColorPoint, IndiChartCandleSnapshot, IndiChartIndicatorsSnapshot, IndiChartUpdate,
    IndicatorResults, Series, ShapeLocation, ShapePoint, ShapeStyle, SplinePoint, SplineStyle,
};
pub use service::DXLinkIndiChart;
pub use types::{
    IndiChartAcceptConfig, IndiChartCandle, IndiChartColor, IndiChartConfig, IndiChartDataFormat,
    IndiChartIndicator, IndiChartSubscription, IndicatorParameterValue, IndicatorsParameters,
};
