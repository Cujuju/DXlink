use serde_json::{Value, json};

use super::{
    DoubleOption, IndiChartCandle, IndiChartColor, IndicatorParameterMeta, IndicatorResults,
    IndicatorState, ShapeLocation, ShapeStyle, SplineStyle,
};

#[test]
fn candle_deserializes_special_float_strings_and_roundtrips() {
    let raw = json!({
        "eventSymbol": "AAPL{=1d}",
        "index": 1001,
        "time": 1700000000000_i64,
        "open": "NaN",
        "high": "Infinity",
        "low": "-Infinity",
        "close": 182.25
    });

    let candle: IndiChartCandle = serde_json::from_value(raw).unwrap();
    assert_eq!(candle.event_symbol.as_deref(), Some("AAPL{=1d}"));
    assert_eq!(candle.index, Some(1001));
    assert_eq!(candle.time, Some(1700000000000_i64));
    assert!(candle.open.unwrap().is_nan());
    assert_eq!(candle.high, Some(f64::INFINITY));
    assert_eq!(candle.low, Some(f64::NEG_INFINITY));
    assert_eq!(candle.close, Some(182.25));
    assert_eq!(candle.volume, None);

    let encoded = serde_json::to_value(&candle).unwrap();
    assert_eq!(encoded["open"], json!("NaN"));
    assert_eq!(encoded["high"], json!("Infinity"));
    assert_eq!(encoded["low"], json!("-Infinity"));
    assert_eq!(encoded["close"], json!(182.25));
}

#[test]
fn indicator_state_enabled_parses_all_meta_types_and_unknown_type() {
    let raw = json!({
        "enabled": true,
        "inParameters": [
            { "type": "DOUBLE", "name": "period", "defaultValue": 14, "value": "NaN", "options": [7, 14, "auto"], "min": 1, "max": "Infinity", "step": 0.5 },
            { "type": "STRING", "name": "label", "defaultValue": "SMA", "options": ["SMA", "EMA"] },
            { "type": "BOOL", "name": "show", "defaultValue": true, "value": false },
            { "type": "COLOR", "name": "lineColor", "defaultValue": { "value": "#00FF00", "alpha": 0.8 } },
            { "type": "SOURCE", "name": "src", "defaultValue": "close", "options": ["open", "close"] },
            { "type": "SESSION", "name": "sess", "defaultValue": "0930-1600", "timeZone": "America/New_York" },
            { "type": "ENUM", "name": "mode", "defaultValue": "FAST", "options": ["FAST", "SLOW"] },
            { "type": "FUTURE_WIDGET", "name": "mystery", "customField": [1, 2, 3] }
        ],
        "outParameters": []
    });

    let IndicatorState::Enabled {
        in_parameters,
        out_parameters,
    } = serde_json::from_value(raw).unwrap()
    else {
        panic!("expected Enabled");
    };
    assert!(out_parameters.is_empty());
    assert_eq!(in_parameters.len(), 8);

    match &in_parameters[0] {
        IndicatorParameterMeta::Double(d) => {
            assert_eq!(d.name, "period");
            assert_eq!(d.default_value, Some(14.0));
            assert!(d.value.unwrap().is_nan());
            assert_eq!(
                d.options,
                Some(vec![
                    DoubleOption::Number(7.0),
                    DoubleOption::Number(14.0),
                    DoubleOption::Text("auto".to_owned()),
                ])
            );
            assert_eq!(
                (d.min, d.max, d.step),
                (Some(1.0), Some(f64::INFINITY), Some(0.5))
            );
        }
        other => panic!("expected Double, got {other:?}"),
    }

    assert!(matches!(&in_parameters[1], IndicatorParameterMeta::String(s) if s.name == "label"));
    assert!(matches!(&in_parameters[2], IndicatorParameterMeta::Bool(b) if b.value == Some(false)));
    assert!(matches!(
        &in_parameters[3],
        IndicatorParameterMeta::Color(c)
            if c.default_value == Some(IndiChartColor { value: "#00FF00".to_owned(), alpha: Some(0.8) })
    ));
    assert!(matches!(&in_parameters[4], IndicatorParameterMeta::Source(s) if s.name == "src"));
    assert!(matches!(
        &in_parameters[5],
        IndicatorParameterMeta::Session(s) if s.time_zone.as_deref() == Some("America/New_York")
    ));
    assert!(matches!(&in_parameters[6], IndicatorParameterMeta::Enum(e) if e.name == "mode"));
    assert_eq!(
        in_parameters[7],
        IndicatorParameterMeta::Unknown(
            json!({ "type": "FUTURE_WIDGET", "name": "mystery", "customField": [1, 2, 3] })
        )
    );
}

#[test]
fn indicator_state_disabled_parses_script_error_and_internal_error() {
    let raw = json!({
        "enabled": false,
        "scriptError": {
            "type": "SyntaxError",
            "message": "unexpected token",
            "scriptName": "sma",
            "startLine": 1, "startColumn": 5, "endLine": 1, "endColumn": 9,
            "scriptStack": [{ "functionName": "main", "line": 1, "column": 5 }]
        },
        "internalErrorMessage": "compile failed"
    });

    let IndicatorState::Disabled {
        script_error,
        internal_error_message,
    } = serde_json::from_value(raw).unwrap()
    else {
        panic!("expected Disabled");
    };
    assert_eq!(internal_error_message.as_deref(), Some("compile failed"));
    let err = script_error.unwrap();
    assert_eq!(err.error_type.as_deref(), Some("SyntaxError"));
    assert_eq!(err.script_stack[0].function_name.as_deref(), Some("main"));
}

#[test]
fn results_series_parse_null_points_nan_and_unknown_styles() {
    let raw = json!({
        "output": { "series": [1.5, null, "NaN", "-Infinity"] },
        "spline": { "series": [null, { "value": "Infinity", "style": "CUSTOM_SPLINE", "offset": -1, "title": "fast", "color": { "value": "#112233" }, "overlay": true }] },
        "backgroundColor": { "series": [null, { "color": null, "numberOfLast": 3, "overlay": false }] },
        "barColor": { "series": [{ "color": { "value": "#FF0000", "alpha": 0.5 }, "offset": 0 }] },
        "shape": { "series": [null, { "value": 42.0, "color": { "value": "#0000FF" }, "textColor": { "value": "#FFFFFF" }, "text": "BUY", "style": "STAR_CUSTOM", "location": "FLOATING_CUSTOM", "overlay": true }] }
    });

    let res: IndicatorResults = serde_json::from_value(raw).unwrap();
    let out = &res.output.unwrap()["series"];
    assert_eq!(
        (out[0], out[1], out[3]),
        (Some(1.5), None, Some(f64::NEG_INFINITY))
    );
    assert!(out[2].unwrap().is_nan());

    let spline = &res.spline.unwrap()["series"];
    assert!(spline[0].is_none());
    let sp = spline[1].as_ref().unwrap();
    assert_eq!(sp.value, Some(f64::INFINITY));
    assert_eq!(
        sp.style,
        Some(SplineStyle::Other("CUSTOM_SPLINE".to_owned()))
    );

    let bg = &res.background_color.unwrap()["series"];
    assert!(bg[0].is_none());
    assert_eq!(bg[1].as_ref().unwrap().color, None);
    assert_eq!(bg[1].as_ref().unwrap().number_of_last, Some(3));

    let bar = &res.bar_color.unwrap()["series"];
    assert_eq!(
        bar[0].as_ref().unwrap().color,
        Some(IndiChartColor {
            value: "#FF0000".to_owned(),
            alpha: Some(0.5)
        })
    );

    let shape = &res.shape.unwrap()["series"];
    assert!(shape[0].is_none());
    let sh = shape[1].as_ref().unwrap();
    assert_eq!(sh.style, Some(ShapeStyle::Other("STAR_CUSTOM".to_owned())));
    assert_eq!(
        sh.location,
        Some(ShapeLocation::Other("FLOATING_CUSTOM".to_owned()))
    );
}

#[test]
fn enums_roundtrip_known_and_other_variants() {
    fn check<T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
        pairs: &[(T, &str)],
    ) {
        for (variant, wire) in pairs {
            let v = serde_json::to_value(variant).unwrap();
            assert_eq!(v, Value::String((*wire).to_owned()));
            assert_eq!(&serde_json::from_value::<T>(v).unwrap(), variant);
        }
    }

    check(&[
        (SplineStyle::Line, "LINE"),
        (SplineStyle::Stepline, "STEPLINE"),
        (SplineStyle::Histogram, "HISTOGRAM"),
        (SplineStyle::Cross, "CROSS"),
        (SplineStyle::Area, "AREA"),
        (SplineStyle::Columns, "COLUMNS"),
        (SplineStyle::Circles, "CIRCLES"),
        (SplineStyle::LineBreak, "LINE_BREAK"),
        (SplineStyle::AreaBreak, "AREA_BREAK"),
        (SplineStyle::SteplineBreak, "STEPLINE_BREAK"),
        (SplineStyle::Other("WAVE".to_owned()), "WAVE"),
    ]);
    check(&[
        (ShapeStyle::Tag, "TAG"),
        (ShapeStyle::ArrowUp, "ARROW_UP"),
        (ShapeStyle::ArrowDown, "ARROW_DOWN"),
        (ShapeStyle::Xcross, "XCROSS"),
        (ShapeStyle::Cross, "CROSS"),
        (ShapeStyle::Beacon, "BEACON"),
        (ShapeStyle::Circle, "CIRCLE"),
        (ShapeStyle::Other("DIAMOND".to_owned()), "DIAMOND"),
    ]);
    check(&[
        (ShapeLocation::AboveBar, "ABOVE_BAR"),
        (ShapeLocation::BelowBar, "BELOW_BAR"),
        (ShapeLocation::Top, "TOP"),
        (ShapeLocation::Bottom, "BOTTOM"),
        (ShapeLocation::Absolute, "ABSOLUTE"),
        (ShapeLocation::Other("CENTER".to_owned()), "CENTER"),
    ]);
}

#[test]
fn results_maps_multiple_named_series_with_nulls_and_nan() {
    let raw = json!({
        "output": { "main": [151, null, "NaN"], "upper": [153.5, "-Infinity"] },
        "spline": {
            "main": [{ "value": 1, "style": "LINE", "offset": -2.0 }, null],
            "signal": [{ "value": "NaN", "style": "CUSTOM_S" }]
        },
        "backgroundColor": {
            "zoneA": [{ "color": { "value": "#112233" }, "numberOfLast": 3.0 }, null],
            "zoneB": [{ "color": null, "offset": 1.0 }]
        },
        "barColor": {
            "bull": [{ "color": { "value": "#00FF00" } }],
            "bear": [null, { "color": { "value": "#FF0000" } }]
        },
        "shape": {
            "entry": [{ "value": 100.0, "style": "ARROW_UP", "location": "BELOW_BAR", "offset": 0.0 }, null],
            "exit": [{ "value": "Infinity", "style": "ARROW_DOWN", "location": "ABOVE_BAR" }]
        }
    });

    let res: IndicatorResults = serde_json::from_value(raw).unwrap();
    let out = res.output.unwrap();
    assert_eq!(out["main"].len(), 3);
    assert_eq!(out["main"][0], Some(151.0));
    assert_eq!(out["main"][1], None);
    assert!(out["main"][2].unwrap().is_nan());
    assert_eq!(out["upper"], vec![Some(153.5), Some(f64::NEG_INFINITY)]);

    let sp = res.spline.unwrap();
    assert_eq!(sp["main"][0].as_ref().unwrap().offset, Some(-2));
    assert!(sp["main"][1].is_none());
    assert!(sp["signal"][0].as_ref().unwrap().value.unwrap().is_nan());

    let bg = res.background_color.unwrap();
    assert_eq!(bg["zoneA"][0].as_ref().unwrap().number_of_last, Some(3));
    assert!(bg["zoneA"][1].is_none());
    assert_eq!(bg["zoneB"][0].as_ref().unwrap().offset, Some(1));

    let bar = res.bar_color.unwrap();
    assert_eq!(bar["bull"].len(), 1);
    assert!(bar["bear"][0].is_none());

    let sh = res.shape.unwrap();
    assert_eq!(sh["entry"][0].as_ref().unwrap().offset, Some(0));
    assert!(sh["entry"][1].is_none());
    assert_eq!(sh["exit"][0].as_ref().unwrap().value, Some(f64::INFINITY));
}

#[test]
fn candle_and_integers_accept_missing_fields_nulls_and_integral_floats() {
    let empty: IndiChartCandle = serde_json::from_value(json!({})).unwrap();
    assert_eq!(empty.event_symbol, None);
    assert_eq!(empty.index, None);
    assert_eq!(empty.time, None);

    let float_ints: IndiChartCandle = serde_json::from_value(json!({
        "eventSymbol": null,
        "index": 42.0,
        "time": 1700000000000.0,
        "close": 10.5
    }))
    .unwrap();
    assert_eq!(float_ints.event_symbol, None);
    assert_eq!(float_ints.index, Some(42));
    assert_eq!(float_ints.time, Some(1700000000000));

    assert!(serde_json::from_value::<IndiChartCandle>(json!({ "index": 2.5 })).is_err());

    let err_state: IndicatorState = serde_json::from_value(json!({
        "enabled": false,
        "scriptError": {
            "startLine": 1.0, "startColumn": 2.0, "endLine": 3.0, "endColumn": 4.0,
            "scriptStack": [{ "functionName": "f", "line": 5.0, "column": 6.0 }]
        }
    }))
    .unwrap();
    let IndicatorState::Disabled {
        script_error: Some(err),
        ..
    } = err_state
    else {
        panic!("expected Disabled with script_error");
    };
    assert_eq!(
        (
            err.start_line,
            err.start_column,
            err.end_line,
            err.end_column
        ),
        (Some(1), Some(2), Some(3), Some(4))
    );
    assert_eq!(
        (err.script_stack[0].line, err.script_stack[0].column),
        (Some(5), Some(6))
    );
}
