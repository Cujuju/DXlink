use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

use crate::core::testing::{MockChannel, MockClient};
use crate::core::{ChannelMessage, ChannelNotReady, ChannelState, DXLinkChannel};

use super::{
    DXLinkIndiChart, IndiChartAcceptConfig, IndiChartCandleSnapshot, IndiChartConfig,
    IndiChartDataFormat, IndiChartIndicator, IndiChartIndicatorsSnapshot, IndiChartSubscription,
    IndiChartUpdate, IndicatorParameterValue, IndicatorState, IndicatorsParameters,
};

fn msg(message_type: &str, payload: Value) -> ChannelMessage {
    ChannelMessage::new(
        message_type,
        payload.as_object().cloned().unwrap_or_else(Map::new),
    )
}

fn open_chart() -> (MockClient, DXLinkIndiChart, Arc<MockChannel>) {
    let client = MockClient::new();
    let indicators = BTreeMap::from([(
        "sma".to_owned(),
        IndiChartIndicator {
            lang: "dxscript".to_owned(),
            content: "plot(sma(close, 14))".to_owned(),
        },
    )]);
    let chart = DXLinkIndiChart::new(&client, indicators);
    let ch = client.channels()[0].clone();
    (client, chart, ch)
}

fn sample_params(length: f64) -> IndicatorsParameters {
    BTreeMap::from([(
        "sma".to_owned(),
        BTreeMap::from([
            ("length".to_owned(), IndicatorParameterValue::Number(length)),
            (
                "source".to_owned(),
                IndicatorParameterValue::String("close".to_owned()),
            ),
            ("enabled".to_owned(), IndicatorParameterValue::Bool(true)),
        ]),
    )])
}

#[test]
fn opens_indichart_channel_with_indicators_and_basic_accessors() {
    let (_client, chart, ch) = open_chart();
    assert_eq!(chart.id(), ch.id());
    assert_eq!(chart.channel().id(), ch.id());
    assert_eq!(chart.state(), ChannelState::Requested);
    assert_eq!(ch.service(), "INDICHART");
    assert_eq!(
        Value::Object(ch.parameters().clone()),
        json!({ "indicators": { "sma": { "lang": "dxscript", "content": "plot(sma(close, 14))" } } })
    );
}

#[test]
fn nothing_sent_while_not_open_and_open_resends_subscription_then_setup() {
    let (_client, chart, ch) = open_chart();

    ch.set_state(ChannelState::Opened);
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Requested);
    chart.setup(IndiChartAcceptConfig {
        accept_aggregation_period: Some(0.5),
        accept_data_format: Some(IndiChartDataFormat::Full),
        accept_candle_fields: Some(vec!["open".into(), "close".into()]),
    });
    chart.set_subscription(
        IndiChartSubscription {
            symbol: "AAPL{=1d}".into(),
            from_time: Some(1700000000000),
        },
        Some(sample_params(14.0)),
    );
    assert!(ch.sent_messages().is_empty());

    let expected = vec![
        msg(
            "INDICHART_SUBSCRIPTION",
            json!({
                "subscription": { "symbol": "AAPL{=1d}", "fromTime": 1700000000000_i64 },
                "indicatorsParameters": { "sma": { "enabled": true, "length": 14.0, "source": "close" } }
            }),
        ),
        msg(
            "INDICHART_SETUP",
            json!({
                "acceptAggregationPeriod": 0.5, "acceptDataFormat": "FULL", "acceptCandleFields": ["open", "close"]
            }),
        ),
    ];

    ch.set_state(ChannelState::Opened);
    assert_eq!(ch.take_sent_messages(), expected);

    ch.set_state(ChannelState::Requested);
    ch.set_state(ChannelState::Opened);
    assert_eq!(ch.take_sent_messages(), expected);
}

#[test]
fn outbound_frames_when_open_and_update_parameters_with_and_without_subscription() {
    let (_client, chart, ch) = open_chart();
    ch.set_state(ChannelState::Opened);

    chart.update_indicators_parameters(sample_params(20.0));
    assert!(ch.sent_messages().is_empty());

    chart.set_subscription(
        IndiChartSubscription {
            symbol: "SPY{=5m}".into(),
            from_time: None,
        },
        None,
    );
    assert_eq!(
        ch.take_sent_messages(),
        vec![msg(
            "INDICHART_SUBSCRIPTION",
            json!({ "subscription": { "symbol": "SPY{=5m}" } })
        )]
    );

    chart.update_indicators_parameters(sample_params(50.0));
    assert_eq!(
        ch.take_sent_messages(),
        vec![msg(
            "INDICHART_SUBSCRIPTION",
            json!({
                "subscription": { "symbol": "SPY{=5m}" },
                "indicatorsParameters": { "sma": { "enabled": true, "length": 50.0, "source": "close" } }
            })
        )]
    );

    assert_eq!(chart.remove_indicators(vec!["sma".into()]), Ok(()));
    assert_eq!(
        ch.take_sent_messages(),
        vec![msg(
            "INDICHART_REMOVE_INDICATORS",
            json!({ "indicators": ["sma"] })
        )]
    );
}

#[test]
fn remove_indicators_returns_err_when_not_open_or_closed() {
    let (_client, chart, ch) = open_chart();
    assert_eq!(
        chart.remove_indicators(vec!["sma".into()]),
        Err(ChannelNotReady)
    );
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Opened);
    chart.close();
    assert_eq!(
        chart.remove_indicators(vec!["sma".into()]),
        Err(ChannelNotReady)
    );
    assert!(ch.sent_messages().is_empty());
}

#[test]
fn every_inbound_kind_delivers_and_handles_missing_flags() {
    let (_client, chart, ch) = open_chart();
    ch.set_state(ChannelState::Opened);

    let configs = Arc::new(Mutex::new(Vec::<IndiChartConfig>::new()));
    let c = Arc::clone(&configs);
    chart.add_config_change_listener(Box::new(move |v| c.lock().unwrap().push(v.clone())));

    let ind_events = Arc::new(Mutex::new(Vec::<BTreeMap<String, IndicatorState>>::new()));
    let c = Arc::clone(&ind_events);
    chart.add_indicators_listener(Box::new(move |v| c.lock().unwrap().push(v.clone())));

    let updates = Arc::new(Mutex::new(Vec::<IndiChartUpdate>::new()));
    let c = Arc::clone(&updates);
    chart.add_update_listener(Box::new(move |v| c.lock().unwrap().push(v.clone())));

    let candle_snaps = Arc::new(Mutex::new(Vec::<IndiChartCandleSnapshot>::new()));
    let c = Arc::clone(&candle_snaps);
    chart.add_candle_snapshot_listener(Box::new(move |v| c.lock().unwrap().push(v.clone())));

    let ind_snaps = Arc::new(Mutex::new(Vec::<IndiChartIndicatorsSnapshot>::new()));
    let c = Arc::clone(&ind_snaps);
    chart.add_indicators_snapshot_listener(Box::new(move |v| c.lock().unwrap().push(v.clone())));

    ch.push_message(msg(
        "INDICHART_CONFIG",
        json!({ "aggregationPeriod": 1.0, "dataFormat": "FULL", "candleFields": ["open", "close"] }),
    ));
    assert_eq!(chart.config().unwrap().aggregation_period, Some(1.0));
    assert_eq!(configs.lock().unwrap().len(), 1);

    ch.push_message(msg(
        "INDICHART_INDICATORS",
        json!({ "indicators": { "sma": { "enabled": true, "inParameters": [], "outParameters": [] } } }),
    ));
    assert!(matches!(
        chart.indicators().unwrap().get("sma"),
        Some(IndicatorState::Enabled { .. })
    ));
    assert_eq!(ind_events.lock().unwrap().len(), 1);

    ch.push_message(msg(
        "INDICHART_UPDATE",
        json!({
            "candles": [{ "eventSymbol": "AAPL{=1d}", "index": 1, "time": 100, "close": 190.5 }],
            "indicators": { "sma": { "output": { "main": [189.0, null] } } }
        }),
    ));
    let u = &updates.lock().unwrap()[0];
    assert!(!u.pending);
    assert_eq!(u.candles[0].close, Some(190.5));

    ch.push_message(msg(
        "INDICHART_CANDLE_SNAPSHOT",
        json!({ "candles": [{ "eventSymbol": "AAPL{=1d}", "index": 2, "time": 200 }] }),
    ));
    let cs = &candle_snaps.lock().unwrap()[0];
    assert!(!cs.reset && !cs.pending && cs.candles[0].index == Some(2));

    ch.push_message(msg(
        "INDICHART_INDICATORS_SNAPSHOT",
        json!({ "indicators": { "sma": { "output": { "main": ["NaN", 1.25] } } } }),
    ));
    let is = &ind_snaps.lock().unwrap()[0];
    assert!(!is.pending);
    let series = &is.indicators["sma"].output.as_ref().unwrap()["main"];
    assert!(series[0].unwrap().is_nan());
    assert_eq!(series[1], Some(1.25));
}

#[test]
fn malformed_message_skipped_and_next_delivered() {
    let (_client, chart, ch) = open_chart();
    ch.set_state(ChannelState::Opened);

    let counts = Arc::new(Mutex::new(Vec::<usize>::new()));
    let counts_c = Arc::clone(&counts);
    chart.add_candle_snapshot_listener(Box::new(move |snap| {
        counts_c.lock().unwrap().push(snap.candles.len());
    }));

    // Wrong type for candle `index` (non-integral float) fails parsing and is skipped.
    ch.push_message(msg(
        "INDICHART_CANDLE_SNAPSHOT",
        json!({ "candles": [{ "index": 1.5, "time": 100 }] }),
    ));
    ch.push_message(msg("INDICHART_UNKNOWN", json!({})));
    ch.push_message(msg(
        "INDICHART_CANDLE_SNAPSHOT",
        json!({
            "candles": [{ "eventSymbol": "AAPL{=1d}", "index": 3, "time": 300 }],
            "reset": true,
            "pending": true
        }),
    ));
    assert_eq!(*counts.lock().unwrap(), vec![1]);
}

#[test]
fn close_drops_listeners_and_drop_last_handle_closes_channel() {
    let (_client, chart, ch) = open_chart();

    let guard_arc = Arc::new(());
    let weak_update = Arc::downgrade(&guard_arc);
    chart.add_update_listener(Box::new(move |_| {
        let _keep = &guard_arc;
    }));

    let states = Arc::new(Mutex::new(Vec::<(ChannelState, ChannelState)>::new()));
    let states_c = Arc::clone(&states);
    chart.add_state_change_listener(Box::new(move |new, prev| {
        states_c.lock().unwrap().push((new, prev));
    }));

    let clone = chart.clone();
    ch.set_state(ChannelState::Opened);
    drop(clone);
    assert_eq!(ch.state(), ChannelState::Opened);

    drop(chart);
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(weak_update.upgrade().is_none());
    assert_eq!(
        *states.lock().unwrap(),
        vec![
            (ChannelState::Opened, ChannelState::Requested),
            (ChannelState::Closed, ChannelState::Opened),
        ]
    );
}

#[test]
fn channel_opened_before_listeners_are_attached_is_noticed() {
    let client = MockClient::new();
    client.open_channels_while_attaching();
    let chart = DXLinkIndiChart::new(&client, BTreeMap::new());
    chart.setup(IndiChartAcceptConfig {
        accept_data_format: Some(IndiChartDataFormat::Full),
        ..Default::default()
    });

    let ch = client.channels().remove(0);
    assert_eq!(chart.state(), ChannelState::Opened);
    assert_eq!(ch.sent_messages().len(), 1);
}

#[test]
fn server_close_drops_listeners_that_hold_the_last_handle() {
    let (_client, chart, ch) = open_chart();
    ch.set_state(ChannelState::Opened);
    let h = || chart.clone();
    let (c1, c2, c3, c4, c5, c6) = (h(), h(), h(), h(), h(), h());
    chart.add_config_change_listener(Box::new(move |_| drop(c1.config())));
    chart.add_indicators_listener(Box::new(move |_| drop(c2.config())));
    chart.add_update_listener(Box::new(move |_| drop(c3.config())));
    chart.add_candle_snapshot_listener(Box::new(move |_| drop(c4.config())));
    chart.add_indicators_snapshot_listener(Box::new(move |_| drop(c5.config())));
    chart.add_state_change_listener(Box::new(move |_, _| drop(c6.config())));
    drop(chart);

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        ch.set_state(ChannelState::Closed);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("server close must not deadlock");
}

#[test]
fn accessors_return_none_until_set_and_return_stored_subscription() {
    let (_client, chart, ch) = open_chart();
    assert_eq!(chart.config(), None);
    assert_eq!(chart.indicators(), None);
    assert_eq!(chart.subscription(), None);

    let sub = IndiChartSubscription {
        symbol: "AAPL{=1d}".to_owned(),
        from_time: Some(1000),
    };
    chart.set_subscription(sub.clone(), None);
    assert_eq!(chart.subscription(), Some((sub.clone(), None)));

    let params = sample_params(21.0);
    chart.update_indicators_parameters(params.clone());
    assert_eq!(chart.subscription(), Some((sub, Some(params))));

    ch.set_state(ChannelState::Opened);
    ch.push_message(msg("INDICHART_CONFIG", json!({ "aggregationPeriod": 0.5 })));
    assert_eq!(chart.config().unwrap().aggregation_period, Some(0.5));

    ch.push_message(msg(
        "INDICHART_INDICATORS",
        json!({ "indicators": { "sma": { "enabled": true } } }),
    ));
    assert!(chart.indicators().unwrap().contains_key("sma"));
}

#[test]
fn data_received_before_a_server_close_is_delivered_when_dispatch_is_busy() {
    let (_client, chart, ch) = open_chart();
    ch.set_state(ChannelState::Opened);
    let log = Arc::new(Mutex::new(Vec::new()));
    let (configs, updates, states) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    chart.add_config_change_listener(Box::new(move |_| configs.lock().unwrap().push("config")));
    chart.add_update_listener(Box::new(move |_| updates.lock().unwrap().push("update")));
    chart.add_state_change_listener(Box::new(move |_, _| states.lock().unwrap().push("state")));

    let server = Arc::clone(&ch);
    ch.on_next_send(Box::new(move || {
        server.push_message(msg("INDICHART_CONFIG", json!({ "aggregationPeriod": 1 })));
        server.push_message(msg("INDICHART_UPDATE", json!({ "candles": [] })));
        server.set_state(ChannelState::Closed);
    }));
    chart.setup(IndiChartAcceptConfig::default());

    assert_eq!(*log.lock().unwrap(), ["config", "update", "state"]);
}
