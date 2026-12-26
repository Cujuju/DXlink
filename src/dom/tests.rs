use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

use crate::core::testing::{MockChannel, MockClient};
use crate::core::{ChannelMessage, ChannelState, DXLinkChannel, LogLevel};

use super::{
    DXLinkDepthOfMarket, DomAcceptConfig, DomConfig, DomDataFormat, DomOptions, DomOrder,
    DomParameters,
};

fn msg(message_type: &str, payload: Value) -> ChannelMessage {
    ChannelMessage::new(
        message_type,
        payload.as_object().cloned().unwrap_or_else(Map::new),
    )
}

fn open_default_dom() -> (MockClient, DXLinkDepthOfMarket, Arc<MockChannel>) {
    let client = MockClient::new();
    let dom = DXLinkDepthOfMarket::new(
        &client,
        DomParameters {
            symbol: "AAPL".to_owned(),
            sources: vec!["ntv".to_owned()],
        },
        DomOptions::default(),
    );
    let ch = client.channels()[0].clone();
    (client, dom, ch)
}

#[test]
fn opens_dom_channel_with_parameters_and_optional_space_feed() {
    let client = MockClient::new();
    let dom = DXLinkDepthOfMarket::new(
        &client,
        DomParameters {
            symbol: "AAPL".to_owned(),
            sources: vec!["ntv".to_owned(), "agg".to_owned()],
        },
        DomOptions {
            space: Some("prod".to_owned()),
            feed: Some("delayed".to_owned()),
            log_level: LogLevel::Debug,
        },
    );
    let ch = client.channels()[0].clone();
    assert_eq!(dom.id(), ch.id());
    assert_eq!(dom.channel().id(), ch.id());
    assert_eq!(dom.state(), ChannelState::Requested);
    assert_eq!(ch.service(), "DOM");
    assert_eq!(
        Value::Object(ch.parameters().clone()),
        json!({ "symbol": "AAPL", "sources": ["ntv", "agg"], "space": "prod", "feed": "delayed" })
    );
}

#[test]
fn sends_dom_setup_on_every_open_and_reopen_even_when_empty() {
    let (_client, dom, ch) = open_default_dom();
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Opened);
    assert_eq!(ch.take_sent_messages(), vec![msg("DOM_SETUP", json!({}))]);

    let expected_setup = msg(
        "DOM_SETUP",
        json!({
            "acceptAggregationPeriod": 0.25,
            "acceptDepthLimit": 10,
            "acceptDataFormat": "FULL",
            "acceptOrderFields": ["price", "size"]
        }),
    );
    dom.configure(DomAcceptConfig {
        accept_aggregation_period: Some(0.25),
        accept_depth_limit: Some(10),
        accept_data_format: Some(DomDataFormat::Full),
        accept_order_fields: Some(vec!["price".to_owned(), "size".to_owned()]),
    });
    assert_eq!(ch.take_sent_messages(), vec![expected_setup.clone()]);

    ch.set_state(ChannelState::Requested);
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Opened);
    assert_eq!(ch.take_sent_messages(), vec![expected_setup]);
}

#[test]
fn nothing_sent_while_not_open() {
    let (_client, dom, ch) = open_default_dom();
    dom.configure(DomAcceptConfig {
        accept_depth_limit: Some(5),
        ..Default::default()
    });
    assert!(ch.sent_messages().is_empty());

    ch.set_state(ChannelState::Closed);
    dom.configure(DomAcceptConfig {
        accept_depth_limit: Some(20),
        ..Default::default()
    });
    assert!(ch.sent_messages().is_empty());
}

#[test]
fn config_merge_preserves_absent_fields_and_notifies_listeners() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);

    let received = Arc::new(Mutex::new(Vec::<DomConfig>::new()));
    let received_c = Arc::clone(&received);
    let id = dom.add_config_change_listener(Box::new(move |cfg| {
        received_c.lock().unwrap().push(cfg.clone());
    }));

    ch.push_message(msg(
        "DOM_CONFIG",
        json!({
            "aggregationPeriod": 0.5,
            "depthLimit": 10,
            "dataFormat": "FULL",
            "orderFields": ["price", "size", "exchange"]
        }),
    ));
    ch.push_message(msg("DOM_CONFIG", json!({ "depthLimit": 25 })));

    let first = DomConfig {
        aggregation_period: Some(0.5),
        depth_limit: Some(10),
        data_format: DomDataFormat::Full,
        order_fields: vec!["price".into(), "size".into(), "exchange".into()],
    };
    let second = DomConfig {
        depth_limit: Some(25),
        ..first.clone()
    };

    assert_eq!(dom.config(), second);
    assert_eq!(*received.lock().unwrap(), vec![first, second]);

    dom.remove_config_change_listener(id);
    ch.push_message(msg("DOM_CONFIG", json!({ "aggregationPeriod": 1.0 })));
    assert_eq!(received.lock().unwrap().len(), 2);
    assert_eq!(dom.config().aggregation_period, Some(1.0));
}

#[test]
fn snapshot_listener_receives_values_and_extra_fields() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);

    let snapshots = Arc::new(Mutex::new(Vec::<(i64, Vec<DomOrder>, Vec<DomOrder>)>::new()));
    let snap_c = Arc::clone(&snapshots);
    let id = dom.add_snapshot_listener(Box::new(move |time, bids, asks| {
        snap_c
            .lock()
            .unwrap()
            .push((time, bids.to_vec(), asks.to_vec()));
    }));

    ch.push_message(msg(
        "DOM_SNAPSHOT",
        json!({
            "time": 1700000000123_i64,
            "bids": [{ "price": 185.5, "size": 200, "exchange": "Q" }],
            "asks": [{ "price": 185.75, "size": "NaN" }]
        }),
    ));

    {
        let guard = snapshots.lock().unwrap();
        assert_eq!(guard.len(), 1);
        assert_eq!(guard[0].0, 1700000000123_i64);
        assert_eq!(guard[0].1[0].price, Some(185.5));
        assert_eq!(guard[0].1[0].size, Some(200.0));
        assert_eq!(
            guard[0].1[0].extra.get("exchange"),
            Some(&Value::String("Q".to_owned()))
        );
        assert_eq!(guard[0].2[0].price, Some(185.75));
        assert!(guard[0].2[0].size.unwrap().is_nan());
    }

    dom.remove_snapshot_listener(id);
    ch.push_message(msg(
        "DOM_SNAPSHOT",
        json!({ "time": 2, "bids": [], "asks": [] }),
    ));
    assert_eq!(snapshots.lock().unwrap().len(), 1);
}

#[test]
fn malformed_message_skipped_and_next_delivered() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);

    let times = Arc::new(Mutex::new(Vec::<i64>::new()));
    let times_c = Arc::clone(&times);
    dom.add_snapshot_listener(Box::new(move |time, _, _| {
        times_c.lock().unwrap().push(time);
    }));

    ch.push_message(msg("DOM_SNAPSHOT", json!({ "bids": [] })));
    ch.push_message(msg("DOM_CONFIG", json!({ "depthLimit": "bad" })));
    ch.push_message(msg("UNKNOWN_TYPE", json!({ "foo": "bar" })));
    ch.push_message(msg(
        "DOM_SNAPSHOT",
        json!({ "time": 42, "bids": [], "asks": [] }),
    ));

    assert_eq!(*times.lock().unwrap(), vec![42]);
}

#[test]
fn close_drops_listeners_and_drop_last_handle_closes_channel() {
    let (_client, dom, ch) = open_default_dom();
    let states = Arc::new(Mutex::new(Vec::new()));
    let states_c = Arc::clone(&states);
    dom.add_state_change_listener(Box::new(move |n, p| states_c.lock().unwrap().push((n, p))));

    let dom_clone = dom.clone();
    ch.set_state(ChannelState::Opened);
    drop(dom_clone);
    assert_eq!(ch.state(), ChannelState::Opened);

    drop(dom);
    assert_eq!(ch.state(), ChannelState::Closed);
    assert_eq!(
        *states.lock().unwrap(),
        vec![
            (ChannelState::Opened, ChannelState::Requested),
            (ChannelState::Closed, ChannelState::Opened),
        ]
    );
}

#[test]
fn server_close_drops_service_listeners() {
    let (_client, dom, ch) = open_default_dom();
    let (snap_flag, state_flag) = (Arc::new(()), Arc::new(()));
    let (weak_snap, weak_state) = (Arc::downgrade(&snap_flag), Arc::downgrade(&state_flag));
    dom.add_snapshot_listener(Box::new(move |_, _, _| {
        let _keep = &snap_flag;
    }));
    dom.add_state_change_listener(Box::new(move |_, _| {
        let _keep = &state_flag;
    }));

    ch.set_state(ChannelState::Closed);
    assert!(weak_snap.upgrade().is_none() && weak_state.upgrade().is_none());
}

#[test]
fn channel_opened_before_listeners_are_attached_is_noticed() {
    let client = MockClient::new();
    client.open_channels_while_attaching();
    let dom = DXLinkDepthOfMarket::new(
        &client,
        DomParameters {
            symbol: "AAPL".to_owned(),
            sources: vec!["ntv".to_owned()],
        },
        DomOptions::default(),
    );
    let ch = client.channels().remove(0);
    assert_eq!(dom.state(), ChannelState::Opened);
    assert_eq!(ch.take_sent_messages(), vec![msg("DOM_SETUP", json!({}))]);

    dom.configure(DomAcceptConfig {
        accept_depth_limit: Some(5),
        ..Default::default()
    });
    assert_eq!(ch.sent_messages().len(), 1);
}

#[test]
fn server_close_drops_listeners_that_hold_the_last_handle() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);
    let (in_cfg, in_snap, in_state) = (dom.clone(), dom.clone(), dom.clone());
    dom.add_config_change_listener(Box::new(move |_| drop(in_cfg.config())));
    dom.add_snapshot_listener(Box::new(move |_, _, _| drop(in_snap.config())));
    dom.add_state_change_listener(Box::new(move |_, _| drop(in_state.config())));
    drop(dom);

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
fn order_accepts_missing_or_null_price_size_and_integral_float_integers() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);

    ch.push_message(msg("DOM_CONFIG", json!({ "depthLimit": 12.0 })));
    assert_eq!(dom.config().depth_limit, Some(12));

    let received = Arc::new(Mutex::new(Vec::<(i64, Vec<DomOrder>, Vec<DomOrder>)>::new()));
    let rec_c = Arc::clone(&received);
    dom.add_snapshot_listener(Box::new(move |t, b, a| {
        rec_c.lock().unwrap().push((t, b.to_vec(), a.to_vec()));
    }));

    ch.push_message(msg(
        "DOM_SNAPSHOT",
        json!({
            "time": 1700000000000.0,
            "bids": [{ "price": 100.0 }, { "size": null, "exchange": "N" }],
            "asks": [{}]
        }),
    ));

    let guard = received.lock().unwrap();
    assert_eq!(guard.len(), 1);
    assert_eq!(guard[0].0, 1700000000000);
    assert_eq!(
        (guard[0].1[0].price, guard[0].1[0].size),
        (Some(100.0), None)
    );
    assert_eq!((guard[0].1[1].price, guard[0].1[1].size), (None, None));
    assert_eq!((guard[0].2[0].price, guard[0].2[0].size), (None, None));
}

#[test]
fn data_received_before_a_server_close_is_delivered_when_dispatch_is_busy() {
    let (_client, dom, ch) = open_default_dom();
    ch.set_state(ChannelState::Opened);
    let log = Arc::new(Mutex::new(Vec::new()));
    let (configs, snapshots, states) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    dom.add_config_change_listener(Box::new(move |_| configs.lock().unwrap().push("config")));
    dom.add_snapshot_listener(Box::new(move |_, _, _| {
        snapshots.lock().unwrap().push("snapshot");
    }));
    dom.add_state_change_listener(Box::new(move |_, _| states.lock().unwrap().push("state")));

    let server = Arc::clone(&ch);
    ch.on_next_send(Box::new(move || {
        server.push_message(msg("DOM_CONFIG", json!({ "depthLimit": 5 })));
        server.push_message(msg(
            "DOM_SNAPSHOT",
            json!({ "time": 1, "bids": [], "asks": [] }),
        ));
        server.set_state(ChannelState::Closed);
    }));
    dom.configure(DomAcceptConfig::default());

    assert_eq!(*log.lock().unwrap(), ["config", "snapshot", "state"]);
}
