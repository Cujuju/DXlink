//! Channel lifecycle, reentrancy, stop-connecting, synchronous callbacks, and drop ownership tests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, json};

use crate::core::{
    AuthState, ChannelMessage, ChannelNotReady, ChannelState, ConnectionState, DXLinkClient,
    DXLinkError, ErrorType, SendErrorFailure,
};
use crate::websocket::WebSocketConnector;

use super::{FakeConnector, Harness, auth_state_msg, empty_msg, error_msg, opened_msg, setup_msg};

fn channel_requests(conn: &FakeConnector) -> Vec<u64> {
    conn.take_sent()
        .into_iter()
        .filter(|m| m.message_type == "CHANNEL_REQUEST")
        .map(|m| m.channel)
        .collect()
}

#[test]
fn channel_ids_are_odd_never_reused_and_deferred_requests_sent_in_id_order() {
    let h = Harness::new();
    let (ch1, ch3, ch5) = (
        h.open_ch("FEED", true),
        h.open_ch("DOM", true),
        h.open_ch("RPC", true),
    );
    assert_eq!((ch1.id(), ch3.id(), ch5.id()), (1, 3, 5));

    ch3.close();
    assert_eq!(ch3.state(), ChannelState::Closed);

    let conn = h.complete_handshake("wss://example.test/dxlink");
    assert_eq!(channel_requests(&conn), vec![1, 5]);

    let ch7 = h.open_ch("FEED", true);
    assert_eq!(ch7.id(), 7);
    assert_eq!(channel_requests(&conn), vec![7]);
}

#[test]
fn channels_with_and_without_reconnect_across_drop() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch_reconn = h.open_ch("FEED", true);
    let ch_once = h.open_ch("RPC", false);

    let once_errors = Arc::new(Mutex::new(Vec::new()));
    let oe = Arc::clone(&once_errors);
    ch_once.add_error_listener(Box::new(move |e| oe.lock().unwrap().push(e.clone())));

    conn.fire_message(opened_msg(ch_reconn.id()));
    conn.fire_message(opened_msg(ch_once.id()));

    conn.fire_close("boom", true, Some(1006));
    assert_eq!(ch_reconn.state(), ChannelState::Requested);
    assert_eq!(ch_once.state(), ChannelState::Closed);
    assert_eq!(
        once_errors.lock().unwrap()[0].error_type,
        ErrorType::ConnectionLost
    );

    conn.take_sent();
    h.scheduler.advance(Duration::from_secs(2));
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    conn.fire_message(auth_state_msg("AUTHORIZED"));

    assert_eq!(channel_requests(&conn), vec![ch_reconn.id()]);
}

#[test]
fn final_error_delivered_to_channels_and_updates_channel_states() {
    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(0));
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch_reconn = h.open_ch("FEED", true);
    let ch_once = h.open_ch("RPC", false);
    conn.fire_message(opened_msg(ch_reconn.id()));
    conn.fire_message(opened_msg(ch_once.id()));

    let reconn_errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let re = Arc::clone(&reconn_errs);
    ch_reconn.add_error_listener(Box::new(move |e| re.lock().unwrap().push(e.clone())));

    let once_errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let oe = Arc::clone(&once_errs);
    ch_once.add_error_listener(Box::new(move |e| oe.lock().unwrap().push(e.clone())));

    conn.fire_close("boom", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    assert_eq!(ch_reconn.state(), ChannelState::Requested);
    assert_eq!(ch_once.state(), ChannelState::Closed);
    assert!(reconn_errs.lock().unwrap()[0].is_final);
    assert!(once_errs.lock().unwrap()[0].is_final);
}

#[test]
fn listener_calling_connect_during_stop_connecting_halts_channel_error_and_close() {
    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(0));
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch_once = h.open_ch("RPC", false);
    conn.fire_message(opened_msg(ch_once.id()));

    let ch_errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let ce = Arc::clone(&ch_errs);
    ch_once.add_error_listener(Box::new(move |e| ce.lock().unwrap().push(e.clone())));

    let client_clone = h.client.clone();
    h.client.add_error_listener(Box::new(move |err| {
        if err.is_final {
            client_clone.connect("wss://backup.test/dxlink");
        }
    }));

    conn.fire_close("down", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    assert_eq!(h.connector().url(), "wss://backup.test/dxlink");
    assert!(ch_errs.lock().unwrap().is_empty());
    assert_eq!(ch_once.state(), ChannelState::Opened);
}

#[test]
fn close_sends_channel_cancel_once_and_server_channel_closed_sends_none() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch1 = h.open_ch("FEED", true);
    let ch2 = h.open_ch("FEED", true);
    conn.fire_message(opened_msg(ch1.id()));
    conn.fire_message(opened_msg(ch2.id()));
    conn.take_sent();

    ch1.close();
    ch1.close();
    let sent = conn.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "CHANNEL_CANCEL");
    assert_eq!(sent[0].channel, ch1.id());

    let ch2_states = Arc::new(Mutex::new(Vec::new()));
    let cs = Arc::clone(&ch2_states);
    ch2.add_state_change_listener(Box::new(move |n, p| cs.lock().unwrap().push((n, p))));
    conn.fire_message(empty_msg("CHANNEL_CLOSED", ch2.id()));
    assert_eq!(ch2.state(), ChannelState::Closed);
    assert_eq!(
        *ch2_states.lock().unwrap(),
        vec![(ChannelState::Closed, ChannelState::Opened)]
    );
    assert!(conn.take_sent().is_empty());
}

#[test]
fn error_listeners_survive_close_and_no_payload_after_close_returns() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch = h.open_ch("FEED", true);
    conn.fire_message(opened_msg(ch.id()));

    let received = Arc::new(Mutex::new(Vec::<String>::new()));
    let (r1, r2, ch_clone) = (
        Arc::clone(&received),
        Arc::clone(&received),
        Arc::clone(&ch),
    );
    ch.add_message_listener(Box::new(move |m| {
        r1.lock().unwrap().push(format!("l1:{}", m.message_type));
        ch_clone.close();
    }));
    ch.add_message_listener(Box::new(move |m| {
        r2.lock().unwrap().push(format!("l2:{}", m.message_type));
    }));

    let ch_errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let ce = Arc::clone(&ch_errs);
    ch.add_error_listener(Box::new(move |e| ce.lock().unwrap().push(e.clone())));

    conn.fire_message(empty_msg("FEED_DATA", ch.id()));
    assert_eq!(*received.lock().unwrap(), vec!["l1:FEED_DATA"]);
    assert_eq!(ch.state(), ChannelState::Closed);

    conn.fire_message(empty_msg("FEED_DATA", ch.id()));
    assert_eq!(received.lock().unwrap().len(), 1);

    conn.fire_message(error_msg(ch.id(), "INVALID_MESSAGE", "late error"));
    let errs = ch_errs.lock().unwrap();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::InvalidMessage);
    assert_eq!(errs[0].message, "late error");
}

#[test]
fn send_and_send_error_on_non_open_channel_fail() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch = h.open_ch("FEED", true);
    assert_eq!(ch.state(), ChannelState::Requested);

    assert_eq!(
        ch.send(ChannelMessage::new("FEED_SETUP", Map::new())),
        Err(ChannelNotReady)
    );
    assert_eq!(
        ch.send_error(ErrorType::BadAction, "nope"),
        Err(SendErrorFailure::NotReady)
    );
    assert_eq!(
        ch.send_error(ErrorType::ConnectionLost, "client only"),
        Err(SendErrorFailure::ClientSideErrorType(
            ErrorType::ConnectionLost
        ))
    );

    conn.fire_message(opened_msg(ch.id()));
    conn.take_sent();
    assert!(
        ch.send(ChannelMessage::new("FEED_SETUP", Map::new()))
            .is_ok()
    );
    assert!(ch.send_error(ErrorType::BadAction, "bad").is_ok());
    let sent = conn.take_sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].message_type, "FEED_SETUP");
    assert_eq!(sent[1].message_type, "ERROR");
    assert_eq!(sent[1].payload.get("error"), Some(&json!("BAD_ACTION")));
}

#[test]
fn dropping_all_handles_including_channels_stops_connector() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let ch = h.open_ch("FEED", true);
    let client_clone = h.client.clone();

    drop(h.client);
    assert_eq!(conn.stops(), 0);
    drop(client_clone);
    assert_eq!(conn.stops(), 0);
    drop(ch);
    assert_eq!(conn.stops(), 1);
}

#[test]
fn connect_from_inside_state_listener_and_synchronous_connector_callbacks() {
    let h = Harness::new();
    let _conn1 = h.complete_handshake("wss://first.test/dxlink");
    let client_clone = h.client.clone();
    let switched = Arc::new(Mutex::new(false));
    let sw = Arc::clone(&switched);
    h.client
        .add_connection_state_change_listener(Box::new(move |new, _| {
            if new == ConnectionState::NotConnected {
                let mut flag = sw.lock().unwrap();
                if !*flag {
                    *flag = true;
                    client_clone.connect("wss://second.test/dxlink");
                }
            }
        }));

    h.client.disconnect();
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    assert_eq!(h.connector().url(), "wss://second.test/dxlink");
    assert_eq!(h.connector().starts(), 1);

    let sync_conn = FakeConnector::new("wss://sync.test/dxlink");
    sync_conn.set_on_start(Box::new(|c| {
        c.fire_open();
        Ok(())
    }));
    sync_conn.set_on_send(Box::new(|c, msg| {
        if msg.message_type == "SETUP" {
            c.fire_message(setup_msg("0.1-sync", Some(60.0)));
            c.fire_message(auth_state_msg("AUTHORIZED"));
        }
    }));

    let c_factory = Arc::clone(&sync_conn);
    let h2 = Harness::with_config(|cfg| {
        cfg.connector_factory =
            Arc::new(move |_| Arc::clone(&c_factory) as Arc<dyn WebSocketConnector>);
    });
    h2.client.connect("wss://sync.test/dxlink");
    assert_eq!(h2.client.connection_state(), ConnectionState::Connected);
    assert_eq!(h2.client.auth_state(), AuthState::Authorized);
}
