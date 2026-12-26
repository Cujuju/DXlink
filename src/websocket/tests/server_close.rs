//! Delivery and cleanup when the server ends a channel, and hostile SETUP values.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, json};

use crate::core::{ChannelState, ConnectionState, DXLinkClient};
use crate::websocket::WireMessage;

use super::{Harness, empty_msg, opened_msg, setup_msg};

fn data_msg(channel: u64, n: u64) -> WireMessage {
    WireMessage::new(
        "CHANNEL_DATA",
        channel,
        Map::from_iter([("payload".to_owned(), json!(n))]),
    )
}

#[test]
fn data_received_before_a_server_close_is_delivered_when_dispatch_is_busy() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    let ch = h.open_ch("RPC", false);
    conn.fire_message(opened_msg(ch.id()));

    let log = Arc::new(Mutex::new(Vec::new()));
    let (messages, states) = (Arc::clone(&log), Arc::clone(&log));
    let (busy_conn, id) = (Arc::clone(&conn), ch.id());
    ch.add_message_listener(Box::new(move |msg| {
        messages
            .lock()
            .unwrap()
            .push(msg.payload["payload"].to_string());
        if msg.payload["payload"] == json!(1) {
            // Frames that arrive while this listener is still running.
            busy_conn.fire_message(data_msg(id, 2));
            busy_conn.fire_message(empty_msg("CHANNEL_CLOSED", id));
        }
    }));
    ch.add_state_change_listener(Box::new(move |new, _| {
        states.lock().unwrap().push(format!("{new:?}"));
    }));

    conn.fire_message(data_msg(ch.id(), 1));
    assert_eq!(*log.lock().unwrap(), ["1", "2", "Closed"]);
    assert_eq!(ch.state(), ChannelState::Closed);
}

#[test]
fn local_close_suppresses_data_queued_before_a_server_close() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://test/dxlink");
    let ch = h.open_ch("RPC", false);
    conn.fire_message(opened_msg(ch.id()));

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (seen_by_listener, busy_conn, busy_ch) =
        (Arc::clone(&seen), Arc::clone(&conn), Arc::clone(&ch));
    ch.add_message_listener(Box::new(move |msg| {
        seen_by_listener
            .lock()
            .unwrap()
            .push(msg.payload["payload"].clone());
        busy_conn.fire_message(data_msg(busy_ch.id(), 2));
        busy_conn.fire_message(empty_msg("CHANNEL_CLOSED", busy_ch.id()));
        busy_ch.close();
    }));

    conn.fire_message(data_msg(ch.id(), 1));
    assert_eq!(*seen.lock().unwrap(), [json!(1)]);
}

#[test]
fn channel_ended_by_the_server_releases_its_listeners() {
    for close_locally_first in [false, true] {
        let h = Harness::new();
        let conn = h.complete_handshake("wss://test/dxlink");
        let ch = h.open_ch("RPC", false);
        conn.fire_message(opened_msg(ch.id()));
        let held = Arc::new(());
        let in_listener = Arc::clone(&held);
        ch.add_error_listener(Box::new(move |_| {
            let _ = &in_listener;
        }));

        if close_locally_first {
            ch.close();
        }
        conn.fire_message(empty_msg("CHANNEL_CLOSED", ch.id()));
        assert_eq!(Arc::strong_count(&held), 1);
        assert_eq!(ch.state(), ChannelState::Closed);
    }
}

#[test]
fn unusable_server_keepalive_timeouts_fall_back_to_the_default() {
    for timeout in [1e300, -1.0, 0.0] {
        let h = Harness::new();
        h.client.connect("wss://test/dxlink");
        let conn = h.connector();
        conn.fire_open();
        conn.fire_message(setup_msg("0.1-server", Some(timeout)));
        assert_eq!(h.client.connection_state(), ConnectionState::Connected);

        h.take_errors();
        h.scheduler.advance(Duration::from_secs(9));
        assert!(h.take_errors().is_empty(), "timeout {timeout}");
    }
}
