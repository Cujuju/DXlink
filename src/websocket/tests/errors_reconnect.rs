//! Auth errors, terminal errors, transport close rules, backoff, max attempts, and stale epochs.

use std::sync::Arc;
use std::time::Duration;

use crate::core::{AuthState, ConnectionState, DXLinkClient, ErrorType};
use crate::websocket::WebSocketConnector;
use crate::websocket::client::backoff::{base_reconnect_delay, jittered_reconnect_delay};

use super::{FakeConnector, Harness, auth_state_msg, error_msg, setup_msg};

#[test]
fn first_unauthorized_is_informational_and_later_unauthorized_is_terminal() {
    let h = Harness::new();
    h.client.set_auth_token("bad-tok");
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    h.take_auth_states();

    conn.fire_message(auth_state_msg("UNAUTHORIZED"));
    assert_eq!(h.client.auth_state(), AuthState::Unauthorized);
    assert_eq!(
        h.take_auth_states(),
        vec![(AuthState::Unauthorized, AuthState::Authorizing)]
    );

    // Earlier ERROR reason is preserved by a later UNAUTHORIZED.
    conn.fire_message(error_msg(0, "UNKNOWN", "Token expired"));
    h.take_errors();

    // Second UNAUTHORIZED: auth listener runs even though state is unchanged.
    conn.fire_message(auth_state_msg("UNAUTHORIZED"));
    assert_eq!(
        h.take_auth_states(),
        vec![(AuthState::Unauthorized, AuthState::Unauthorized)]
    );

    conn.fire_close("closed", false, Some(1000));
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    let errs = h.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::Unauthorized);
    assert_eq!(
        errs[0].message,
        "Authorization refused by the server: Token expired"
    );
    assert!(errs[0].is_final);

    // Token was forgotten: next connect does not send AUTH.
    h.client.connect("wss://example.test/dxlink");
    let conn2 = h.connector();
    conn2.fire_open();
    let sent = conn2.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "SETUP");
}

#[test]
fn terminal_errors_do_not_close_until_transport_closes() {
    // UNSUPPORTED_PROTOCOL is terminal.
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    conn.fire_message(error_msg(0, "UNSUPPORTED_PROTOCOL", "Bad proto"));
    assert_eq!(h.client.connection_state(), ConnectionState::Connected);
    assert_eq!(conn.stops(), 0);
    assert!(!h.take_errors()[0].is_final);
    conn.fire_close("", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    let errs = h.take_errors();
    assert_eq!(errs[0].error_type, ErrorType::UnsupportedProtocol);
    assert!(errs[0].is_final);

    // BAD_ACTION before SETUP is terminal; after SETUP is non-terminal.
    let h2 = Harness::new();
    h2.client.connect("wss://example.test/dxlink");
    let conn2 = h2.connector();
    conn2.fire_open();
    conn2.fire_message(error_msg(0, "BAD_ACTION", "Too early"));
    h2.take_errors();
    conn2.fire_close("", true, Some(1006));
    assert_eq!(h2.client.connection_state(), ConnectionState::NotConnected);
    assert_eq!(h2.take_errors()[0].error_type, ErrorType::BadAction);

    let h3 = Harness::new();
    let conn3 = h3.complete_handshake("wss://example.test/dxlink");
    conn3.fire_message(error_msg(0, "BAD_ACTION", "After setup"));
    h3.take_errors();
    conn3.fire_close("", false, Some(1000));
    assert_eq!(h3.client.connection_state(), ConnectionState::Connecting);

    // UNAUTHORIZED while not authorized is terminal.
    let h4 = Harness::new();
    h4.client.connect("wss://example.test/dxlink");
    let conn4 = h4.connector();
    conn4.fire_open();
    conn4.fire_message(error_msg(0, "UNAUTHORIZED", "Denied"));
    h4.take_errors();
    conn4.fire_close("", true, Some(1006));
    assert_eq!(h4.client.connection_state(), ConnectionState::NotConnected);
    let errs = h4.take_errors();
    assert_eq!(errs[0].error_type, ErrorType::Unauthorized);
    assert!(errs[0].is_final);
}

#[test]
fn clean_close_established_vs_not_established() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    conn.fire_close("", false, Some(1000));
    assert!(h.take_errors().is_empty());
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);

    let h2 = Harness::new();
    let conn2 = h2.complete_handshake("wss://example.test/dxlink");
    conn2.fire_close("Server restart", false, Some(1001));
    let errs = h2.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::ConnectionLost);
    assert_eq!(errs[0].message, "Server restart (code 1001)");
    assert_eq!(errs[0].close_code, Some(1001));
    assert!(!errs[0].is_final);
    assert_eq!(h2.client.connection_state(), ConnectionState::Connecting);

    let h3 = Harness::new();
    h3.client.connect("wss://example.test/dxlink");
    h3.connector().fire_close("", false, Some(1000));
    let errs = h3.take_errors();
    assert_eq!(errs[0].error_type, ErrorType::ConnectFailed);
    assert_eq!(errs[0].message, "Connection closed (code 1000)");
    assert_eq!(errs[0].close_code, Some(1000));
    assert_eq!(h3.client.connection_state(), ConnectionState::Connecting);
}

#[test]
fn missing_token_clean_close_stops_connecting_with_unauthorized() {
    let h = Harness::new();
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    conn.fire_message(auth_state_msg("UNAUTHORIZED"));
    conn.fire_close("", false, Some(1000));

    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    let errs = h.take_errors();
    let final_err = errs.last().expect("expected final error");
    assert_eq!(final_err.error_type, ErrorType::Unauthorized);
    assert_eq!(
        final_err.message,
        "Authorization is required, but no token is set"
    );
    assert!(final_err.is_final);
}

#[test]
fn backoff_growth_cap_zero_fallback_overflow_safety_and_reset_after_authorized() {
    for (attempt, secs) in [(1, 1), (2, 2), (5, 16), (6, 30), (100, 30)] {
        assert_eq!(
            base_reconnect_delay(attempt, Duration::from_secs(30)),
            Duration::from_secs(secs)
        );
    }
    assert_eq!(
        base_reconnect_delay(6, Duration::ZERO),
        Duration::from_secs(30)
    );

    for attempt in [1, 2, 3, 6, 80] {
        let full = base_reconnect_delay(attempt, Duration::from_secs(10));
        let half = full / 2;
        for _ in 0..32 {
            let d = jittered_reconnect_delay(attempt, Duration::from_secs(10));
            assert!(d >= half && d <= full);
        }
    }

    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(1));
    let conn = h.complete_handshake("wss://example.test/dxlink");
    conn.fire_close("drop", true, Some(1006));
    h.scheduler.advance(Duration::from_secs(2));
    assert_eq!(conn.starts(), 2);

    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    conn.fire_message(auth_state_msg("AUTHORIZED"));

    conn.fire_close("drop2", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    h.scheduler.advance(Duration::from_secs(2));
    assert_eq!(conn.starts(), 3);
}

#[test]
fn max_reconnect_attempts_with_and_without_last_error() {
    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(1));
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_close("Unable to connect", true, Some(1006));
    h.scheduler.advance(Duration::from_secs(2));
    h.take_errors();

    conn.fire_close("Still down", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    let errs = h.take_errors();
    let final_err = errs.last().expect("final error");
    assert!(final_err.is_final);
    assert_eq!(final_err.error_type, ErrorType::ConnectFailed);
    assert_eq!(
        final_err.message,
        "Max reconnect attempts reached. Last error: Still down (code 1006)"
    );
    assert_eq!(final_err.close_code, Some(1006));

    let h2 = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(0));
    let _conn2 = h2.complete_handshake("wss://example.test/dxlink");
    h2.take_errors();
    h2.client.reconnect();
    assert_eq!(h2.client.connection_state(), ConnectionState::NotConnected);
    let errs = h2.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::ConnectionLost);
    assert_eq!(errs[0].message, "Max reconnect attempts reached");
    assert!(errs[0].is_final);
}

#[test]
fn public_reconnect_is_noop_when_not_connected_and_keeps_auth_state() {
    let h = Harness::new();
    h.client.reconnect();
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    assert_eq!(h.connector_count(), 0);

    let conn = h.complete_handshake("wss://example.test/dxlink");
    h.client.reconnect();
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    assert_eq!(h.client.auth_state(), AuthState::Authorized);
    assert_eq!(conn.stops(), 1);

    h.scheduler.advance(Duration::from_secs(2));
    assert_eq!(conn.starts(), 2);
}

#[test]
fn connector_start_error_stops_client_with_final_connect_failed() {
    let first = FakeConnector::new("wss://bad.test");
    first.push_start_result(Err("invalid URL".to_owned()));

    let h = Harness::with_config(|cfg| {
        let c = Arc::clone(&first);
        cfg.connector_factory = Arc::new(move |_| Arc::clone(&c) as Arc<dyn WebSocketConnector>);
    });
    h.client.connect("wss://bad.test");
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    let errs = h.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::ConnectFailed);
    assert_eq!(errs[0].message, "Unable to connect: invalid URL");
    assert!(errs[0].is_final);
}

#[test]
fn stale_epoch_callbacks_are_ignored() {
    let h = Harness::new();
    let conn = h.complete_handshake("wss://example.test/dxlink");
    let stale_open = conn.open_listener_snapshot().unwrap();
    let stale_msg = conn.message_listener_snapshot().unwrap();
    let stale_close = conn.close_listener_snapshot().unwrap();

    h.client.disconnect();
    h.client.connect("wss://example.test/dxlink");
    let conn2 = h.connector();
    conn2.take_sent();
    h.take_errors();

    stale_open();
    stale_msg(auth_state_msg("AUTHORIZED"));
    stale_close("old drop", true, Some(1006));

    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    assert_eq!(h.client.auth_state(), AuthState::Unauthorized);
    assert!(conn2.take_sent().is_empty());
    assert!(h.take_errors().is_empty());
}
