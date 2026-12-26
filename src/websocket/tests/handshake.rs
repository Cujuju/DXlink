//! Handshake, SETUP, AUTH, action timeouts, keepalive, and dead-peer tests.

use std::time::Duration;

use serde_json::json;

use crate::core::{AuthState, ConnectionState, DXLinkClient, ErrorType, Scheduler};
use crate::websocket::ClientConfig;

use super::{Harness, auth_state_msg, has_timeout_error, keepalive_msg, setup_msg};

#[test]
fn setup_and_auth_sent_together_on_open_with_exact_setup_members() {
    let h = Harness::with_config(|cfg| {
        cfg.keepalive_timeout = Duration::from_secs(45);
        cfg.accept_keepalive_timeout = Duration::from_secs(30);
    });
    h.client.set_auth_token("secret-tok");
    h.client.connect("wss://example.test/dxlink");
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);

    let conn = h.connector();
    conn.fire_open();
    assert_eq!(h.client.auth_state(), AuthState::Authorizing);

    let sent = conn.take_sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].message_type, "SETUP");
    assert_eq!(sent[0].channel, 0);
    assert_eq!(sent[0].payload.len(), 3);
    assert_eq!(
        sent[0].payload.get("version"),
        Some(&json!(concat!("0.1-dxlink-rs/", env!("CARGO_PKG_VERSION"))))
    );
    assert_eq!(sent[0].payload.get("keepaliveTimeout"), Some(&json!(45)));
    assert_eq!(
        sent[0].payload.get("acceptKeepaliveTimeout"),
        Some(&json!(30))
    );

    assert_eq!(sent[1].message_type, "AUTH");
    assert_eq!(sent[1].channel, 0);
    assert_eq!(sent[1].payload.get("token"), Some(&json!("secret-tok")));
    assert_eq!(sent[1].payload.len(), 1);
}

#[test]
fn no_token_path_becomes_connected_on_setup_and_stores_details() {
    let h = Harness::with_config(|cfg| cfg.keepalive_timeout = Duration::from_secs(50));
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();

    let sent = conn.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "SETUP");
    assert_eq!(h.client.auth_state(), AuthState::Unauthorized);
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);

    conn.fire_message(setup_msg("0.1-server/1.0", Some(40.0)));
    assert_eq!(h.client.connection_state(), ConnectionState::Connected);

    let d = h.client.connection_details();
    assert_eq!(d.protocol_version, "0.1");
    assert_eq!(
        d.client_version,
        concat!("0.1-dxlink-rs/", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(d.server_version.as_deref(), Some("0.1-server/1.0"));
    assert_eq!(d.client_keepalive_timeout, Some(50.0));
    assert_eq!(d.server_keepalive_timeout, Some(40.0));
}

#[test]
fn setup_action_timeout_sends_error_publishes_timeout_and_reconnects() {
    let h = Harness::with_config(|cfg| cfg.action_timeout = Duration::from_secs(5));
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.take_sent();

    h.scheduler.advance(Duration::from_secs(5));
    assert!(has_timeout_error(&conn.take_sent()));
    let errs = h.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::Timeout);
    assert!(!errs[0].is_final);
    assert_eq!(conn.stops(), 1);
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
}

#[test]
fn auth_state_action_timeout_sends_error_publishes_timeout_and_reconnects() {
    let h = Harness::with_config(|cfg| cfg.action_timeout = Duration::from_secs(5));
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    conn.take_sent();

    h.scheduler.advance(Duration::from_secs(5));
    assert!(has_timeout_error(&conn.take_sent()));
    let errs = h.take_errors();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].error_type, ErrorType::Timeout);
    assert_eq!(conn.stops(), 1);
}

#[test]
fn server_keepalive_timeout_drives_dead_peer_check_and_rearm() {
    let h = Harness::with_config(|cfg| {
        cfg.keepalive_interval = Duration::from_secs(30);
        cfg.keepalive_timeout = Duration::from_secs(60);
    });
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(10.0)));
    conn.fire_message(auth_state_msg("AUTHORIZED"));
    conn.take_sent();

    // Receive at t = 6s -> at t = 10s remaining is 6s, re-arms to t = 16s.
    h.scheduler.advance(Duration::from_secs(6));
    conn.fire_message(keepalive_msg());

    h.scheduler.advance(Duration::from_secs(4));
    assert!(h.take_errors().is_empty());
    assert_eq!(conn.stops(), 0);

    h.scheduler.advance(Duration::from_millis(5900));
    assert!(h.take_errors().is_empty());

    h.scheduler.advance(Duration::from_millis(100));
    assert!(has_timeout_error(&conn.take_sent()));
    assert_eq!(h.take_errors()[0].error_type, ErrorType::Timeout);
    assert_eq!(conn.stops(), 1);
}

#[test]
fn dead_peer_defaults_to_60s_when_server_omits_keepalive_timeout_and_rearms_min_200ms() {
    let h = Harness::with_config(|cfg| cfg.keepalive_interval = Duration::from_secs(120));
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", None));
    conn.fire_message(auth_state_msg("AUTHORIZED"));

    // Receive at t = 50ms -> at t = 60s remaining 50ms clamped to 200ms.
    h.scheduler.advance(Duration::from_millis(50));
    conn.fire_message(keepalive_msg());

    h.scheduler.advance(Duration::from_millis(59_950));
    assert!(h.take_errors().is_empty());
    h.scheduler.advance(Duration::from_millis(100));
    assert!(h.take_errors().is_empty());
    h.scheduler.advance(Duration::from_millis(100));
    assert_eq!(h.take_errors()[0].error_type, ErrorType::Timeout);
}

#[test]
fn keepalive_timer_restarts_on_every_send() {
    let h = Harness::with_config(|cfg| cfg.keepalive_interval = Duration::from_secs(10));
    let conn = h.complete_handshake("wss://example.test/dxlink");
    conn.take_sent();

    h.scheduler.advance(Duration::from_secs(7));
    h.client.set_auth_token("tok");
    assert_eq!(conn.take_sent()[0].message_type, "AUTH");

    h.scheduler.advance(Duration::from_secs(3));
    assert!(conn.take_sent().is_empty());

    h.scheduler.advance(Duration::from_secs(7));
    let sent = conn.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "KEEPALIVE");
    assert_eq!(sent[0].channel, 0);
}

#[test]
fn keepalive_sent_on_receive_when_idle_for_keepalive_interval() {
    let h = Harness::with_config(|cfg| cfg.keepalive_interval = Duration::from_secs(10));
    let conn = h.complete_handshake("wss://example.test/dxlink");
    conn.take_sent();

    h.scheduler.advance(Duration::from_secs(9));
    conn.fire_message(keepalive_msg());
    assert!(conn.take_sent().is_empty());

    h.scheduler.cancel("keepalive");
    h.scheduler.advance(Duration::from_secs(1));
    conn.fire_message(keepalive_msg());
    let sent = conn.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "KEEPALIVE");
}

#[test]
fn set_auth_token_while_connected_sends_auth_immediately() {
    let h = Harness::new();
    h.client.connect("wss://example.test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", Some(60.0)));
    assert_eq!(h.client.connection_state(), ConnectionState::Connected);
    conn.take_sent();

    h.client.set_auth_token("live-token");
    assert_eq!(h.client.auth_state(), AuthState::Authorizing);
    let sent = conn.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "AUTH");
    assert_eq!(sent[0].payload.get("token"), Some(&json!("live-token")));
}

#[test]
fn connect_same_url_is_noop_and_default_config_matches_contract() {
    let cfg = ClientConfig::default();
    assert_eq!(cfg.keepalive_interval, Duration::from_secs(30));
    assert_eq!(cfg.keepalive_timeout, Duration::from_secs(60));
    assert_eq!(cfg.accept_keepalive_timeout, Duration::from_secs(60));
    assert_eq!(cfg.action_timeout, Duration::from_secs(10));
    assert_eq!(cfg.max_reconnect_attempts, None);
    assert_eq!(cfg.max_reconnect_delay, Duration::from_secs(30));

    let h = Harness::new();
    h.client.connect("wss://example.test/a");
    h.client.connect("wss://example.test/a");
    assert_eq!(h.connector_count(), 1);
    assert_eq!(h.connector().starts(), 1);
}

#[test]
fn handshake_timeout_names_the_first_missing_message() {
    let cases = [
        (None, "No setup message received for 5s from server"),
        (
            Some(auth_state_msg("UNAUTHORIZED")),
            "No setup message received for 5s from server",
        ),
        (
            Some(setup_msg("0.1-server", None)),
            "No auth state message received for 5s from server",
        ),
    ];
    for (reply, expected) in cases {
        let h = Harness::with_config(|cfg| cfg.action_timeout = Duration::from_secs(5));
        h.client.connect("wss://test/dxlink");
        h.connector().fire_open();
        if let Some(message) = reply {
            h.connector().fire_message(message);
        }
        h.scheduler.advance(Duration::from_secs(5));
        let errors: Vec<String> = h.take_errors().into_iter().map(|e| e.message).collect();
        assert_eq!(errors, [expected]);
    }
}

#[test]
fn echoed_auth_token_is_redacted_from_errors() {
    const TOKEN: &str = "echoed-token";
    let h = Harness::new();
    h.client.set_auth_token(TOKEN);
    h.client.connect("wss://test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_message(setup_msg("0.1-server", None));
    conn.fire_message(auth_state_msg("UNAUTHORIZED"));
    conn.fire_message(auth_state_msg("UNAUTHORIZED"));
    // The client has forgotten the token by now, but the server can still echo it.
    conn.fire_message(super::error_msg(
        0,
        "UNAUTHORIZED",
        "bad token echoed-token",
    ));
    conn.fire_close("closed for echoed-token", true, Some(4001));

    let errors = h.take_errors();
    assert!(errors.iter().any(|e| e.message.contains("<redacted>")));
    assert!(
        errors.iter().all(|e| !e.message.contains(TOKEN)),
        "{errors:?}"
    );
}

#[test]
fn echoed_auth_token_is_redacted_from_the_close_reason() {
    let h = Harness::new();
    h.client.set_auth_token("echoed-token");
    h.client.connect("wss://test/dxlink");
    let conn = h.connector();
    conn.fire_open();
    conn.fire_close("closed for echoed-token", true, Some(4001));

    let messages: Vec<String> = h.take_errors().into_iter().map(|e| e.message).collect();
    assert_eq!(messages, ["closed for <redacted> (code 4001)"]);
}
