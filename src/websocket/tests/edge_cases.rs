//! Additional edge-case tests: disconnect semantics, timer clear ordering,
//! channel-listener stop-connecting abort, unhandled errors, unknown channels, failing connector,
//! listener-drop deadlock guard, and parity event ordering.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::core::testing::ManualScheduler;
use crate::core::{
    AuthState, ChannelState, ConnectionState, DXLinkClient, DXLinkError, ErrorType, Scheduler,
};
use crate::websocket::{ClientConfig, DXLinkWebSocketClient, WebSocketConnector};

use super::{FakeConnector, Harness, auth_state_msg, empty_msg, error_msg, opened_msg, setup_msg};

#[test]
fn disconnect_keeps_token_and_channels_and_does_not_wipe_later_connect_timers() {
    let h = Harness::with_config(|cfg| cfg.action_timeout = Duration::from_secs(5));
    h.client.set_auth_token("keep-me");
    let conn1 = h.complete_handshake("wss://first.test/dxlink");
    let ch = h.open_ch("FEED", true);
    conn1.fire_message(opened_msg(ch.id()));
    h.take_conn_states();

    h.client.disconnect();
    assert_eq!(h.client.connection_state(), ConnectionState::NotConnected);
    assert_eq!(h.client.auth_state(), AuthState::Unauthorized);
    assert_eq!(ch.state(), ChannelState::Opened);
    assert_eq!(
        h.take_conn_states(),
        vec![(ConnectionState::NotConnected, ConnectionState::Connected)]
    );

    let sync_conn = FakeConnector::new("wss://second.test/dxlink");
    sync_conn.set_on_start(Box::new(|c| {
        c.fire_open();
        Ok(())
    }));
    let c2 = Arc::clone(&sync_conn);
    let h2 = Harness::with_config(|cfg| {
        cfg.action_timeout = Duration::from_secs(5);
        cfg.connector_factory = Arc::new(move |url| {
            if url == "wss://second.test/dxlink" {
                Arc::clone(&c2) as Arc<dyn WebSocketConnector>
            } else {
                FakeConnector::new(url) as Arc<dyn WebSocketConnector>
            }
        });
    });
    h2.client.connect("wss://first.test/dxlink");
    let (client_clone, fired) = (h2.client.clone(), Arc::new(Mutex::new(false)));
    h2.client
        .add_connection_state_change_listener(Box::new(move |new, _| {
            if new == ConnectionState::NotConnected
                && !std::mem::replace(&mut *fired.lock().unwrap(), true)
            {
                client_clone.connect("wss://second.test/dxlink");
            }
        }));
    h2.client.close();
    assert!(h2.scheduler.has("setup") && h2.scheduler.has("auth_state"));
}

#[test]
fn channel_error_listener_calling_connect_during_stop_connecting_halts_later_channels() {
    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(0));
    let conn = h.complete_handshake("wss://first.test/dxlink");
    let (ch1, ch2) = (h.open_ch("RPC", false), h.open_ch("RPC", false));
    conn.fire_message(opened_msg(ch1.id()));
    conn.fire_message(opened_msg(ch2.id()));

    let client_clone = h.client.clone();
    ch1.add_error_listener(Box::new(move |err| {
        if err.is_final {
            client_clone.connect("wss://second.test/dxlink");
        }
    }));
    let ch2_errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let c2e = Arc::clone(&ch2_errs);
    ch2.add_error_listener(Box::new(move |err| c2e.lock().unwrap().push(err.clone())));

    conn.fire_close("down", true, Some(1006));
    assert_eq!(h.client.connection_state(), ConnectionState::Connecting);
    assert!(ch2_errs.lock().unwrap().is_empty());
    assert_eq!(
        (ch1.state(), ch2.state()),
        (ChannelState::Opened, ChannelState::Opened)
    );
}

#[test]
fn unhandled_errors_unknown_channel_and_failing_connector() {
    let sched = Arc::new(ManualScheduler::new());
    let cfg = ClientConfig {
        scheduler: Arc::clone(&sched) as Arc<dyn Scheduler>,
        connector_factory: Arc::new(|url| {
            let connector = FakeConnector::new(url);
            connector.push_start_result(Err("refused".to_owned()));
            connector as Arc<dyn WebSocketConnector>
        }),
        ..ClientConfig::default()
    };
    let client = DXLinkWebSocketClient::with_clock(cfg, Arc::new(move || sched.now()));
    let errs = Arc::new(Mutex::new(Vec::<DXLinkError>::new()));
    let e = Arc::clone(&errs);
    client.add_error_listener(Box::new(move |err| e.lock().unwrap().push(err.clone())));
    client.connect("wss://user:pass@example.test/ws?token=secret#frag");
    assert_eq!(client.connection_state(), ConnectionState::NotConnected);
    let errs = errs.lock().unwrap();
    assert_eq!(errs[0].error_type, ErrorType::ConnectFailed);
    assert_eq!(errs[0].message, "Unable to connect: refused");
    assert!(errs[0].is_final);

    let sched2 = Arc::new(ManualScheduler::new());
    let conn = FakeConnector::new("wss://user:pass@example.test/ws?secret=1");
    let c = Arc::clone(&conn);
    let cfg2 = ClientConfig {
        scheduler: Arc::clone(&sched2) as Arc<dyn Scheduler>,
        connector_factory: Arc::new(move |_| Arc::clone(&c) as Arc<dyn WebSocketConnector>),
        ..ClientConfig::default()
    };
    let client2 = DXLinkWebSocketClient::with_clock(cfg2, Arc::new(move || sched2.now()));
    client2.set_auth_token("never-log-me");
    client2.connect("wss://user:pass@example.test/ws?secret=1");
    conn.fire_open();
    conn.fire_message(error_msg(0, "UNKNOWN", "unhandled client error"));
    conn.fire_message(empty_msg("FEED_DATA", 999));
}

#[test]
fn channel_closed_when_listener_owns_last_client_handle_does_not_deadlock() {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let h = Harness::new();
        let conn = h.complete_handshake("wss://example.test/dxlink");
        let ch = h.open_ch("FEED", true);
        let ch_id = ch.id();
        conn.fire_message(opened_msg(ch_id));

        let (client_owned, ch_owned) = (h.client, Arc::clone(&ch));
        ch.add_message_listener(Box::new(move |_| {
            let _ = (&client_owned, &ch_owned);
        }));
        drop(ch);

        conn.fire_message(empty_msg("CHANNEL_CLOSED", ch_id));
        assert_eq!(conn.stops(), 1);
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(5))
        .expect("CHANNEL_CLOSED deadlocked when dropping listener-owned last handle");
}

#[test]
fn authorized_notifies_conn_then_channel_reopen_then_auth_and_disconnect_always_notifies_auth() {
    let h = Harness::with_config(|cfg| cfg.max_reconnect_attempts = Some(0));
    let conn1 = h.complete_handshake("wss://example.test/dxlink");
    let ch = h.open_ch("SVC", true);
    conn1.fire_message(opened_msg(ch.id()));
    h.client.disconnect();
    assert_eq!(ch.state(), ChannelState::Opened);

    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let (e1, e2, e3) = (
        Arc::clone(&events),
        Arc::clone(&events),
        Arc::clone(&events),
    );
    h.client
        .add_connection_state_change_listener(Box::new(move |n, p| {
            e1.lock().unwrap().push(format!("conn:{p:?}->{n:?}"));
        }));
    ch.add_state_change_listener(Box::new(move |n, p| {
        e2.lock().unwrap().push(format!("ch:{p:?}->{n:?}"));
    }));
    h.client
        .add_auth_state_change_listener(Box::new(move |n, p| {
            e3.lock().unwrap().push(format!("auth:{p:?}->{n:?}"));
        }));

    h.client.set_auth_token("tok");
    h.client.connect("wss://example.test/dxlink");
    let conn2 = h.connector();
    conn2.fire_open();
    conn2.fire_message(setup_msg("0.1-srv", Some(60.0)));
    events.lock().unwrap().clear();

    conn2.fire_message(auth_state_msg("AUTHORIZED"));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "conn:Connecting->Connected",
            "ch:Opened->Requested",
            "auth:Authorizing->Authorized"
        ]
    );

    h.client.disconnect();
    events.lock().unwrap().clear();
    h.client.disconnect();
    assert_eq!(
        *events.lock().unwrap(),
        vec!["auth:Unauthorized->Unauthorized"]
    );

    h.client.connect("wss://example.test/dxlink");
    let conn3 = h.connector();
    events.lock().unwrap().clear();
    conn3.fire_close("boom", true, Some(1006));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "conn:Connecting->NotConnected",
            "auth:Unauthorized->Unauthorized"
        ]
    );
}
