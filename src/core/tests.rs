use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use serde_json::Map;

use super::testing::{ManualScheduler, MockClient};
use super::{
    ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, DXLinkClient, DXLinkError,
    DefaultScheduler, Dispatcher, Effects, ErrorType, Listeners, Scheduler, SendErrorFailure,
    loggable_url,
};

#[test]
fn dispatcher_order_and_reentrancy() {
    let dispatcher = Arc::new(Dispatcher::new(0usize));
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    let d_inner = Arc::clone(&dispatcher);
    let log_1 = Arc::clone(&log);
    let log_2 = Arc::clone(&log);
    let log_nested = Arc::clone(&log);

    dispatcher.transact(|state, effects| {
        *state = 1;
        effects.push(move || {
            log_1.lock().unwrap().push("first");
            d_inner.transact(|s, inner_effects| {
                *s = 2;
                inner_effects.push(move || {
                    log_nested.lock().unwrap().push("nested");
                });
            });
            log_1.lock().unwrap().push("first-end");
        });
        effects.push(move || {
            log_2.lock().unwrap().push("second");
        });
    });

    assert_eq!(dispatcher.read(|s| *s), 2);
    // Nested effect runs after the already-queued effects, not inside `first`.
    assert_eq!(
        *log.lock().unwrap(),
        vec!["first", "first-end", "second", "nested"]
    );
}

#[test]
fn dispatcher_catches_panic_and_continues() {
    let dispatcher = Dispatcher::new(());
    let ran = Arc::new(AtomicBool::new(false));
    let ran_clone = Arc::clone(&ran);

    dispatcher.transact(|_, effects| {
        effects.push(|| panic!("boom"));
        effects.push(move || {
            ran_clone.store(true, Ordering::SeqCst);
        });
    });

    assert!(ran.load(Ordering::SeqCst));
}

#[test]
fn dispatcher_multithread_effect_order_matches_state_order() {
    const THREADS: usize = 8;
    const ITERS: usize = 50;

    let dispatcher = Arc::new(Dispatcher::new(0usize));
    let observed = Arc::new(Mutex::new(Vec::<usize>::with_capacity(THREADS * ITERS)));
    let barrier = Arc::new(Barrier::new(THREADS));

    let handles: Vec<_> = (0..THREADS)
        .map(|_| {
            let d = Arc::clone(&dispatcher);
            let obs = Arc::clone(&observed);
            let b = Arc::clone(&barrier);
            std::thread::spawn(move || {
                b.wait();
                for _ in 0..ITERS {
                    let obs_inner = Arc::clone(&obs);
                    d.transact(|seq, effects| {
                        *seq += 1;
                        let my_seq = *seq;
                        effects.push(move || {
                            obs_inner.lock().unwrap().push(my_seq);
                        });
                    });
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let expected: Vec<usize> = (1..=THREADS * ITERS).collect();
    assert_eq!(*observed.lock().unwrap(), expected);
}

#[tokio::test(start_paused = true)]
async fn default_scheduler_replace_cancel_clear_has() {
    let scheduler = Arc::new(DefaultScheduler::new());
    let hits = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    // Schedule and replace same key: only the replacement runs.
    let h1 = Arc::clone(&hits);
    scheduler.schedule(
        Box::new(move || h1.lock().unwrap().push("old")),
        Duration::from_millis(50),
        "k1",
    );
    assert!(scheduler.has("k1"));

    let h2 = Arc::clone(&hits);
    let sched_in_cb = Arc::clone(&scheduler);
    let has_during_cb = Arc::new(AtomicBool::new(true));
    let has_flag = Arc::clone(&has_during_cb);
    scheduler.schedule(
        Box::new(move || {
            has_flag.store(sched_in_cb.has("k1"), Ordering::SeqCst);
            // Cancelling and replacing own key from inside callback must work.
            sched_in_cb.cancel("k1");
            let h_re = Arc::clone(&h2);
            sched_in_cb.schedule(
                Box::new(move || h_re.lock().unwrap().push("rescheduled")),
                Duration::from_millis(20),
                "k1",
            );
            h2.lock().unwrap().push("new");
        }),
        Duration::from_millis(100),
        "k1",
    );

    // Schedule and cancel another key.
    let h3 = Arc::clone(&hits);
    scheduler.schedule(
        Box::new(move || h3.lock().unwrap().push("cancelled")),
        Duration::from_millis(50),
        "k2",
    );
    assert!(scheduler.has("k2"));
    scheduler.cancel("k2");
    assert!(!scheduler.has("k2"));

    // Schedule and clear a third key.
    let h4 = Arc::clone(&hits);
    scheduler.schedule(
        Box::new(move || h4.lock().unwrap().push("cleared")),
        Duration::from_millis(50),
        "k3",
    );
    scheduler.clear();
    assert!(!scheduler.has("k1"));
    assert!(!scheduler.has("k3"));

    // Re-add k1 to verify execution, `has()` during callback, and self-reschedule.
    let h5 = Arc::clone(&hits);
    let sched_in_cb2 = Arc::clone(&scheduler);
    let has_flag2 = Arc::clone(&has_during_cb);
    scheduler.schedule(
        Box::new(move || {
            has_flag2.store(sched_in_cb2.has("k1"), Ordering::SeqCst);
            let h_re = Arc::clone(&h5);
            sched_in_cb2.schedule(
                Box::new(move || h_re.lock().unwrap().push("rescheduled")),
                Duration::from_millis(20),
                "k1",
            );
            h5.lock().unwrap().push("new");
        }),
        Duration::from_millis(100),
        "k1",
    );

    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert!(!has_during_cb.load(Ordering::SeqCst));
    assert!(scheduler.has("k1"));
    assert_eq!(*hits.lock().unwrap(), vec!["new"]);

    tokio::time::advance(Duration::from_millis(20)).await;
    tokio::task::yield_now().await;
    assert!(!scheduler.has("k1"));
    assert_eq!(*hits.lock().unwrap(), vec!["new", "rescheduled"]);
}

#[test]
fn manual_scheduler_advance_runs_chained_callbacks_in_order() {
    let scheduler = Arc::new(ManualScheduler::new());
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));

    let s1 = Arc::clone(&scheduler);
    let l1 = Arc::clone(&log);
    scheduler.schedule(
        Box::new(move || {
            l1.lock().unwrap().push("t30");
            let l_inner = Arc::clone(&l1);
            s1.schedule(
                Box::new(move || l_inner.lock().unwrap().push("t50")),
                Duration::from_millis(20),
                "chained",
            );
        }),
        Duration::from_millis(30),
        "first",
    );

    let l2 = Arc::clone(&log);
    scheduler.schedule(
        Box::new(move || l2.lock().unwrap().push("t80")),
        Duration::from_millis(80),
        "later",
    );

    scheduler.advance(Duration::from_millis(100));
    assert_eq!(scheduler.now(), Duration::from_millis(100));
    assert_eq!(*log.lock().unwrap(), vec!["t30", "t50", "t80"]);
}

#[test]
fn listeners_order_and_removal() {
    type VecListener = dyn Fn(&mut Vec<usize>) + Send + Sync;
    let mut listeners: Listeners<VecListener> = Listeners::new();
    assert!(listeners.is_empty());

    let id1 = listeners.add(Box::new(|v: &mut Vec<usize>| v.push(1)));
    let id2 = listeners.add(Box::new(|v: &mut Vec<usize>| v.push(2)));
    let id3 = listeners.add(Box::new(|v: &mut Vec<usize>| v.push(3)));
    assert_ne!(id1, id2);
    assert_ne!(id2, id3);
    assert!(!listeners.is_empty());

    assert!(listeners.remove(id2, &mut Effects::new()));
    assert!(!listeners.remove(id2, &mut Effects::new()));

    let mut out = Vec::new();
    for id in listeners.ids() {
        listeners.get(id).expect("registered")(&mut out);
    }
    assert_eq!(out, vec![1, 3]);

    listeners.clear(&mut Effects::new());
    assert!(listeners.is_empty());
}

#[test]
fn error_type_wire_round_trip() {
    let protocol_types = [
        (ErrorType::Unknown, "UNKNOWN"),
        (ErrorType::UnsupportedProtocol, "UNSUPPORTED_PROTOCOL"),
        (ErrorType::Timeout, "TIMEOUT"),
        (ErrorType::Unauthorized, "UNAUTHORIZED"),
        (ErrorType::InvalidMessage, "INVALID_MESSAGE"),
        (ErrorType::BadAction, "BAD_ACTION"),
    ];

    for (variant, wire) in protocol_types {
        assert_eq!(variant.as_str(), wire);
        assert_eq!(ErrorType::from_wire(wire), variant);
        assert!(!variant.is_client_side());
    }

    assert!(ErrorType::ConnectFailed.is_client_side());
    assert!(ErrorType::ConnectionLost.is_client_side());
    assert_eq!(ErrorType::ConnectFailed.as_str(), "CONNECT_FAILED");
    assert_eq!(ErrorType::ConnectionLost.as_str(), "CONNECTION_LOST");

    let custom = ErrorType::from_wire("FUTURE_ERROR");
    assert_eq!(custom, ErrorType::Other("FUTURE_ERROR".to_owned()));
    assert_eq!(custom.as_str(), "FUTURE_ERROR");
    assert!(!custom.is_client_side());
}

#[test]
fn url_redaction_strips_credentials_query_and_fragment() {
    assert_eq!(
        loggable_url("wss://example.com/dxlink-ws"),
        "wss://example.com/dxlink-ws"
    );
    assert_eq!(
        loggable_url("wss://example.com/dxlink-ws?token=secret#frag"),
        "wss://example.com/dxlink-ws"
    );
    assert_eq!(
        loggable_url("wss://user:pass@example.com:8443/ws?a=1#b"),
        "wss://example.com:8443/ws"
    );
    assert_eq!(
        loggable_url("wss://user:p@ss@example.com/ws"),
        "wss://example.com/ws"
    );
    assert_eq!(
        loggable_url("wss://example.com/path/with@sign?token=1"),
        "wss://example.com/path/with@sign"
    );
    assert_eq!(
        loggable_url("wss://user:secret@[::1]:8080/ws#top"),
        "wss://[::1]:8080/ws"
    );
    assert_eq!(loggable_url("no-scheme?secret=1#frag"), "no-scheme");
}

#[test]
fn mock_client_and_channel_basics() {
    let client = MockClient::new();
    let ch = client.open_channel("FEED", Map::new(), ChannelOptions::default());
    assert_eq!(ch.id(), 1);
    assert_eq!(ch.service(), "FEED");
    assert_eq!(ch.state(), ChannelState::Requested);
    assert_eq!(
        ch.send(ChannelMessage::new("PING", Map::new())),
        Err(ChannelNotReady)
    );
    assert_eq!(
        ch.send_error(ErrorType::ConnectionLost, "nope"),
        Err(SendErrorFailure::ClientSideErrorType(
            ErrorType::ConnectionLost
        ))
    );

    let mock_ch = &client.channels()[0];
    let msg_count = Arc::new(AtomicUsize::new(0));
    let mc = Arc::clone(&msg_count);
    ch.add_message_listener(Box::new(move |_| {
        mc.fetch_add(1, Ordering::SeqCst);
    }));

    mock_ch.set_state(ChannelState::Opened);
    assert_eq!(ch.send(ChannelMessage::new("PING", Map::new())), Ok(()));
    assert_eq!(mock_ch.sent_messages().len(), 1);

    mock_ch.push_message(ChannelMessage::new("PONG", Map::new()));
    assert_eq!(msg_count.load(Ordering::SeqCst), 1);

    let closed_notified = Arc::new(AtomicBool::new(false));
    let cn = Arc::clone(&closed_notified);
    ch.add_state_change_listener(Box::new(move |new, prev| {
        if new == ChannelState::Closed && prev == ChannelState::Opened {
            cn.store(true, Ordering::SeqCst);
        }
    }));
    let err_seen = Arc::new(AtomicBool::new(false));
    let es = Arc::clone(&err_seen);
    ch.add_error_listener(Box::new(move |_| {
        es.store(true, Ordering::SeqCst);
    }));

    ch.close();
    assert_eq!(ch.state(), ChannelState::Closed);
    assert!(closed_notified.load(Ordering::SeqCst));
    // Error listeners survive close.
    mock_ch.push_error(DXLinkError {
        error_type: ErrorType::Unknown,
        message: "err".to_owned(),
        close_code: None,
        is_final: false,
    });
    assert!(err_seen.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn default_scheduler_accepts_the_largest_delay() {
    let scheduler = DefaultScheduler::new();
    scheduler.schedule(Box::new(|| {}), Duration::MAX, "far");
    assert!(scheduler.has("far"));
}
