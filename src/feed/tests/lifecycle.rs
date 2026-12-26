use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::json;

use crate::core::testing::MockClient;
use crate::core::{ChannelState, DXLinkChannel};

use super::{DEFAULT_BATCH, config_msg, data_msg, setup_feed};
use crate::feed::{
    DXLinkFeed, FeedAcceptConfig, FeedConfig, FeedContract, FeedDataFormat, FeedOptions,
    FeedSubscription,
};

#[test]
fn opens_feed_channel_with_contract_space_and_feed() {
    let (_client, feed, channel, _sched) = setup_feed(
        FeedContract::History,
        FeedOptions {
            space: Some("delayed".to_owned()),
            feed: Some("demo".to_owned()),
            ..FeedOptions::default()
        },
    );

    assert_eq!(feed.id(), channel.id());
    assert_eq!(feed.contract(), FeedContract::History);
    assert_eq!(feed.channel().id(), channel.id());
    assert_eq!(feed.state(), ChannelState::Requested);
    assert_eq!(channel.service(), "FEED");
    assert_eq!(
        channel.parameters().get("contract"),
        Some(&json!("HISTORY"))
    );
    assert_eq!(channel.parameters().get("space"), Some(&json!("delayed")));
    assert_eq!(channel.parameters().get("feed"), Some(&json!("demo")));
}

#[test]
fn channel_opened_before_listeners_are_attached_is_noticed() {
    let client = MockClient::new();
    client.open_channels_while_attaching();
    let feed = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        ..FeedAcceptConfig::default()
    });

    let channel = client.channels().remove(0);
    assert_eq!(feed.state(), ChannelState::Opened);
    assert_eq!(channel.sent_messages().len(), 1);
}

#[test]
fn server_close_drops_listeners_that_hold_the_last_handle() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    let (in_config, in_events, in_state) = (feed.clone(), feed.clone(), feed.clone());
    feed.add_config_change_listener(Box::new(move |_| drop(in_config.config())));
    feed.add_event_listener(Box::new(move |_| drop(in_events.config())));
    feed.add_state_change_listener(Box::new(move |_, _| drop(in_state.config())));
    drop(feed);

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        channel.set_state(ChannelState::Closed);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("server close must not deadlock");
}

#[test]
fn omits_unset_space_and_feed_parameters() {
    let (_client, _feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    assert_eq!(channel.parameters().get("contract"), Some(&json!("AUTO")));
    assert!(!channel.parameters().contains_key("space"));
    assert!(!channel.parameters().contains_key("feed"));
}

#[test]
fn open_with_no_accept_config_sends_no_setup() {
    let (_client, _feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    assert!(channel.take_sent_messages().is_empty());
}

#[test]
fn setup_sent_on_open_and_on_new_event_type_chunk() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let mut fields = BTreeMap::new();
    fields.insert(
        "Quote".to_owned(),
        vec!["eventSymbol".to_owned(), "bidPrice".to_owned()],
    );
    fields.insert(
        "Trade".to_owned(),
        vec!["eventSymbol".to_owned(), "price".to_owned()],
    );
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(0.5),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
    });

    channel.set_state(ChannelState::Opened);
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SETUP");
    assert_eq!(
        sent[0].payload.get("acceptAggregationPeriod"),
        Some(&json!(0.5))
    );
    assert_eq!(
        sent[0].payload.get("acceptDataFormat"),
        Some(&json!("COMPACT"))
    );
    assert!(!sent[0].payload.contains_key("acceptEventFields"));

    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].message_type, "FEED_SETUP");
    assert_eq!(
        sent[0].payload.get("acceptEventFields"),
        Some(&json!({ "Quote": ["eventSymbol", "bidPrice"] }))
    );
    assert_eq!(sent[1].message_type, "FEED_SUBSCRIPTION");

    // Second Quote subscription does not resend FEED_SETUP.
    feed.add_subscriptions([FeedSubscription::new("Quote", "MSFT")]);
    sched.advance(DEFAULT_BATCH);
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SUBSCRIPTION");
}

#[test]
fn configure_on_open_channel_only_sends_when_needed() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    // Default config is Full and period None: requesting Full sends nothing.
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Full),
        ..FeedAcceptConfig::default()
    });
    assert!(channel.take_sent_messages().is_empty());

    // Requesting Compact differs from Full -> sends FEED_SETUP.
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(1.0),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: None,
    });
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SETUP");

    // Server confirms same config -> re-configuring with identical values sends nothing.
    channel.push_message(config_msg(json!({
        "aggregationPeriod": 1.0,
        "dataFormat": "COMPACT"
    })));
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(1.0),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: None,
    });
    assert!(channel.take_sent_messages().is_empty());

    // Once Quote is known, configuring fields for Quote sends FEED_SETUP even if period/format match.
    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    sched.advance(DEFAULT_BATCH);
    channel.take_sent_messages();

    let mut fields = BTreeMap::new();
    fields.insert("Quote".to_owned(), vec!["bidPrice".to_owned()]);
    feed.configure(FeedAcceptConfig {
        accept_aggregation_period: Some(1.0),
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
    });
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SETUP");
    assert_eq!(
        sent[0].payload.get("acceptEventFields"),
        Some(&json!({ "Quote": ["bidPrice"] }))
    );
}

#[test]
fn reopen_sends_setup_for_all_seen_types_before_subscriptions() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let mut fields = BTreeMap::new();
    fields.insert("Quote".to_owned(), vec!["bidPrice".to_owned()]);
    fields.insert("Trade".to_owned(), vec!["price".to_owned()]);
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        accept_event_fields: Some(fields),
        ..FeedAcceptConfig::default()
    });

    channel.set_state(ChannelState::Opened);
    feed.add_subscriptions([
        FeedSubscription::new("Quote", "AAPL"),
        FeedSubscription::new("Trade", "MSFT"),
    ]);
    sched.advance(DEFAULT_BATCH);
    channel.take_sent_messages();

    // Remove Trade, queue a new Quote add, then drop to Requested before timer fires.
    feed.remove_subscriptions([FeedSubscription::new("Trade", "MSFT")]);
    feed.add_subscriptions([FeedSubscription::new("Quote", "NVDA")]);
    channel.set_state(ChannelState::Requested);

    // Timer was cancelled on Requested; advancing does nothing.
    sched.advance(DEFAULT_BATCH);
    assert!(channel.take_sent_messages().is_empty());

    // Reopen: FEED_SETUP includes both Quote and Trade (seen so far), followed by FEED_SUBSCRIPTION with reset: true.
    channel.set_state(ChannelState::Opened);
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].message_type, "FEED_SETUP");
    assert_eq!(
        sent[0].payload.get("acceptEventFields"),
        Some(&json!({
            "Quote": ["bidPrice"],
            "Trade": ["price"]
        }))
    );
    assert_eq!(sent[1].message_type, "FEED_SUBSCRIPTION");
    assert_eq!(sent[1].payload.get("reset"), Some(&json!(true)));

    let subs = feed.subscriptions();
    assert_eq!(subs.len(), 2);
    assert!(subs.contains(&FeedSubscription::new("Quote", "AAPL")));
    assert!(subs.contains(&FeedSubscription::new("Quote", "NVDA")));
}

#[test]
fn config_listener_merges_and_ignores_unknown_format() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let seen: Arc<Mutex<Vec<FeedConfig>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    feed.add_config_change_listener(Box::new(move |cfg| {
        seen_cb.lock().expect("lock").push(cfg.clone());
    }));

    channel.set_state(ChannelState::Opened);

    channel.push_message(config_msg(json!({
        "aggregationPeriod": 0.25,
        "dataFormat": "COMPACT",
        "eventFields": { "Quote": ["eventSymbol", "bidPrice"] }
    })));

    // Absent aggregationPeriod/dataFormat keep previous values; eventFields merge by event type.
    channel.push_message(config_msg(json!({
        "eventFields": { "Trade": ["eventSymbol", "price"] }
    })));

    // Unknown dataFormat is logged and ignored.
    channel.push_message(config_msg(json!({
        "dataFormat": "PROTOBUF_V99"
    })));

    let cfg = feed.config();
    assert_eq!(cfg.aggregation_period, Some(0.25));
    assert_eq!(cfg.data_format, FeedDataFormat::Compact);
    assert_eq!(
        cfg.event_fields.get("Quote"),
        Some(&vec!["eventSymbol".to_owned(), "bidPrice".to_owned()])
    );
    assert_eq!(
        cfg.event_fields.get("Trade"),
        Some(&vec!["eventSymbol".to_owned(), "price".to_owned()])
    );

    let history = seen.lock().expect("lock");
    assert_eq!(history.len(), 3);
    assert_eq!(history[1].event_fields.len(), 2);
    assert_eq!(history[2].data_format, FeedDataFormat::Compact);
}

#[test]
fn drop_of_last_handle_closes_channel() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    let clone = feed.clone();
    drop(feed);
    assert_eq!(channel.state(), ChannelState::Opened);
    drop(clone);
    assert_eq!(channel.state(), ChannelState::Closed);
}

#[test]
fn close_cancels_batch_and_drops_listeners_and_subscriptions() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let states = Arc::new(Mutex::new(Vec::new()));
    let states_cb = Arc::clone(&states);
    feed.add_state_change_listener(Box::new(move |new_s, prev_s| {
        states_cb.lock().expect("lock").push((new_s, prev_s));
    }));

    channel.set_state(ChannelState::Opened);
    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    sched.advance(DEFAULT_BATCH);
    assert_eq!(feed.subscriptions().len(), 1);

    // Queue another pending change, then close before batch fires.
    feed.add_subscriptions([FeedSubscription::new("Quote", "MSFT")]);
    channel.take_sent_messages();

    feed.close();
    assert_eq!(feed.state(), ChannelState::Closed);
    assert_eq!(channel.state(), ChannelState::Closed);
    assert!(feed.subscriptions().is_empty());

    sched.advance(DEFAULT_BATCH);
    assert!(channel.take_sent_messages().is_empty());

    assert_eq!(
        *states.lock().expect("lock"),
        vec![
            (ChannelState::Opened, ChannelState::Requested),
            (ChannelState::Closed, ChannelState::Opened),
        ]
    );
}

#[test]
fn server_close_clears_state_and_notifies_state_listener() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let closed_seen = Arc::new(Mutex::new(false));
    let closed_cb = Arc::clone(&closed_seen);
    feed.add_state_change_listener(Box::new(move |new_s, _| {
        if new_s == ChannelState::Closed {
            *closed_cb.lock().expect("lock") = true;
        }
    }));

    channel.set_state(ChannelState::Opened);
    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    sched.advance(DEFAULT_BATCH);
    assert_eq!(feed.subscriptions().len(), 1);

    channel.set_state(ChannelState::Closed);
    assert_eq!(feed.state(), ChannelState::Closed);
    assert!(feed.subscriptions().is_empty());
    assert!(*closed_seen.lock().expect("lock"));
}

#[test]
fn listener_can_call_add_subscriptions_reentrantly() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let feed_cb = feed.clone();
    feed.add_event_listener(Box::new(move |events| {
        if events.iter().any(|e| e.event_type() == "Quote") {
            feed_cb.add_subscriptions([FeedSubscription::new("Trade", "AAPL")]);
        }
    }));

    channel.set_state(ChannelState::Opened);
    channel.push_message(data_msg(json!([
        { "eventType": "Quote", "eventSymbol": "AAPL", "bidPrice": 150.0 }
    ])));

    sched.advance(DEFAULT_BATCH);
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SUBSCRIPTION");
    assert_eq!(
        feed.subscriptions(),
        vec![FeedSubscription::new("Trade", "AAPL")]
    );
}

#[test]
fn panicking_listener_does_not_block_remaining_listeners() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let called = Arc::new(Mutex::new(false));
    let called_cb = Arc::clone(&called);

    feed.add_event_listener(Box::new(|_| {
        panic!("listener boom");
    }));
    feed.add_event_listener(Box::new(move |_| {
        *called_cb.lock().expect("lock") = true;
    }));

    channel.set_state(ChannelState::Opened);
    channel.push_message(data_msg(
        json!([{ "eventType": "Quote", "eventSymbol": "SPY" }]),
    ));

    assert!(*called.lock().expect("lock"));
    // Feed remains usable after panic.
    let _extra: DXLinkFeed = feed.clone();
}

#[test]
fn data_received_before_a_server_close_is_delivered_when_dispatch_is_busy() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    let log = Arc::new(Mutex::new(Vec::new()));
    let (configs, events, states) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));
    feed.add_config_change_listener(Box::new(move |_| configs.lock().unwrap().push("config")));
    feed.add_event_listener(Box::new(move |_| events.lock().unwrap().push("event")));
    feed.add_state_change_listener(Box::new(move |_, _| states.lock().unwrap().push("state")));

    let server = Arc::clone(&channel);
    channel.on_next_send(Box::new(move || {
        server.push_message(config_msg(json!({ "aggregationPeriod": 1 })));
        server.push_message(data_msg(
            json!([{ "eventType": "Quote", "eventSymbol": "A" }]),
        ));
        server.set_state(ChannelState::Closed);
    }));
    feed.configure(FeedAcceptConfig {
        accept_data_format: Some(FeedDataFormat::Compact),
        ..FeedAcceptConfig::default()
    });

    assert_eq!(*log.lock().unwrap(), ["config", "event", "state"]);
}
