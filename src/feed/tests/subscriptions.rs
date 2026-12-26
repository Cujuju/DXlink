use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::core::ChannelState;
use crate::core::testing::MockClient;

use super::{DEFAULT_BATCH, setup_feed};
use crate::feed::{DXLinkFeed, FeedContract, FeedOptions, FeedSubscription};

#[test]
fn subscription_constructors_omit_unset_fields_in_json() {
    let basic = FeedSubscription::new("Quote", "AAPL");
    let v = serde_json::to_value(&basic).expect("serialize");
    assert_eq!(v, json!({ "type": "Quote", "symbol": "AAPL" }));

    let ts = FeedSubscription::time_series("Candle", "SPY{=5m}", 1_700_000_000_000);
    let v = serde_json::to_value(&ts).expect("serialize");
    assert_eq!(
        v,
        json!({ "type": "Candle", "symbol": "SPY{=5m}", "fromTime": 1_700_000_000_000_i64 })
    );

    let idx = FeedSubscription::indexed("Order", "AAPL", "NTV");
    let v = serde_json::to_value(&idx).expect("serialize");
    assert_eq!(
        v,
        json!({ "type": "Order", "symbol": "AAPL", "source": "NTV" })
    );
}

#[test]
fn adds_before_open_stay_pending_and_send_on_open_with_reset() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);

    // Not in subscriptions() while pending.
    assert!(feed.subscriptions().is_empty());

    // Timer firing while channel is Requested keeps pending changes.
    sched.advance(DEFAULT_BATCH);
    assert!(channel.take_sent_messages().is_empty());
    assert!(feed.subscriptions().is_empty());

    // On Opened, pending adds go out immediately with reset: true and appear in subscriptions().
    channel.set_state(ChannelState::Opened);
    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SUBSCRIPTION");
    assert_eq!(sent[0].payload.get("reset"), Some(&json!(true)));
    assert_eq!(
        sent[0].payload.get("add"),
        Some(&json!([{ "type": "Quote", "symbol": "AAPL" }]))
    );
    assert_eq!(
        feed.subscriptions(),
        vec![FeedSubscription::new("Quote", "AAPL")]
    );
}

#[test]
fn distinct_sources_are_distinct_subscription_keys() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    let ntv = FeedSubscription::indexed("Order", "AAPL", "NTV");
    let dex = FeedSubscription::indexed("Order", "AAPL", "DEX");
    feed.add_subscriptions([ntv.clone(), dex.clone()]);
    sched.advance(DEFAULT_BATCH);
    assert_eq!(feed.subscriptions().len(), 2);

    feed.remove_subscriptions([ntv]);
    sched.advance(DEFAULT_BATCH);
    assert_eq!(feed.subscriptions(), vec![dex]);
}

#[test]
fn two_feeds_use_distinct_scheduler_keys() {
    let client = MockClient::new();
    let feed1 = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let feed2 = DXLinkFeed::new(&client, FeedContract::Auto, FeedOptions::default());
    let channels = client.channels();
    channels[0].set_state(ChannelState::Opened);
    channels[1].set_state(ChannelState::Opened);

    feed1.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    feed2.add_subscriptions([FeedSubscription::new("Quote", "MSFT")]);

    client.manual_scheduler().advance(DEFAULT_BATCH);
    assert_eq!(channels[0].take_sent_messages().len(), 1);
    assert_eq!(channels[1].take_sent_messages().len(), 1);
}

#[test]
fn add_then_remove_same_key_in_one_batch() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    let sub = FeedSubscription::new("Quote", "AAPL");
    feed.add_subscriptions([sub.clone()]);
    feed.remove_subscriptions([sub]);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert!(!sent[0].payload.contains_key("add"));
    assert_eq!(
        sent[0].payload.get("remove"),
        Some(&json!([{ "type": "Quote", "symbol": "AAPL" }]))
    );
    assert!(feed.subscriptions().is_empty());
}

#[test]
fn remove_then_add_same_key_in_one_batch() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    let initial = FeedSubscription::time_series("Candle", "AAPL{=1m}", 100);
    feed.add_subscriptions([initial.clone()]);
    sched.advance(DEFAULT_BATCH);
    channel.take_sent_messages();

    let updated = FeedSubscription::time_series("Candle", "AAPL{=1m}", 200);
    feed.remove_subscriptions([initial]);
    feed.add_subscriptions([updated.clone()]);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SUBSCRIPTION");
    assert_eq!(
        sent[0]
            .payload
            .get("remove")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        sent[0]
            .payload
            .get("add")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(feed.subscriptions(), vec![updated]);
}

#[test]
fn clear_subscriptions_alone_and_clear_then_add_in_one_batch() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    feed.add_subscriptions([FeedSubscription::new("Quote", "AAPL")]);
    sched.advance(DEFAULT_BATCH);
    channel.take_sent_messages();

    // Clear alone empties subscriptions() immediately and sends reset: true on flush.
    feed.clear_subscriptions();
    assert!(feed.subscriptions().is_empty());
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_type, "FEED_SUBSCRIPTION");
    assert_eq!(sent[0].payload.get("reset"), Some(&json!(true)));
    assert!(!sent[0].payload.contains_key("add"));
    assert!(!sent[0].payload.contains_key("remove"));

    // Clear then add in one batch sends reset: true alongside the new add.
    feed.add_subscriptions([FeedSubscription::new("Quote", "SPY")]);
    sched.advance(DEFAULT_BATCH);
    channel.take_sent_messages();

    feed.clear_subscriptions();
    feed.add_subscriptions([FeedSubscription::new("Quote", "QQQ")]);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].payload.get("reset"), Some(&json!(true)));
    assert_eq!(
        sent[0].payload.get("add"),
        Some(&json!([{ "type": "Quote", "symbol": "QQQ" }]))
    );
    assert_eq!(
        feed.subscriptions(),
        vec![FeedSubscription::new("Quote", "QQQ")]
    );
}

#[test]
fn ticker_contract_drops_from_time_and_source() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Ticker, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    feed.add_subscriptions([
        FeedSubscription::time_series("Candle", "AAPL{=5m}", 1_000),
        FeedSubscription::indexed("Order", "MSFT", "NTV"),
    ]);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert_eq!(sent.len(), 1);
    let adds = sent[0]
        .payload
        .get("add")
        .and_then(Value::as_array)
        .expect("add array");
    assert_eq!(adds.len(), 2);
    for entry in adds {
        assert!(entry.get("fromTime").is_none());
        assert!(entry.get("source").is_none());
    }
}

#[test]
fn three_thousand_subscriptions_chunk_within_limit_with_complete_union() {
    let limit = 1024;
    let (_client, feed, channel, sched) = setup_feed(
        FeedContract::Auto,
        FeedOptions {
            max_send_subscription_chunk_size: limit,
            ..FeedOptions::default()
        },
    );
    channel.set_state(ChannelState::Opened);

    let count = 3_000usize;
    let subs: Vec<FeedSubscription> = (0..count)
        .map(|i| FeedSubscription::new("Quote", format!("SYM{i:04}")))
        .collect();
    feed.clear_subscriptions();
    feed.add_subscriptions(subs);
    sched.advance(DEFAULT_BATCH);

    let sent = channel.take_sent_messages();
    assert!(sent.len() > 1);

    let mut seen_symbols = BTreeSet::new();
    for (idx, frame) in sent.iter().enumerate() {
        assert_eq!(frame.message_type, "FEED_SUBSCRIPTION");
        if idx == 0 {
            assert_eq!(frame.payload.get("reset"), Some(&json!(true)));
        } else {
            assert!(!frame.payload.contains_key("reset"));
        }

        let adds = frame
            .payload
            .get("add")
            .and_then(Value::as_array)
            .expect("add array");
        assert!(!adds.is_empty());

        let mut chunk_bytes = 0usize;
        let mut last_entry_bytes = 0usize;
        for entry in adds {
            // The estimate for an entry without `fromTime` is one less than its JSON length.
            let sz = serde_json::to_string(entry).expect("ser").len() - 1;
            chunk_bytes += sz;
            last_entry_bytes = sz;

            let sym = entry
                .get("symbol")
                .and_then(Value::as_str)
                .expect("symbol")
                .to_owned();
            assert!(
                seen_symbols.insert(sym),
                "duplicate symbol in chunked frames"
            );
        }
        assert!(
            chunk_bytes < limit + last_entry_bytes,
            "chunk size {chunk_bytes} exceeded limit {limit} + one entry ({last_entry_bytes})"
        );
    }

    assert_eq!(seen_symbols.len(), count);
    assert_eq!(feed.subscriptions().len(), count);
}

#[test]
fn subscriptions_keep_the_order_they_were_added_in() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    let sub = |symbol: &str, from_time| FeedSubscription {
        event_type: "Candle".to_owned(),
        symbol: symbol.to_owned(),
        from_time,
        source: None,
    };
    feed.add_subscriptions([sub("Z", None), sub("A", None), sub("M", None)]);
    sched.advance(DEFAULT_BATCH);
    // Replacing keeps the position; removing and adding again moves to the end.
    feed.add_subscriptions([sub("Z", Some(1))]);
    feed.remove_subscriptions([sub("A", None)]);
    feed.add_subscriptions([sub("A", None)]);
    sched.advance(DEFAULT_BATCH);

    assert_eq!(
        feed.subscriptions(),
        [sub("Z", Some(1)), sub("M", None), sub("A", None)]
    );
}

#[test]
fn remove_pending_when_the_channel_reopens_is_applied() {
    let (_client, feed, channel, sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);
    let quote = |symbol: &str| FeedSubscription {
        event_type: "Quote".to_owned(),
        symbol: symbol.to_owned(),
        from_time: None,
        source: None,
    };
    feed.add_subscriptions([quote("A"), quote("B")]);
    sched.advance(DEFAULT_BATCH);
    channel.set_state(ChannelState::Requested);
    feed.remove_subscriptions([quote("A")]);
    channel.set_state(ChannelState::Opened);

    assert_eq!(feed.subscriptions(), [quote("B")]);
}
