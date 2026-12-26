use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::core::{ChannelState, DXLinkChannel};

use super::{config_msg, data_msg, setup_feed};
use crate::feed::{FeedContract, FeedEvent, FeedOptions, StreamPolicy};

#[test]
fn full_data_preserves_i64_above_2_53_and_nan_string() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let received: Arc<Mutex<Vec<Vec<FeedEvent>>>> = Arc::new(Mutex::new(Vec::new()));
    let recv_cb = Arc::clone(&received);
    feed.add_event_listener(Box::new(move |batch| {
        recv_cb.lock().expect("lock").push(batch.to_vec());
    }));

    channel.set_state(ChannelState::Opened);
    let big_int: i64 = (1_i64 << 53) + 77;
    channel.push_message(data_msg(json!([
        {
            "eventType": "Trade",
            "eventSymbol": "AAPL",
            "index": big_int,
            "price": "NaN"
        }
    ])));

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 1);
    let ev = &batches[0][0];
    assert_eq!(ev.event_type(), "Trade");
    assert_eq!(ev.get("index").and_then(Value::as_i64), Some(big_int));
    assert_eq!(ev.get("price").and_then(Value::as_str), Some("NaN"));
}

#[test]
fn compact_multi_pair_and_config_arriving_after_subscribing() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let received: Arc<Mutex<Vec<Vec<FeedEvent>>>> = Arc::new(Mutex::new(Vec::new()));
    let recv_cb = Arc::clone(&received);
    feed.add_event_listener(Box::new(move |batch| {
        recv_cb.lock().expect("lock").push(batch.to_vec());
    }));

    channel.set_state(ChannelState::Opened);
    channel.push_message(config_msg(json!({
        "dataFormat": "COMPACT",
        "eventFields": {
            "Quote": ["eventSymbol", "bidPrice"],
            "Trade": ["eventSymbol", "index", "price"]
        }
    })));

    let big_int: i64 = (1_i64 << 53) + 99;
    channel.push_message(data_msg(json!([
        "Quote",
        ["AAPL", "NaN", "MSFT", 410.5],
        "Trade",
        ["AAPL", big_int, 189.25]
    ])));

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 3);
    assert_eq!(batches[0][0].event_type(), "Quote");
    assert_eq!(
        batches[0][0].get("bidPrice").and_then(Value::as_str),
        Some("NaN")
    );
    assert_eq!(
        batches[0][1].get("eventSymbol").and_then(Value::as_str),
        Some("MSFT")
    );
    assert_eq!(batches[0][2].event_type(), "Trade");
    assert_eq!(
        batches[0][2].get("index").and_then(Value::as_i64),
        Some(big_int)
    );

    // A later FEED_CONFIG updates Quote fields; subsequent COMPACT uses the new schema.
    drop(batches);
    channel.push_message(config_msg(json!({
        "eventFields": {
            "Quote": ["eventSymbol", "askPrice"]
        }
    })));
    channel.push_message(data_msg(json!(["Quote", ["NVDA", 125.0]])));

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 2);
    assert_eq!(
        batches[1][0].get("askPrice").and_then(Value::as_f64),
        Some(125.0)
    );
    assert!(batches[1][0].get("bidPrice").is_none());
}

#[test]
fn compact_bad_pair_and_unknown_type_drop_only_bad_pair() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let received: Arc<Mutex<Vec<Vec<FeedEvent>>>> = Arc::new(Mutex::new(Vec::new()));
    let recv_cb = Arc::clone(&received);
    feed.add_event_listener(Box::new(move |batch| {
        recv_cb.lock().expect("lock").push(batch.to_vec());
    }));

    channel.set_state(ChannelState::Opened);
    channel.push_message(config_msg(json!({
        "dataFormat": "COMPACT",
        "eventFields": {
            "Quote": ["eventSymbol", "bidPrice"]
        }
    })));

    // Unknown event type + bad value count (3 not multiple of 2) + good pair.
    channel.push_message(data_msg(json!([
        "UnknownType",
        ["X", 1],
        "Quote",
        ["BAD", 1.0, "TRAILING"],
        "Quote",
        ["GOOD", 42.0]
    ])));

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 1);
    assert_eq!(
        batches[0][0].get("eventSymbol").and_then(Value::as_str),
        Some("GOOD")
    );
}

#[test]
fn format_mismatch_is_dropped_both_directions() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let count = Arc::new(Mutex::new(0usize));
    let count_cb = Arc::clone(&count);
    feed.add_event_listener(Box::new(move |batch| {
        *count_cb.lock().expect("lock") += batch.len();
    }));

    channel.set_state(ChannelState::Opened);
    // Default config is FULL; sending COMPACT data is dropped.
    channel.push_message(data_msg(json!(["Quote", ["AAPL", 100.0]])));
    assert_eq!(*count.lock().expect("lock"), 0);

    // Switch to COMPACT; sending FULL data is dropped.
    channel.push_message(config_msg(json!({
        "dataFormat": "COMPACT",
        "eventFields": { "Quote": ["eventSymbol", "bidPrice"] }
    })));
    channel.push_message(data_msg(json!([
        { "eventType": "Quote", "eventSymbol": "AAPL", "bidPrice": 100.0 }
    ])));
    assert_eq!(*count.lock().expect("lock"), 0);
}

#[tokio::test]
async fn stream_unbounded_delivers_all_and_ends_after_queued_on_close() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let mut stream = feed.event_stream(StreamPolicy::Unbounded);

    channel.set_state(ChannelState::Opened);
    channel.push_message(data_msg(
        json!([{ "eventType": "Quote", "eventSymbol": "A" }]),
    ));
    channel.push_message(data_msg(
        json!([{ "eventType": "Quote", "eventSymbol": "B" }]),
    ));
    feed.close();

    let first = stream.next().await.expect("first batch");
    assert_eq!(
        first[0].get("eventSymbol").and_then(Value::as_str),
        Some("A")
    );
    let second = stream.next().await.expect("second batch");
    assert_eq!(
        second[0].get("eventSymbol").and_then(Value::as_str),
        Some("B")
    );
    assert!(stream.next().await.is_none());
    assert_eq!(stream.dropped_batches(), 0);
}

#[tokio::test]
async fn stream_bounded_drops_oldest_and_treats_zero_as_one() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let mut s2 = feed.event_stream(StreamPolicy::Bounded(2));
    let mut s0 = feed.event_stream(StreamPolicy::Bounded(0));

    channel.set_state(ChannelState::Opened);
    for sym in ["A", "B", "C"] {
        channel.push_message(data_msg(
            json!([{ "eventType": "Quote", "eventSymbol": sym }]),
        ));
    }
    feed.close();

    assert_eq!(s2.dropped_batches(), 1);
    let b1 = s2.next().await.expect("b1");
    let b2 = s2.next().await.expect("b2");
    assert_eq!(b1[0].get("eventSymbol").and_then(Value::as_str), Some("B"));
    assert_eq!(b2[0].get("eventSymbol").and_then(Value::as_str), Some("C"));
    assert!(s2.next().await.is_none());

    assert_eq!(s0.dropped_batches(), 2);
    let only = s0.next().await.expect("only");
    assert_eq!(
        only[0].get("eventSymbol").and_then(Value::as_str),
        Some("C")
    );
    assert!(s0.next().await.is_none());
}

#[tokio::test]
async fn stream_counts_as_feed_handle_and_drop_unregisters() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    channel.set_state(ChannelState::Opened);

    let stream = feed.event_stream(StreamPolicy::Unbounded);
    let dropped_stream = feed.event_stream(StreamPolicy::Unbounded);
    drop(dropped_stream);

    // Dropping DXLinkFeed while a stream is alive keeps the channel open.
    drop(feed);
    assert_eq!(channel.state(), ChannelState::Opened);

    // Dropping the last stream closes the channel.
    drop(stream);
    assert_eq!(channel.state(), ChannelState::Closed);
}

#[test]
fn compact_bad_first_pair_drops_only_that_pair() {
    let (_client, feed, channel, _sched) = setup_feed(FeedContract::Auto, FeedOptions::default());
    let received: Arc<Mutex<Vec<FeedEvent>>> = Arc::default();
    let sink = Arc::clone(&received);
    feed.add_event_listener(Box::new(move |batch| {
        sink.lock().unwrap().extend_from_slice(batch);
    }));
    channel.set_state(ChannelState::Opened);
    channel.push_message(config_msg(json!({
        "dataFormat": "COMPACT",
        "eventFields": { "Quote": ["eventSymbol"] }
    })));
    channel.push_message(data_msg(json!([{}, [], "Quote", ["AAPL"]])));

    let symbols: Vec<_> = received
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.event_symbol().map(str::to_owned))
        .collect();
    assert_eq!(symbols, [Some("AAPL".to_owned())]);
}
