//! Tests for the FEED service.

mod data_and_stream;
mod lifecycle;
mod subscriptions;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::core::ChannelMessage;
use crate::core::testing::{ManualScheduler, MockChannel, MockClient};

use super::{DXLinkFeed, FeedContract, FeedOptions};

pub(crate) fn setup_feed(
    contract: FeedContract,
    options: FeedOptions,
) -> (
    MockClient,
    DXLinkFeed,
    Arc<MockChannel>,
    Arc<ManualScheduler>,
) {
    let client = MockClient::new();
    let feed = DXLinkFeed::new(&client, contract, options);
    let channel = client
        .channels()
        .into_iter()
        .next()
        .expect("channel opened");
    let scheduler = client.manual_scheduler();
    (client, feed, channel, scheduler)
}

pub(crate) fn msg(message_type: &str, value: Value) -> ChannelMessage {
    let payload = match value {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    ChannelMessage::new(message_type, payload)
}

pub(crate) fn config_msg(value: Value) -> ChannelMessage {
    msg("FEED_CONFIG", value)
}

pub(crate) fn data_msg(data: Value) -> ChannelMessage {
    msg("FEED_DATA", json!({ "data": data }))
}

pub(crate) const DEFAULT_BATCH: Duration = Duration::from_millis(100);
