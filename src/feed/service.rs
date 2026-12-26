//! Public handle for the DXLink `FEED` service.

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::core::{
    ChannelOptions, ChannelState, DXLinkChannel, DXLinkClient, Dispatcher, ListenerId, Logger,
};

use super::event::FeedEvent;
use super::state::{FeedInner, FeedState};
use super::stream::{FeedEventStream, StreamInner};
use super::types::{
    FeedAcceptConfig, FeedConfig, FeedContract, FeedOptions, FeedSubscription, StreamPolicy,
};

/// Listener invoked once per `FEED_DATA` message with its decoded event batch.
pub type FeedEventListener = Box<dyn Fn(&[FeedEvent]) + Send + Sync>;

const FEED_SERVICE_NAME: &str = "FEED";

struct FeedHandle {
    inner: Arc<FeedInner>,
}

impl Drop for FeedHandle {
    fn drop(&mut self) {
        self.inner.close();
    }
}

/// Cheaply cloneable handle to a DXLink `FEED` service channel.
///
/// Dropping the last handle (including any [`FeedEventStream`] created from it)
/// closes the underlying channel.
#[derive(Clone)]
pub struct DXLinkFeed {
    handle: Arc<FeedHandle>,
}

impl DXLinkFeed {
    /// Opens a new `FEED` channel on `client` with the given `contract` and `options`.
    pub fn new(client: &dyn DXLinkClient, contract: FeedContract, options: FeedOptions) -> Self {
        let mut params = Map::new();
        params.insert(
            "contract".to_owned(),
            Value::String(contract.as_str().to_owned()),
        );
        if let Some(space) = &options.space {
            params.insert("space".to_owned(), Value::String(space.clone()));
        }
        if let Some(feed) = &options.feed {
            params.insert("feed".to_owned(), Value::String(feed.clone()));
        }

        let channel = client.open_channel(FEED_SERVICE_NAME, params, ChannelOptions::default());
        let channel_id = channel.id();
        let logger = Logger::new(format!("DXLinkFeed({channel_id})"), options.log_level);

        let inner = Arc::new(FeedInner {
            channel: Arc::clone(&channel),
            scheduler: client.scheduler(),
            contract,
            options,
            logger,
            batch_timer_key: format!("feed:{channel_id}:batch"),
            dispatcher: Dispatcher::new(FeedState::new()),
        });

        let weak_state = Arc::downgrade(&inner);
        channel.add_state_change_listener(Box::new(move |new_state, _prev| {
            if let Some(inner) = weak_state.upgrade() {
                inner.on_channel_state(new_state);
            }
        }));

        let weak_msg = Arc::downgrade(&inner);
        channel.add_message_listener(Box::new(move |msg| {
            if let Some(inner) = weak_msg.upgrade() {
                inner.on_channel_message(msg);
            }
        }));

        inner.sync_channel_state();

        Self {
            handle: Arc::new(FeedHandle { inner }),
        }
    }

    /// Returns the underlying channel identifier.
    pub fn id(&self) -> u64 {
        self.handle.inner.channel.id()
    }

    /// Returns the feed contract.
    pub fn contract(&self) -> FeedContract {
        self.handle.inner.contract
    }

    /// Returns the underlying channel handle.
    pub fn channel(&self) -> Arc<dyn DXLinkChannel> {
        Arc::clone(&self.handle.inner.channel)
    }

    /// Returns the current channel state.
    pub fn state(&self) -> ChannelState {
        self.handle.inner.dispatcher.read(|s| s.state)
    }

    /// Sets the accepted feed configuration and sends `FEED_SETUP` if applicable.
    pub fn configure(&self, config: FeedAcceptConfig) {
        self.handle.inner.configure(config);
    }

    /// Returns the latest server-confirmed feed configuration.
    pub fn config(&self) -> FeedConfig {
        self.handle.inner.dispatcher.read(|s| s.config.clone())
    }

    /// Returns the currently active subscriptions.
    pub fn subscriptions(&self) -> Vec<FeedSubscription> {
        self.handle
            .inner
            .dispatcher
            .read(|s| s.subscriptions.values().cloned().collect())
    }

    /// Enqueues subscriptions to be added in the next batch.
    pub fn add_subscriptions(&self, subscriptions: impl IntoIterator<Item = FeedSubscription>) {
        self.handle.inner.add_subscriptions(subscriptions);
    }

    /// Enqueues subscriptions to be removed in the next batch.
    pub fn remove_subscriptions(&self, subscriptions: impl IntoIterator<Item = FeedSubscription>) {
        self.handle.inner.remove_subscriptions(subscriptions);
    }

    /// Clears all active and pending subscriptions and schedules a `reset: true` frame.
    pub fn clear_subscriptions(&self) {
        self.handle.inner.clear_subscriptions();
    }

    /// Closes the feed and its underlying channel.
    pub fn close(&self) {
        self.handle.inner.close();
    }

    /// Registers a listener for channel state changes `(new_state, prev_state)`.
    pub fn add_state_change_listener(
        &self,
        listener: Box<dyn Fn(ChannelState, ChannelState) + Send + Sync>,
    ) -> ListenerId {
        self.handle.inner.dispatcher.transact(|s, _| {
            if s.state == ChannelState::Closed {
                ListenerId::next()
            } else {
                s.state_listeners.add(listener)
            }
        })
    }

    /// Removes a previously registered state change listener.
    pub fn remove_state_change_listener(&self, id: ListenerId) {
        self.handle.inner.dispatcher.transact(|s, effects| {
            s.state_listeners.remove(id, effects);
        });
    }

    /// Registers a listener for `FEED_CONFIG` updates.
    pub fn add_config_change_listener(
        &self,
        listener: Box<dyn Fn(&FeedConfig) + Send + Sync>,
    ) -> ListenerId {
        self.handle.inner.dispatcher.transact(|s, _| {
            if s.state == ChannelState::Closed {
                ListenerId::next()
            } else {
                s.config_listeners.add(listener)
            }
        })
    }

    /// Removes a previously registered config change listener.
    pub fn remove_config_change_listener(&self, id: ListenerId) {
        self.handle.inner.dispatcher.transact(|s, effects| {
            s.config_listeners.remove(id, effects);
        });
    }

    /// Registers a listener invoked once per `FEED_DATA` message with its decoded batch.
    pub fn add_event_listener(&self, listener: FeedEventListener) -> ListenerId {
        self.handle.inner.dispatcher.transact(|s, _| {
            if s.state == ChannelState::Closed {
                ListenerId::next()
            } else {
                s.event_listeners.add(listener)
            }
        })
    }

    /// Removes a previously registered event listener.
    pub fn remove_event_listener(&self, id: ListenerId) {
        self.handle.inner.dispatcher.transact(|s, effects| {
            s.event_listeners.remove(id, effects);
        });
    }

    /// Creates an async stream of decoded event batches with the given backpressure `policy`.
    pub fn event_stream(&self, policy: StreamPolicy) -> FeedEventStream {
        let id = ListenerId::next();
        let stream_inner = self.handle.inner.dispatcher.transact(|s, _| {
            let closed = s.state == ChannelState::Closed;
            let inner = Arc::new(StreamInner::new(policy, closed));
            if !closed {
                s.streams.push((id, Arc::clone(&inner)));
            }
            inner
        });
        FeedEventStream::new(id, stream_inner, self.clone())
    }

    pub(crate) fn unregister_stream(&self, id: ListenerId) {
        self.handle.inner.dispatcher.transact(|s, _| {
            if let Some(pos) = s.streams.iter().position(|(k, _)| *k == id) {
                s.streams.remove(pos);
            }
        });
    }
}
