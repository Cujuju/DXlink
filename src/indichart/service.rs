use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::core::{
    ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, DXLinkChannel, DXLinkClient,
    Dispatcher, ListenerId, LogLevel, Logger, push_send,
};

use super::inner::{
    IndiChartState, Inner, ListenerFn, StateListenerFn, build_subscription_message,
};
use super::meta::IndicatorState;
use super::results::{IndiChartCandleSnapshot, IndiChartIndicatorsSnapshot, IndiChartUpdate};
use super::types::{
    IndiChartAcceptConfig, IndiChartConfig, IndiChartIndicator, IndiChartSubscription,
    IndicatorsParameters,
};

struct Handle {
    inner: Arc<Inner>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.inner.close();
    }
}

/// Indicator Chart (`INDICHART`) service handle.
///
/// Cheap to clone. Dropping the last handle closes the underlying channel.
#[derive(Clone)]
pub struct DXLinkIndiChart {
    handle: Arc<Handle>,
}

macro_rules! listener_methods {
    ($add:ident, $remove:ident, $field:ident, $ty:ty, $add_doc:literal, $rem_doc:literal) => {
        #[doc = $add_doc]
        pub fn $add(&self, listener: Box<$ty>) -> ListenerId {
            self.handle
                .inner
                .dispatcher
                .transact(|s, _| s.$field.add(listener))
        }

        #[doc = $rem_doc]
        pub fn $remove(&self, id: ListenerId) {
            self.handle.inner.dispatcher.transact(|s, effects| {
                s.$field.remove(id, effects);
            });
        }
    };
}

impl DXLinkIndiChart {
    /// Opens an `INDICHART` channel on `client` with the given indicator definitions.
    pub fn new(
        client: &dyn DXLinkClient,
        indicators: BTreeMap<String, IndiChartIndicator>,
    ) -> Self {
        let mut indicators_map = Map::new();
        for (name, ind) in indicators {
            let mut entry = Map::new();
            entry.insert("lang".to_owned(), Value::String(ind.lang));
            entry.insert("content".to_owned(), Value::String(ind.content));
            indicators_map.insert(name, Value::Object(entry));
        }

        let mut params = Map::new();
        params.insert("indicators".to_owned(), Value::Object(indicators_map));

        let channel = client.open_channel("INDICHART", params, ChannelOptions::default());
        let logger = Logger::new(format!("INDICHART#{}", channel.id()), LogLevel::Warn);

        let inner = Arc::new(Inner {
            channel: Arc::clone(&channel),
            logger,
            dispatcher: Dispatcher::new(IndiChartState::new()),
        });

        let weak_state = Arc::downgrade(&inner);
        channel.add_state_change_listener(Box::new(move |new_state, _| {
            if let Some(inner) = weak_state.upgrade() {
                inner.on_channel_state_change(new_state);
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
            handle: Arc::new(Handle { inner }),
        }
    }

    /// Returns the underlying channel identifier.
    pub fn id(&self) -> u64 {
        self.handle.inner.channel.id()
    }

    /// Returns the underlying channel handle.
    pub fn channel(&self) -> Arc<dyn DXLinkChannel> {
        Arc::clone(&self.handle.inner.channel)
    }

    /// Returns the current channel state.
    pub fn state(&self) -> ChannelState {
        self.handle.inner.channel.state()
    }

    /// Returns the latest server configuration, or `None` until `INDICHART_CONFIG` is received.
    pub fn config(&self) -> Option<IndiChartConfig> {
        self.handle.inner.dispatcher.read(|s| s.config.clone())
    }

    /// Returns the latest indicator states, or `None` until `INDICHART_INDICATORS` is received.
    pub fn indicators(&self) -> Option<BTreeMap<String, IndicatorState>> {
        self.handle.inner.dispatcher.read(|s| s.indicators.clone())
    }

    /// Returns the stored subscription and optional indicator parameters, if set.
    pub fn subscription(&self) -> Option<(IndiChartSubscription, Option<IndicatorsParameters>)> {
        self.handle.inner.dispatcher.read(|s| {
            s.subscription
                .clone()
                .map(|sub| (sub, s.parameters.clone()))
        })
    }

    /// Stores the accepted setup configuration and sends `INDICHART_SETUP` if open.
    pub fn setup(&self, config: IndiChartAcceptConfig) {
        let inner = &self.handle.inner;
        inner.dispatcher.transact(|s, effects| {
            let msg = config.to_setup_message();
            s.accept_config = Some(config);
            if s.channel_state == ChannelState::Opened {
                push_send(effects, &inner.channel, &inner.logger, msg);
            }
        });
    }

    /// Stores the subscription and optional indicator parameters, sending `INDICHART_SUBSCRIPTION` if open.
    pub fn set_subscription(
        &self,
        subscription: IndiChartSubscription,
        parameters: Option<IndicatorsParameters>,
    ) {
        let inner = &self.handle.inner;
        inner.dispatcher.transact(|s, effects| {
            s.subscription = Some(subscription);
            s.parameters = parameters;
            if s.channel_state == ChannelState::Opened
                && let Some(sub) = &s.subscription
                && let Some(msg) = build_subscription_message(sub, s.parameters.as_ref())
            {
                push_send(effects, &inner.channel, &inner.logger, msg);
            }
        });
    }

    /// Updates indicator parameters using the stored subscription; warns and sends nothing if unset.
    pub fn update_indicators_parameters(&self, parameters: IndicatorsParameters) {
        let inner = &self.handle.inner;
        inner.dispatcher.transact(|s, effects| {
            let Some(sub) = s.subscription.as_ref() else {
                inner
                    .logger
                    .warn("cannot update indicator parameters without an active subscription");
                return;
            };
            s.parameters = Some(parameters);
            if s.channel_state == ChannelState::Opened
                && let Some(msg) = build_subscription_message(sub, s.parameters.as_ref())
            {
                push_send(effects, &inner.channel, &inner.logger, msg);
            }
        });
    }

    /// Sends `INDICHART_REMOVE_INDICATORS` for the given names; fails with [`ChannelNotReady`] unless open.
    pub fn remove_indicators(&self, names: Vec<String>) -> Result<(), ChannelNotReady> {
        let inner = &self.handle.inner;
        inner.dispatcher.transact(|s, effects| {
            if s.channel_state != ChannelState::Opened {
                return Err(ChannelNotReady);
            }
            let mut payload = Map::new();
            payload.insert(
                "indicators".to_owned(),
                Value::Array(names.into_iter().map(Value::String).collect()),
            );
            let msg = ChannelMessage::new("INDICHART_REMOVE_INDICATORS", payload);
            push_send(effects, &inner.channel, &inner.logger, msg);
            Ok(())
        })
    }

    /// Closes the INDICHART channel and drops all service listeners.
    pub fn close(&self) {
        self.handle.inner.close();
    }

    listener_methods! { add_state_change_listener, remove_state_change_listener, state_listeners, StateListenerFn, "Registers a listener for channel state changes `(new_state, prev_state)`.", "Removes a previously registered state change listener." }
    listener_methods! { add_config_change_listener, remove_config_change_listener, config_listeners, ListenerFn<IndiChartConfig>, "Registers a listener for `INDICHART_CONFIG` updates.", "Removes a previously registered config change listener." }
    listener_methods! { add_indicators_listener, remove_indicators_listener, indicators_listeners, ListenerFn<BTreeMap<String, IndicatorState>>, "Registers a listener for `INDICHART_INDICATORS` messages.", "Removes a previously registered indicators listener." }
    listener_methods! { add_update_listener, remove_update_listener, update_listeners, ListenerFn<IndiChartUpdate>, "Registers a listener for `INDICHART_UPDATE` messages.", "Removes a previously registered update listener." }
    listener_methods! { add_candle_snapshot_listener, remove_candle_snapshot_listener, candle_snapshot_listeners, ListenerFn<IndiChartCandleSnapshot>, "Registers a listener for `INDICHART_CANDLE_SNAPSHOT` messages.", "Removes a previously registered candle snapshot listener." }
    listener_methods! { add_indicators_snapshot_listener, remove_indicators_snapshot_listener, indicators_snapshot_listeners, ListenerFn<IndiChartIndicatorsSnapshot>, "Registers a listener for `INDICHART_INDICATORS_SNAPSHOT` messages.", "Removes a previously registered indicators snapshot listener." }
}
