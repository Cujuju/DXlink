//! Channel handle over the WebSocket client state.

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::core::{
    ChannelMessage, ChannelNotReady, ChannelState, DXLinkChannel, DXLinkError, ErrorType,
    ListenerId, SendErrorFailure,
};

use super::WireMessage;
use super::client::ClientInner;
use super::client::effects::{send_channel_request, send_frame};
use super::client::state::close_channel_entry;

/// Multiplexed channel handle backed by [`super::DXLinkWebSocketClient`].
#[derive(Clone)]
pub struct DXLinkWebSocketChannel {
    id: u64,
    service: String,
    parameters: Map<String, Value>,
    inner: Arc<ClientInner>,
}

impl DXLinkWebSocketChannel {
    pub(crate) fn new(
        id: u64,
        service: String,
        parameters: Map<String, Value>,
        inner: Arc<ClientInner>,
    ) -> Self {
        Self {
            id,
            service,
            parameters,
            inner,
        }
    }
}

impl DXLinkChannel for DXLinkWebSocketChannel {
    fn id(&self) -> u64 {
        self.id
    }

    fn service(&self) -> &str {
        &self.service
    }

    fn parameters(&self) -> &Map<String, Value> {
        &self.parameters
    }

    fn send(&self, message: ChannelMessage) -> Result<(), ChannelNotReady> {
        self.inner.dispatcher.transact(|s, effects| {
            let is_open = s
                .channels
                .get(&self.id)
                .is_some_and(|ch| ch.state == ChannelState::Opened);
            if !is_open {
                return Err(ChannelNotReady);
            }
            let wire = WireMessage::new(message.message_type, self.id, message.payload);
            send_frame(s, effects, &self.inner, wire);
            Ok(())
        })
    }

    fn send_error(&self, error_type: ErrorType, message: &str) -> Result<(), SendErrorFailure> {
        if error_type.is_client_side() {
            return Err(SendErrorFailure::ClientSideErrorType(error_type));
        }
        self.inner.dispatcher.transact(|s, effects| {
            let is_open = s
                .channels
                .get(&self.id)
                .is_some_and(|ch| ch.state == ChannelState::Opened);
            if !is_open {
                return Err(SendErrorFailure::NotReady);
            }
            let mut payload = Map::new();
            payload.insert(
                "error".to_owned(),
                Value::String(error_type.as_str().to_owned()),
            );
            payload.insert("message".to_owned(), Value::String(message.to_owned()));
            let wire = WireMessage::new("ERROR", self.id, payload);
            send_frame(s, effects, &self.inner, wire);
            Ok(())
        })
    }

    fn state(&self) -> ChannelState {
        self.inner.dispatcher.read(|s| {
            s.channels
                .get(&self.id)
                .map_or(ChannelState::Closed, |ch| ch.state)
        })
    }

    fn open(&self) {
        self.inner.dispatcher.transact(|s, effects| {
            let Some(ch) = s.channels.get_mut(&self.id) else {
                return;
            };
            if ch.opened_by_owner || ch.state == ChannelState::Closed {
                return;
            }
            ch.opened_by_owner = true;
            if s.can_request_channels() {
                send_channel_request(s, effects, &self.inner, self.id);
            }
        });
    }

    fn close(&self) {
        self.inner.dispatcher.transact(|s, effects| {
            let was_opened = s
                .channels
                .get(&self.id)
                .is_some_and(|ch| ch.opened_by_owner);
            if !close_channel_entry(s, effects, &self.inner, self.id) {
                return;
            }
            if was_opened && s.connector.is_some() {
                let wire = WireMessage::new("CHANNEL_CANCEL", self.id, Map::new());
                send_frame(s, effects, &self.inner, wire);
            }
        });
    }

    fn add_message_listener(
        &self,
        listener: Box<dyn Fn(&ChannelMessage) + Send + Sync>,
    ) -> ListenerId {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.message_listeners.add(listener)
            } else {
                effects.push(move || drop(listener));
                ListenerId::next()
            }
        })
    }

    fn add_state_change_listener(
        &self,
        listener: Box<dyn Fn(ChannelState, ChannelState) + Send + Sync>,
    ) -> ListenerId {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.state_listeners.add(listener)
            } else {
                effects.push(move || drop(listener));
                ListenerId::next()
            }
        })
    }

    fn add_error_listener(&self, listener: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.error_listeners.add(listener)
            } else {
                effects.push(move || drop(listener));
                ListenerId::next()
            }
        })
    }

    fn remove_message_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.message_listeners.remove(id, effects);
            }
        });
    }

    fn remove_state_change_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.state_listeners.remove(id, effects);
            }
        });
    }

    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.dispatcher.transact(|s, effects| {
            if let Some(ch) = s.channels.get_mut(&self.id) {
                ch.error_listeners.remove(id, effects);
            }
        });
    }
}
