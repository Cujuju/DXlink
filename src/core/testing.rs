use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value};

use super::dispatcher::lock_mutex;
use super::{
    AuthState, ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, ConnectionDetails,
    ConnectionState, DXLinkChannel, DXLinkClient, DXLinkError, Dispatcher, ErrorType, ListenerId,
    Listeners, Scheduler, SendErrorFailure,
};

struct ScheduledTask {
    due: Duration,
    seq: u64,
    callback: Box<dyn FnOnce() + Send>,
}

#[derive(Default)]
struct ManualSchedulerState {
    now: Duration,
    next_seq: u64,
    tasks: HashMap<String, ScheduledTask>,
}

/// Virtual-clock [`Scheduler`] for deterministic unit tests.
#[derive(Default)]
pub(crate) struct ManualScheduler {
    inner: Mutex<ManualSchedulerState>,
}

impl ManualScheduler {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn now(&self) -> Duration {
        lock_mutex(&self.inner).now
    }

    /// Advances virtual time by `delta`, running due callbacks in time order,
    /// including callbacks scheduled while advancing.
    pub(crate) fn advance(&self, delta: Duration) {
        let target = {
            let state = lock_mutex(&self.inner);
            state.now.saturating_add(delta)
        };

        loop {
            let next = {
                let mut state = lock_mutex(&self.inner);
                let due_key = state
                    .tasks
                    .iter()
                    .filter(|(_, t)| t.due <= target)
                    .min_by_key(|(_, t)| (t.due, t.seq))
                    .map(|(k, _)| k.clone());

                if let Some(key) = due_key {
                    state.tasks.remove(&key).map(|task| {
                        state.now = task.due;
                        task.callback
                    })
                } else {
                    state.now = target;
                    None
                }
            };

            let Some(callback) = next else {
                break;
            };
            callback();
        }
    }
}

impl Scheduler for ManualScheduler {
    fn schedule(&self, callback: Box<dyn FnOnce() + Send>, delay: Duration, key: &str) {
        let mut state = lock_mutex(&self.inner);
        state.next_seq = state.next_seq.wrapping_add(1);
        let due = state.now.saturating_add(delay);
        let seq = state.next_seq;
        state
            .tasks
            .insert(key.to_owned(), ScheduledTask { due, seq, callback });
    }

    fn cancel(&self, key: &str) {
        lock_mutex(&self.inner).tasks.remove(key);
    }

    fn clear(&self) {
        lock_mutex(&self.inner).tasks.clear();
    }

    fn has(&self, key: &str) -> bool {
        lock_mutex(&self.inner).tasks.contains_key(key)
    }
}

type MessageListenerFn = dyn Fn(&ChannelMessage) + Send + Sync;
type ChannelStateListenerFn = dyn Fn(ChannelState, ChannelState) + Send + Sync;
type ErrorListenerFn = dyn Fn(&DXLinkError) + Send + Sync;
type ConnStateListenerFn = dyn Fn(ConnectionState, ConnectionState) + Send + Sync;
type AuthStateListenerFn = dyn Fn(AuthState, AuthState) + Send + Sync;

struct MockChannelState {
    state: ChannelState,
    sent_messages: Vec<ChannelMessage>,
    sent_errors: Vec<(ErrorType, String)>,
    message_listeners: Listeners<MessageListenerFn>,
    state_listeners: Listeners<ChannelStateListenerFn>,
    error_listeners: Listeners<ErrorListenerFn>,
    open_while_attaching: bool,
    on_next_send: Option<Box<dyn FnOnce() + Send>>,
}

/// Test double implementing [`DXLinkChannel`].
pub(crate) struct MockChannel {
    id: u64,
    service: String,
    parameters: Map<String, Value>,
    options: ChannelOptions,
    inner: Arc<Dispatcher<MockChannelState>>,
}

impl MockChannel {
    pub(crate) fn new(
        id: u64,
        service: impl Into<String>,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Self {
        Self {
            id,
            service: service.into(),
            parameters,
            options,
            inner: Arc::new(Dispatcher::new(MockChannelState {
                state: ChannelState::Requested,
                sent_messages: Vec::new(),
                sent_errors: Vec::new(),
                message_listeners: Listeners::new(),
                state_listeners: Listeners::new(),
                error_listeners: Listeners::new(),
                open_while_attaching: false,
                on_next_send: None,
            })),
        }
    }

    pub(crate) fn options(&self) -> ChannelOptions {
        self.options
    }

    /// Runs `hook` inside the next `send`, while the sending service is still dispatching.
    pub(crate) fn on_next_send(&self, hook: Box<dyn FnOnce() + Send>) {
        self.inner.transact(|s, _| s.on_next_send = Some(hook));
    }

    pub(crate) fn sent_messages(&self) -> Vec<ChannelMessage> {
        self.inner.read(|s| s.sent_messages.clone())
    }

    pub(crate) fn take_sent_messages(&self) -> Vec<ChannelMessage> {
        self.inner
            .transact(|s, _| std::mem::take(&mut s.sent_messages))
    }

    pub(crate) fn sent_errors(&self) -> Vec<(ErrorType, String)> {
        self.inner.read(|s| s.sent_errors.clone())
    }

    pub(crate) fn push_message(&self, message: ChannelMessage) {
        let msg = Arc::new(message);
        self.inner.transact(|s, effects| {
            if s.state == ChannelState::Closed {
                return;
            }
            for id in s.message_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                let msg = Arc::clone(&msg);
                effects.push(move || {
                    let listener = inner.read(|s| s.message_listeners.get(id));
                    if let Some(l) = listener {
                        l(&msg);
                    }
                });
            }
        });
    }

    pub(crate) fn set_state(&self, new_state: ChannelState) {
        self.inner.transact(|s, effects| {
            let prev = s.state;
            if prev == new_state {
                return;
            }
            s.state = new_state;
            for id in s.state_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                effects.push(move || {
                    let listener = inner.read(|s| s.state_listeners.get(id));
                    if let Some(l) = listener {
                        l(new_state, prev);
                    }
                });
            }
        });
    }

    pub(crate) fn push_error(&self, error: DXLinkError) {
        let err = Arc::new(error);
        self.inner.transact(|s, effects| {
            for id in s.error_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                let err = Arc::clone(&err);
                effects.push(move || {
                    let listener = inner.read(|s| s.error_listeners.get(id));
                    if let Some(l) = listener {
                        l(&err);
                    }
                });
            }
        });
    }
}

impl DXLinkChannel for MockChannel {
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
        self.inner.transact(|s, effects| {
            if s.state != ChannelState::Opened {
                return Err(ChannelNotReady);
            }
            s.sent_messages.push(message);
            if let Some(hook) = s.on_next_send.take() {
                effects.push(hook);
            }
            Ok(())
        })
    }

    fn send_error(&self, error_type: ErrorType, message: &str) -> Result<(), SendErrorFailure> {
        if error_type.is_client_side() {
            return Err(SendErrorFailure::ClientSideErrorType(error_type));
        }
        self.inner.transact(|s, _| {
            if s.state != ChannelState::Opened {
                return Err(SendErrorFailure::NotReady);
            }
            s.sent_errors.push((error_type, message.to_owned()));
            Ok(())
        })
    }

    fn state(&self) -> ChannelState {
        self.inner.read(|s| s.state)
    }

    fn close(&self) {
        self.inner.transact(|s, effects| {
            let prev = s.state;
            if prev == ChannelState::Closed {
                return;
            }
            s.state = ChannelState::Closed;
            let state_listeners = s.state_listeners.snapshot();
            s.message_listeners.clear(effects);
            s.state_listeners.clear(effects);
            for (_, listener) in state_listeners {
                effects.push(move || listener(ChannelState::Closed, prev));
            }
        });
    }

    fn add_message_listener(&self, listener: Box<MessageListenerFn>) -> ListenerId {
        self.inner
            .transact(|s, _| s.message_listeners.add(listener))
    }

    fn add_state_change_listener(&self, listener: Box<ChannelStateListenerFn>) -> ListenerId {
        self.inner.transact(|s, _| {
            if std::mem::take(&mut s.open_while_attaching) {
                s.state = ChannelState::Opened;
            }
            s.state_listeners.add(listener)
        })
    }

    fn add_error_listener(&self, listener: Box<ErrorListenerFn>) -> ListenerId {
        self.inner.transact(|s, _| s.error_listeners.add(listener))
    }

    fn remove_message_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.message_listeners.remove(id, effects);
        });
    }

    fn remove_state_change_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.state_listeners.remove(id, effects);
        });
    }

    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.error_listeners.remove(id, effects);
        });
    }
}

struct MockClientState {
    connection_state: ConnectionState,
    auth_state: AuthState,
    connection_details: ConnectionDetails,
    connected_url: Option<String>,
    auth_token: Option<String>,
    next_channel_id: u64,
    channels: Vec<Arc<MockChannel>>,
    open_while_attaching: bool,
    connection_state_listeners: Listeners<ConnStateListenerFn>,
    auth_state_listeners: Listeners<AuthStateListenerFn>,
    error_listeners: Listeners<ErrorListenerFn>,
}

/// Test double implementing [`DXLinkClient`], backed by [`ManualScheduler`].
pub(crate) struct MockClient {
    scheduler: Arc<ManualScheduler>,
    inner: Arc<Dispatcher<MockClientState>>,
}

impl Default for MockClient {
    fn default() -> Self {
        Self::new()
    }
}

impl MockClient {
    pub(crate) fn new() -> Self {
        Self {
            scheduler: Arc::new(ManualScheduler::new()),
            inner: Arc::new(Dispatcher::new(MockClientState {
                connection_state: ConnectionState::NotConnected,
                auth_state: AuthState::Unauthorized,
                connection_details: ConnectionDetails {
                    protocol_version: "0.1".to_owned(),
                    client_version: "test".to_owned(),
                    server_version: None,
                    client_keepalive_timeout: None,
                    server_keepalive_timeout: None,
                },
                connected_url: None,
                auth_token: None,
                next_channel_id: 1,
                channels: Vec::new(),
                open_while_attaching: false,
                connection_state_listeners: Listeners::new(),
                auth_state_listeners: Listeners::new(),
                error_listeners: Listeners::new(),
            })),
        }
    }

    pub(crate) fn manual_scheduler(&self) -> Arc<ManualScheduler> {
        Arc::clone(&self.scheduler)
    }

    /// Makes later channels open just before their first state listener is attached.
    pub(crate) fn open_channels_while_attaching(&self) {
        self.inner.transact(|s, _| s.open_while_attaching = true);
    }

    pub(crate) fn channels(&self) -> Vec<Arc<MockChannel>> {
        self.inner.read(|s| s.channels.clone())
    }

    pub(crate) fn set_connection_state(&self, new_state: ConnectionState) {
        self.inner.transact(|s, effects| {
            let prev = s.connection_state;
            if prev == new_state {
                return;
            }
            s.connection_state = new_state;
            for id in s.connection_state_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                effects.push(move || {
                    let listener = inner.read(|s| s.connection_state_listeners.get(id));
                    if let Some(l) = listener {
                        l(new_state, prev);
                    }
                });
            }
        });
    }

    pub(crate) fn set_auth_state(&self, new_state: AuthState) {
        self.inner.transact(|s, effects| {
            let prev = s.auth_state;
            s.auth_state = new_state;
            for id in s.auth_state_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                effects.push(move || {
                    let listener = inner.read(|s| s.auth_state_listeners.get(id));
                    if let Some(l) = listener {
                        l(new_state, prev);
                    }
                });
            }
        });
    }

    pub(crate) fn push_error(&self, error: DXLinkError) {
        let err = Arc::new(error);
        self.inner.transact(|s, effects| {
            for id in s.error_listeners.ids() {
                let inner = Arc::clone(&self.inner);
                let err = Arc::clone(&err);
                effects.push(move || {
                    let listener = inner.read(|s| s.error_listeners.get(id));
                    if let Some(l) = listener {
                        l(&err);
                    }
                });
            }
        });
    }
}

impl DXLinkClient for MockClient {
    fn connect(&self, url: &str) {
        self.inner.transact(|s, _| {
            s.connected_url = Some(url.to_owned());
        });
        self.set_connection_state(ConnectionState::Connecting);
    }

    fn reconnect(&self) {
        if self.connection_state() != ConnectionState::NotConnected {
            self.set_connection_state(ConnectionState::Connecting);
        }
    }

    fn disconnect(&self) {
        self.set_connection_state(ConnectionState::NotConnected);
        self.set_auth_state(AuthState::Unauthorized);
    }

    fn close(&self) {
        self.disconnect();
    }

    fn connection_details(&self) -> ConnectionDetails {
        self.inner.read(|s| s.connection_details.clone())
    }

    fn connection_state(&self) -> ConnectionState {
        self.inner.read(|s| s.connection_state)
    }

    fn auth_state(&self) -> AuthState {
        self.inner.read(|s| s.auth_state)
    }

    fn scheduler(&self) -> Arc<dyn Scheduler> {
        Arc::clone(&self.scheduler) as Arc<dyn Scheduler>
    }

    fn set_auth_token(&self, token: &str) {
        self.inner.transact(|s, _| {
            s.auth_token = Some(token.to_owned());
        });
    }

    fn open_channel(
        &self,
        service: &str,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Arc<dyn DXLinkChannel> {
        let ch = self.inner.transact(|s, _| {
            let id = s.next_channel_id;
            s.next_channel_id += 2;
            let ch = Arc::new(MockChannel::new(id, service, parameters, options));
            ch.inner
                .transact(|c, _| c.open_while_attaching = s.open_while_attaching);
            s.channels.push(Arc::clone(&ch));
            ch
        });
        ch as Arc<dyn DXLinkChannel>
    }

    fn add_connection_state_change_listener(
        &self,
        listener: Box<ConnStateListenerFn>,
    ) -> ListenerId {
        self.inner
            .transact(|s, _| s.connection_state_listeners.add(listener))
    }

    fn remove_connection_state_change_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.connection_state_listeners.remove(id, effects);
        });
    }

    fn add_auth_state_change_listener(&self, listener: Box<AuthStateListenerFn>) -> ListenerId {
        self.inner
            .transact(|s, _| s.auth_state_listeners.add(listener))
    }

    fn remove_auth_state_change_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.auth_state_listeners.remove(id, effects);
        });
    }

    fn add_error_listener(&self, listener: Box<ErrorListenerFn>) -> ListenerId {
        self.inner.transact(|s, _| s.error_listeners.add(listener))
    }

    fn remove_error_listener(&self, id: ListenerId) {
        self.inner.transact(|s, effects| {
            s.error_listeners.remove(id, effects);
        });
    }
}
