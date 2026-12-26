use std::sync::Arc;

use serde_json::{Map, Value};

use super::{
    AuthState, ChannelMessage, ChannelNotReady, ChannelOptions, ChannelState, ConnectionDetails,
    ConnectionState, DXLinkError, ErrorType, ListenerId, Scheduler, SendErrorFailure,
};

/// Multiplexed service channel over a DXLink connection.
pub trait DXLinkChannel: Send + Sync {
    /// Returns the unique channel identifier.
    fn id(&self) -> u64;

    /// Returns the service name (e.g. `"FEED"`, `"DOM"`).
    fn service(&self) -> &str;

    /// Returns the parameters used to open this channel.
    fn parameters(&self) -> &Map<String, Value>;

    /// Sends a message on this channel; fails with [`ChannelNotReady`] unless `Opened`.
    fn send(&self, message: ChannelMessage) -> Result<(), ChannelNotReady>;

    /// Sends a protocol error on this channel.
    fn send_error(&self, error_type: ErrorType, message: &str) -> Result<(), SendErrorFailure>;

    /// Returns the current channel state.
    fn state(&self) -> ChannelState;

    /// Requests a channel made by [`DXLinkClient::prepare_channel`]. Later calls do nothing.
    fn open(&self);

    /// Closes the channel.
    fn close(&self);

    /// Registers a listener for inbound channel messages.
    fn add_message_listener(
        &self,
        listener: Box<dyn Fn(&ChannelMessage) + Send + Sync>,
    ) -> ListenerId;

    /// Registers a listener for channel state changes `(new_state, prev_state)`.
    fn add_state_change_listener(
        &self,
        listener: Box<dyn Fn(ChannelState, ChannelState) + Send + Sync>,
    ) -> ListenerId;

    /// Registers a listener for channel errors.
    fn add_error_listener(&self, listener: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId;

    /// Removes a previously registered message listener.
    fn remove_message_listener(&self, id: ListenerId);

    /// Removes a previously registered state change listener.
    fn remove_state_change_listener(&self, id: ListenerId);

    /// Removes a previously registered error listener.
    fn remove_error_listener(&self, id: ListenerId);
}

/// DXLink client managing transport connection, authorization, and channels.
pub trait DXLinkClient: Send + Sync {
    /// Connects to the given server URL.
    fn connect(&self, url: &str);

    /// Reconnects to the current server URL if connected or connecting.
    fn reconnect(&self);

    /// Disconnects from the server.
    fn disconnect(&self);

    /// Closes the client (same as [`DXLinkClient::disconnect`]).
    fn close(&self);

    /// Returns the current connection details.
    fn connection_details(&self) -> ConnectionDetails;

    /// Returns the current connection state.
    fn connection_state(&self) -> ConnectionState;

    /// Returns the current authorization state.
    fn auth_state(&self) -> AuthState;

    /// Returns the client's timer scheduler.
    fn scheduler(&self) -> Arc<dyn Scheduler>;

    /// Sets the authorization token.
    fn set_auth_token(&self, token: &str);

    /// Creates a channel without requesting it. Attach listeners, then call
    /// [`DXLinkChannel::open`]: no reply can arrive before they are in place.
    fn prepare_channel(
        &self,
        service: &str,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Arc<dyn DXLinkChannel>;

    /// Opens a channel for the given service, parameters, and options.
    fn open_channel(
        &self,
        service: &str,
        parameters: Map<String, Value>,
        options: ChannelOptions,
    ) -> Arc<dyn DXLinkChannel> {
        let channel = self.prepare_channel(service, parameters, options);
        channel.open();
        channel
    }

    /// Registers a listener for connection state changes `(new_state, prev_state)`.
    fn add_connection_state_change_listener(
        &self,
        listener: Box<dyn Fn(ConnectionState, ConnectionState) + Send + Sync>,
    ) -> ListenerId;

    /// Removes a previously registered connection state change listener.
    fn remove_connection_state_change_listener(&self, id: ListenerId);

    /// Registers a listener for authorization state changes `(new_state, prev_state)`.
    fn add_auth_state_change_listener(
        &self,
        listener: Box<dyn Fn(AuthState, AuthState) + Send + Sync>,
    ) -> ListenerId;

    /// Removes a previously registered authorization state change listener.
    fn remove_auth_state_change_listener(&self, id: ListenerId);

    /// Registers a listener for client-level errors.
    fn add_error_listener(&self, listener: Box<dyn Fn(&DXLinkError) + Send + Sync>) -> ListenerId;

    /// Removes a previously registered error listener.
    fn remove_error_listener(&self, id: ListenerId);
}
