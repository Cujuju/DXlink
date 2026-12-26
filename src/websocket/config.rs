//! Client configuration and default connector factory.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::core::{LogLevel, Scheduler};

use super::{DefaultWebSocketConnector, WebSocketConnector};

/// Default interval between outbound `KEEPALIVE` messages.
pub(crate) const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
/// Default client keepalive timeout advertised in `SETUP`.
pub(crate) const DEFAULT_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);
/// Default accepted server keepalive timeout advertised in `SETUP`.
pub(crate) const DEFAULT_ACCEPT_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);
/// Default timeout for `SETUP` and `AUTH_STATE` handshake actions.
pub(crate) const DEFAULT_ACTION_TIMEOUT: Duration = Duration::from_secs(10);
/// Default maximum reconnect backoff delay.
pub(crate) const DEFAULT_MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

/// Factory that creates a [`WebSocketConnector`] for a given URL.
pub type ConnectorFactory = Arc<dyn Fn(&str) -> Arc<dyn WebSocketConnector> + Send + Sync>;

/// Configuration for [`super::DXLinkWebSocketClient`].
#[derive(Clone)]
pub struct ClientConfig {
    /// Interval between outbound `KEEPALIVE` frames when idle.
    pub keepalive_interval: Duration,
    /// Client keepalive timeout sent in `SETUP` as `keepaliveTimeout`.
    pub keepalive_timeout: Duration,
    /// Accepted server keepalive timeout sent in `SETUP` as `acceptKeepaliveTimeout`.
    pub accept_keepalive_timeout: Duration,
    /// Timeout for initial `SETUP` and `AUTH_STATE` responses.
    pub action_timeout: Duration,
    /// Minimum log level emitted by the client.
    pub log_level: LogLevel,
    /// Maximum number of reconnect attempts before stopping, or `None` for unlimited.
    pub max_reconnect_attempts: Option<u32>,
    /// Upper bound on reconnect backoff delay; zero falls back to 30 seconds.
    pub max_reconnect_delay: Duration,
    /// Timer scheduler for the client and its services. `None` gives each client its own
    /// [`DefaultScheduler`](crate::core::DefaultScheduler). Clients must not share one.
    pub scheduler: Option<Arc<dyn Scheduler>>,
    /// Factory that builds a [`WebSocketConnector`] for each connection URL.
    pub connector_factory: ConnectorFactory,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            keepalive_interval: DEFAULT_KEEPALIVE_INTERVAL,
            keepalive_timeout: DEFAULT_KEEPALIVE_TIMEOUT,
            accept_keepalive_timeout: DEFAULT_ACCEPT_KEEPALIVE_TIMEOUT,
            action_timeout: DEFAULT_ACTION_TIMEOUT,
            log_level: LogLevel::Warn,
            max_reconnect_attempts: None,
            max_reconnect_delay: DEFAULT_MAX_RECONNECT_DELAY,
            scheduler: None,
            connector_factory: default_connector_factory(),
        }
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("keepalive_interval", &self.keepalive_interval)
            .field("keepalive_timeout", &self.keepalive_timeout)
            .field("accept_keepalive_timeout", &self.accept_keepalive_timeout)
            .field("action_timeout", &self.action_timeout)
            .field("log_level", &self.log_level)
            .field("max_reconnect_attempts", &self.max_reconnect_attempts)
            .field("max_reconnect_delay", &self.max_reconnect_delay)
            .finish_non_exhaustive()
    }
}

fn default_connector_factory() -> ConnectorFactory {
    Arc::new(|url| Arc::new(DefaultWebSocketConnector::new(url)))
}
