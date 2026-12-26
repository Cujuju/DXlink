//! Connection lifecycle transitions: start, disconnect, reconnect, and stop-connecting.

use std::sync::{Arc, Weak};

use crate::core::{AuthState, ChannelState, ConnectionState, DXLinkError, Effects, ErrorType};
use crate::websocket::WebSocketConnector;

use super::ClientInner;
use super::backoff::jittered_reconnect_delay;
use super::effects::{clear_timers, publish_channel_error, publish_client_error, schedule_timer};
use super::handlers::{bind_connector_listeners, on_reconnect_timeout};
use super::state::{
    ClientState, TIMER_RECONNECT, end_channel, set_auth_state, set_channel_state,
    set_connection_state,
};

pub(crate) fn queue_connector_start(
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    connector: Arc<dyn WebSocketConnector>,
    epoch: u64,
) {
    let weak = Arc::downgrade(inner);
    effects.push(move || {
        let Some(inner) = weak.upgrade() else { return };
        if inner.dispatcher.read(|s| s.epoch != epoch) {
            return;
        }
        bind_connector_listeners(&connector, &weak, epoch);
        if let Err(err) = connector.start() {
            stop_connecting_for_epoch(
                &inner,
                epoch,
                DXLinkError {
                    error_type: ErrorType::ConnectFailed,
                    message: format!("Unable to connect: {err}"),
                    close_code: None,
                    is_final: true,
                },
            );
        }
    });
}

pub(crate) fn stop_connecting_for_epoch(inner: &Arc<ClientInner>, epoch: u64, error: DXLinkError) {
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != epoch {
            return;
        }
        do_stop_connecting(s, effects, inner, error);
    });
}

pub(crate) fn do_disconnect(s: &mut ClientState, effects: &mut Effects, inner: &Arc<ClientInner>) {
    s.epoch = s.epoch.wrapping_add(1);
    if let Some(connector) = s.connector.take() {
        effects.push(move || connector.stop());
    }
    clear_timers(effects, inner);
    s.reconnect_attempts = 0;
    s.last_error = None;
    s.reset_per_connection();
    set_connection_state(s, effects, inner, ConnectionState::NotConnected);
    set_auth_state(s, effects, inner, AuthState::Unauthorized, true);
}

pub(crate) fn do_reconnect(s: &mut ClientState, effects: &mut Effects, inner: &Arc<ClientInner>) {
    if s.connection_state == ConnectionState::NotConnected || s.connector.is_none() {
        return;
    }

    if let Some(max) = inner.config.max_reconnect_attempts
        && s.reconnect_attempts >= max
    {
        let final_err = match s.last_error.take() {
            Some(last) => DXLinkError {
                error_type: last.error_type,
                message: format!(
                    "Max reconnect attempts reached. Last error: {}",
                    last.message
                ),
                close_code: last.close_code,
                is_final: true,
            },
            None => DXLinkError {
                error_type: ErrorType::ConnectionLost,
                message: "Max reconnect attempts reached".to_owned(),
                close_code: None,
                is_final: true,
            },
        };
        do_stop_connecting(s, effects, inner, final_err);
        return;
    }

    s.reconnect_attempts = s.reconnect_attempts.saturating_add(1);
    let attempt = s.reconnect_attempts;
    s.epoch = s.epoch.wrapping_add(1);
    let epoch = s.epoch;

    if let Some(connector) = s.connector.clone() {
        effects.push(move || connector.stop());
    }
    clear_timers(effects, inner);
    s.reset_per_connection();
    set_connection_state(s, effects, inner, ConnectionState::Connecting);

    let last_err = s.last_error.clone();
    let active_channels: Vec<(u64, bool)> = s
        .channels
        .values()
        .filter(|ch| ch.state != ChannelState::Closed)
        .map(|ch| (ch.id, ch.options.reconnect))
        .collect();
    for (id, reconnect) in active_channels {
        if reconnect {
            set_channel_state(s, effects, inner, id, ChannelState::Requested);
        } else {
            if let Some(err) = last_err.clone() {
                publish_channel_error(s, effects, inner, id, err, None);
            }
            end_channel(s, effects, inner, id);
        }
    }

    let delay = jittered_reconnect_delay(attempt, inner.config.max_reconnect_delay);
    let weak = Arc::downgrade(inner);
    schedule_timer(effects, inner, epoch, delay, TIMER_RECONNECT, move || {
        on_reconnect_timeout(&weak, epoch);
    });
}

pub(crate) fn do_stop_connecting(
    s: &mut ClientState,
    effects: &mut Effects,
    inner: &Arc<ClientInner>,
    mut final_error: DXLinkError,
) {
    final_error.is_final = true;
    do_disconnect(s, effects, inner);
    let stop_epoch = s.epoch;
    publish_client_error(s, effects, inner, final_error.clone());

    let weak = Arc::downgrade(inner);
    effects.push(move || finish_stop_connecting(&weak, stop_epoch, final_error));
}

fn finish_stop_connecting(weak: &Weak<ClientInner>, stop_epoch: u64, final_error: DXLinkError) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != stop_epoch {
            return;
        }
        let active_ids: Vec<u64> = s
            .channels
            .values()
            .filter(|ch| ch.state != ChannelState::Closed)
            .map(|ch| ch.id)
            .collect();
        for id in active_ids {
            publish_channel_error(
                s,
                effects,
                &inner,
                id,
                final_error.clone(),
                Some(stop_epoch),
            );
        }
        let weak = Arc::downgrade(&inner);
        effects.push(move || finalize_stop_connecting_channels(&weak, stop_epoch));
    });
}

fn finalize_stop_connecting_channels(weak: &Weak<ClientInner>, stop_epoch: u64) {
    let Some(inner) = weak.upgrade() else { return };
    inner.dispatcher.transact(|s, effects| {
        if s.epoch != stop_epoch {
            return;
        }
        let active_channels: Vec<(u64, bool)> = s
            .channels
            .values()
            .filter(|ch| ch.state != ChannelState::Closed)
            .map(|ch| (ch.id, ch.options.reconnect))
            .collect();
        for (id, reconnect) in active_channels {
            if !reconnect {
                end_channel(s, effects, &inner, id);
            } else {
                set_channel_state(s, effects, &inner, id, ChannelState::Requested);
            }
        }
    });
}
