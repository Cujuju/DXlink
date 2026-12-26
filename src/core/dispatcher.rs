use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{ChannelMessage, DXLinkChannel, Logger};

/// Boxed side effect executed outside any state lock.
pub(crate) type Effect = Box<dyn FnOnce() + Send + 'static>;

/// Collector for side effects queued during a [`Dispatcher::transact`] call.
#[derive(Default)]
pub(crate) struct Effects {
    items: Vec<Effect>,
}

impl Effects {
    pub(crate) fn new() -> Self {
        Self { items: Vec::new() }
    }

    pub(crate) fn push<F>(&mut self, effect: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.items.push(Box::new(effect));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

struct QueueState {
    items: VecDeque<Effect>,
    draining: bool,
}

/// Owns state behind a mutex paired with a serialized, reentrant-safe effect queue.
pub(crate) struct Dispatcher<S> {
    state: Mutex<S>,
    queue: Mutex<QueueState>,
}

impl<S> Dispatcher<S> {
    pub(crate) fn new(state: S) -> Self {
        Self {
            state: Mutex::new(state),
            queue: Mutex::new(QueueState {
                items: VecDeque::new(),
                draining: false,
            }),
        }
    }

    /// Read-only access to the guarded state.
    pub(crate) fn read<R>(&self, f: impl FnOnce(&S) -> R) -> R {
        let state = lock_mutex(&self.state);
        f(&state)
    }

    /// Mutates state, appends queued effects while still holding the state lock,
    /// then drains the queue if no other drainer is active.
    pub(crate) fn transact<R>(&self, f: impl FnOnce(&mut S, &mut Effects) -> R) -> R {
        let mut local = Effects::new();
        let (result, should_drain) = {
            let mut state = lock_mutex(&self.state);
            let result = f(&mut state, &mut local);
            let should_drain = if local.items.is_empty() {
                false
            } else {
                let mut queue = lock_mutex(&self.queue);
                queue.items.extend(local.items);
                if queue.draining {
                    false
                } else {
                    queue.draining = true;
                    true
                }
            };
            (result, should_drain)
        };

        if should_drain {
            self.drain();
        }
        result
    }

    fn drain(&self) {
        loop {
            let next = {
                let mut queue = lock_mutex(&self.queue);
                if let Some(effect) = queue.items.pop_front() {
                    Some(effect)
                } else {
                    // Checking empty and clearing `draining` happen under one lock.
                    queue.draining = false;
                    None
                }
            };

            let Some(effect) = next else {
                break;
            };

            if let Err(payload) = catch_unwind(AssertUnwindSafe(effect)) {
                let msg = panic_message(&payload);
                tracing::error!("panic in dispatched effect: {msg}");
            }
        }
    }
}

pub(crate) fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "unknown panic"
    }
}

/// Queues a channel send as a dispatched effect, logging `ChannelNotReady` at debug.
pub(crate) fn push_send(
    effects: &mut Effects,
    channel: &Arc<dyn DXLinkChannel>,
    logger: &Logger,
    msg: ChannelMessage,
) {
    let ch = Arc::clone(channel);
    let log = logger.clone();
    effects.push(move || {
        let msg_type = msg.message_type.clone();
        if let Err(err) = ch.send(msg) {
            log.debug(format!("skipped {msg_type} send: {err}"));
        }
    });
}
