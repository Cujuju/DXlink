use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::dispatcher::lock_mutex;

/// Keyed one-shot timer scheduler.
pub trait Scheduler: Send + Sync {
    /// Schedules `callback` to run after `delay` under `key`, replacing any existing timer for `key`.
    fn schedule(&self, callback: Box<dyn FnOnce() + Send>, delay: Duration, key: &str);

    /// Cancels the pending timer for `key`, if any.
    fn cancel(&self, key: &str);

    /// Cancels all pending timers.
    fn clear(&self);

    /// Returns `true` if a pending timer exists for `key`; `false` once its callback starts.
    fn has(&self, key: &str) -> bool;
}

struct Entry {
    generation: u64,
    abort: tokio::task::AbortHandle,
}

#[derive(Default)]
struct SchedulerState {
    next_gen: u64,
    entries: HashMap<String, Entry>,
}

/// Tokio-backed [`Scheduler`] compatible with paused time in tests.
pub struct DefaultScheduler {
    handle: Option<tokio::runtime::Handle>,
    inner: Arc<Mutex<SchedulerState>>,
}

impl DefaultScheduler {
    /// Creates a new scheduler, capturing the current tokio runtime handle if available.
    pub fn new() -> Self {
        Self {
            handle: tokio::runtime::Handle::try_current().ok(),
            inner: Arc::new(Mutex::new(SchedulerState::default())),
        }
    }
}

impl Default for DefaultScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for DefaultScheduler {
    fn drop(&mut self) {
        self.clear();
    }
}

impl Scheduler for DefaultScheduler {
    fn schedule(&self, callback: Box<dyn FnOnce() + Send>, delay: Duration, key: &str) {
        let Some(handle) = self
            .handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            tracing::error!("cannot schedule timer '{key}': no tokio runtime available");
            return;
        };

        // Created here, so the delay counts from this call; `sleep` accepts any delay.
        let sleep = {
            let _guard = handle.enter();
            tokio::time::sleep(delay)
        };

        let mut state = lock_mutex(&self.inner);
        state.next_gen = state.next_gen.wrapping_add(1);
        let generation = state.next_gen;

        let inner = Arc::clone(&self.inner);
        let key_owned = key.to_owned();
        let join_handle = handle.spawn(async move {
            sleep.await;
            let should_run = {
                let mut state = lock_mutex(&inner);
                match state.entries.get(&key_owned) {
                    Some(entry) if entry.generation == generation => {
                        state.entries.remove(&key_owned);
                        true
                    }
                    _ => false,
                }
            };
            if should_run {
                callback();
            }
        });

        if let Some(prev) = state.entries.insert(
            key.to_owned(),
            Entry {
                generation,
                abort: join_handle.abort_handle(),
            },
        ) {
            prev.abort.abort();
        }
    }

    fn cancel(&self, key: &str) {
        let mut state = lock_mutex(&self.inner);
        if let Some(entry) = state.entries.remove(key) {
            entry.abort.abort();
        }
    }

    fn clear(&self) {
        let mut state = lock_mutex(&self.inner);
        for (_, entry) in state.entries.drain() {
            entry.abort.abort();
        }
    }

    fn has(&self, key: &str) -> bool {
        let state = lock_mutex(&self.inner);
        state.entries.contains_key(key)
    }
}
