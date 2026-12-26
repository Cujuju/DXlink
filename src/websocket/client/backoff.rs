//! Overflow-safe exponential reconnect backoff with half-to-full jitter.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

use crate::websocket::config::DEFAULT_MAX_RECONNECT_DELAY;

/// Unjittered reconnect delay: `min(max, 1 s * 2^(attempt - 1))`.
pub(crate) fn base_reconnect_delay(attempt: u32, max_delay: Duration) -> Duration {
    let cap = if max_delay.is_zero() {
        DEFAULT_MAX_RECONNECT_DELAY
    } else {
        max_delay
    };
    let exp = attempt.saturating_sub(1);
    let uncapped = 1u64
        .checked_shl(exp)
        .map(Duration::from_secs)
        .unwrap_or(Duration::MAX);
    uncapped.min(cap)
}

/// Jittered reconnect delay uniformly sampled between half and full of [`base_reconnect_delay`].
pub(crate) fn jittered_reconnect_delay(attempt: u32, max_delay: Duration) -> Duration {
    let full = base_reconnect_delay(attempt, max_delay);
    let half = full / 2;
    let span = full.saturating_sub(half);
    let fraction = random_unit_f64();
    half.saturating_add(span.mul_f64(fraction)).min(full)
}

fn random_unit_f64() -> f64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(0);
    (hasher.finish() as f64) / (u64::MAX as f64)
}
