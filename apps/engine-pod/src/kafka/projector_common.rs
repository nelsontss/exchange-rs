//! Shared backoff helper for reliable Kafka projectors.

use std::time::Duration;

pub(crate) fn backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    Duration::from_millis(50u64 << shift).min(Duration::from_secs(1))
}
