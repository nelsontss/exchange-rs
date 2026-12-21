//! Shared helpers for reliable Kafka projectors.

use std::time::Duration;

use prost::Message;

use super::event_spool::{EventSpoolReader, SpoolError, SpoolFrame};

/// Maximum frames read into one publishing batch.
const MAX_BATCH_FRAMES: usize = 1024;
/// Maximum projected items read into one publishing batch.
const MAX_BATCH_ITEMS: usize = 4096;

pub(crate) fn backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    Duration::from_millis(50u64 << shift).min(Duration::from_secs(1))
}

/// Reads up to one bounded batch of frames without acknowledging them.
pub(crate) fn next_batch<T: Message + Default>(
    spool: &EventSpoolReader<T>,
) -> Result<Vec<SpoolFrame<T>>, SpoolError> {
    spool.next_batch(MAX_BATCH_FRAMES, MAX_BATCH_ITEMS)
}
