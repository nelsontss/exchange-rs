//! Time source injected into symbol actors for WAL timestamps.

use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) trait Clock: Send + Sync + 'static {
    fn now_micros(&self) -> i64;
}

pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now_micros(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => i64::try_from(duration.as_micros()).unwrap_or(i64::MAX),
            Err(_) => 0,
        }
    }
}
