//! Bounded background cleanup for closed private orders.
use std::{sync::Arc, time::Duration};

use crate::PrivateHistoryStore;

#[derive(Clone, Copy, Debug)]
pub struct RetentionConfig {
    retention_micros: Option<i64>,
    interval: Duration,
    batch_size: i64,
    batch_delay: Duration,
    max_batches: u64,
}

impl RetentionConfig {
    pub fn enabled(&self) -> bool {
        self.retention_micros.is_some()
    }

    pub fn from_env() -> Result<Self, String> {
        Self::parse(|name| std::env::var(name).ok())
    }

    pub(crate) fn parse(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let value = |name: &str, default: u64, min: u64, max: u64| {
            let Some(raw) = get(name) else {
                return Ok(default);
            };
            raw.parse::<u64>()
                .ok()
                .filter(|v| (min..=max).contains(v))
                .ok_or_else(|| format!("{name} must be between {min} and {max}"))
        };
        let hours = value("PRIVATE_DATA_CLOSED_ORDER_RETENTION_HOURS", 24, 0, 876_000)?;
        Ok(Self {
            retention_micros: (hours != 0)
                .then_some(i64::try_from(hours).map_err(|e| e.to_string())? * 3_600_000_000),
            interval: Duration::from_secs(value(
                "HISTORY_CLEANUP_INTERVAL_SECONDS",
                300,
                1,
                86_400,
            )?),
            batch_delay: Duration::from_millis(value(
                "HISTORY_CLEANUP_BATCH_DELAY_MS",
                100,
                1,
                60_000,
            )?),
            batch_size: i64::try_from(value("HISTORY_CLEANUP_BATCH_SIZE", 1000, 1, 100_000)?)
                .map_err(|e| e.to_string())?,
            max_batches: value("HISTORY_CLEANUP_MAX_BATCHES", 20, 1, 10_000)?,
        })
    }
}

impl PrivateHistoryStore {
    /// Start immediately, then wait between cycles even after a slow database call.
    pub async fn run_retention(self: Arc<Self>, config: RetentionConfig) {
        tracing::info!(?config, "starting closed order retention");
        loop {
            match self.cleanup_cycle(config).await {
                Ok(deleted) if deleted > 0 => tracing::info!(deleted, "expired closed orders"),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "closed order cleanup failed, retrying next cycle")
                }
            }
            tokio::time::sleep(config.interval).await;
        }
    }

    pub(crate) async fn cleanup_cycle(&self, config: RetentionConfig) -> Result<u64, sqlx::Error> {
        let Some(age) = config.retention_micros else {
            return Ok(0);
        };
        let cutoff: i64 = sqlx::query_scalar(
            "SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint - $1::bigint",
        )
        .bind(age)
        .fetch_one(&self.pool)
        .await?;
        let mut total = 0;
        for batch in 0..config.max_batches {
            if batch > 0 {
                tokio::time::sleep(config.batch_delay).await;
            }
            let removed = sqlx::query(
                "WITH expired AS (
                     SELECT participant_id, symbol, order_id
                     FROM private_history.orders
                     WHERE status IN ('filled', 'cancelled')
                       AND COALESCE(closed_ts_micros, updated_ts_micros) <= $1
                     ORDER BY COALESCE(closed_ts_micros, updated_ts_micros)
                     LIMIT $2 FOR UPDATE SKIP LOCKED
                 )
                 DELETE FROM private_history.orders o USING expired e
                 WHERE (o.participant_id, o.symbol, o.order_id) =
                       (e.participant_id, e.symbol, e.order_id)",
            )
            .bind(cutoff)
            .bind(config.batch_size)
            .execute(&self.pool)
            .await?
            .rows_affected();
            total += removed;
            if i64::try_from(removed).ok() != Some(config.batch_size) {
                break;
            }
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_defaults_and_invalid_settings() {
        let config = RetentionConfig::parse(|_| None).unwrap();
        assert_eq!(config.retention_micros, Some(86_400_000_000));
        assert!(config.enabled());
        assert_eq!(config.batch_size, 1000);
        assert_eq!(config.max_batches, 20);
        for bad in ["0", "-1", "invalid", "18446744073709551615"] {
            assert!(RetentionConfig::parse(|_| Some(bad.into())).is_err());
        }
    }
}
