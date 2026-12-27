//! Independent expiry windows for public trades and completed minute buckets.
use std::{sync::Arc, time::Duration};

use crate::MarketHistoryStore;

const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;

#[derive(Clone, Copy, Debug)]
pub struct RetentionConfig {
    trades_us: Option<i64>,
    candles_us: Option<i64>,
    interval: Duration,
    batch_size: i64,
    delay: Duration,
    max_batches: u64,
}

impl RetentionConfig {
    pub fn enabled(&self) -> bool {
        self.trades_us.is_some() || self.candles_us.is_some()
    }

    pub fn from_env() -> Result<Self, String> {
        Self::parse(|name| std::env::var(name).ok())
    }

    fn parse(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let value = |name: &str, default: u32, min: u32, max: u32| {
            let Some(raw) = get(name) else {
                return Ok(default);
            };
            raw.parse::<u32>()
                .ok()
                .filter(|v| (min..=max).contains(v))
                .ok_or_else(|| format!("{name} must be between {min} and {max}"))
        };
        let hours = value("MARKET_DATA_TRADE_RETENTION_HOURS", 24, 0, 876_000)?;
        let days = value("MARKET_DATA_CANDLE_RETENTION_DAYS", 365, 0, 36_500)?;
        if days != 0 && days * 24 < hours {
            return Err("candle retention must cover trade retention".into());
        }
        Ok(Self {
            trades_us: (hours != 0).then_some(i64::from(hours) * HOUR),
            candles_us: (days != 0).then_some(i64::from(days) * 24 * HOUR),
            interval: Duration::from_secs(
                value("HISTORY_CLEANUP_INTERVAL_SECONDS", 300, 1, 86_400)?.into(),
            ),
            batch_size: value("HISTORY_CLEANUP_BATCH_SIZE", 1000, 1, 100_000)?.into(),
            delay: Duration::from_millis(
                value("HISTORY_CLEANUP_BATCH_DELAY_MS", 100, 1, 60_000)?.into(),
            ),
            max_batches: value("HISTORY_CLEANUP_MAX_BATCHES", 20, 1, 10_000)?.into(),
        })
    }
}

const EXPIRE_TRADES: &str = "
    WITH expired AS (
        SELECT symbol, event_offset FROM market_history.trades
        WHERE ts_micros <= $1 ORDER BY ts_micros LIMIT $2 FOR UPDATE SKIP LOCKED
    )
    DELETE FROM market_history.trades t USING expired e
    WHERE (t.symbol, t.event_offset) = (e.symbol, e.event_offset)";

const EXPIRE_CANDLES: &str = "
    WITH expired AS (
        SELECT symbol, minute_us FROM market_history.candles_1m
        WHERE minute_us <= $1 ORDER BY minute_us LIMIT $2 FOR UPDATE SKIP LOCKED
    )
    DELETE FROM market_history.candles_1m c USING expired e
    WHERE (c.symbol, c.minute_us) = (e.symbol, e.minute_us)";

impl MarketHistoryStore {
    pub async fn run_retention(self: Arc<Self>, config: RetentionConfig) {
        tracing::info!(?config, "starting market history retention");
        loop {
            match self.cleanup_cycle(config).await {
                Ok((0, 0)) => {}
                Ok((trades, candles)) => tracing::info!(trades, candles, "expired market history"),
                Err(error) => {
                    tracing::warn!(%error, "market history cleanup failed, retrying next cycle")
                }
            }
            tokio::time::sleep(config.interval).await;
        }
    }

    async fn cleanup_cycle(&self, config: RetentionConfig) -> Result<(u64, u64), sqlx::Error> {
        let now: i64 =
            sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint")
                .fetch_one(&self.pool)
                .await?;
        self.expire_at(config, now).await
    }

    async fn expire_at(
        &self,
        config: RetentionConfig,
        now: i64,
    ) -> Result<(u64, u64), sqlx::Error> {
        let mut totals = (0, 0);
        // Trades are inserted atomically with the candle. Keep the whole
        // bucket until its exclusive end is outside the retention window.
        for (sql, cutoff, total) in [
            (
                EXPIRE_TRADES,
                config.trades_us.map(|age| now - age),
                &mut totals.0,
            ),
            (
                EXPIRE_CANDLES,
                config.candles_us.map(|age| now - age - MINUTE),
                &mut totals.1,
            ),
        ] {
            let Some(cutoff) = cutoff else { continue };
            for batch in 0..config.max_batches {
                if batch > 0 {
                    tokio::time::sleep(config.delay).await;
                }
                let removed = sqlx::query(sql)
                    .bind(cutoff)
                    .bind(config.batch_size)
                    .execute(&self.pool)
                    .await?
                    .rows_affected();
                *total += removed;
                if i64::try_from(removed).ok() != Some(config.batch_size) {
                    break;
                }
            }
        }
        Ok(totals)
    }
}

#[cfg(test)]
mod tests;
