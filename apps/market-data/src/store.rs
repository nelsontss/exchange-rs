//! PostgreSQL market-history schema, idempotent trade storage and candle queries.

use async_trait::async_trait;
use exchange_proto::exchange::v1::{MarketEventEnvelope, Side as ProtoSide, market_event_envelope};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions};

/// Failure storing or querying public market history.
#[derive(Debug)]
pub enum StoreError {
    /// Event is structurally invalid and can never be stored.
    InvalidEvent(String),
    /// PostgreSQL operation failed.
    Database(sqlx::Error),
    /// Stored row could not be interpreted.
    Corrupt(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidEvent(message) => write!(formatter, "invalid market event: {message}"),
            Self::Database(error) => write!(formatter, "market history database error: {error}"),
            Self::Corrupt(message) => write!(formatter, "corrupt market history row: {message}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// One aggregated OHLCV candle bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candle {
    pub bucket_ts_micros: i64,
    pub open_ticks: i64,
    pub high_ticks: i64,
    pub low_ticks: i64,
    pub close_ticks: i64,
    pub volume_lots: i64,
}

/// Parameters for one symbol candle query.
#[derive(Clone, Debug)]
pub struct CandleQuery {
    pub symbol: String,
    pub interval_micros: i64,
    pub from_micros: i64,
    pub to_micros: i64,
    pub limit: i64,
}

/// Read interface used by REST handlers; implemented by [`MarketHistoryStore`]
/// and test fakes.
#[async_trait]
pub trait TradeHistoryQueries: Send + Sync {
    async fn candles(&self, query: CandleQuery) -> Result<Vec<Candle>, StoreError>;
}

/// PostgreSQL-backed public trade history and candle read model.
#[derive(Clone)]
pub struct MarketHistoryStore {
    pool: PgPool,
}

impl MarketHistoryStore {
    /// Connects to PostgreSQL and applies the idempotent market-history schema.
    pub async fn connect_and_migrate(database_url: &str) -> Result<Self, String> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|error| format!("connect to market history PostgreSQL: {error}"))?;
        for migration in [include_str!("../migrations/0001_market_history.sql")] {
            sqlx::raw_sql(migration)
                .execute(&pool)
                .await
                .map_err(|error| format!("apply market history schema: {error}"))?;
        }
        Ok(Self { pool })
    }

    /// Stores a public `Trade` event idempotently; non-trade events are ignored.
    pub async fn apply_event(&self, event: &MarketEventEnvelope) -> Result<(), StoreError> {
        let Some(kind) = event.kind.as_ref() else {
            return Err(StoreError::InvalidEvent(
                "market event has no kind".to_string(),
            ));
        };
        let trade = match kind {
            market_event_envelope::Kind::Trade(trade) => trade,
            market_event_envelope::Kind::LevelChanged(_)
            | market_event_envelope::Kind::BboChanged(_) => return Ok(()),
        };
        if event.symbol.is_empty() {
            return Err(StoreError::InvalidEvent("missing symbol".to_string()));
        }
        if event.offset == 0 {
            return Err(StoreError::InvalidEvent(
                "offset must be positive".to_string(),
            ));
        }
        let offset = to_i64(event.offset, "offset")?;
        let command_seq = to_i64(event.command_seq, "command_seq")?;
        let quantity_lots = to_i64(trade.quantity_lots, "quantity_lots")?;
        if quantity_lots <= 0 {
            return Err(StoreError::InvalidEvent(
                "trade quantity must be positive".to_string(),
            ));
        }
        let taker_side = match ProtoSide::try_from(trade.taker_side) {
            Ok(ProtoSide::Buy) => "buy",
            Ok(ProtoSide::Sell) => "sell",
            Ok(ProtoSide::Unspecified) | Err(_) => {
                return Err(StoreError::InvalidEvent(
                    "invalid trade taker_side".to_string(),
                ));
            }
        };
        sqlx::query(
            "INSERT INTO market_history.trades \
             (symbol, event_offset, command_seq, ts_micros, price_ticks, quantity_lots, taker_side) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (symbol, event_offset) DO NOTHING",
        )
        .bind(&event.symbol)
        .bind(offset)
        .bind(command_seq)
        .bind(event.ts_micros)
        .bind(trade.price_ticks)
        .bind(quantity_lots)
        .bind(taker_side)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn candles_inner(&self, query: CandleQuery) -> Result<Vec<Candle>, StoreError> {
        let rows = sqlx::query(
            "WITH filtered AS ( \
                 SELECT ts_micros, event_offset, price_ticks, quantity_lots, \
                        (ts_micros / $2::bigint) * $2::bigint AS bucket \
                 FROM market_history.trades \
                 WHERE symbol = $1 \
                   AND ts_micros >= $3::bigint \
                   AND ts_micros < $4::bigint \
             ), ranked AS ( \
                 SELECT bucket, price_ticks, quantity_lots, \
                        ROW_NUMBER() OVER ( \
                            PARTITION BY bucket \
                            ORDER BY ts_micros ASC, event_offset ASC \
                        ) AS rn_first, \
                        ROW_NUMBER() OVER ( \
                            PARTITION BY bucket \
                            ORDER BY ts_micros DESC, event_offset DESC \
                        ) AS rn_last \
                 FROM filtered \
             ) \
             SELECT bucket, \
                    MAX(price_ticks) FILTER (WHERE rn_first = 1) AS open_ticks, \
                    MAX(price_ticks) AS high_ticks, \
                    MIN(price_ticks) AS low_ticks, \
                    MAX(price_ticks) FILTER (WHERE rn_last = 1) AS close_ticks, \
                    CAST(SUM(quantity_lots) AS BIGINT) AS volume_lots \
             FROM ranked \
             GROUP BY bucket \
             ORDER BY bucket DESC \
             LIMIT $5::bigint",
        )
        .bind(&query.symbol)
        .bind(query.interval_micros)
        .bind(query.from_micros)
        .bind(query.to_micros)
        .bind(query.limit)
        .fetch_all(&self.pool)
        .await?;
        let mut candles = rows
            .iter()
            .map(|row| -> Result<Candle, StoreError> {
                Ok(Candle {
                    bucket_ts_micros: row.try_get("bucket")?,
                    open_ticks: row.try_get("open_ticks")?,
                    high_ticks: row.try_get("high_ticks")?,
                    low_ticks: row.try_get("low_ticks")?,
                    close_ticks: row.try_get("close_ticks")?,
                    volume_lots: row.try_get("volume_lots")?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        candles.reverse();
        Ok(candles)
    }
}

#[async_trait]
impl TradeHistoryQueries for MarketHistoryStore {
    async fn candles(&self, query: CandleQuery) -> Result<Vec<Candle>, StoreError> {
        self.candles_inner(query).await
    }
}

fn to_i64(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidEvent(format!("{field} overflows i64")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_offsets_and_rejects_overflow() {
        assert_eq!(to_i64(42, "offset").expect("fits"), 42);
        assert!(to_i64(u64::MAX, "offset").is_err());
    }
}
