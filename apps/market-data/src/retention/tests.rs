use exchange_proto::exchange::v1::{MarketEventEnvelope, Side, Trade, market_event_envelope};
use sqlx::PgPool;

use super::*;
use crate::store::{Candle, CandleQuery, TradeHistoryQueries};

const DAY: i64 = 24 * HOUR;
const START: i64 = 20_000 * DAY;

fn trade(offset: u64, ts: i64, price: i64) -> MarketEventEnvelope {
    MarketEventEnvelope {
        symbol: "BTC-USD".into(),
        offset,
        command_seq: offset,
        ts_micros: START + ts,
        kind: Some(market_event_envelope::Kind::Trade(Trade {
            price_ticks: price,
            quantity_lots: 2,
            taker_side: Side::Buy as i32,
        })),
    }
}

fn query(interval: i64) -> CandleQuery {
    CandleQuery {
        symbol: "BTC-USD".into(),
        from_micros: START,
        to_micros: START + DAY,
        interval_micros: interval,
        limit: 100,
    }
}

fn windows(hours: &str, days: &str) -> RetentionConfig {
    RetentionConfig::parse(|key| match key {
        "MARKET_DATA_TRADE_RETENTION_HOURS" => Some(hours.into()),
        "MARKET_DATA_CANDLE_RETENTION_DAYS" => Some(days.into()),
        _ => None,
    })
    .unwrap()
}

#[test]
fn defaults_and_validation() {
    let c = RetentionConfig::parse(|_| None).unwrap();
    assert_eq!((c.trades_us, c.candles_us), (Some(DAY), Some(365 * DAY)));
    assert!(c.enabled());
    assert!(!windows("0", "0").enabled());
    assert!(windows("0", "365").enabled());
    assert!(windows("24", "0").enabled());
    assert!(
        RetentionConfig::parse(|key| key.starts_with("HISTORY_CLEANUP_").then(|| "0".into()))
            .is_err()
    );
    for raw in ["-1", "bad", "18446744073709551615", "8761"] {
        assert!(
            RetentionConfig::parse(
                |key| (key == "MARKET_DATA_TRADE_RETENTION_HOURS").then(|| raw.into())
            )
            .is_err()
        );
    }
}

#[tokio::test]
#[ignore = "requires an empty, disposable MARKET_HISTORY_TEST_DATABASE_URL"]
async fn candle_retention_and_replay() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("MARKET_HISTORY_TEST_DATABASE_URL")?;
    let pool = PgPool::connect(&url).await?;
    sqlx::query("CREATE SCHEMA market_history")
        .execute(&pool)
        .await?;
    sqlx::raw_sql(include_str!("../../migrations/0001_market_history.sql"))
        .execute(&pool)
        .await?;
    sqlx::query(
        "INSERT INTO market_history.trades VALUES
        ('BTC-USD', 1, 1, $1, 101, 2, 'buy'),
        ('BTC-USD', 3, 1, $1, 103, 2, 'sell')",
    )
    .bind(START + 10)
    .execute(&pool)
    .await?;
    let store = MarketHistoryStore::connect_and_migrate(&url).await?;
    let config = RetentionConfig::parse(|_| None)?;
    let legacy = store.candles(query(MINUTE)).await?;
    assert_eq!(
        (
            legacy[0].open_ticks,
            legacy[0].close_ticks,
            legacy[0].volume_lots
        ),
        (101, 103, 4)
    );
    // A trade can have a higher offset but an earlier timestamp.
    for event in [
        trade(1, 10, 101),
        trade(4, 5, 99),
        trade(7, 10, 102),
        trade(7, 10, 102),
        trade(9, 2 * MINUTE, 110),
        trade(10, 2 * MINUTE + 10, 100),
    ] {
        store.apply_event(&event).await?;
    }
    let mut eth = trade(1, 10, 55);
    eth.symbol = "ETH-USD".into();
    store.apply_event(&eth).await?;
    let minutes = store.candles(query(MINUTE)).await?;
    assert_eq!(minutes.len(), 2);
    assert_eq!(
        minutes[0],
        Candle {
            bucket_ts_micros: START,
            open_ticks: 99,
            high_ticks: 103,
            low_ticks: 99,
            close_ticks: 102,
            volume_lots: 8
        }
    );
    assert_eq!(minutes[1].bucket_ts_micros, START + 2 * MINUTE);
    let partial = store
        .candles(CandleQuery {
            from_micros: START + 10,
            to_micros: START + 2 * MINUTE + 10,
            ..query(5 * MINUTE)
        })
        .await?;
    assert_eq!(
        partial,
        vec![Candle {
            bucket_ts_micros: START,
            open_ticks: 101,
            high_ticks: 110,
            low_ticks: 101,
            close_ticks: 110,
            volume_lots: 8
        }]
    );
    assert_eq!(
        store
            .candles(CandleQuery {
                limit: 1,
                ..query(MINUTE)
            })
            .await?,
        minutes[1..]
    );

    // Fail the aggregate write and retry the same offset after rollback.
    sqlx::query(
        "ALTER TABLE market_history.candles_1m ADD CONSTRAINT test_price CHECK (high_ticks < 500)",
    )
    .execute(&pool)
    .await?;
    let mut retry = trade(2, 20, 600);
    retry.symbol = "ETH-USD".into();
    assert!(store.apply_event(&retry).await.is_err());
    sqlx::query("ALTER TABLE market_history.candles_1m DROP CONSTRAINT test_price")
        .execute(&pool)
        .await?;
    store.apply_event(&retry).await?;
    assert_eq!(
        store
            .candles(CandleQuery {
                symbol: eth.symbol.clone(),
                ..query(MINUTE)
            })
            .await?[0]
            .volume_lots,
        4
    );

    let one = RetentionConfig {
        batch_size: 1,
        max_batches: 1,
        ..config
    };
    assert_eq!(store.expire_at(config, START + DAY + 4).await?, (0, 0));
    assert_eq!(store.expire_at(one, START + DAY + 10).await?, (1, 0));
    assert_eq!(store.expire_at(config, START + 2 * DAY).await?, (7, 0));
    drop(store);

    let store = MarketHistoryStore::connect_and_migrate(&url).await?;
    store.apply_event(&trade(10, 2 * MINUTE + 10, 100)).await?;
    assert_eq!(store.candles(query(MINUTE)).await?, minutes);
    for interval in [5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY] {
        assert_eq!(
            store.candles(query(interval)).await?,
            vec![Candle {
                bucket_ts_micros: START,
                open_ticks: 99,
                high_ticks: 110,
                low_ticks: 99,
                close_ticks: 100,
                volume_lots: 12
            }]
        );
    }
    let year = START + 365 * DAY;
    assert_eq!(store.expire_at(config, year + MINUTE - 1).await?, (0, 0));
    assert_eq!(store.expire_at(config, year + MINUTE).await?, (0, 2));
    assert_eq!(store.expire_at(config, year + 3 * MINUTE).await?, (0, 1));
    store.apply_event(&trade(1, 10, 101)).await?;
    assert!(store.candles(query(DAY)).await?.is_empty());
    assert_eq!(store.cleanup_cycle(config).await?, (0, 0));

    // A wide range with a short limit must still include the entire oldest
    // requested bucket even when some later minutes are empty.
    for i in [0, 5, 6, 7, 8, 9, 13] {
        store
            .apply_event(&trade(
                20 + i,
                i64::try_from(i)? * MINUTE,
                90 + i64::try_from(i)?,
            ))
            .await?;
    }
    let latest = store
        .candles(CandleQuery {
            limit: 2,
            ..query(5 * MINUTE)
        })
        .await?;
    assert_eq!(latest.len(), 2);
    assert_eq!(
        (
            latest[0].bucket_ts_micros,
            latest[0].open_ticks,
            latest[0].close_ticks,
            latest[0].volume_lots
        ),
        (START + 5 * MINUTE, 95, 99, 10)
    );
    assert_eq!(latest[1].bucket_ts_micros, START + 10 * MINUTE);

    // All seven trades and minutes are beyond both default windows.
    let later = year + DAY;
    assert_eq!(store.expire_at(windows("0", "0"), later).await?, (0, 0));
    assert_eq!(store.expire_at(windows("0", "365"), later).await?, (0, 7));
    store.apply_event(&trade(50, 20 * MINUTE, 200)).await?;
    assert_eq!(store.expire_at(windows("24", "0"), later).await?, (8, 0));
    assert_eq!(store.candles(query(DAY)).await?[0].open_ticks, 200);
    Ok(())
}
