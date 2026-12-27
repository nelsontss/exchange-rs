-- Installed in one transaction under the market-history migration lock.
-- Never rebuild existing candles from the shorter-lived raw trade window.
DO $$
BEGIN
    IF to_regclass('market_history.trade_watermarks') IS NULL THEN
        LOCK TABLE market_history.trades IN SHARE ROW EXCLUSIVE MODE;
        CREATE TABLE market_history.trade_watermarks (
            symbol TEXT PRIMARY KEY,
            event_offset BIGINT NOT NULL
        );
        CREATE TABLE market_history.candles_1m (
            symbol TEXT NOT NULL,
            minute_us BIGINT NOT NULL,
            first_us BIGINT NOT NULL,
            last_us BIGINT NOT NULL,
            open_ticks BIGINT NOT NULL,
            high_ticks BIGINT NOT NULL,
            low_ticks BIGINT NOT NULL,
            close_ticks BIGINT NOT NULL,
            volume_lots BIGINT NOT NULL,
            PRIMARY KEY (symbol, minute_us)
        );

        INSERT INTO market_history.candles_1m
        SELECT symbol, (ts_micros / 60000000) * 60000000 AS minute_us,
               MIN(ts_micros), MAX(ts_micros),
               (array_agg(price_ticks ORDER BY ts_micros, event_offset))[1],
               MAX(price_ticks), MIN(price_ticks),
               (array_agg(price_ticks ORDER BY ts_micros DESC, event_offset DESC))[1],
               SUM(quantity_lots)
        FROM market_history.trades
        GROUP BY symbol, minute_us;

        INSERT INTO market_history.trade_watermarks
        SELECT symbol, MAX(event_offset) FROM market_history.trades GROUP BY symbol;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS trades_expiration_idx ON market_history.trades (ts_micros);
CREATE INDEX IF NOT EXISTS candles_expiration_idx ON market_history.candles_1m (minute_us);
