CREATE SCHEMA IF NOT EXISTS market_history;

CREATE TABLE IF NOT EXISTS market_history.trades (
    symbol TEXT NOT NULL,
    event_offset BIGINT NOT NULL,
    command_seq BIGINT NOT NULL,
    ts_micros BIGINT NOT NULL,
    price_ticks BIGINT NOT NULL,
    quantity_lots BIGINT NOT NULL,
    taker_side TEXT NOT NULL,
    PRIMARY KEY (symbol, event_offset)
);

CREATE INDEX IF NOT EXISTS market_history_trades_time_idx
    ON market_history.trades (symbol, ts_micros, event_offset);
