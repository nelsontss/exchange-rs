-- A single atomic statement. The symbol-keyed stream is ordered by event_offset.
-- The watermark survives expiration of both kinds of market history.
WITH advanced AS (
    INSERT INTO market_history.trade_watermarks AS w (symbol, event_offset)
    VALUES ($1, $2)
    ON CONFLICT (symbol) DO UPDATE SET event_offset = EXCLUDED.event_offset
    WHERE w.event_offset < EXCLUDED.event_offset
    RETURNING symbol, event_offset
), inserted AS (
    INSERT INTO market_history.trades
        (symbol, event_offset, command_seq, ts_micros, price_ticks, quantity_lots, taker_side)
    SELECT symbol, event_offset, $3, $4, $5, $6, $7 FROM advanced
    RETURNING symbol, ts_micros, price_ticks, quantity_lots
)
INSERT INTO market_history.candles_1m AS c
    (symbol, minute_us, first_us, last_us, open_ticks, high_ticks, low_ticks, close_ticks, volume_lots)
SELECT symbol, (ts_micros / 60000000) * 60000000, ts_micros, ts_micros,
       price_ticks, price_ticks, price_ticks, price_ticks, quantity_lots
FROM inserted
ON CONFLICT (symbol, minute_us) DO UPDATE SET
    -- At equal timestamps the incoming offset is always higher.
    open_ticks = CASE WHEN EXCLUDED.first_us < c.first_us THEN EXCLUDED.open_ticks ELSE c.open_ticks END,
    close_ticks = CASE WHEN EXCLUDED.last_us >= c.last_us THEN EXCLUDED.close_ticks ELSE c.close_ticks END,
    first_us = LEAST(c.first_us, EXCLUDED.first_us),
    last_us = GREATEST(c.last_us, EXCLUDED.last_us),
    high_ticks = GREATEST(c.high_ticks, EXCLUDED.high_ticks),
    low_ticks = LEAST(c.low_ticks, EXCLUDED.low_ticks),
    volume_lots = c.volume_lots + EXCLUDED.volume_lots
