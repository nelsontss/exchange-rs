-- Full minutes (including the current minute through its latest trade) are
-- served directly from the durable rollup. Only clip a boundary if the query
-- actually cuts through its trades. Never include a price outside [from,to).
-- Bound work for a wide time range with a small limit. Each output bucket
-- can contain at most interval / minute distinct stored rows.
WITH complete AS (
    SELECT minute_us, open_ticks, high_ticks, low_ticks, close_ticks, volume_lots
    FROM market_history.candles_1m
    WHERE symbol = $1 AND minute_us >= $3 AND minute_us < $4
      AND first_us >= $5 AND last_us < $4
    ORDER BY minute_us DESC
    LIMIT $7::bigint * ($2::bigint / 60000000)
), minutes AS (
    SELECT * FROM complete
    UNION ALL
    SELECT c.minute_us,
           (array_agg(t.price_ticks ORDER BY t.ts_micros, t.event_offset))[1],
           MAX(t.price_ticks), MIN(t.price_ticks),
           (array_agg(t.price_ticks ORDER BY t.ts_micros DESC, t.event_offset DESC))[1],
           SUM(t.quantity_lots)::bigint
    FROM market_history.candles_1m c
    JOIN market_history.trades t ON t.symbol = c.symbol
      AND t.ts_micros >= GREATEST(c.minute_us, $5)
      AND t.ts_micros < LEAST(c.minute_us + 60000000, $4)
    WHERE c.symbol = $1 AND c.minute_us IN ($3, $6)
      AND (c.first_us < $5 OR c.last_us >= $4)
    GROUP BY c.minute_us
)
SELECT (minute_us / $2::bigint) * $2 AS bucket,
       (array_agg(open_ticks ORDER BY minute_us))[1] AS open_ticks,
       MAX(high_ticks) AS high_ticks, MIN(low_ticks) AS low_ticks,
       (array_agg(close_ticks ORDER BY minute_us DESC))[1] AS close_ticks,
       SUM(volume_lots)::bigint AS volume_lots
FROM minutes
GROUP BY bucket
ORDER BY bucket DESC
LIMIT $7
