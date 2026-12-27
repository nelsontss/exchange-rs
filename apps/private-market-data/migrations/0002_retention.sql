-- The migration runs inside one transaction before consumers or cleanup start.
-- Seed once, while old orders still contain their replay positions.
DO $$
BEGIN
    IF to_regclass('private_history.projection_watermarks') IS NULL THEN
        CREATE TABLE private_history.projection_watermarks (
            participant_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            command_seq BIGINT NOT NULL,
            report_index BIGINT NOT NULL,
            PRIMARY KEY (participant_id, symbol)
        );
        INSERT INTO private_history.projection_watermarks
        SELECT DISTINCT ON (participant_id, symbol)
               participant_id, symbol, last_command_seq, last_report_index
        FROM private_history.orders
        ORDER BY participant_id, symbol, last_command_seq DESC, last_report_index DESC;
    END IF;
END $$;

ALTER TABLE private_history.orders ADD COLUMN IF NOT EXISTS closed_ts_micros BIGINT;

-- Legacy terminal rows use their final update without a bulk UPDATE.
CREATE INDEX IF NOT EXISTS orders_expiration_idx
    ON private_history.orders (COALESCE(closed_ts_micros, updated_ts_micros))
    WHERE status IN ('filled', 'cancelled');
