CREATE SCHEMA IF NOT EXISTS private_history;

CREATE TABLE IF NOT EXISTS private_history.orders (
    participant_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    order_id BIGINT NOT NULL,
    request_id TEXT NOT NULL,
    side TEXT NOT NULL,
    price_ticks BIGINT NOT NULL,
    quantity_lots BIGINT NOT NULL,
    time_in_force TEXT NOT NULL,
    status TEXT NOT NULL,
    filled_lots BIGINT NOT NULL,
    remaining_lots BIGINT NOT NULL,
    created_ts_micros BIGINT NOT NULL,
    updated_ts_micros BIGINT NOT NULL,
    last_command_seq BIGINT NOT NULL,
    last_report_index BIGINT NOT NULL,
    PRIMARY KEY (participant_id, symbol, order_id)
);

CREATE INDEX IF NOT EXISTS private_history_orders_list_idx
    ON private_history.orders (participant_id, created_ts_micros, symbol, order_id);
