//! PostgreSQL private-history schema, idempotent order materialization and order queries.

use async_trait::async_trait;
use exchange_proto::exchange::v1::{
    DoneReason, FillRole, PrivateReportEnvelope, Side as ProtoSide,
    TimeInForce as ProtoTimeInForce, private_report_envelope,
};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions};

/// Failure applying a report or querying the private-history store.
#[derive(Debug)]
pub enum StoreError {
    /// Report is structurally invalid and can never be applied.
    InvalidReport(String),
    /// PostgreSQL operation failed.
    Database(sqlx::Error),
    /// Stored row could not be interpreted.
    Corrupt(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidReport(message) => write!(formatter, "invalid private report: {message}"),
            Self::Database(error) => write!(formatter, "private history database error: {error}"),
            Self::Corrupt(message) => write!(formatter, "corrupt private history row: {message}"),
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

/// Materialized order lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderStatus {
    Open,
    PartiallyFilled,
    Filled,
    Cancelled,
}

impl OrderStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::PartiallyFilled => "partially_filled",
            Self::Filled => "filled",
            Self::Cancelled => "cancelled",
        }
    }

    fn from_db(value: &str) -> Result<Self, StoreError> {
        match value {
            "open" => Ok(Self::Open),
            "partially_filled" => Ok(Self::PartiallyFilled),
            "filled" => Ok(Self::Filled),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(StoreError::Corrupt(format!(
                "unknown order status `{other}`"
            ))),
        }
    }
}

/// REST `status` filter for order queries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderStatusFilter {
    /// Matches `open` and `partially_filled`.
    Open,
    Filled,
    Cancelled,
}

impl OrderStatusFilter {
    fn as_db_filter(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Filled => "filled",
            Self::Cancelled => "cancelled",
        }
    }
}

/// One materialized order row.
#[derive(Clone, Debug)]
pub struct OrderRecord {
    pub participant_id: String,
    pub symbol: String,
    pub order_id: i64,
    pub request_id: String,
    pub side: String,
    pub price_ticks: i64,
    pub quantity_lots: i64,
    pub time_in_force: String,
    pub status: OrderStatus,
    pub filled_lots: i64,
    pub remaining_lots: i64,
    pub created_ts_micros: i64,
    pub updated_ts_micros: i64,
    pub last_command_seq: i64,
    pub last_report_index: i64,
}

/// Exclusive keyset cursor for chronological order listing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderCursor {
    pub created_ts_micros: i64,
    pub symbol: String,
    pub order_id: i64,
}

/// Parameters for one participant-scoped order list query.
#[derive(Clone, Debug)]
pub struct OrderListQuery {
    pub participant_id: String,
    pub symbol: Option<String>,
    pub status: Option<OrderStatusFilter>,
    pub after: Option<OrderCursor>,
    pub limit: i64,
}

/// Read interface used by REST handlers; implemented by [`PrivateHistoryStore`]
/// and test fakes.
#[async_trait]
pub trait OrderQueries: Send + Sync {
    async fn find_order(
        &self,
        participant_id: &str,
        symbol: &str,
        order_id: i64,
    ) -> Result<Option<OrderRecord>, StoreError>;

    async fn list_orders(&self, query: OrderListQuery) -> Result<Vec<OrderRecord>, StoreError>;
}

/// PostgreSQL-backed private-history read model.
#[derive(Clone)]
pub struct PrivateHistoryStore {
    pub(crate) pool: PgPool,
}

impl PrivateHistoryStore {
    /// Connects to PostgreSQL and applies the idempotent private-history schema.
    pub async fn connect_and_migrate(database_url: &str) -> Result<Self, String> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await
            .map_err(|error| format!("connect to private history PostgreSQL: {error}"))?;
        let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
        // Serialize concurrent replica startup, including first-time watermark seeding.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('private_history.migrations'))")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        for migration in [
            include_str!("../migrations/0001_private_history.sql"),
            include_str!("../migrations/0002_retention.sql"),
        ] {
            sqlx::raw_sql(migration)
                .execute(&mut *tx)
                .await
                .map_err(|error| format!("apply private history schema: {error}"))?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(Self { pool })
    }

    /// Applies one private report to the order read model idempotently.
    pub async fn apply_report(&self, report: &PrivateReportEnvelope) -> Result<(), StoreError> {
        validate_report_header(report)?;
        let command_seq = to_i64(report.command_seq, "command_seq")?;
        let report_index = to_i64(report.report_index, "report_index")?;
        let Some(kind) = report.kind.as_ref() else {
            return Err(StoreError::InvalidReport(
                "private report has no kind".to_string(),
            ));
        };
        if matches!(kind, private_report_envelope::Kind::Reject(_)) {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;
        // A replayed Ack must not recreate a row removed by retention. Kafka
        // orders reports per participant and symbol, not across participants.
        let advanced = sqlx::query(
            "INSERT INTO private_history.projection_watermarks AS w
                 (participant_id, symbol, command_seq, report_index)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (participant_id, symbol) DO UPDATE
             SET command_seq = EXCLUDED.command_seq, report_index = EXCLUDED.report_index
             WHERE (w.command_seq, w.report_index) < (EXCLUDED.command_seq, EXCLUDED.report_index)",
        )
        .bind(&report.participant)
        .bind(&report.symbol)
        .bind(command_seq)
        .bind(report_index)
        .execute(&mut *tx)
        .await?;
        if advanced.rows_affected() == 0 {
            tx.commit().await?;
            return Ok(());
        }
        match kind {
            private_report_envelope::Kind::Ack(ack) => {
                let order = ack
                    .order
                    .as_ref()
                    .ok_or_else(|| StoreError::InvalidReport("ack missing order".to_string()))?;
                if order.symbol != report.symbol {
                    return Err(StoreError::InvalidReport(
                        "ack order symbol does not match envelope".to_string(),
                    ));
                }
                let order_id = parse_order_id(&order.order_id)?;
                let side = proto_side_name(order.side)?;
                let time_in_force = proto_time_in_force_name(order.time_in_force)?;
                let quantity_lots = to_i64(order.quantity_lots, "quantity_lots")?;
                sqlx::query(
                    "INSERT INTO private_history.orders \
                     (participant_id, symbol, order_id, request_id, side, price_ticks, \
                      quantity_lots, time_in_force, status, filled_lots, remaining_lots, \
                      created_ts_micros, updated_ts_micros, last_command_seq, last_report_index) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'open', 0, $7, $9, $9, $10, $11) \
                     ON CONFLICT (participant_id, symbol, order_id) DO NOTHING",
                )
                .bind(&report.participant)
                .bind(&report.symbol)
                .bind(order_id)
                .bind(&ack.request_id)
                .bind(side)
                .bind(order.price_ticks)
                .bind(quantity_lots)
                .bind(time_in_force)
                .bind(report.ts_micros)
                .bind(command_seq)
                .bind(report_index)
                .execute(&mut *tx)
                .await?;
            }
            private_report_envelope::Kind::Fill(fill) => {
                let order_id = parse_order_id(&fill.order_id)?;
                let quantity_lots = to_i64(fill.quantity_lots, "quantity_lots")?;
                if quantity_lots <= 0 {
                    return Err(StoreError::InvalidReport(
                        "fill quantity must be positive".to_string(),
                    ));
                }
                if fill.fill_id.is_empty() {
                    return Err(StoreError::InvalidReport(
                        "fill_id must not be empty".to_string(),
                    ));
                }
                // Validate enums even though fills are only folded into orders.
                proto_side_name(fill.side)?;
                proto_side_name(fill.taker_side)?;
                fill_role_name(fill.role)?;
                sqlx::query(
                    "UPDATE private_history.orders \
                     SET filled_lots = filled_lots + $4, \
                         remaining_lots = GREATEST(quantity_lots - (filled_lots + $4), 0), \
                         status = CASE WHEN filled_lots + $4 >= quantity_lots \
                                       THEN 'filled' ELSE 'partially_filled' END, \
                         closed_ts_micros = CASE WHEN filled_lots + $4 >= quantity_lots THEN $5 END, \
                         updated_ts_micros = $5, \
                         last_command_seq = $6, \
                         last_report_index = $7 \
                     WHERE participant_id = $1 AND symbol = $2 AND order_id = $3 \
                       AND status IN ('open', 'partially_filled') \
                       AND (last_command_seq < $6 \
                            OR (last_command_seq = $6 AND last_report_index < $7))",
                )
                .bind(&report.participant)
                .bind(&report.symbol)
                .bind(order_id)
                .bind(quantity_lots)
                .bind(report.ts_micros)
                .bind(command_seq)
                .bind(report_index)
                .execute(&mut *tx)
                .await?;
            }
            private_report_envelope::Kind::CancelAck(cancel) => {
                let order = cancel.order.as_ref().ok_or_else(|| {
                    StoreError::InvalidReport("cancel_ack missing order".to_string())
                })?;
                if order.symbol != report.symbol {
                    return Err(StoreError::InvalidReport(
                        "cancel_ack order symbol does not match envelope".to_string(),
                    ));
                }
                let order_id = parse_order_id(&order.order_id)?;
                sqlx::query(
                    "UPDATE private_history.orders \
                     SET status = 'cancelled', \
                         remaining_lots = GREATEST(quantity_lots - filled_lots, 0), \
                         closed_ts_micros = $4, updated_ts_micros = $4, \
                         last_command_seq = $5, \
                         last_report_index = $6 \
                     WHERE participant_id = $1 AND symbol = $2 AND order_id = $3 \
                       AND status IN ('open', 'partially_filled') \
                       AND (last_command_seq < $5 \
                            OR (last_command_seq = $5 AND last_report_index < $6))",
                )
                .bind(&report.participant)
                .bind(&report.symbol)
                .bind(order_id)
                .bind(report.ts_micros)
                .bind(command_seq)
                .bind(report_index)
                .execute(&mut *tx)
                .await?;
            }
            private_report_envelope::Kind::Done(done) => {
                let order_id = parse_order_id(&done.order_id)?;
                let status = match DoneReason::try_from(done.reason) {
                    Ok(DoneReason::Filled) => "filled",
                    Ok(DoneReason::Cancelled) => "cancelled",
                    Ok(DoneReason::Unspecified) | Err(_) => {
                        return Err(StoreError::InvalidReport("invalid done reason".to_string()));
                    }
                };
                let filled_lots = to_i64(done.filled_lots, "filled_lots")?;
                let remaining_lots = to_i64(done.remaining_lots, "remaining_lots")?;
                sqlx::query(
                    "UPDATE private_history.orders \
                     SET status = $4, \
                         filled_lots = $5, \
                         remaining_lots = $6, \
                         closed_ts_micros = CASE WHEN status IN ('filled', 'cancelled') \
                             THEN COALESCE(closed_ts_micros, updated_ts_micros) ELSE $7 END, \
                         updated_ts_micros = $7, \
                         last_command_seq = $8, \
                         last_report_index = $9 \
                     WHERE participant_id = $1 AND symbol = $2 AND order_id = $3 \
                       AND (last_command_seq < $8 \
                            OR (last_command_seq = $8 AND last_report_index < $9))",
                )
                .bind(&report.participant)
                .bind(&report.symbol)
                .bind(order_id)
                .bind(status)
                .bind(filled_lots)
                .bind(remaining_lots)
                .bind(report.ts_micros)
                .bind(command_seq)
                .bind(report_index)
                .execute(&mut *tx)
                .await?;
            }
            private_report_envelope::Kind::Reject(_) => {}
        }
        tx.commit().await?;
        Ok(())
    }

    async fn find_order_inner(
        &self,
        participant_id: &str,
        symbol: &str,
        order_id: i64,
    ) -> Result<Option<OrderRecord>, StoreError> {
        let row = sqlx::query(
            "SELECT participant_id, symbol, order_id, request_id, side, price_ticks, \
                    quantity_lots, time_in_force, status, filled_lots, remaining_lots, \
                    created_ts_micros, updated_ts_micros, last_command_seq, last_report_index \
             FROM private_history.orders \
             WHERE participant_id = $1 AND symbol = $2 AND order_id = $3",
        )
        .bind(participant_id)
        .bind(symbol)
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(order_from_row).transpose()
    }

    async fn list_orders_inner(
        &self,
        query: OrderListQuery,
    ) -> Result<Vec<OrderRecord>, StoreError> {
        let status = query.status.map(OrderStatusFilter::as_db_filter);
        let after_ts = query.after.as_ref().map(|cursor| cursor.created_ts_micros);
        let after_symbol = query.after.as_ref().map(|cursor| cursor.symbol.as_str());
        let after_order_id = query.after.as_ref().map(|cursor| cursor.order_id);
        let rows = sqlx::query(
            "SELECT participant_id, symbol, order_id, request_id, side, price_ticks, \
                    quantity_lots, time_in_force, status, filled_lots, remaining_lots, \
                    created_ts_micros, updated_ts_micros, last_command_seq, last_report_index \
             FROM private_history.orders \
             WHERE participant_id = $1 \
               AND ($2::text IS NULL OR symbol = $2) \
               AND ($3::text IS NULL \
                    OR ($3::text = 'open' AND status IN ('open', 'partially_filled')) \
                    OR status = $3) \
               AND ($4::bigint IS NULL \
                    OR (created_ts_micros, symbol, order_id) > ($4, $5::text, $6::bigint)) \
             ORDER BY created_ts_micros ASC, symbol ASC, order_id ASC \
             LIMIT $7",
        )
        .bind(&query.participant_id)
        .bind(query.symbol.as_deref())
        .bind(status)
        .bind(after_ts)
        .bind(after_symbol)
        .bind(after_order_id)
        .bind(query.limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(order_from_row).collect()
    }
}

#[async_trait]
impl OrderQueries for PrivateHistoryStore {
    async fn find_order(
        &self,
        participant_id: &str,
        symbol: &str,
        order_id: i64,
    ) -> Result<Option<OrderRecord>, StoreError> {
        self.find_order_inner(participant_id, symbol, order_id)
            .await
    }

    async fn list_orders(&self, query: OrderListQuery) -> Result<Vec<OrderRecord>, StoreError> {
        self.list_orders_inner(query).await
    }
}

fn order_from_row(row: &sqlx::postgres::PgRow) -> Result<OrderRecord, StoreError> {
    let status_text: String = row.try_get("status")?;
    let status = OrderStatus::from_db(&status_text)?;
    Ok(OrderRecord {
        participant_id: row.try_get("participant_id")?,
        symbol: row.try_get("symbol")?,
        order_id: row.try_get("order_id")?,
        request_id: row.try_get("request_id")?,
        side: row.try_get("side")?,
        price_ticks: row.try_get("price_ticks")?,
        quantity_lots: row.try_get("quantity_lots")?,
        time_in_force: row.try_get("time_in_force")?,
        status,
        filled_lots: row.try_get("filled_lots")?,
        remaining_lots: row.try_get("remaining_lots")?,
        created_ts_micros: row.try_get("created_ts_micros")?,
        updated_ts_micros: row.try_get("updated_ts_micros")?,
        last_command_seq: row.try_get("last_command_seq")?,
        last_report_index: row.try_get("last_report_index")?,
    })
}

fn validate_report_header(report: &PrivateReportEnvelope) -> Result<(), StoreError> {
    if report.participant.is_empty() {
        return Err(StoreError::InvalidReport("missing participant".to_string()));
    }
    if report.symbol.is_empty() {
        return Err(StoreError::InvalidReport("missing symbol".to_string()));
    }
    Ok(())
}

fn parse_order_id(value: &str) -> Result<i64, StoreError> {
    let parsed = value
        .parse::<u64>()
        .map_err(|_| StoreError::InvalidReport(format!("invalid order_id `{value}`")))?;
    to_i64(parsed, "order_id")
}

fn to_i64(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::InvalidReport(format!("{field} overflows i64")))
}

fn proto_side_name(side: i32) -> Result<&'static str, StoreError> {
    match ProtoSide::try_from(side) {
        Ok(ProtoSide::Buy) => Ok("buy"),
        Ok(ProtoSide::Sell) => Ok("sell"),
        Ok(ProtoSide::Unspecified) | Err(_) => {
            Err(StoreError::InvalidReport("invalid side".to_string()))
        }
    }
}

fn proto_time_in_force_name(time_in_force: i32) -> Result<&'static str, StoreError> {
    match ProtoTimeInForce::try_from(time_in_force) {
        Ok(ProtoTimeInForce::Gtc) => Ok("gtc"),
        Ok(ProtoTimeInForce::PostOnly) => Ok("post_only"),
        Ok(ProtoTimeInForce::Ioc) => Ok("ioc"),
        Ok(ProtoTimeInForce::Fok) => Ok("fok"),
        Ok(ProtoTimeInForce::Unspecified) | Err(_) => Err(StoreError::InvalidReport(
            "invalid time_in_force".to_string(),
        )),
    }
}

fn fill_role_name(role: i32) -> Result<&'static str, StoreError> {
    match FillRole::try_from(role) {
        Ok(FillRole::Maker) => Ok("maker"),
        Ok(FillRole::Taker) => Ok("taker"),
        Ok(FillRole::Unspecified) | Err(_) => {
            Err(StoreError::InvalidReport("invalid fill role".to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_proto::exchange::v1::{
        AckReport, DoneReport, FillReport, OrderInfo, private_report_envelope,
    };

    fn ack(order_id: &str, quantity: u64) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: "evt-1-0".to_string(),
            command_seq: 1,
            ts_micros: 100,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: Some(private_report_envelope::Kind::Ack(AckReport {
                request_id: "req-1".to_string(),
                order: Some(OrderInfo {
                    order_id: order_id.to_string(),
                    symbol: "BTC-USD".to_string(),
                    side: ProtoSide::Buy as i32,
                    price_ticks: 10_050,
                    quantity_lots: quantity,
                    time_in_force: ProtoTimeInForce::Gtc as i32,
                }),
            })),
            report_index: 0,
        }
    }

    fn fill(order_id: &str, quantity: u64) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: "evt-2-1".to_string(),
            command_seq: 2,
            ts_micros: 200,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: Some(private_report_envelope::Kind::Fill(FillReport {
                fill_id: "fill-1".to_string(),
                request_id: "req-1".to_string(),
                order_id: order_id.to_string(),
                price_ticks: 10_050,
                quantity_lots: quantity,
                side: ProtoSide::Buy as i32,
                role: FillRole::Taker as i32,
                taker_side: ProtoSide::Buy as i32,
            })),
            report_index: 1,
        }
    }

    fn done(
        order_id: &str,
        reason: DoneReason,
        filled: u64,
        remaining: u64,
    ) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: "evt-2-2".to_string(),
            command_seq: 2,
            ts_micros: 200,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: Some(private_report_envelope::Kind::Done(DoneReport {
                order_id: order_id.to_string(),
                reason: reason as i32,
                filled_lots: filled,
                remaining_lots: remaining,
            })),
            report_index: 2,
        }
    }

    #[test]
    fn validates_report_and_conversion_helpers() {
        assert_eq!(parse_order_id("12").expect("order id"), 12);
        assert!(parse_order_id("nope").is_err());
        assert!(to_i64(u64::MAX, "quantity").is_err());
        assert_eq!(
            OrderStatus::from_db("partially_filled").expect("status"),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(OrderStatus::Filled.as_str(), "filled");
        assert!(OrderStatus::from_db("bogus").is_err());
        assert_eq!(proto_side_name(ProtoSide::Buy as i32).ok(), Some("buy"));
        assert!(proto_side_name(ProtoSide::Unspecified as i32).is_err());
        assert_eq!(
            proto_time_in_force_name(ProtoTimeInForce::Gtc as i32).ok(),
            Some("gtc")
        );
        assert!(proto_time_in_force_name(ProtoTimeInForce::Unspecified as i32).is_err());
        assert_eq!(fill_role_name(FillRole::Maker as i32).ok(), Some("maker"));
        assert!(fill_role_name(FillRole::Unspecified as i32).is_err());

        let ack = ack("1", 10);
        assert!(validate_report_header(&ack).is_ok());
        let fill = fill("1", 2);
        assert!(validate_report_header(&fill).is_ok());
        let done = done("1", DoneReason::Filled, 10, 0);
        assert!(validate_report_header(&done).is_ok());
        let mut bad = ack;
        bad.participant.clear();
        assert!(matches!(
            validate_report_header(&bad),
            Err(StoreError::InvalidReport(_))
        ));
    }

    #[tokio::test]
    #[ignore = "requires an empty, disposable PRIVATE_HISTORY_TEST_DATABASE_URL"]
    async fn retention_survives_migration_restart_and_replay()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::RetentionConfig;
        let url = std::env::var("PRIVATE_HISTORY_TEST_DATABASE_URL")?;
        let pool = PgPool::connect(&url).await?;
        // Refuse to touch a database already containing private history.
        sqlx::query("CREATE SCHEMA private_history")
            .execute(&pool)
            .await?;
        sqlx::raw_sql(include_str!("../migrations/0001_private_history.sql"))
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO private_history.orders VALUES
            ('alice','BTC-USD',1,'old','buy',100,10,'gtc','filled',10,0,100,200,2,2)",
        )
        .execute(&pool)
        .await?;
        let store = PrivateHistoryStore::connect_and_migrate(&url).await?;
        let config = RetentionConfig::parse(|key| {
            matches!(
                key,
                "HISTORY_CLEANUP_BATCH_SIZE" | "HISTORY_CLEANUP_MAX_BATCHES"
            )
            .then(|| "1".into())
        })?;
        let unlimited = RetentionConfig::parse(|key| {
            (key == "PRIVATE_DATA_CLOSED_ORDER_RETENTION_HOURS").then(|| "0".into())
        })?;
        assert!(!unlimited.enabled());
        assert_eq!(store.cleanup_cycle(unlimited).await?, 0);
        assert_eq!(store.cleanup_cycle(config).await?, 1);
        store.apply_report(&ack("1", 10)).await?;
        assert!(
            store
                .find_order_inner("alice", "BTC-USD", 1)
                .await?
                .is_none()
        );

        // A different participant can use a lower position on the same symbol.
        let mut other = ack("2", 10);
        other.participant = "bob".into();
        store.apply_report(&other).await?;
        let mut partial = fill("2", 3);
        partial.participant = "bob".into();
        store.apply_report(&partial).await?;
        store.apply_report(&partial).await?;

        for id in 3..=6 {
            let mut report = ack(&id.to_string(), 10);
            report.command_seq = id;
            store.apply_report(&report).await?;
        }
        let mut full = fill("3", 10);
        full.command_seq = 7;
        store.apply_report(&full).await?;
        let mut cancelled = done("4", DoneReason::Cancelled, 0, 10);
        cancelled.command_seq = 7;
        store.apply_report(&cancelled).await?;
        let mut recent = done("5", DoneReason::Filled, 10, 0);
        recent.command_seq = 8;
        recent.ts_micros =
            sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::bigint")
                .fetch_one(&pool)
                .await?;
        store.apply_report(&recent).await?;

        // Invalid reports roll back their watermark together with the failed update.
        let mut bad = fill("6", 0);
        bad.command_seq = 10;
        assert!(store.apply_report(&bad).await.is_err());
        let mut valid = ack("7", 10);
        valid.command_seq = 9;
        store.apply_report(&valid).await?;

        // Both CancelAck and Done close the same order. A later Done must
        // not move the retention deadline forward.
        let mut cancel = ack("8", 10);
        cancel.command_seq = 10;
        store.apply_report(&cancel).await?;
        let Some(private_report_envelope::Kind::Ack(info)) = cancel.kind.take() else {
            unreachable!()
        };
        cancel.command_seq = 11;
        cancel.kind = Some(private_report_envelope::Kind::CancelAck(
            exchange_proto::exchange::v1::CancelAckReport {
                request_id: "cancel".into(),
                order: info.order,
            },
        ));
        store.apply_report(&cancel).await?;
        let mut late = done("8", DoneReason::Cancelled, 0, 10);
        late.command_seq = 11;
        late.ts_micros = recent.ts_micros;
        store.apply_report(&late).await?;

        let mut lock = pool.begin().await?;
        sqlx::query("SELECT * FROM private_history.orders WHERE order_id = 3 FOR UPDATE")
            .execute(&mut *lock)
            .await?;
        assert_eq!(store.cleanup_cycle(config).await?, 1);
        assert_eq!(store.cleanup_cycle(config).await?, 1);
        assert_eq!(store.cleanup_cycle(config).await?, 0);
        lock.rollback().await?;
        assert_eq!(store.cleanup_cycle(config).await?, 1);
        drop(store);
        let store = PrivateHistoryStore::connect_and_migrate(&url).await?;
        for (id, seq) in [(3, 3), (4, 4), (8, 10)] {
            let mut replay = ack(&id.to_string(), 10);
            replay.command_seq = seq;
            store.apply_report(&replay).await?;
            assert!(
                store
                    .find_order_inner("alice", "BTC-USD", id)
                    .await?
                    .is_none()
            );
        }
        assert_eq!(store.cleanup_cycle(config).await?, 0);
        let remaining: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT order_id, status, filled_lots FROM private_history.orders ORDER BY order_id",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            remaining,
            vec![
                (2, "partially_filled".into(), 3),
                (5, "filled".into(), 10),
                (6, "open".into(), 0),
                (7, "open".into(), 0)
            ]
        );
        Ok(())
    }
}
