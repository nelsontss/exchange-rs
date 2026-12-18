//! Public-safe book snapshots served by the engine pod.

use std::fmt;

use exchange_domain::Symbol;

/// One public price level: total resting quantity at a price.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BookLevelSnapshot {
    /// Price in integer ticks.
    pub price_ticks: i64,
    /// Aggregated resting quantity in integer lots.
    pub quantity_lots: u64,
}

/// Authoritative book state captured at a WAL command boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BookSnapshot {
    /// Symbol whose book was captured.
    pub symbol: Symbol,
    /// Last WAL command sequence reflected in this book.
    pub latest_command_seq: u64,
    /// Bid levels in descending price order.
    pub bids: Vec<BookLevelSnapshot>,
    /// Ask levels in ascending price order.
    pub asks: Vec<BookLevelSnapshot>,
}

/// Book snapshot combined with the public event offset through its command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicBookSnapshot {
    /// Authoritative book and latest command sequence.
    pub book: BookSnapshot,
    /// Last public `market.events` offset reflected by the snapshot.
    pub last_offset: u64,
}

/// Failure obtaining a public book snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BookSnapshotError {
    /// Symbol is not hosted by this pod.
    UnknownSymbol,
    /// Symbol actor stopped or the pod is unavailable.
    Unavailable,
}

impl fmt::Display for BookSnapshotError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownSymbol => formatter.write_str("unknown symbol"),
            Self::Unavailable => formatter.write_str("symbol is unavailable"),
        }
    }
}

impl std::error::Error for BookSnapshotError {}
