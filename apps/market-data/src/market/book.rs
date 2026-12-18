//! Public L2 book projection built on `orderbook-l2`.

use exchange_proto::exchange::v1::{
    BookLevel, MarketEventEnvelope, Side as ProtoSide, market_event_envelope,
};
use orderbook_l2::{OrderBook, Side};

/// One `(price_ticks, quantity_lots)` level pair.
type LevelPair = (i64, u64);
/// Ordered levels for one side of the book.
type SideLevels = Vec<LevelPair>;

/// Result of applying one public event to a loaded book.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplyStatus {
    /// Event was applied and advanced the book offset.
    Applied,
    /// Event offset was already reflected in the book.
    Duplicate,
    /// Event offset skipped past the next expected offset.
    Gap,
}

/// One symbol's public L2 book plus its applied public offset.
pub struct BookData {
    book: OrderBook<i64, u64>,
    last_offset: u64,
    last_command_seq: u64,
}

impl BookData {
    /// Builds a book from an engine-pod snapshot.
    pub fn from_snapshot(
        bids: &[BookLevel],
        asks: &[BookLevel],
        latest_command_seq: u64,
        last_offset: u64,
    ) -> Result<Self, String> {
        let mut book = OrderBook::new();
        for level in bids {
            book.set_level(Side::Bid, level.price_ticks, level.quantity_lots)
                .map_err(|error| format!("invalid snapshot bid level: {error}"))?;
        }
        for level in asks {
            book.set_level(Side::Ask, level.price_ticks, level.quantity_lots)
                .map_err(|error| format!("invalid snapshot ask level: {error}"))?;
        }
        Ok(Self {
            book,
            last_offset,
            last_command_seq: latest_command_seq,
        })
    }

    /// Last public offset reflected by this book.
    pub fn last_offset(&self) -> u64 {
        self.last_offset
    }

    /// Applies one public event, enforcing contiguous public offsets.
    pub fn apply(&mut self, event: &MarketEventEnvelope) -> Result<ApplyStatus, String> {
        if event.offset == 0 || event.offset <= self.last_offset {
            return Ok(ApplyStatus::Duplicate);
        }
        if event.offset != self.last_offset + 1 {
            return Ok(ApplyStatus::Gap);
        }
        if let Some(market_event_envelope::Kind::LevelChanged(level)) = &event.kind {
            let side = match ProtoSide::try_from(level.side) {
                Ok(ProtoSide::Buy) => Side::Bid,
                Ok(ProtoSide::Sell) => Side::Ask,
                _ => return Err("invalid side in LevelChanged event".to_string()),
            };
            self.book
                .set_level(side, level.price_ticks, level.quantity_lots)
                .map_err(|error| format!("apply LevelChanged: {error}"))?;
        }
        self.last_offset = event.offset;
        self.last_command_seq = self.last_command_seq.max(event.command_seq);
        Ok(ApplyStatus::Applied)
    }

    /// Returns top `depth` bid and ask levels from the L2 book.
    pub fn snapshot(&self, depth: usize) -> (SideLevels, SideLevels) {
        let bids = self
            .book
            .bids()
            .take(depth)
            .map(|level| (level.price, level.quantity))
            .collect();
        let asks = self
            .book
            .asks()
            .take(depth)
            .map(|level| (level.price, level.quantity))
            .collect();
        (bids, asks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_domain::Symbol;
    use exchange_proto::exchange::v1::{LevelChanged, Trade, market_event_envelope};

    fn level_event(
        offset: u64,
        command_seq: u64,
        side: ProtoSide,
        price: i64,
        qty: u64,
    ) -> MarketEventEnvelope {
        MarketEventEnvelope {
            offset,
            command_seq,
            ts_micros: 1,
            symbol: Symbol::from("BTC-USD").to_string(),
            kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                side: side as i32,
                price_ticks: price,
                quantity_lots: qty,
            })),
        }
    }

    #[test]
    fn applies_levels_tracks_gaps_and_snapshots_depth() {
        let mut data = BookData::from_snapshot(&[], &[], 0, 0).expect("empty book");
        assert_eq!(
            data.apply(&level_event(1, 1, ProtoSide::Buy, 100, 5))
                .expect("apply"),
            ApplyStatus::Applied
        );
        assert_eq!(
            data.apply(&level_event(1, 1, ProtoSide::Buy, 100, 5))
                .expect("duplicate"),
            ApplyStatus::Duplicate
        );
        assert_eq!(
            data.apply(&level_event(3, 2, ProtoSide::Buy, 99, 4))
                .expect("gap"),
            ApplyStatus::Gap
        );
        assert_eq!(
            data.apply(&level_event(2, 2, ProtoSide::Sell, 101, 7))
                .expect("apply"),
            ApplyStatus::Applied
        );
        assert_eq!(
            data.apply(&level_event(3, 3, ProtoSide::Buy, 100, 0))
                .expect("remove"),
            ApplyStatus::Applied
        );
        assert_eq!(
            data.apply(&level_event(4, 4, ProtoSide::Buy, 99, 4))
                .expect("apply bid"),
            ApplyStatus::Applied
        );
        let (bids, asks) = data.snapshot(20);
        assert_eq!(bids, vec![(99, 4)]);
        assert_eq!(asks, vec![(101, 7)]);
        assert_eq!(data.last_offset(), 4);
        assert_eq!(data.last_command_seq, 4);
    }

    #[test]
    fn restores_snapshot_levels_and_handles_trade_offsets() {
        let bids = vec![BookLevel {
            price_ticks: 100,
            quantity_lots: 5,
        }];
        let asks = vec![BookLevel {
            price_ticks: 101,
            quantity_lots: 3,
        }];
        let mut data = BookData::from_snapshot(&bids, &asks, 10, 42).expect("snapshot");
        assert_eq!(
            data.apply(&MarketEventEnvelope {
                offset: 43,
                command_seq: 11,
                ts_micros: 2,
                symbol: Symbol::from("BTC-USD").to_string(),
                kind: Some(market_event_envelope::Kind::Trade(Trade {
                    price_ticks: 100,
                    quantity_lots: 1,
                    taker_side: ProtoSide::Buy as i32,
                })),
            })
            .expect("trade"),
            ApplyStatus::Applied
        );
        let (snapshot_bids, snapshot_asks) = data.snapshot(1);
        assert_eq!(snapshot_bids, vec![(100, 5)]);
        assert_eq!(snapshot_asks, vec![(101, 3)]);
        assert_eq!(data.last_offset(), 43);
    }

    #[test]
    fn set_level_error_is_reported() {
        let mut data = BookData::from_snapshot(&[], &[], 0, 0).expect("empty");
        let event = MarketEventEnvelope {
            offset: 1,
            command_seq: 1,
            ts_micros: 1,
            symbol: Symbol::from("BTC-USD").to_string(),
            kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                side: ProtoSide::Unspecified as i32,
                price_ticks: 100,
                quantity_lots: 1,
            })),
        };
        assert!(data.apply(&event).is_err());
    }
}
