//! The pod facade: routes orders to per-symbol state.

use std::collections::BTreeMap;

use exchange_domain::Symbol;

use super::order::{CancelAck, CancelRejectCode, CancelRequest, Order, RejectCode, SubmitAck};
use super::symbol_engine::SymbolEngine;

/// Hosts one matching engine per configured symbol.
///
/// This first slice applies commands in memory. It does not yet persist a WAL
/// or sequence commands.
pub struct Pod {
    symbols: BTreeMap<Symbol, SymbolEngine>,
}

impl Pod {
    /// Creates a pod with an empty engine for each configured symbol.
    ///
    /// # Panics
    ///
    /// Panics when the same symbol is configured twice.
    pub fn new(symbols: Vec<Symbol>) -> Self {
        let mut state = BTreeMap::new();
        for symbol in symbols {
            let previous = state.insert(symbol.clone(), SymbolEngine::new(symbol.clone()));
            assert!(previous.is_none(), "duplicate symbol config: {symbol}");
        }
        Self { symbols: state }
    }

    /// Applies one order command to its symbol.
    ///
    /// Returns the command's disposition; the matching engine's events are
    /// consumed to keep the symbol's order registry and snapshot current.
    pub fn submit(&mut self, order: Order) -> SubmitAck {
        let Some(symbol) = self.symbols.get_mut(&order.symbol) else {
            return SubmitAck::Rejected {
                code: RejectCode::UnknownSymbol,
            };
        };
        symbol.submit(&order)
    }

    /// Applies one cancel command to its symbol.
    ///
    /// Returns the cancellation result; the order must belong to the
    /// requesting participant.
    pub fn cancel(&mut self, cancel: CancelRequest) -> CancelAck {
        let Some(symbol) = self.symbols.get_mut(&cancel.symbol) else {
            return CancelAck::Rejected {
                code: CancelRejectCode::UnknownSymbol,
            };
        };
        symbol.cancel(&cancel)
    }
}
