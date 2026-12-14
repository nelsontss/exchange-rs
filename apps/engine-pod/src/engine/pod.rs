//! The pod facade: routes commands to per-symbol actors.

use std::collections::BTreeMap;

use exchange_domain::Symbol;

use super::order::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, Order, RejectCode, SubmitAck,
};
use super::symbol_actor::SymbolHandle;
use super::symbol_engine::{SymbolCommands, SymbolEngine};

/// Default number of commands a symbol actor may have queued.
pub const DEFAULT_MAILBOX_CAPACITY: usize = 1024;

/// Hosts one matching engine thread per configured symbol.
pub struct Pod {
    symbols: BTreeMap<Symbol, SymbolHandle>,
}

impl Pod {
    /// Creates a pod with one actor per symbol and the default mailbox capacity.
    ///
    /// # Panics
    ///
    /// Panics when the same symbol is configured twice.
    pub fn new(symbols: Vec<Symbol>) -> Self {
        Self::with_mailbox_capacity(symbols, DEFAULT_MAILBOX_CAPACITY)
    }

    /// Creates a pod with one actor per symbol and the given mailbox capacity.
    ///
    /// # Panics
    ///
    /// Panics when the same symbol is configured twice or `mailbox_capacity` is
    /// zero.
    pub fn with_mailbox_capacity(symbols: Vec<Symbol>, mailbox_capacity: usize) -> Self {
        Self::with_engines(symbols, mailbox_capacity, |symbol| {
            SymbolEngine::new(symbol.clone())
        })
    }

    pub(crate) fn with_engines<E, F>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        mut factory: F,
    ) -> Self
    where
        E: SymbolCommands,
        F: FnMut(&Symbol) -> E,
    {
        let mut handles = BTreeMap::new();
        for symbol in symbols {
            let handle = SymbolHandle::spawn(&symbol, mailbox_capacity, factory(&symbol));
            let previous = handles.insert(symbol.clone(), handle);
            assert!(previous.is_none(), "duplicate symbol config: {symbol}");
        }
        Self { symbols: handles }
    }

    /// Sends an order to its symbol's mailbox and awaits the result.
    ///
    /// A full mailbox returns [`CommandError::Overloaded`] immediately without
    /// waiting for space. A stopped symbol returns [`CommandError::Unavailable`].
    pub async fn submit(&self, order: Order) -> Result<SubmitAck, CommandError> {
        let Some(handle) = self.symbols.get(&order.symbol) else {
            return Ok(SubmitAck::Rejected {
                code: RejectCode::UnknownSymbol,
            });
        };
        let reply = handle.try_submit(order)?;
        reply.await.map_err(|_| CommandError::Unavailable)
    }

    /// Sends a cancel to its symbol's mailbox and awaits the result.
    ///
    /// A full mailbox returns [`CommandError::Overloaded`] immediately without
    /// waiting for space. A stopped symbol returns [`CommandError::Unavailable`].
    pub async fn cancel(&self, cancel: CancelRequest) -> Result<CancelAck, CommandError> {
        let Some(handle) = self.symbols.get(&cancel.symbol) else {
            return Ok(CancelAck::Rejected {
                code: CancelRejectCode::UnknownSymbol,
            });
        };
        let reply = handle.try_cancel(cancel)?;
        reply.await.map_err(|_| CommandError::Unavailable)
    }
}
