//! The pod facade: routes commands to per-symbol actors.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use exchange_domain::Symbol;

use super::clock::{Clock, SystemClock};
use super::order::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, Order, RejectCode, SubmitAck,
};
use super::symbol_actor::{SymbolHandle, replay_records};
use super::symbol_engine::{SymbolCommands, SymbolEngine};
use crate::wal::{FileLog, LogStore, WalError, WalRecord};

/// Default number of commands a symbol actor may have queued.
pub const DEFAULT_MAILBOX_CAPACITY: usize = 1024;

/// Hosts one matching engine thread per configured symbol.
pub struct Pod {
    symbols: BTreeMap<Symbol, SymbolHandle>,
}

impl Pod {
    /// Opens a durable pod backed by one WAL file per symbol under `data_dir`.
    ///
    /// Each symbol's WAL is recovered before its actor starts. Torn tail bytes
    /// are truncated; corruption before the tail refuses startup.
    pub fn open(data_dir: impl AsRef<Path>, symbols: Vec<Symbol>) -> Result<Self, WalError> {
        Self::open_with_mailbox_capacity(data_dir, symbols, DEFAULT_MAILBOX_CAPACITY)
    }

    /// Opens a durable pod with the given mailbox capacity.
    pub fn open_with_mailbox_capacity(
        data_dir: impl AsRef<Path>,
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
    ) -> Result<Self, WalError> {
        let data_dir = PathBuf::from(data_dir.as_ref());
        Self::spawn_all(
            symbols,
            mailbox_capacity,
            |symbol| SymbolEngine::new(symbol.clone()),
            move |symbol| {
                let path = data_dir.join(wal_file_name(symbol));
                let (log, records) = FileLog::open(path)?;
                Ok((Box::new(log) as Box<dyn LogStore>, records))
            },
            Arc::new(SystemClock),
        )
    }

    #[cfg(test)]
    pub(crate) fn with_engines<E, F, G>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        engine_factory: F,
        mut store_factory: G,
    ) -> Self
    where
        E: SymbolCommands,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol) -> Box<dyn LogStore>,
    {
        Self::spawn_all(
            symbols,
            mailbox_capacity,
            engine_factory,
            |symbol| Ok((store_factory(symbol), Vec::new())),
            Arc::new(SystemClock),
        )
        .expect("test pod startup cannot fail")
    }

    fn spawn_all<E, F, G>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        mut engine_factory: F,
        mut storage_factory: G,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, WalError>
    where
        E: SymbolCommands,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol) -> Result<(Box<dyn LogStore>, Vec<WalRecord>), WalError>,
    {
        let mut handles = BTreeMap::new();
        for symbol in symbols {
            let (store, recovered) = storage_factory(&symbol)?;
            let mut engine = engine_factory(&symbol);
            let last_seq = replay_records(&mut engine, &recovered)?;
            let handle = SymbolHandle::spawn(
                &symbol,
                mailbox_capacity,
                engine,
                store,
                clock.clone(),
                last_seq,
            );
            let previous = handles.insert(symbol.clone(), handle);
            assert!(previous.is_none(), "duplicate symbol config: {symbol}");
        }
        Ok(Self { symbols: handles })
    }

    /// Sends an order to its symbol's mailbox and awaits the result.
    ///
    /// A full mailbox returns [`CommandError::Overloaded`] immediately without
    /// waiting for space. A stopped or WAL-failed symbol returns
    /// [`CommandError::Unavailable`].
    pub async fn submit(&self, order: Order) -> Result<SubmitAck, CommandError> {
        let Some(handle) = self.symbols.get(&order.symbol) else {
            return Ok(SubmitAck::Rejected {
                code: RejectCode::UnknownSymbol,
            });
        };
        let reply = handle.try_submit(order)?;
        match reply.await {
            Ok(result) => result,
            Err(_) => Err(CommandError::Unavailable),
        }
    }

    /// Sends a cancel to its symbol's mailbox and awaits the result.
    ///
    /// A full mailbox returns [`CommandError::Overloaded`] immediately without
    /// waiting for space. A stopped or WAL-failed symbol returns
    /// [`CommandError::Unavailable`].
    pub async fn cancel(&self, cancel: CancelRequest) -> Result<CancelAck, CommandError> {
        let Some(handle) = self.symbols.get(&cancel.symbol) else {
            return Ok(CancelAck::Rejected {
                code: CancelRejectCode::UnknownSymbol,
            });
        };
        let reply = handle.try_cancel(cancel)?;
        match reply.await {
            Ok(result) => result,
            Err(_) => Err(CommandError::Unavailable),
        }
    }
}

fn wal_file_name(symbol: &Symbol) -> String {
    let mut name = String::new();
    for byte in symbol.as_str().bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            name.push(char::from(byte));
        } else {
            use std::fmt::Write;
            let _ = write!(name, "%{byte:02X}");
        }
    }
    name.push_str(".wal");
    name
}

#[cfg(test)]
mod tests;
