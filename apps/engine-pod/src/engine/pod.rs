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
use crate::checkpoint::{
    CheckpointStore, ObjectStoreCheckpointStore, decode_checkpoint, object_store_from_url,
};
use crate::wal::{FileSegmentLog, LogStore, WalError, WalRecord};

/// Default number of commands a symbol actor may have queued.
pub const DEFAULT_MAILBOX_CAPACITY: usize = 1024;

/// Default number of commands between checkpoints.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 10_000;

/// Configuration for opening a durable pod.
#[derive(Clone, Debug)]
pub struct PodConfig {
    /// Number of commands a symbol actor may have queued.
    pub mailbox_capacity: usize,
    /// Number of commands between checkpoint triggers.
    pub checkpoint_interval: u64,
    /// Object-store URL for checkpoints, e.g. `s3://bucket/prefix` or
    /// `file:///path/checkpoints`. Defaults to `file://<data_dir>/checkpoints`.
    pub checkpoint_store_url: Option<String>,
}

impl Default for PodConfig {
    fn default() -> Self {
        Self {
            mailbox_capacity: DEFAULT_MAILBOX_CAPACITY,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            checkpoint_store_url: None,
        }
    }
}

impl PodConfig {
    /// Creates a config with the default capacities and checkpoint settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the per-symbol mailbox capacity.
    pub fn with_mailbox_capacity(mut self, mailbox_capacity: usize) -> Self {
        self.mailbox_capacity = mailbox_capacity;
        self
    }

    /// Sets the command interval between checkpoints.
    pub fn with_checkpoint_interval(mut self, checkpoint_interval: u64) -> Self {
        self.checkpoint_interval = checkpoint_interval;
        self
    }

    /// Sets the checkpoint object-store URL.
    pub fn with_checkpoint_store_url(mut self, url: impl Into<String>) -> Self {
        self.checkpoint_store_url = Some(url.into());
        self
    }
}

/// Hosts one matching engine thread per configured symbol.
pub struct Pod {
    symbols: BTreeMap<Symbol, SymbolHandle>,
}

impl Pod {
    /// Opens a durable pod with default config. Checkpoints default to
    /// `file://<data_dir>/checkpoints`.
    pub async fn open(data_dir: impl AsRef<Path>, symbols: Vec<Symbol>) -> Result<Self, WalError> {
        Self::open_with_config(data_dir, symbols, PodConfig::default()).await
    }

    /// Opens a durable pod with explicit config.
    pub async fn open_with_config(
        data_dir: impl AsRef<Path>,
        symbols: Vec<Symbol>,
        config: PodConfig,
    ) -> Result<Self, WalError> {
        if config.mailbox_capacity == 0 {
            return Err(WalError::Storage(
                "mailbox capacity must be positive".to_string(),
            ));
        }
        if config.checkpoint_interval == 0 {
            return Err(WalError::Storage(
                "checkpoint interval must be positive".to_string(),
            ));
        }

        let data_dir = PathBuf::from(data_dir.as_ref());
        let checkpoint_url = config
            .checkpoint_store_url
            .unwrap_or_else(|| default_checkpoint_url(&data_dir));
        let (object_store, checkpoint_base) = object_store_from_url(&checkpoint_url)?;
        let wal_root = data_dir.clone();
        let checkpoint_root = checkpoint_base.clone();
        let checkpoint_store = object_store.clone();

        Self::spawn_all(
            symbols,
            config.mailbox_capacity,
            config.checkpoint_interval,
            |symbol| SymbolEngine::new(symbol.clone()),
            move |symbol, base_seq| {
                let wal_dir = wal_root.join(symbol_storage_name(symbol)).join("wal");
                let (log, records) = FileSegmentLog::open(wal_dir, base_seq)?;
                Ok((Box::new(log) as Box<dyn LogStore>, records))
            },
            move |symbol| {
                let key = checkpoint_root
                    .clone()
                    .join(symbol_storage_name(symbol))
                    .join("checkpoint");
                Ok(Arc::new(ObjectStoreCheckpointStore::new(
                    checkpoint_store.clone(),
                    key,
                )) as Arc<dyn CheckpointStore>)
            },
            Arc::new(SystemClock),
        )
        .await
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn with_engines<E, F, G, H>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        checkpoint_interval: u64,
        engine_factory: F,
        mut log_factory: G,
        mut checkpoint_factory: H,
    ) -> Self
    where
        E: SymbolCommands,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol, u64) -> Box<dyn LogStore>,
        H: FnMut(&Symbol) -> Arc<dyn CheckpointStore>,
    {
        Self::spawn_all(
            symbols,
            mailbox_capacity,
            checkpoint_interval,
            engine_factory,
            |symbol, base_seq| Ok((log_factory(symbol, base_seq), Vec::new())),
            |symbol| Ok(checkpoint_factory(symbol)),
            Arc::new(SystemClock),
        )
        .await
        .expect("test pod startup cannot fail")
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_all<E, F, G, H>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        checkpoint_interval: u64,
        mut engine_factory: F,
        mut log_factory: G,
        mut checkpoint_factory: H,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, WalError>
    where
        E: SymbolCommands,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol, u64) -> Result<(Box<dyn LogStore>, Vec<WalRecord>), WalError>,
        H: FnMut(&Symbol) -> Result<Arc<dyn CheckpointStore>, WalError>,
    {
        let mut handles = BTreeMap::new();
        for symbol in symbols {
            let checkpoint_store = checkpoint_factory(&symbol)?;
            let checkpoint = match checkpoint_store.load().await? {
                Some(bytes) => Some(decode_checkpoint(&bytes)?),
                None => None,
            };
            let base_seq = checkpoint
                .as_ref()
                .map_or(0, |checkpoint| checkpoint.last_symbol_seq);
            let mut engine = match checkpoint {
                Some(checkpoint) => {
                    if checkpoint.state.symbol != symbol {
                        return Err(WalError::Corrupt(format!(
                            "checkpoint symbol {} does not match {}",
                            checkpoint.state.symbol, symbol
                        )));
                    }
                    E::restore(checkpoint.state)?
                }
                None => engine_factory(&symbol),
            };
            let (store, recovered) = log_factory(&symbol, base_seq)?;
            let last_seq = replay_records(&mut engine, &recovered, base_seq)?;
            let handle = SymbolHandle::spawn(
                &symbol,
                mailbox_capacity,
                engine,
                store,
                checkpoint_store,
                clock.clone(),
                checkpoint_interval,
                base_seq,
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

pub(crate) fn symbol_storage_name(symbol: &Symbol) -> String {
    let mut name = String::new();
    for byte in symbol.as_str().bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            name.push(char::from(byte));
        } else {
            use std::fmt::Write;
            let _ = write!(name, "%{byte:02X}");
        }
    }
    name
}

fn default_checkpoint_url(data_dir: &Path) -> String {
    let absolute = if data_dir.is_absolute() {
        data_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(data_dir))
            .unwrap_or_else(|_| data_dir.to_path_buf())
    };
    format!("file://{}", absolute.join("checkpoints").display())
}

#[cfg(test)]
mod tests;
