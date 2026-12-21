//! The pod facade: routes commands to per-symbol actors.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use exchange_domain::Symbol;

use super::SymbolActorHandle;
use super::clock::{Clock, SystemClock};
use super::order::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, Order, RejectCode, SubmitAck,
};
use super::snapshot::{BookSnapshotError, PublicBookSnapshot};
use super::symbol_actor::{ReplayError, replay_records};
use super::{MatchingSymbolEngine, SymbolEngine};
use std::fmt;

use crate::checkpoint::{
    Checkpoint, CheckpointError, CheckpointStore, KafkaPosition, ObjectStoreCheckpointStore,
    decode_checkpoint, object_store_from_url,
};
use crate::kafka::{
    EventProjection, EventPublisher, EventSpool, EventSpoolWriter, KafkaConfig, KafkaError,
    KafkaRuntime, SpoolError, WalPublisher, WalReader,
};
use crate::wal::{FileSegmentLog, LogStore, WalError, WalRecord};
use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};

/// Default number of commands a symbol actor may have queued.
pub const DEFAULT_MAILBOX_CAPACITY: usize = 1024;

/// Default number of commands between checkpoints.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 10_000;

/// Error opening or recovering a durable pod.
#[derive(Debug)]
pub enum PodError {
    /// Local WAL failure.
    Wal(WalError),
    /// Checkpoint decoding/restore/storage failure.
    Checkpoint(String),
    /// Kafka client/broker/fallback failure.
    Kafka(String),
    /// Private spool filesystem/framing failure.
    Spool(String),
    /// Invalid pod configuration.
    Config(String),
}

impl fmt::Display for PodError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wal(error) => write!(formatter, "wal error: {error}"),
            Self::Checkpoint(message) => write!(formatter, "checkpoint error: {message}"),
            Self::Kafka(message) => write!(formatter, "kafka error: {message}"),
            Self::Spool(message) => write!(formatter, "private spool error: {message}"),
            Self::Config(message) => write!(formatter, "pod config: {message}"),
        }
    }
}

impl std::error::Error for PodError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Wal(error) => Some(error),
            _ => None,
        }
    }
}

impl From<WalError> for PodError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<CheckpointError> for PodError {
    fn from(error: CheckpointError) -> Self {
        Self::Checkpoint(error.to_string())
    }
}

impl From<KafkaError> for PodError {
    fn from(error: KafkaError) -> Self {
        Self::Kafka(error.to_string())
    }
}

impl From<SpoolError> for PodError {
    fn from(error: SpoolError) -> Self {
        Self::Spool(error.to_string())
    }
}

impl From<ReplayError> for PodError {
    fn from(error: ReplayError) -> Self {
        match error {
            ReplayError::Wal(error) => Self::Wal(error),
            ReplayError::Spool(error) => Self::Spool(error.to_string()),
        }
    }
}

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
    /// Optional Kafka configuration enabling WAL shipping and fallback recovery.
    pub kafka: Option<KafkaConfig>,
}

impl Default for PodConfig {
    fn default() -> Self {
        Self {
            mailbox_capacity: DEFAULT_MAILBOX_CAPACITY,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            checkpoint_store_url: None,
            kafka: None,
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

    /// Enables Kafka WAL shipping and node-loss fallback.
    pub fn with_kafka(mut self, config: KafkaConfig) -> Self {
        self.kafka = Some(config);
        self
    }
}

/// Hosts one matching engine thread per configured symbol.
pub struct Pod {
    symbols: BTreeMap<Symbol, SymbolActorHandle>,
}

impl Pod {
    /// Opens a durable pod with default config. Checkpoints default to
    /// `file://<data_dir>/checkpoints`.
    pub async fn open(data_dir: impl AsRef<Path>, symbols: Vec<Symbol>) -> Result<Self, PodError> {
        Self::open_with_config(data_dir, symbols, PodConfig::default()).await
    }

    /// Opens a durable pod with explicit config.
    pub async fn open_with_config(
        data_dir: impl AsRef<Path>,
        symbols: Vec<Symbol>,
        config: PodConfig,
    ) -> Result<Self, PodError> {
        if config.mailbox_capacity == 0 {
            return Err(PodError::Config(
                "mailbox capacity must be positive".to_string(),
            ));
        }
        if config.checkpoint_interval == 0 {
            return Err(PodError::Config(
                "checkpoint interval must be positive".to_string(),
            ));
        }

        let data_dir = PathBuf::from(data_dir.as_ref());
        let checkpoint_url = config
            .checkpoint_store_url
            .unwrap_or_else(|| default_checkpoint_url(&data_dir));
        let (object_store, checkpoint_base) = object_store_from_url(&checkpoint_url)?;
        let kafka = match &config.kafka {
            Some(kafka_config) => Some(KafkaRuntime::from_config(kafka_config, &data_dir)?),
            None => None,
        };
        let wal_root = data_dir.clone();
        let checkpoint_root = checkpoint_base.clone();
        let checkpoint_store = object_store.clone();

        Self::spawn_all(
            symbols,
            config.mailbox_capacity,
            config.checkpoint_interval,
            |symbol| MatchingSymbolEngine::new(symbol.clone()),
            move |symbol, base_seq| {
                let wal_dir = wal_root.join(symbol_storage_name(symbol)).join("wal");
                let wal_missing = !wal_dir.exists();
                let (log, records) = FileSegmentLog::open(&wal_dir, base_seq)?;
                Ok((Box::new(log) as Box<dyn LogStore>, records, wal_missing))
            },
            move |symbol| {
                let key = checkpoint_root
                    .clone()
                    .join(symbol_storage_name(symbol))
                    .join("checkpoint");
                Arc::new(ObjectStoreCheckpointStore::new(
                    checkpoint_store.clone(),
                    key,
                )) as Arc<dyn CheckpointStore>
            },
            Arc::new(SystemClock),
            kafka,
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
        checkpoint_factory: H,
    ) -> Self
    where
        E: SymbolEngine,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol, u64) -> Box<dyn LogStore>,
        H: FnMut(&Symbol) -> Arc<dyn CheckpointStore>,
    {
        Self::with_engines_and_kafka(
            symbols,
            mailbox_capacity,
            checkpoint_interval,
            engine_factory,
            |symbol, base_seq| Ok((log_factory(symbol, base_seq), Vec::new(), false)),
            checkpoint_factory,
            None,
        )
        .await
        .expect("test pod startup cannot fail")
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn with_engines_and_kafka<E, F, G, H>(
        symbols: Vec<Symbol>,
        mailbox_capacity: usize,
        checkpoint_interval: u64,
        engine_factory: F,
        log_factory: G,
        checkpoint_factory: H,
        kafka: Option<KafkaRuntime>,
    ) -> Result<Self, PodError>
    where
        E: SymbolEngine,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol, u64) -> Result<(Box<dyn LogStore>, Vec<WalRecord>, bool), WalError>,
        H: FnMut(&Symbol) -> Arc<dyn CheckpointStore>,
    {
        Self::spawn_all(
            symbols,
            mailbox_capacity,
            checkpoint_interval,
            engine_factory,
            log_factory,
            checkpoint_factory,
            Arc::new(SystemClock),
            kafka,
        )
        .await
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
        kafka: Option<KafkaRuntime>,
    ) -> Result<Self, PodError>
    where
        E: SymbolEngine,
        F: FnMut(&Symbol) -> E,
        G: FnMut(&Symbol, u64) -> Result<(Box<dyn LogStore>, Vec<WalRecord>, bool), WalError>,
        H: FnMut(&Symbol) -> Arc<dyn CheckpointStore>,
    {
        let mut handles = BTreeMap::new();
        for symbol in symbols {
            let startup = start_symbol(
                &symbol,
                &mut engine_factory,
                &mut log_factory,
                &mut checkpoint_factory,
                kafka.as_ref(),
            )
            .await?;
            let handle = SymbolActorHandle::spawn(
                &symbol,
                mailbox_capacity,
                startup.engine,
                startup.store,
                startup.checkpoint_store,
                clock.clone(),
                checkpoint_interval,
                startup.base_seq,
                startup.last_seq,
                startup.wal_reader,
                startup.wal_publisher,
                startup.shipped_seq,
                startup.shipped_position,
                startup.event_projection,
                startup.event_publisher,
                startup.public_spool,
                startup.private_spool,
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

    /// Captures the public-safe L2 book snapshot and its public event offset.
    pub async fn book_snapshot(
        &self,
        symbol: &Symbol,
    ) -> Result<PublicBookSnapshot, BookSnapshotError> {
        let handle = self
            .symbols
            .get(symbol)
            .ok_or(BookSnapshotError::UnknownSymbol)?;
        handle.book_snapshot().await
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

struct SymbolStartup<E> {
    engine: E,
    store: Box<dyn LogStore>,
    checkpoint_store: Arc<dyn CheckpointStore>,
    base_seq: u64,
    last_seq: u64,
    wal_reader: Option<Arc<dyn WalReader>>,
    wal_publisher: Option<Arc<dyn WalPublisher>>,
    shipped_seq: u64,
    shipped_position: Option<KafkaPosition>,
    event_projection: EventProjection,
    event_publisher: Option<Arc<dyn EventPublisher>>,
    public_spool: Option<EventSpool<MarketEventEnvelope>>,
    private_spool: Option<EventSpool<PrivateReportEnvelope>>,
}

async fn start_symbol<E, F, G, H>(
    symbol: &Symbol,
    engine_factory: &mut F,
    log_factory: &mut G,
    checkpoint_factory: &mut H,
    kafka: Option<&KafkaRuntime>,
) -> Result<SymbolStartup<E>, PodError>
where
    E: SymbolEngine,
    F: FnMut(&Symbol) -> E,
    G: FnMut(&Symbol, u64) -> Result<(Box<dyn LogStore>, Vec<WalRecord>, bool), WalError>,
    H: FnMut(&Symbol) -> Arc<dyn CheckpointStore>,
{
    let checkpoint_store = checkpoint_factory(symbol);
    let checkpoint = match checkpoint_store.load().await? {
        Some(bytes) => Some(decode_checkpoint(&bytes)?),
        None => None,
    };
    let checkpoint_public_offset = checkpoint
        .as_ref()
        .map_or(0, |checkpoint| checkpoint.last_public_offset);
    let (base_seq, checkpoint_position, mut engine) =
        restore_engine(symbol, checkpoint, engine_factory)?;
    let mut event_projection =
        EventProjection::new(checkpoint_public_offset, engine.engine_sequence());
    let (public_spool, private_spool) = match kafka {
        Some(runtime) => (
            Some(EventSpool::<MarketEventEnvelope>::create(
                runtime.public_spool_dir(symbol),
                base_seq,
            )?),
            Some(EventSpool::<PrivateReportEnvelope>::create(
                runtime.private_spool_dir(symbol),
                base_seq,
            )?),
        ),
        None => (None, None),
    };
    let (mut store, local_records, wal_missing) = log_factory(symbol, base_seq)?;

    let (last_seq, shipped_seq, shipped_position) = if wal_missing {
        if let Some(runtime) = kafka {
            let (last, position) = recover_from_kafka(
                runtime,
                symbol,
                checkpoint_position.as_ref(),
                base_seq,
                &mut engine,
                &mut store,
                &mut event_projection,
                public_spool.as_ref().map(|spool| spool.writer()),
                private_spool.as_ref().map(|spool| spool.writer()),
            )
            .await?;
            (last, last, position.or_else(|| checkpoint_position.clone()))
        } else {
            let last = replay_records(
                &mut engine,
                &local_records,
                base_seq,
                &mut event_projection,
                public_spool.as_ref().map(|spool| spool.writer()),
                private_spool.as_ref().map(|spool| spool.writer()),
            )?;
            (last, base_seq, checkpoint_position.clone())
        }
    } else {
        let last = replay_records(
            &mut engine,
            &local_records,
            base_seq,
            &mut event_projection,
            public_spool.as_ref().map(|spool| spool.writer()),
            private_spool.as_ref().map(|spool| spool.writer()),
        )?;
        (last, base_seq, checkpoint_position.clone())
    };

    let wal_reader = kafka.map(|runtime| (runtime.wal_reader_factory)(symbol));
    let wal_publisher = kafka.map(|runtime| runtime.publisher.clone());
    let event_publisher = kafka.map(|runtime| runtime.event_publisher.clone());
    Ok(SymbolStartup {
        engine,
        store,
        checkpoint_store,
        base_seq,
        last_seq,
        wal_reader,
        wal_publisher,
        shipped_seq,
        shipped_position,
        event_projection,
        event_publisher,
        public_spool,
        private_spool,
    })
}

fn restore_engine<E, F>(
    symbol: &Symbol,
    checkpoint: Option<Checkpoint>,
    engine_factory: &mut F,
) -> Result<(u64, Option<KafkaPosition>, E), PodError>
where
    E: SymbolEngine,
    F: FnMut(&Symbol) -> E,
{
    match checkpoint {
        Some(checkpoint) => {
            if checkpoint.state.symbol != *symbol {
                return Err(CheckpointError::Corrupt(format!(
                    "checkpoint symbol {} does not match {}",
                    checkpoint.state.symbol, symbol
                ))
                .into());
            }
            let base_seq = checkpoint.last_symbol_seq;
            let position = checkpoint.kafka_position;
            let engine = E::restore(checkpoint.state, base_seq)?;
            Ok((base_seq, position, engine))
        }
        None => Ok((0, None, engine_factory(symbol))),
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_from_kafka<E: SymbolEngine>(
    runtime: &KafkaRuntime,
    symbol: &Symbol,
    checkpoint_position: Option<&KafkaPosition>,
    base_seq: u64,
    engine: &mut E,
    store: &mut Box<dyn LogStore>,
    event_projection: &mut EventProjection,
    public_spool: Option<&EventSpoolWriter<MarketEventEnvelope>>,
    private_spool: Option<&EventSpoolWriter<PrivateReportEnvelope>>,
) -> Result<(u64, Option<KafkaPosition>), PodError> {
    let recovered = runtime
        .source
        .read_symbol(symbol, checkpoint_position, base_seq)
        .await?;
    if recovered.records.is_empty() {
        return Ok((base_seq, None));
    }
    let position = recovered.last_position.ok_or_else(|| {
        PodError::Kafka("kafka recovery did not return the last record position".to_string())
    })?;
    let last_seq = replay_records(
        engine,
        &recovered.records,
        base_seq,
        event_projection,
        public_spool,
        private_spool,
    )?;
    store.append(&recovered.records)?;
    store.sync()?;
    Ok((last_seq, Some(position)))
}

#[cfg(test)]
mod tests;
