//! Handle for sending commands to one symbol actor and owning its background
//! tasks.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Sender, TrySendError};
use exchange_domain::Symbol;
use tokio::sync::{Notify, mpsc, oneshot};

use super::super::actor_command::ActorCommand;
use super::super::mailbox_drain::MailboxDrain;
use super::super::progress::ActorProgress;
use super::super::snapshot_request::SnapshotRequest;
use super::SymbolActor;
use crate::checkpoint::{Checkpoint, CheckpointStore, KafkaPosition, encode_checkpoint};
use crate::engine::SymbolEngine;
use crate::engine::clock::Clock;
use crate::engine::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use crate::engine::snapshot::{BookSnapshotError, PublicBookSnapshot};
use crate::kafka::{
    EventProjection, EventPublisher, EventSpool, PrivateProjector, PublicProjector, WalProjector,
    WalPublisher, WalReader,
};
use crate::wal::LogStore;
use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};

/// A handle for sending commands to one symbol actor.
pub(crate) struct SymbolActorHandle {
    sender: Option<Sender<ActorCommand>>,
    snapshot_sender: Sender<SnapshotRequest>,
    stopped: Arc<AtomicBool>,
    _thread: Option<JoinHandle<()>>,
    _snapshotter: Option<tokio::task::JoinHandle<()>>,
    _projector: Option<tokio::task::JoinHandle<()>>,
    _public_projector_task: Option<tokio::task::JoinHandle<()>>,
    _private_projector_task: Option<tokio::task::JoinHandle<()>>,
}

impl SymbolActorHandle {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn<E: SymbolEngine>(
        symbol: &Symbol,
        mailbox_capacity: usize,
        engine: E,
        store: Box<dyn LogStore>,
        checkpoint_store: Arc<dyn CheckpointStore>,
        clock: Arc<dyn Clock>,
        checkpoint_interval: u64,
        last_checkpoint_seq: u64,
        last_seq: u64,
        wal_reader: Option<Arc<dyn WalReader>>,
        wal_publisher: Option<Arc<dyn WalPublisher>>,
        shipped_seq: u64,
        shipped_position: Option<KafkaPosition>,
        event_projection: EventProjection,
        event_publisher: Option<Arc<dyn EventPublisher>>,
        public_spool: Option<EventSpool<MarketEventEnvelope>>,
        private_spool: Option<EventSpool<PrivateReportEnvelope>>,
    ) -> Self {
        assert!(mailbox_capacity > 0, "mailbox capacity must be positive");
        assert!(
            checkpoint_interval > 0,
            "checkpoint interval must be positive"
        );

        let (jobs_tx, jobs_rx) = mpsc::channel::<Checkpoint>(1);
        let (progress, progress_wake) = ActorProgress::new(
            shipped_seq,
            shipped_position,
            last_checkpoint_seq,
            last_checkpoint_seq,
        );
        let snapshotter = tokio::runtime::Handle::current().spawn(run_snapshotter(
            jobs_rx,
            checkpoint_store,
            progress.clone(),
        ));

        let committed_seq = Arc::new(AtomicU64::new(last_seq));
        let notify = Arc::new(Notify::new());
        let projector_task = match (wal_reader, wal_publisher) {
            (Some(wal_reader), Some(publisher)) => Some(WalProjector::spawn(
                symbol.clone(),
                wal_reader,
                publisher,
                committed_seq.clone(),
                notify.clone(),
                progress.clone(),
                shipped_seq,
            )),
            _ => None,
        };
        let require_shipped = projector_task.is_some();

        let (public_spool_writer, public_spool_reader) = match public_spool {
            Some(spool) => {
                let (writer, reader) = spool.into_parts();
                (Some(writer), Some(reader))
            }
            None => (None, None),
        };
        let public_projector_task = match (public_spool_reader, event_publisher.as_ref()) {
            (Some(reader), Some(publisher)) => Some(PublicProjector::spawn(
                symbol.clone(),
                reader,
                publisher.clone(),
                progress.clone(),
            )),
            _ => None,
        };
        let require_public_shipped = public_projector_task.is_some();
        debug_assert_eq!(
            public_spool_writer.is_some(),
            require_public_shipped,
            "public spool and public projector must be configured together"
        );
        let (private_spool_writer, private_spool_reader) = match private_spool {
            Some(spool) => {
                let (writer, reader) = spool.into_parts();
                (Some(writer), Some(reader))
            }
            None => (None, None),
        };
        let private_projector_task = match (private_spool_reader, event_publisher) {
            (Some(reader), Some(publisher)) => Some(PrivateProjector::spawn(
                symbol.clone(),
                reader,
                publisher,
                progress.clone(),
            )),
            _ => None,
        };
        let require_private_shipped = private_projector_task.is_some();
        debug_assert_eq!(
            private_spool_writer.is_some(),
            require_private_shipped,
            "private spool and private projector must be configured together"
        );

        let (snapshot_sender, snapshot_receiver) = crossbeam_channel::bounded(16);
        let (sender, receiver) = crossbeam_channel::bounded(mailbox_capacity);
        let stopped = Arc::new(AtomicBool::new(false));
        let actor_stopped = stopped.clone();
        let thread_name = format!("symbol-{symbol}");
        let thread = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                let mailbox = MailboxDrain::new(receiver, actor_stopped);
                SymbolActor {
                    engine,
                    event_projection,
                    store,
                    mailbox,
                    progress,
                    progress_wake,
                    snapshots: snapshot_receiver,
                    jobs: jobs_tx,
                    clock,
                    checkpoint_interval,
                    last_checkpoint_seq,
                    last_seq,
                    committed_seq,
                    notify,
                    require_shipped,
                    require_private_shipped,
                    require_public_shipped,
                    public_spool: public_spool_writer,
                    private_spool: private_spool_writer,
                    checkpoint_in_flight: false,
                }
                .run();
            })
            .expect("spawn symbol actor thread");
        Self {
            sender: Some(sender),
            snapshot_sender,
            stopped,
            _thread: Some(thread),
            _snapshotter: Some(snapshotter),
            _projector: projector_task,
            _public_projector_task: public_projector_task,
            _private_projector_task: private_projector_task,
        }
    }

    pub(crate) async fn book_snapshot(&self) -> Result<PublicBookSnapshot, BookSnapshotError> {
        let (reply, receiver) = oneshot::channel();
        self.snapshot_sender
            .try_send(SnapshotRequest::new(reply))
            .map_err(|_| BookSnapshotError::Unavailable)?;
        receiver.await.map_err(|_| BookSnapshotError::Unavailable)
    }

    pub(crate) fn try_submit(
        &self,
        order: Order,
    ) -> Result<oneshot::Receiver<Result<SubmitAck, CommandError>>, CommandError> {
        let (reply, receiver) = oneshot::channel();
        self.send(ActorCommand::Submit(order, reply))?;
        self.ensure_running()?;
        Ok(receiver)
    }

    pub(crate) fn try_cancel(
        &self,
        cancel: CancelRequest,
    ) -> Result<oneshot::Receiver<Result<CancelAck, CommandError>>, CommandError> {
        let (reply, receiver) = oneshot::channel();
        self.send(ActorCommand::Cancel(cancel, reply))?;
        self.ensure_running()?;
        Ok(receiver)
    }

    fn ensure_running(&self) -> Result<(), CommandError> {
        if self.stopped.load(Ordering::SeqCst) {
            Err(CommandError::Unavailable)
        } else {
            Ok(())
        }
    }

    fn send(&self, command: ActorCommand) -> Result<(), CommandError> {
        self.ensure_running()?;
        let sender = self.sender.as_ref().expect("handle is live");
        match sender.try_send(command) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(CommandError::Overloaded),
            Err(TrySendError::Disconnected(_)) => Err(CommandError::Unavailable),
        }
    }
}

impl Drop for SymbolActorHandle {
    fn drop(&mut self) {
        // Close the mailbox; the actor exits after draining queued commands.
        self.sender.take();
        if let Some(task) = self._projector.take() {
            task.abort();
        }
        if let Some(task) = self._snapshotter.take() {
            task.abort();
        }
        if let Some(task) = self._public_projector_task.take() {
            task.abort();
        }
        if let Some(task) = self._private_projector_task.take() {
            task.abort();
        }
    }
}

async fn run_snapshotter(
    mut jobs: mpsc::Receiver<Checkpoint>,
    checkpoint_store: Arc<dyn CheckpointStore>,
    progress: Arc<ActorProgress>,
) {
    while let Some(checkpoint) = jobs.recv().await {
        let result = match encode_checkpoint(&checkpoint) {
            Ok(bytes) => checkpoint_store.store(bytes).await,
            Err(error) => Err(error),
        };
        let message = match result {
            Ok(()) => Ok(checkpoint.last_symbol_seq),
            Err(_) => Err(()),
        };
        progress.record_checkpoint_result(message);
    }
}
