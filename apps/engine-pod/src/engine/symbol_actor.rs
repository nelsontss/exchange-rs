//! Per-symbol actor thread, bounded mailbox, WAL commit loop, checkpoint
//! handoff and optional Kafka Projector.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Receiver, Sender, TrySendError};
use exchange_domain::Symbol;
use tokio::sync::{Notify, mpsc, oneshot};

use super::clock::Clock;
use super::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use super::symbol_engine::SymbolCommands;
use crate::checkpoint::{Checkpoint, CheckpointStore, KafkaPosition, encode_checkpoint};
use crate::kafka::{WalPublisher, WalReader};
use crate::wal::{LogStore, WalCommand, WalError, WalRecord};

/// Maximum commands committed in one WAL fsync batch.
const MAX_COMMIT_BATCH: usize = 256;

enum ActorCommand {
    Submit(Order, oneshot::Sender<Result<SubmitAck, CommandError>>),
    Cancel(
        CancelRequest,
        oneshot::Sender<Result<CancelAck, CommandError>>,
    ),
}

impl ActorCommand {
    fn to_wal_command(&self) -> WalCommand {
        match self {
            Self::Submit(order, _) => WalCommand::Submit(order.clone()),
            Self::Cancel(cancel, _) => WalCommand::Cancel(cancel.clone()),
        }
    }
}

pub(crate) enum ActorControl {
    CheckpointDurable(u64),
    CheckpointFailed,
    ProjectorShipped { seq: u64, position: KafkaPosition },
    ProjectorFailed,
}

enum ActorEvent {
    Command(ActorCommand),
    Control(ActorControl),
    Shutdown,
    FailStop,
}

/// Kafka runtime handles for one symbol actor's Projector.
pub(crate) struct ProjectorSpawn {
    pub wal_reader: Arc<dyn WalReader>,
    pub publisher: Arc<dyn WalPublisher>,
    pub shipped_seq: u64,
    pub shipped_position: Option<KafkaPosition>,
}

/// Replays recovered WAL records into an engine starting after `base_seq`.
pub(crate) fn replay_records<E: SymbolCommands>(
    engine: &mut E,
    records: &[WalRecord],
    base_seq: u64,
) -> Result<u64, WalError> {
    let mut last_seq = base_seq;
    for record in records {
        let expected = last_seq
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
        if record.symbol_seq != expected {
            return Err(WalError::Sequence {
                expected,
                found: record.symbol_seq,
            });
        }
        match &record.command {
            WalCommand::Submit(order) => {
                let _ = engine.submit(order);
            }
            WalCommand::Cancel(cancel) => {
                let _ = engine.cancel(cancel);
            }
        }
        last_seq = record.symbol_seq;
    }
    Ok(last_seq)
}

/// A handle for sending commands to one symbol actor.
pub(crate) struct SymbolHandle {
    sender: Option<Sender<ActorCommand>>,
    _thread: Option<JoinHandle<()>>,
    _snapshotter: Option<tokio::task::JoinHandle<()>>,
    _projector: Option<tokio::task::JoinHandle<()>>,
}

impl SymbolHandle {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn<E: SymbolCommands>(
        symbol: &Symbol,
        mailbox_capacity: usize,
        engine: E,
        store: Box<dyn LogStore>,
        checkpoint_store: Arc<dyn CheckpointStore>,
        clock: Arc<dyn Clock>,
        checkpoint_interval: u64,
        last_checkpoint_seq: u64,
        last_seq: u64,
        projector: Option<ProjectorSpawn>,
    ) -> Self {
        assert!(mailbox_capacity > 0, "mailbox capacity must be positive");
        assert!(
            checkpoint_interval > 0,
            "checkpoint interval must be positive"
        );

        let (jobs_tx, jobs_rx) = mpsc::channel::<Checkpoint>(1);
        let (control_tx, control_rx) = crossbeam_channel::unbounded();
        let snapshotter = tokio::runtime::Handle::current().spawn(run_snapshotter(
            jobs_rx,
            checkpoint_store,
            control_tx.clone(),
        ));

        let committed_seq = Arc::new(AtomicU64::new(last_seq));
        let notify = Arc::new(Notify::new());
        let (projector_task, shipped_seq, shipped_position) = match projector {
            Some(projector) => {
                let task = crate::kafka::spawn_projector(
                    symbol.clone(),
                    projector.wal_reader,
                    projector.publisher,
                    committed_seq.clone(),
                    notify.clone(),
                    control_tx.clone(),
                    projector.shipped_seq,
                );
                (
                    Some(task),
                    projector.shipped_seq,
                    projector.shipped_position,
                )
            }
            None => (None, 0, None),
        };
        let require_shipped = projector_task.is_some();

        let (sender, receiver) = crossbeam_channel::bounded(mailbox_capacity);
        let thread_name = format!("symbol-{symbol}");
        let thread = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                run_actor(
                    engine,
                    store,
                    receiver,
                    control_rx,
                    jobs_tx,
                    clock,
                    checkpoint_interval,
                    last_checkpoint_seq,
                    last_seq,
                    committed_seq,
                    notify,
                    require_shipped,
                    shipped_seq,
                    shipped_position,
                );
            })
            .expect("spawn symbol actor thread");
        Self {
            sender: Some(sender),
            _thread: Some(thread),
            _snapshotter: Some(snapshotter),
            _projector: projector_task,
        }
    }

    pub(crate) fn try_submit(
        &self,
        order: Order,
    ) -> Result<oneshot::Receiver<Result<SubmitAck, CommandError>>, CommandError> {
        let (reply, receiver) = oneshot::channel();
        self.send(ActorCommand::Submit(order, reply))?;
        Ok(receiver)
    }

    pub(crate) fn try_cancel(
        &self,
        cancel: CancelRequest,
    ) -> Result<oneshot::Receiver<Result<CancelAck, CommandError>>, CommandError> {
        let (reply, receiver) = oneshot::channel();
        self.send(ActorCommand::Cancel(cancel, reply))?;
        Ok(receiver)
    }

    fn send(&self, command: ActorCommand) -> Result<(), CommandError> {
        let sender = self.sender.as_ref().expect("handle is live");
        match sender.try_send(command) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(CommandError::Overloaded),
            Err(TrySendError::Disconnected(_)) => Err(CommandError::Unavailable),
        }
    }
}

impl Drop for SymbolHandle {
    fn drop(&mut self) {
        // Close the mailbox; the actor exits after draining queued commands.
        self.sender.take();
        if let Some(task) = self._projector.take() {
            task.abort();
        }
        if let Some(task) = self._snapshotter.take() {
            task.abort();
        }
    }
}

async fn run_snapshotter(
    mut jobs: mpsc::Receiver<Checkpoint>,
    checkpoint_store: Arc<dyn CheckpointStore>,
    control: Sender<ActorControl>,
) {
    while let Some(checkpoint) = jobs.recv().await {
        let result = match encode_checkpoint(&checkpoint) {
            Ok(bytes) => checkpoint_store.store(bytes).await,
            Err(error) => Err(error),
        };
        let message = match result {
            Ok(()) => ActorControl::CheckpointDurable(checkpoint.last_symbol_seq),
            Err(_) => ActorControl::CheckpointFailed,
        };
        if control.send(message).is_err() {
            break;
        }
    }
}

fn apply_control(
    control: ActorControl,
    store: &mut Box<dyn LogStore>,
    checkpoint_in_flight: &mut bool,
    last_checkpoint_seq: &mut u64,
    shipped_seq: &mut u64,
    shipped_position: &mut Option<KafkaPosition>,
) -> bool {
    match control {
        ActorControl::CheckpointDurable(seq) => {
            if store.trim(seq).is_err() {
                return false;
            }
            *last_checkpoint_seq = seq;
            *checkpoint_in_flight = false;
            true
        }
        ActorControl::CheckpointFailed | ActorControl::ProjectorFailed => false,
        ActorControl::ProjectorShipped { seq, position } => {
            if seq >= *shipped_seq {
                *shipped_seq = seq;
                *shipped_position = Some(position);
            }
            true
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn maybe_trigger_checkpoint<E: SymbolCommands>(
    engine: &E,
    store: &mut Box<dyn LogStore>,
    jobs: &mpsc::Sender<Checkpoint>,
    checkpoint_in_flight: &mut bool,
    last_checkpoint_seq: u64,
    last_seq: u64,
    require_shipped: bool,
    shipped_seq: u64,
    shipped_position: &Option<KafkaPosition>,
    checkpoint_interval: u64,
) -> bool {
    if *checkpoint_in_flight {
        return true;
    }
    if last_seq.saturating_sub(last_checkpoint_seq) < checkpoint_interval {
        return true;
    }
    if require_shipped && shipped_seq < last_seq {
        return true;
    }

    let Some(next_segment_seq) = last_seq.checked_add(1) else {
        return false;
    };
    let checkpoint = Checkpoint {
        last_symbol_seq: last_seq,
        kafka_position: if require_shipped {
            shipped_position.clone()
        } else {
            None
        },
        state: engine.checkpoint(),
    };
    if store.rotate(next_segment_seq).is_err() {
        return false;
    }
    if jobs.try_send(checkpoint).is_err() {
        return false;
    }
    *checkpoint_in_flight = true;
    true
}

#[allow(clippy::too_many_arguments)]
fn run_actor<E: SymbolCommands>(
    mut engine: E,
    mut store: Box<dyn LogStore>,
    receiver: Receiver<ActorCommand>,
    control: Receiver<ActorControl>,
    jobs: mpsc::Sender<Checkpoint>,
    clock: Arc<dyn Clock>,
    checkpoint_interval: u64,
    mut last_checkpoint_seq: u64,
    mut last_seq: u64,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    require_shipped: bool,
    mut shipped_seq: u64,
    mut shipped_position: Option<KafkaPosition>,
) {
    let mut checkpoint_in_flight = false;

    loop {
        while let Ok(message) = control.try_recv() {
            if !apply_control(
                message,
                &mut store,
                &mut checkpoint_in_flight,
                &mut last_checkpoint_seq,
                &mut shipped_seq,
                &mut shipped_position,
            ) {
                return;
            }
            if !maybe_trigger_checkpoint(
                &engine,
                &mut store,
                &jobs,
                &mut checkpoint_in_flight,
                last_checkpoint_seq,
                last_seq,
                require_shipped,
                shipped_seq,
                &shipped_position,
                checkpoint_interval,
            ) {
                return;
            }
        }

        let event = crossbeam_channel::select! {
            recv(receiver) -> message => match message {
                Ok(command) => ActorEvent::Command(command),
                Err(_) => ActorEvent::Shutdown,
            },
            recv(control) -> message => match message {
                Ok(message) => ActorEvent::Control(message),
                Err(_) => ActorEvent::FailStop,
            },
        };

        let first = match event {
            ActorEvent::Shutdown => break,
            ActorEvent::FailStop => return,
            ActorEvent::Control(message) => {
                if !apply_control(
                    message,
                    &mut store,
                    &mut checkpoint_in_flight,
                    &mut last_checkpoint_seq,
                    &mut shipped_seq,
                    &mut shipped_position,
                ) {
                    return;
                }
                if !maybe_trigger_checkpoint(
                    &engine,
                    &mut store,
                    &jobs,
                    &mut checkpoint_in_flight,
                    last_checkpoint_seq,
                    last_seq,
                    require_shipped,
                    shipped_seq,
                    &shipped_position,
                    checkpoint_interval,
                ) {
                    return;
                }
                continue;
            }
            ActorEvent::Command(command) => command,
        };

        let mut batch = Vec::with_capacity(1);
        batch.push(first);
        while batch.len() < MAX_COMMIT_BATCH {
            match receiver.try_recv() {
                Ok(command) => batch.push(command),
                Err(_) => break,
            }
        }

        let mut records = Vec::with_capacity(batch.len());
        let mut next_seq = last_seq;
        for command in &batch {
            let Some(sequence) = next_seq.checked_add(1) else {
                return;
            };
            next_seq = sequence;
            records.push(WalRecord {
                symbol_seq: sequence,
                ts: clock.now_micros(),
                command: command.to_wal_command(),
            });
        }

        if store.append(&records).is_err() || store.sync().is_err() {
            // Fail-stop: do not apply, do not ack.
            return;
        }
        last_seq = next_seq;

        for command in batch {
            match command {
                ActorCommand::Submit(order, reply) => {
                    let ack = engine.submit(&order);
                    let _ = reply.send(Ok(ack));
                }
                ActorCommand::Cancel(cancel, reply) => {
                    let ack = engine.cancel(&cancel);
                    let _ = reply.send(Ok(ack));
                }
            }
        }

        committed_seq.store(last_seq, Ordering::Release);
        notify.notify_one();

        if !maybe_trigger_checkpoint(
            &engine,
            &mut store,
            &jobs,
            &mut checkpoint_in_flight,
            last_checkpoint_seq,
            last_seq,
            require_shipped,
            shipped_seq,
            &shipped_position,
            checkpoint_interval,
        ) {
            return;
        }
    }
}

#[cfg(test)]
mod tests;
