//! Per-symbol actor thread, bounded mailbox, WAL commit loop and checkpoint
//! handoff.

use std::sync::Arc;
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Receiver, Sender, TrySendError};
use exchange_domain::Symbol;
use tokio::sync::{mpsc, oneshot};

use super::clock::Clock;
use super::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use super::symbol_engine::SymbolCommands;
use crate::checkpoint::{Checkpoint, CheckpointStore, encode_checkpoint};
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

enum ActorControl {
    CheckpointDurable(u64),
    CheckpointFailed,
}

enum ActorEvent {
    Command(ActorCommand),
    Control(ActorControl),
    Shutdown,
    FailStop,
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
    ) -> Self {
        assert!(mailbox_capacity > 0, "mailbox capacity must be positive");
        assert!(
            checkpoint_interval > 0,
            "checkpoint interval must be positive"
        );

        let (jobs_tx, jobs_rx) = mpsc::channel::<Checkpoint>(1);
        let (control_tx, control_rx) = crossbeam_channel::unbounded();
        tokio::runtime::Handle::current().spawn(run_snapshotter(
            jobs_rx,
            checkpoint_store,
            control_tx,
        ));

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
                );
            })
            .expect("spawn symbol actor thread");
        Self {
            sender: Some(sender),
            _thread: Some(thread),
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
        ActorControl::CheckpointFailed => false,
    }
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
) {
    let mut checkpoint_in_flight = false;

    loop {
        while let Ok(message) = control.try_recv() {
            if !apply_control(
                message,
                &mut store,
                &mut checkpoint_in_flight,
                &mut last_checkpoint_seq,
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

        if !checkpoint_in_flight
            && last_seq.saturating_sub(last_checkpoint_seq) >= checkpoint_interval
        {
            let Some(next_segment_seq) = last_seq.checked_add(1) else {
                return;
            };
            let checkpoint = Checkpoint {
                last_symbol_seq: last_seq,
                state: engine.checkpoint(),
            };
            if store.rotate(next_segment_seq).is_err() {
                return;
            }
            if jobs.try_send(checkpoint).is_err() {
                return;
            }
            checkpoint_in_flight = true;
        }
    }
}

#[cfg(test)]
mod tests;
