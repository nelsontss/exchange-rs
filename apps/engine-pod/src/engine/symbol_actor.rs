//! Per-symbol actor thread, bounded mailbox and WAL-backed commit loop.

use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use exchange_domain::Symbol;
use tokio::sync::oneshot;

use super::clock::Clock;
use super::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use super::symbol_engine::SymbolCommands;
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

/// Replays recovered WAL records into an engine, returning the last sequence.
pub(crate) fn replay_records<E: SymbolCommands>(
    engine: &mut E,
    records: &[WalRecord],
) -> Result<u64, WalError> {
    let mut last_seq: u64 = 0;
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
    sender: Option<Mutex<SyncSender<ActorCommand>>>,
    _thread: Option<JoinHandle<()>>,
}

impl SymbolHandle {
    pub(crate) fn spawn<E: SymbolCommands>(
        symbol: &Symbol,
        mailbox_capacity: usize,
        engine: E,
        store: Box<dyn LogStore>,
        clock: Arc<dyn Clock>,
        last_seq: u64,
    ) -> Self {
        assert!(mailbox_capacity > 0, "mailbox capacity must be positive");
        let (sender, receiver) = sync_channel(mailbox_capacity);
        let thread_name = format!("symbol-{symbol}");
        let thread = thread::Builder::new()
            .name(thread_name)
            .spawn(move || run_actor(engine, store, receiver, clock, last_seq))
            .expect("spawn symbol actor thread");
        Self {
            sender: Some(Mutex::new(sender)),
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
        let sender = self
            .sender
            .as_ref()
            .expect("handle is live")
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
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

fn run_actor<E: SymbolCommands>(
    mut engine: E,
    mut store: Box<dyn LogStore>,
    receiver: Receiver<ActorCommand>,
    clock: Arc<dyn Clock>,
    mut last_seq: u64,
) {
    loop {
        let Ok(first) = receiver.recv() else {
            break;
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
                // Sequence exhausted: fail-stop this symbol.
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
            // Fail-stop: do not apply, do not ack. Dropping the batch replies
            // and mailbox yields Unavailable to waiting and queued callers.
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
    }
}

#[cfg(test)]
mod tests;
