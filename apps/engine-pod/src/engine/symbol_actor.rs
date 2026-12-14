//! Per-symbol actor thread and bounded mailbox.

use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use exchange_domain::Symbol;
use tokio::sync::oneshot;

use super::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use super::symbol_engine::SymbolCommands;

enum ActorCommand {
    Submit(Order, oneshot::Sender<SubmitAck>),
    Cancel(CancelRequest, oneshot::Sender<CancelAck>),
}

/// A cloneable handle for sending commands to one symbol actor.
pub(crate) struct SymbolHandle {
    sender: Option<Mutex<SyncSender<ActorCommand>>>,
    _thread: Option<JoinHandle<()>>,
}

impl SymbolHandle {
    pub(crate) fn spawn<E: SymbolCommands>(
        symbol: &Symbol,
        mailbox_capacity: usize,
        engine: E,
    ) -> Self {
        assert!(mailbox_capacity > 0, "mailbox capacity must be positive");
        let (sender, receiver) = sync_channel(mailbox_capacity);
        let thread_name = format!("symbol-{symbol}");
        let thread = thread::Builder::new()
            .name(thread_name)
            .spawn(move || run_actor(engine, receiver))
            .expect("spawn symbol actor thread");
        Self {
            sender: Some(Mutex::new(sender)),
            _thread: Some(thread),
        }
    }

    pub(crate) fn try_submit(
        &self,
        order: Order,
    ) -> Result<oneshot::Receiver<SubmitAck>, CommandError> {
        let (reply, receiver) = oneshot::channel();
        self.send(ActorCommand::Submit(order, reply))?;
        Ok(receiver)
    }

    pub(crate) fn try_cancel(
        &self,
        cancel: CancelRequest,
    ) -> Result<oneshot::Receiver<CancelAck>, CommandError> {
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

fn run_actor<E: SymbolCommands>(mut engine: E, receiver: Receiver<ActorCommand>) {
    while let Ok(command) = receiver.recv() {
        match command {
            ActorCommand::Submit(order, reply) => {
                let _ = reply.send(engine.submit(&order));
            }
            ActorCommand::Cancel(cancel, reply) => {
                let _ = reply.send(engine.cancel(&cancel));
            }
        }
    }
}
