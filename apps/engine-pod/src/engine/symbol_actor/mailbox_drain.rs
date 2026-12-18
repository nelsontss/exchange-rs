//! Mailbox drain guard for one symbol actor.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crossbeam_channel::Receiver;

use super::actor_command::ActorCommand;

/// Fails pending queued commands when the actor exits or panics.
pub(super) struct MailboxDrain {
    receiver: Receiver<ActorCommand>,
    stopped: Arc<AtomicBool>,
}

impl MailboxDrain {
    pub(super) fn new(receiver: Receiver<ActorCommand>, stopped: Arc<AtomicBool>) -> Self {
        Self { receiver, stopped }
    }

    pub(super) fn receiver(&self) -> &Receiver<ActorCommand> {
        &self.receiver
    }
}

impl Drop for MailboxDrain {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        while self.receiver.try_recv().is_ok() {}
    }
}
