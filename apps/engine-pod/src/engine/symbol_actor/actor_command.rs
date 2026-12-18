//! Actor mailbox commands and their reply wrappers.

use tokio::sync::oneshot;

use crate::engine::order::{CancelAck, CancelRequest, CommandError, Order, SubmitAck};
use crate::wal::WalCommand;

pub(super) enum ActorCommand {
    Submit(Order, oneshot::Sender<Result<SubmitAck, CommandError>>),
    Cancel(
        CancelRequest,
        oneshot::Sender<Result<CancelAck, CommandError>>,
    ),
}

impl ActorCommand {
    pub(super) fn to_wal_command(&self) -> WalCommand {
        match self {
            Self::Submit(order, _) => WalCommand::Submit(order.clone()),
            Self::Cancel(cancel, _) => WalCommand::Cancel(cancel.clone()),
        }
    }
}

pub(super) enum CommandReply {
    Submit(oneshot::Sender<Result<SubmitAck, CommandError>>, SubmitAck),
    Cancel(oneshot::Sender<Result<CancelAck, CommandError>>, CancelAck),
}

impl CommandReply {
    pub(super) fn send(self) {
        match self {
            Self::Submit(reply, ack) => {
                let _ = reply.send(Ok(ack));
            }
            Self::Cancel(reply, ack) => {
                let _ = reply.send(Ok(ack));
            }
        }
    }
}
