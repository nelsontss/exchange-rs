//! Per-symbol actor module: handle, runtime state, commands, progress and
//! startup helpers.

mod actor;
mod actor_command;
mod mailbox_drain;
mod progress;
mod replay;
mod snapshot_request;

#[cfg(test)]
mod tests;

pub(crate) use actor::SymbolActorHandle;
pub(crate) use progress::ActorProgress;
pub(crate) use replay::{ReplayError, replay_records};
