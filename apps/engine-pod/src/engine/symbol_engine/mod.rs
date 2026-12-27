//! Symbol engine interface driven by a symbol actor's WAL commit loop.

#[path = "symbol_engine.rs"]
mod implementation;

pub(crate) use implementation::MatchingSymbolEngine;

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use matching_engine_rs::{Checkpoint as EngineCheckpoint, Event as EngineEvent};

use super::order::{CancelAck, CancelRequest, Order, SubmitAck};
use super::snapshot::BookSnapshot;
use crate::checkpoint::CheckpointError;

/// Captured engine state and order registry for a symbol.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SymbolCheckpoint {
    pub symbol: Symbol,
    pub engine: EngineCheckpoint<i64, u64>,
    pub orders: Vec<OrderCheckpointRecord>,
}

/// One persisted order registry entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OrderCheckpointRecord {
    pub order_id: OrderId,
    pub participant: ParticipantId,
    pub request_id: RequestId,
    pub symbol: Symbol,
    pub side: Side,
    pub price: i64,
    pub quantity: u64,
    pub time_in_force: TimeInForce,
}

/// Metadata for a live order or one awaiting its final execution reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OrderMetadata {
    pub participant: ParticipantId,
    pub request_id: RequestId,
    pub symbol: Symbol,
    pub side: Side,
    pub price: i64,
    pub quantity: u64,
    pub time_in_force: TimeInForce,
}

/// The symbol engine interface driven by a symbol actor.
pub(crate) trait SymbolEngine: Send + 'static {
    fn submit(&mut self, order: &Order, command_seq: u64) -> SubmitAck;
    fn cancel(&mut self, cancel: &CancelRequest, command_seq: u64) -> CancelAck;
    fn submit_collecting(
        &mut self,
        order: &Order,
        command_seq: u64,
    ) -> (SubmitAck, Vec<EngineEvent<i64, u64>>) {
        (self.submit(order, command_seq), Vec::new())
    }
    fn cancel_collecting(
        &mut self,
        cancel: &CancelRequest,
        command_seq: u64,
    ) -> (CancelAck, Vec<EngineEvent<i64, u64>>) {
        (self.cancel(cancel, command_seq), Vec::new())
    }
    /// Release metadata only after the command's reports have been built.
    fn retire_completed(&mut self, _events: &[EngineEvent<i64, u64>]) {}
    fn engine_sequence(&self) -> u64 {
        0
    }
    fn order_metadata(&self, _order_id: OrderId) -> Option<&OrderMetadata> {
        None
    }
    fn public_book_snapshot(&self) -> BookSnapshot;
    fn checkpoint(&self) -> SymbolCheckpoint;
    fn restore(
        checkpoint: SymbolCheckpoint,
        latest_command_seq: u64,
    ) -> Result<Self, CheckpointError>
    where
        Self: Sized;
}
