//! Thread-exclusive symbol actor state and WAL commit loop.

mod handle;

pub(crate) use handle::SymbolActorHandle;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_channel::Receiver;
use tokio::sync::{Notify, mpsc};

use super::actor_command::{ActorCommand, CommandReply};
use super::mailbox_drain::MailboxDrain;
use super::progress::ActorProgress;
use super::snapshot_request::SnapshotRequest;
use crate::checkpoint::Checkpoint;
use crate::engine::SymbolEngine;
use crate::engine::clock::Clock;
use crate::engine::snapshot::PublicBookSnapshot;
use crate::kafka::{EventBatch, EventProjection, EventSenders};
use crate::wal::{LogStore, WalRecord};

enum ActorEvent {
    Command(ActorCommand),
    Progress,
    Snapshot(SnapshotRequest),
    SnapshotClosed,
    Shutdown,
}

/// Thread-exclusive actor state: engine, WAL store, mailbox and checkpoints.
struct SymbolActor<E> {
    engine: E,
    event_projection: EventProjection,
    store: Box<dyn LogStore>,
    mailbox: MailboxDrain,
    progress: Arc<ActorProgress>,
    progress_wake: Receiver<()>,
    snapshots: Receiver<SnapshotRequest>,
    jobs: mpsc::Sender<Checkpoint>,
    clock: Arc<dyn Clock>,
    checkpoint_interval: u64,
    last_checkpoint_seq: u64,
    last_seq: u64,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    require_shipped: bool,
    recovered_events: EventBatch,
    event_senders: Option<EventSenders>,
    checkpoint_in_flight: bool,
}

impl<E: SymbolEngine> SymbolActor<E> {
    fn run(mut self) {
        let recovered_events = std::mem::take(&mut self.recovered_events);
        self.dispatch_events(recovered_events);

        while let Some(event) = self.next_event() {
            match event {
                ActorEvent::Shutdown | ActorEvent::SnapshotClosed => return,
                ActorEvent::Progress => {
                    if !self.poll_progress() {
                        return;
                    }
                }
                ActorEvent::Snapshot(request) => self.reply_snapshot(request),
                ActorEvent::Command(command) => {
                    if !self.process_command(command) {
                        return;
                    }
                }
            }
        }
    }

    /// Waits for the next actor event after draining queued snapshots/progress.
    fn next_event(&mut self) -> Option<ActorEvent> {
        if let Ok(request) = self.snapshots.try_recv() {
            self.reply_snapshot(request);
        }
        while self.progress_wake.try_recv().is_ok() {}
        if !self.poll_progress() {
            return None;
        }

        let receiver = self.mailbox.receiver();
        let progress_wake = &self.progress_wake;
        let snapshots = &self.snapshots;
        let event = crossbeam_channel::select! {
            recv(receiver) -> message => match message {
                Ok(command) => ActorEvent::Command(command),
                Err(_) => ActorEvent::Shutdown,
            },
            recv(progress_wake) -> _ => ActorEvent::Progress,
            recv(snapshots) -> message => match message {
                Ok(request) => ActorEvent::Snapshot(request),
                Err(_) => ActorEvent::SnapshotClosed,
            },
        };
        Some(event)
    }

    fn process_command(&mut self, command: ActorCommand) -> bool {
        let Some(sequence) = self.last_seq.checked_add(1) else {
            return false;
        };
        let record = WalRecord {
            symbol_seq: sequence,
            ts: self.clock.now_micros(),
            command: command.to_wal_command(),
        };
        if self.store.append(std::slice::from_ref(&record)).is_err() || self.store.sync().is_err() {
            // Fail-stop: do not apply, do not ack.
            return false;
        }
        self.last_seq = sequence;

        let reply = self.apply_command(command, &record);
        reply.send();

        self.committed_seq.store(self.last_seq, Ordering::Release);
        self.notify.notify_one();
        true
    }

    fn apply_command(&mut self, command: ActorCommand, record: &WalRecord) -> CommandReply {
        match command {
            ActorCommand::Submit(order, reply) => {
                let (ack, events) = self.engine.submit_collecting(&order, record.symbol_seq);
                let result = self.event_projection.project_submit(
                    &self.engine,
                    &order,
                    record.symbol_seq,
                    record.ts,
                    &ack,
                    events,
                );
                self.dispatch_projected(result, &order.symbol, record.symbol_seq);
                CommandReply::Submit(reply, ack)
            }
            ActorCommand::Cancel(cancel, reply) => {
                let (ack, events) = self.engine.cancel_collecting(&cancel, record.symbol_seq);
                let result = self.event_projection.project_cancel(
                    &self.engine,
                    &cancel,
                    record.symbol_seq,
                    record.ts,
                    &ack,
                    events,
                );
                self.dispatch_projected(result, &cancel.symbol, record.symbol_seq);
                CommandReply::Cancel(reply, ack)
            }
        }
    }

    fn reply_snapshot(&self, request: SnapshotRequest) {
        let snapshot = PublicBookSnapshot {
            book: self.engine.public_book_snapshot(),
            last_offset: self.event_projection.public_offset(),
        };
        request.send(snapshot);
    }

    fn dispatch_projected(
        &self,
        result: Result<EventBatch, crate::kafka::ProjectionError>,
        symbol: &exchange_domain::Symbol,
        command_seq: u64,
    ) {
        match result {
            Ok(batch) => self.dispatch_events(batch),
            Err(error) => {
                tracing::warn!(
                    symbol = %symbol,
                    command_seq,
                    error = %error,
                    "failed projecting command events; dropping"
                );
            }
        }
    }

    fn dispatch_events(&self, batch: EventBatch) {
        if batch.is_empty() {
            return;
        }
        let Some(senders) = &self.event_senders else {
            return;
        };
        let EventBatch {
            public_events,
            private_reports,
        } = batch;
        if !public_events.is_empty() {
            match senders.public.try_send(public_events) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(events)) => {
                    tracing::warn!(
                        public_events = events.len(),
                        "public event projector queue full; dropping projected events"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
        if !private_reports.is_empty() {
            match senders.private.try_send(private_reports) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(reports)) => {
                    tracing::warn!(
                        private_reports = reports.len(),
                        "private report projector queue full; dropping projected reports"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
    }

    fn poll_progress(&mut self) -> bool {
        let checkpoint_result = match self.progress.take_checkpoint_result() {
            Ok(result) => result,
            Err(()) => return false,
        };
        if let Some(result) = checkpoint_result {
            match result {
                Ok(seq) => {
                    if self.store.trim(seq).is_err() {
                        return false;
                    }
                    self.last_checkpoint_seq = seq;
                    self.checkpoint_in_flight = false;
                }
                Err(()) => return false,
            }
        }
        self.maybe_trigger_checkpoint()
    }

    fn maybe_trigger_checkpoint(&mut self) -> bool {
        if self.checkpoint_in_flight {
            return true;
        }
        if self.last_seq.saturating_sub(self.last_checkpoint_seq) < self.checkpoint_interval {
            return true;
        }
        let (shipped_seq, shipped_position) = match self.progress.shipped() {
            Ok(shipped) => shipped,
            Err(()) => return false,
        };
        if self.require_shipped && shipped_seq < self.last_seq {
            return true;
        }

        let Some(next_segment_seq) = self.last_seq.checked_add(1) else {
            return false;
        };
        let checkpoint = Checkpoint {
            last_symbol_seq: self.last_seq,
            last_public_offset: self.event_projection.public_offset(),
            kafka_position: if self.require_shipped {
                shipped_position
            } else {
                None
            },
            state: self.engine.checkpoint(),
        };
        if self.store.rotate(next_segment_seq).is_err() {
            return false;
        }
        if self.jobs.try_send(checkpoint).is_err() {
            return false;
        }
        self.checkpoint_in_flight = true;
        true
    }
}
