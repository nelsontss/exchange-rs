//! Shared completion state written by background tasks and polled by the actor.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crossbeam_channel::{Receiver, Sender};

use crate::checkpoint::KafkaPosition;

struct ActorProgressState {
    checkpoint_result: Option<Result<u64, ()>>,
    wal_failed: bool,
    private_failed: bool,
    public_failed: bool,
    shipped_seq: u64,
    shipped_position: Option<KafkaPosition>,
    private_shipped_seq: u64,
    public_shipped_seq: u64,
}

/// Shared completion state written by background tasks and polled by the actor.
///
/// `wake` is only a capacity-1 unit signal so the blocking actor thread leaves its
/// `select!` and polls `state`; the actual updates live in `state`.
pub(crate) struct ActorProgress {
    state: Mutex<ActorProgressState>,
    pending: AtomicBool,
    wake: Sender<()>,
}

impl ActorProgress {
    pub(crate) fn new(
        shipped_seq: u64,
        shipped_position: Option<KafkaPosition>,
        private_shipped_seq: u64,
        public_shipped_seq: u64,
    ) -> (Arc<Self>, Receiver<()>) {
        let (wake_tx, wake_rx) = crossbeam_channel::bounded(1);
        (
            Arc::new(Self {
                state: Mutex::new(ActorProgressState {
                    checkpoint_result: None,
                    wal_failed: false,
                    private_failed: false,
                    public_failed: false,
                    shipped_seq,
                    shipped_position,
                    private_shipped_seq,
                    public_shipped_seq,
                }),
                pending: AtomicBool::new(false),
                wake: wake_tx,
            }),
            wake_rx,
        )
    }

    fn wake(&self) {
        let _ = self.wake.try_send(());
    }

    pub(super) fn record_checkpoint_result(&self, result: Result<u64, ()>) {
        if let Ok(mut state) = self.state.lock() {
            state.checkpoint_result = Some(result);
        }
        self.pending.store(true, Ordering::Release);
        self.wake();
    }

    pub(crate) fn record_wal_shipped(&self, seq: u64, position: KafkaPosition) {
        if let Ok(mut state) = self.state.lock()
            && seq >= state.shipped_seq
        {
            state.shipped_seq = seq;
            state.shipped_position = Some(position);
        }
        self.wake();
    }

    pub(crate) fn record_wal_failed(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.wal_failed = true;
        }
        self.pending.store(true, Ordering::Release);
        self.wake();
    }

    pub(crate) fn record_private_shipped(&self, seq: u64) {
        if let Ok(mut state) = self.state.lock()
            && seq >= state.private_shipped_seq
        {
            state.private_shipped_seq = seq;
        }
        self.wake();
    }

    pub(crate) fn record_private_failed(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.private_failed = true;
        }
        self.pending.store(true, Ordering::Release);
        self.wake();
    }

    pub(crate) fn record_public_shipped(&self, seq: u64) {
        if let Ok(mut state) = self.state.lock()
            && seq >= state.public_shipped_seq
        {
            state.public_shipped_seq = seq;
        }
        self.wake();
    }

    pub(crate) fn record_public_failed(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.public_failed = true;
        }
        self.pending.store(true, Ordering::Release);
        self.wake();
    }

    pub(super) fn take_checkpoint_result(&self) -> Result<Option<Result<u64, ()>>, ()> {
        if !self.pending.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut state = self.state.lock().map_err(|_| ())?;
        if state.wal_failed || state.private_failed || state.public_failed {
            return Err(());
        }
        let result = state.checkpoint_result.take();
        self.pending.store(false, Ordering::Release);
        Ok(result)
    }

    pub(super) fn shipped(&self) -> Result<(u64, Option<KafkaPosition>), ()> {
        let state = self.state.lock().map_err(|_| ())?;
        if state.wal_failed || state.private_failed || state.public_failed {
            return Err(());
        }
        Ok((state.shipped_seq, state.shipped_position.clone()))
    }

    pub(crate) fn private_shipped(&self) -> Result<u64, ()> {
        let state = self.state.lock().map_err(|_| ())?;
        if state.wal_failed || state.private_failed || state.public_failed {
            return Err(());
        }
        Ok(state.private_shipped_seq)
    }

    pub(crate) fn public_shipped(&self) -> Result<u64, ()> {
        let state = self.state.lock().map_err(|_| ())?;
        if state.wal_failed || state.private_failed || state.public_failed {
            return Err(());
        }
        Ok(state.public_shipped_seq)
    }
}
