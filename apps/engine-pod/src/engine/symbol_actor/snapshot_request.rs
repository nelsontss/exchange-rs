//! On-demand snapshot request sent to the symbol actor.

use tokio::sync::oneshot;

use crate::engine::snapshot::PublicBookSnapshot;

pub(super) struct SnapshotRequest {
    reply: oneshot::Sender<PublicBookSnapshot>,
}

impl SnapshotRequest {
    pub(super) fn new(reply: oneshot::Sender<PublicBookSnapshot>) -> Self {
        Self { reply }
    }

    pub(super) fn send(self, snapshot: PublicBookSnapshot) {
        let _ = self.reply.send(snapshot);
    }
}
