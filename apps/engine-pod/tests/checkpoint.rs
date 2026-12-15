use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use engine_pod::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, Pod, PodConfig, PodError,
    SubmitAck,
};
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use tokio::time::{sleep, timeout};

const BTC: &str = "BTC-USD";

fn order(request_id: &str, participant: &str, side: Side, price: i64, quantity: u64) -> Order {
    Order {
        symbol: Symbol::from(BTC),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from(participant),
        side,
        price,
        quantity,
        time_in_force: TimeInForce::Gtc,
    }
}

fn cancel_request(participant: &str, order_id: u64) -> CancelRequest {
    CancelRequest {
        symbol: Symbol::from(BTC),
        request_id: RequestId::from(format!("cancel-{order_id}")),
        participant: ParticipantId::from(participant),
        order_id: OrderId::new(order_id),
    }
}

fn accepted(ack: SubmitAck) -> OrderSnapshot {
    match ack {
        SubmitAck::Accepted { order } => order,
        SubmitAck::Rejected { code } => panic!("expected acceptance, got {code:?}"),
    }
}

fn cancelled(ack: CancelAck) -> OrderSnapshot {
    match ack {
        CancelAck::Cancelled { order } => order,
        CancelAck::Rejected { code } => panic!("expected cancellation, got {code:?}"),
    }
}

fn cancel_rejected(ack: CancelAck) -> CancelRejectCode {
    match ack {
        CancelAck::Rejected { code } => code,
        CancelAck::Cancelled { order } => panic!("expected cancel reject, got {order:?}"),
    }
}

fn wal_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(BTC).join("wal")
}

fn checkpoint_file(checkpoint_dir: &Path) -> PathBuf {
    checkpoint_dir.join(BTC).join("checkpoint")
}

fn checkpoint_config(checkpoint_dir: &Path, interval: u64) -> PodConfig {
    PodConfig::new()
        .with_checkpoint_interval(interval)
        .with_checkpoint_store_url(format!("file://{}", checkpoint_dir.display()))
}

async fn wait_for_checkpoint_trim(data_dir: &Path, checkpoint_dir: &Path) {
    let checkpoint_path = checkpoint_file(checkpoint_dir);
    timeout(Duration::from_secs(5), async {
        loop {
            let wal_empty = fs::read_dir(wal_dir(data_dir))
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false);
            if wal_empty && checkpoint_path.exists() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("checkpoint uploads and trims WAL");
}

#[tokio::test]
async fn checkpoint_only_recovery_restores_orders_fills_book_and_ids() {
    let data_dir = tempfile::tempdir().expect("data dir");
    let checkpoint_dir = tempfile::tempdir().expect("checkpoint dir");
    let config = checkpoint_config(checkpoint_dir.path(), 3);
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open_with_config(data_dir.path(), symbols.clone(), config.clone())
            .await
            .expect("open durable pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("maker"),
        );
        accepted(
            pod.submit(order("req-2", "bob", Side::Buy, 100, 3))
                .await
                .expect("taker"),
        );
        accepted(
            pod.submit(order("req-3", "alice", Side::Sell, 101, 4))
                .await
                .expect("resting"),
        );
        wait_for_checkpoint_trim(data_dir.path(), checkpoint_dir.path()).await;
    }

    // WAL was trimmed; recovery must come from the durable checkpoint.
    assert!(
        fs::read_dir(wal_dir(data_dir.path()))
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true),
        "WAL segments were trimmed after checkpoint"
    );

    let pod = Pod::open_with_config(
        data_dir.path(),
        symbols,
        checkpoint_config(checkpoint_dir.path(), u64::MAX / 2),
    )
    .await
    .expect("recover from checkpoint");

    // Fully filled taker is terminal after restore.
    assert_eq!(
        cancel_rejected(
            pod.cancel(cancel_request("bob", 2))
                .await
                .expect("cancel reply")
        ),
        CancelRejectCode::OrderNotActive
    );

    // Maker has 2 lots left: buying 2 fills it.
    let fok = accepted(
        pod.submit(order("req-fok", "carol", Side::Buy, 100, 2))
            .await
            .expect("fok reply"),
    );
    assert_eq!(fok.order_id, OrderId::new(4));
    assert_eq!(
        cancel_rejected(
            pod.cancel(cancel_request("alice", 1))
                .await
                .expect("cancel reply")
        ),
        CancelRejectCode::OrderNotActive
    );

    // Resting order and order id sequence survived the checkpoint.
    let cancelled_order = cancelled(
        pod.cancel(cancel_request("alice", 3))
            .await
            .expect("cancel reply"),
    );
    assert_eq!(cancelled_order.order_id, OrderId::new(3));
    let next = accepted(
        pod.submit(order("req-5", "alice", Side::Sell, 102, 1))
            .await
            .expect("next reply"),
    );
    assert_eq!(next.order_id, OrderId::new(5));
}

#[tokio::test]
async fn checkpoint_plus_wal_tail_replays_commands_after_checkpoint() {
    let data_dir = tempfile::tempdir().expect("data dir");
    let checkpoint_dir = tempfile::tempdir().expect("checkpoint dir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open_with_config(
            data_dir.path(),
            symbols.clone(),
            checkpoint_config(checkpoint_dir.path(), 2),
        )
        .await
        .expect("open pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("first"),
        );
        accepted(
            pod.submit(order("req-2", "alice", Side::Sell, 101, 1))
                .await
                .expect("second"),
        );
        wait_for_checkpoint_trim(data_dir.path(), checkpoint_dir.path()).await;
    }

    // Reopen at checkpoint seq 2 with a huge interval, then append one WAL-tail
    // command (seq 3) that is not checkpointed before shutdown.
    {
        let pod = Pod::open_with_config(
            data_dir.path(),
            symbols.clone(),
            checkpoint_config(checkpoint_dir.path(), u64::MAX / 2),
        )
        .await
        .expect("reopen");
        let cancelled_order = cancelled(
            pod.cancel(cancel_request("alice", 2))
                .await
                .expect("tail cancel"),
        );
        assert_eq!(cancelled_order.order_id, OrderId::new(2));
    }

    // Reopen again: checkpoint + WAL tail must both replay.
    let pod = Pod::open_with_config(
        data_dir.path(),
        symbols,
        checkpoint_config(checkpoint_dir.path(), u64::MAX / 2),
    )
    .await
    .expect("recover checkpoint plus tail");
    assert_eq!(
        cancel_rejected(
            pod.cancel(cancel_request("alice", 2))
                .await
                .expect("cancel tail order"),
        ),
        CancelRejectCode::OrderNotActive
    );
    let cancelled_order = cancelled(
        pod.cancel(cancel_request("alice", 1))
            .await
            .expect("cancel first order"),
    );
    assert_eq!(cancelled_order.order_id, OrderId::new(1));
    let next = accepted(
        pod.submit(order("req-3", "alice", Side::Sell, 102, 1))
            .await
            .expect("next accepted"),
    );
    assert_eq!(next.order_id, OrderId::new(3));
}

#[tokio::test]
async fn corrupt_checkpoint_refuses_startup() {
    let data_dir = tempfile::tempdir().expect("data dir");
    let checkpoint_dir = tempfile::tempdir().expect("checkpoint dir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open_with_config(
            data_dir.path(),
            symbols.clone(),
            checkpoint_config(checkpoint_dir.path(), 1),
        )
        .await
        .expect("open pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("accepted"),
        );
        wait_for_checkpoint_trim(data_dir.path(), checkpoint_dir.path()).await;
    }

    fs::write(checkpoint_file(checkpoint_dir.path()), b"corrupt").expect("corrupt checkpoint");
    let result = Pod::open_with_config(
        data_dir.path(),
        symbols,
        checkpoint_config(checkpoint_dir.path(), u64::MAX / 2),
    )
    .await;
    assert!(
        matches!(result, Err(PodError::Checkpoint(_))),
        "corrupt checkpoint must refuse startup"
    );
}
