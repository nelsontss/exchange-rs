use std::fs;
use std::io::Write;

use engine_pod::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, Pod, PodError, SubmitAck,
    WalError,
};
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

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

fn single_wal_segment(data_dir: &std::path::Path) -> std::path::PathBuf {
    let wal_dir = data_dir.join(BTC).join("wal");
    let segments: Vec<_> = std::fs::read_dir(wal_dir)
        .expect("wal dir")
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("wal"))
        .collect();
    assert_eq!(segments.len(), 1, "expected one active WAL segment");
    segments[0].clone()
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

#[tokio::test]
async fn reopen_restores_fills_order_ids_and_registry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open(dir.path(), symbols.clone())
            .await
            .expect("open pod");
        let maker = accepted(
            pod.submit(order("req-maker", "alice", Side::Sell, 100, 5))
                .await
                .expect("maker accepted"),
        );
        assert_eq!(maker.order_id, OrderId::new(1));
        let taker = accepted(
            pod.submit(order("req-taker", "bob", Side::Buy, 100, 5))
                .await
                .expect("taker accepted"),
        );
        assert_eq!(taker.order_id, OrderId::new(2));
    }

    let pod = Pod::open(dir.path(), symbols).await.expect("reopen pod");
    // The maker was fully filled before shutdown; replay must restore that.
    assert_eq!(
        cancel_rejected(
            pod.cancel(cancel_request("alice", 1))
                .await
                .expect("cancel reply")
        ),
        CancelRejectCode::OrderNotActive
    );

    let next = accepted(
        pod.submit(order("req-next", "alice", Side::Sell, 101, 1))
            .await
            .expect("next accepted"),
    );
    assert_eq!(next.order_id, OrderId::new(3));
}

#[tokio::test]
async fn cancel_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open(dir.path(), symbols.clone())
            .await
            .expect("open pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("accepted"),
        );
    }

    {
        let pod = Pod::open(dir.path(), symbols.clone())
            .await
            .expect("reopen pod");
        let snapshot = cancelled(
            pod.cancel(cancel_request("alice", 1))
                .await
                .expect("cancel reply"),
        );
        assert_eq!(snapshot.order_id, OrderId::new(1));
    }

    let pod = Pod::open(dir.path(), symbols)
        .await
        .expect("reopen after cancel");
    assert_eq!(
        cancel_rejected(
            pod.cancel(cancel_request("alice", 1))
                .await
                .expect("cancel reply")
        ),
        CancelRejectCode::OrderNotActive
    );
}

#[tokio::test]
async fn torn_wal_tail_is_truncated_on_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open(dir.path(), symbols.clone())
            .await
            .expect("open pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("accepted"),
        );
    }

    let wal_path = single_wal_segment(dir.path());
    let valid_len = fs::metadata(&wal_path).expect("metadata").len();
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&wal_path)
        .expect("open wal");
    file.write_all(b"torn").expect("append partial tail");
    drop(file);

    let pod = Pod::open(dir.path(), symbols)
        .await
        .expect("recover torn tail");
    assert_eq!(
        fs::metadata(&wal_path).expect("metadata").len(),
        valid_len,
        "torn tail was truncated"
    );
    let next = accepted(
        pod.submit(order("req-2", "alice", Side::Sell, 100, 1))
            .await
            .expect("submit after recovery"),
    );
    assert_eq!(next.order_id, OrderId::new(2));
}

#[tokio::test]
async fn corruption_before_tail_refuses_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbols = vec![Symbol::from(BTC)];

    {
        let pod = Pod::open(dir.path(), symbols.clone())
            .await
            .expect("open pod");
        accepted(
            pod.submit(order("req-1", "alice", Side::Sell, 100, 5))
                .await
                .expect("accepted"),
        );
        accepted(
            pod.submit(order("req-2", "alice", Side::Sell, 101, 1))
                .await
                .expect("accepted"),
        );
    }

    let wal_path = single_wal_segment(dir.path());
    let mut bytes = fs::read(&wal_path).expect("read wal");
    bytes[20] ^= 0xFF;
    fs::write(&wal_path, &bytes).expect("write corrupt wal");

    let result = Pod::open(dir.path(), symbols).await;
    assert!(
        matches!(result, Err(PodError::Wal(WalError::Corrupt(_)))),
        "expected corrupt WAL startup failure"
    );
}
