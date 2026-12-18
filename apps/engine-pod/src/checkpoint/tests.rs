use std::sync::Arc;

use exchange_domain::{ParticipantId, RequestId, Side, Symbol, TimeInForce};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;

use super::CheckpointError;
use super::{
    Checkpoint, CheckpointStore, KafkaPosition, ObjectStoreCheckpointStore, decode_checkpoint,
    encode_checkpoint,
};
use crate::engine::MatchingSymbolEngine;
use crate::engine::Order;

fn order(request_id: &str, side: Side, price: i64, quantity: u64) -> Order {
    Order {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from("alice"),
        side,
        price,
        quantity,
        time_in_force: TimeInForce::Gtc,
    }
}

fn sample_checkpoint() -> Checkpoint {
    let mut engine = MatchingSymbolEngine::new(Symbol::from("BTC-USD"));
    engine.submit(&order("req-1", Side::Sell, 100, 5), 1);
    engine.submit(&order("req-2", Side::Buy, 100, 3), 2);
    Checkpoint {
        last_symbol_seq: 7,
        last_public_offset: 11,
        kafka_position: Some(KafkaPosition {
            topic: "engine.wal.commands".to_string(),
            partition: 3,
            offset: 42,
        }),
        state: engine.capture_checkpoint(),
    }
}

#[test]
fn checkpoint_round_trip_and_restore() {
    let checkpoint = sample_checkpoint();
    let bytes = encode_checkpoint(&checkpoint).expect("encode");
    let decoded = decode_checkpoint(&bytes).expect("decode");
    assert_eq!(decoded, checkpoint);

    let restored =
        MatchingSymbolEngine::restore_checkpoint(decoded.state.clone(), decoded.last_symbol_seq)
            .expect("restore engine");
    assert_eq!(restored.capture_checkpoint(), decoded.state);
}

#[test]
fn checkpoint_corruption_is_refused() {
    let checkpoint = sample_checkpoint();
    let bytes = encode_checkpoint(&checkpoint).expect("encode");

    let mut bad_crc = bytes.clone();
    *bad_crc.last_mut().expect("nonempty") ^= 0xFF;
    assert!(matches!(
        decode_checkpoint(&bad_crc),
        Err(CheckpointError::Corrupt(_))
    ));

    let mut bad_version = bytes.clone();
    bad_version[0] = 99;
    assert!(matches!(
        decode_checkpoint(&bad_version),
        Err(CheckpointError::Corrupt(_))
    ));

    assert!(matches!(
        decode_checkpoint(&bytes[..bytes.len() - 1]),
        Err(CheckpointError::Corrupt(_))
    ));
}

#[tokio::test]
async fn object_store_checkpoint_store_round_trip() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let checkpoint_store =
        ObjectStoreCheckpointStore::new(store, ObjectPath::from("BTC-USD/checkpoint"));

    assert_eq!(checkpoint_store.load().await.expect("load empty"), None);
    checkpoint_store
        .store(vec![1, 2, 3, 4])
        .await
        .expect("store bytes");
    assert_eq!(
        checkpoint_store.load().await.expect("load bytes"),
        Some(vec![1, 2, 3, 4])
    );
}
