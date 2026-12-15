use std::fs::{self, OpenOptions};
use std::io::Write;

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

use super::record::{encode_record, parse_wal};
use super::{FileLog, LogStore, WalError};
use crate::engine::{CancelRequest, Order};

fn order(request_id: &str, price: i64, quantity: u64) -> Order {
    Order {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from("alice"),
        side: Side::Buy,
        price,
        quantity,
        time_in_force: TimeInForce::Gtc,
    }
}

fn cancel(request_id: &str, order_id: u64) -> CancelRequest {
    CancelRequest {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from("alice"),
        order_id: OrderId::new(order_id),
    }
}

fn records() -> Vec<super::WalRecord> {
    vec![
        super::WalRecord {
            symbol_seq: 1,
            ts: 1_700_000_000_000_001,
            command: super::WalCommand::Submit(order("req-1", 100, 5)),
        },
        super::WalRecord {
            symbol_seq: 2,
            ts: 1_700_000_000_000_002,
            command: super::WalCommand::Cancel(cancel("req-2", 1)),
        },
    ]
}

#[test]
fn records_round_trip_through_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("BTC-USD.wal");
    let expected = records();

    let (mut log, recovered) = FileLog::open(&path).expect("open new wal");
    assert!(recovered.is_empty());
    log.append(&expected).expect("append");
    log.sync().expect("sync");
    drop(log);

    let (_log, recovered) = FileLog::open(&path).expect("reopen wal");
    assert_eq!(recovered, expected);
}

#[test]
fn torn_tail_is_truncated_and_appends_continue() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("BTC-USD.wal");
    let expected = records();

    let (mut log, _) = FileLog::open(&path).expect("open new wal");
    log.append(&expected).expect("append");
    log.sync().expect("sync");
    drop(log);
    let valid_len = fs::metadata(&path).expect("metadata").len();

    // Append a truncated final frame.
    let partial = encode_record(&super::WalRecord {
        symbol_seq: 3,
        ts: 1_700_000_000_000_003,
        command: super::WalCommand::Submit(order("partial", 101, 1)),
    })
    .expect("encode");
    let mut file = OpenOptions::new().append(true).open(&path).expect("open");
    file.write_all(&partial[..partial.len() - 3])
        .expect("write partial");
    drop(file);

    let (mut log, recovered) = FileLog::open(&path).expect("recover torn wal");
    assert_eq!(recovered, expected);
    assert_eq!(
        fs::metadata(&path).expect("metadata").len(),
        valid_len,
        "torn tail is truncated"
    );

    let next = super::WalRecord {
        symbol_seq: 3,
        ts: 1_700_000_000_000_004,
        command: super::WalCommand::Submit(order("req-3", 101, 1)),
    };
    log.append(std::slice::from_ref(&next))
        .expect("append after truncate");
    log.sync().expect("sync");
    drop(log);

    let (_log, recovered) = FileLog::open(&path).expect("reopen");
    assert_eq!(recovered.len(), 3);
    assert_eq!(recovered[2], next);
}

#[test]
fn crc_bad_final_frame_is_treated_as_torn_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("BTC-USD.wal");
    let expected = records();
    let mut encoded = Vec::new();
    for record in &expected {
        encoded.extend_from_slice(&encode_record(record).expect("encode"));
    }
    let mut last_byte = *encoded.last().expect("nonempty");
    last_byte ^= 0xFF;
    *encoded.last_mut().expect("nonempty") = last_byte;
    fs::write(&path, &encoded).expect("write");

    let (_log, recovered) = FileLog::open(&path).expect("tail crc is recoverable");
    assert_eq!(recovered, vec![expected[0].clone()]);
}

#[test]
fn corruption_before_tail_refuses_startup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("BTC-USD.wal");
    let expected = records();
    let mut encoded = Vec::new();
    for record in &expected {
        encoded.extend_from_slice(&encode_record(record).expect("encode"));
    }
    // Flip a byte in the first record's body while a valid second record follows.
    encoded[20] ^= 0xFF;
    fs::write(&path, &encoded).expect("write");

    let error = FileLog::open(&path).expect_err("corruption before tail must fail");
    assert!(matches!(error, WalError::Corrupt(_)), "got {error:?}");
}

#[test]
fn sequence_gap_refuses_startup() {
    let mut records = records();
    records[1].symbol_seq = 3;
    let mut bytes = Vec::new();
    for record in &records {
        bytes.extend_from_slice(&encode_record(record).expect("encode"));
    }
    let error = parse_wal(&bytes).expect_err("sequence gap must fail");
    assert!(
        matches!(
            error,
            WalError::Sequence {
                expected: 2,
                found: 3
            }
        ),
        "got {error:?}"
    );
}

#[test]
fn oversized_record_is_rejected() {
    let huge = "x".repeat(70 * 1024);
    let record = super::WalRecord {
        symbol_seq: 1,
        ts: 0,
        command: super::WalCommand::Submit(Order {
            symbol: Symbol::from("BTC-USD"),
            request_id: RequestId::from("req"),
            participant: ParticipantId::from(huge),
            side: Side::Buy,
            price: 100,
            quantity: 1,
            time_in_force: TimeInForce::Gtc,
        }),
    };
    let error = encode_record(&record).expect_err("too large");
    assert!(
        matches!(error, WalError::RecordTooLarge(_)),
        "got {error:?}"
    );
}
