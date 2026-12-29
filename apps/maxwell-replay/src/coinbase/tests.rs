use super::*;
use maxwell_core::{SessionId, StreamId};

const J: Journal = Journal {
    feed: FeedId::new(StreamId::new(7), SessionId::new(42)),
    recording_id: 1,
};
const DATA: &str = include_str!("../../tests/data/btc-l2.jsonl");

fn fixture() -> (Vec<u8>, Snapshot) {
    let mut bytes = vec![];
    let book = J
        .encode(&mut bytes, (1_798_286_400_000_000_100..).zip(DATA.lines()))
        .unwrap();
    (bytes, book)
}

#[test]
fn replay_preserves_every_level_and_clock() {
    let (bytes, book) = fixture();
    let level = |p, q| (Price::new(p), Quantity::new(q));
    assert_eq!((book.journal, book.frames, book.sequence), (J, 3, 42));
    assert_eq!(book.receive_ns, 1_798_286_400_000_000_102);
    assert_eq!(book.exchange_ns, 1_798_286_400_000_000_002);
    assert_eq!(book.bids, [level(4691750, 2000000), level(4691700, 1)]);
    assert_eq!(
        book.asks,
        [level(4691800, 1500000), level(4691900, 25000000)]
    );
    for _ in 0..2 {
        assert_eq!(J.decode(bytes.as_slice()).unwrap(), book);
    }
}

#[test]
fn stable_encoding_and_original_json() {
    let (bytes, _) = fixture();
    assert_eq!(bytes, fixture().0);
    assert_eq!(bytes.len(), 1405);
    assert_eq!(&bytes[1401..], &[0xe7, 0xa1, 0x84, 0x5f]);
    let mut pos = 28;
    for line in DATA.lines() {
        assert_eq!(&bytes[pos + 12..pos + 12 + line.len()], line.as_bytes());
        pos += 16 + line.len();
    }
    assert_eq!(pos + 24, bytes.len());
}

#[test]
fn rejects_every_truncated_prefix_and_extra_bytes() {
    let (mut bytes, _) = fixture();
    for n in 0..bytes.len() {
        assert!(
            J.decode(&bytes[..n]).unwrap_err().is_truncation(),
            "cut at {n}"
        );
    }
    bytes.push(0);
    assert!(J.decode(bytes.as_slice()).is_err());
}

#[test]
fn detects_header_timestamp_payload_crc_and_seal_damage() {
    let (bytes, _) = fixture();
    for i in [
        0,
        6,
        7,
        8,
        12,
        20,
        32,
        40,
        40 + DATA.lines().next().unwrap().len(),
        bytes.len() - 20,
        bytes.len() - 12,
        bytes.len() - 1,
    ] {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        assert!(
            J.decode(bad.as_slice()).unwrap_err().is_corruption(),
            "byte {i}"
        );
    }
}

#[test]
fn rejects_unrelated_recordings() {
    let (bytes, _) = fixture();
    for other in [
        Journal {
            recording_id: 2,
            ..J
        },
        Journal {
            feed: FeedId::new(StreamId::new(7), SessionId::new(43)),
            ..J
        },
        Journal {
            feed: FeedId::new(StreamId::new(8), SessionId::new(42)),
            ..J
        },
    ] {
        assert!(matches!(
            other.decode(bytes.as_slice()),
            Err(Error::InvalidHeader { .. })
        ));
    }
}

#[test]
fn refuses_oversized_length_before_payload_read() {
    let mut bytes = J.header().to_vec();
    bytes.extend_from_slice(&u32::MAX.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    assert!(matches!(
        J.decode(bytes.as_slice()),
        Err(Error::PayloadTooLarge { .. })
    ));
}

#[test]
fn invalid_input_never_seals_a_valid_prefix() {
    let rows: Vec<_> = DATA.lines().collect();
    for frames in [
        vec![],
        vec![(1, rows[1])],
        vec![(1, rows[0]), (2, rows[2])],
        vec![(2, rows[0]), (1, rows[1])],
        vec![(1, rows[0]), (1, "")],
    ] {
        let mut bytes = vec![];
        assert!(J.encode(&mut bytes, frames).is_err());
        assert!(J.decode(bytes.as_slice()).is_err());
    }
}

#[test]
fn valid_checksums_do_not_excuse_a_gap_or_clock_regression() {
    let rows: Vec<_> = DATA.lines().collect();
    for (ns, row) in [(2u64, rows[2]), (0, rows[1])] {
        let mut bytes = J.header().to_vec();
        let mut crc = Crc32c::new();
        crc.update(&bytes);
        for (t, raw) in [(1u64, rows[0]), (ns, row)] {
            let start = bytes.len();
            bytes.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&t.to_le_bytes());
            bytes.extend_from_slice(raw.as_bytes());
            crc.update(&bytes[start..]);
            bytes.extend_from_slice(&crc.finish().to_le_bytes());
        }
        let err = J.decode(bytes.as_slice()).unwrap_err();
        match ns {
            0 => assert!(matches!(err, Error::TimestampRegression { .. })),
            _ => assert!(matches!(err, Error::DecodingFailed { .. })),
        }
    }
}

#[test]
fn short_write_fails_without_a_replayable_book() {
    let mut buf = [0u8; 1404];
    let err = J.encode(&mut buf[..], (0..).zip(DATA.lines())).unwrap_err();
    assert_eq!(err.io_kind(), Some(std::io::ErrorKind::WriteZero));
    assert!(J.decode(&buf[..]).is_err());
}

const ACK: &str = r#"{"channel":"subscriptions","timestamp":"2026-12-26T12:00:00Z","sequence_num":1,"events":[{"subscriptions":{"level2":["BTC-USD"]}}]}"#;

fn row(n: u64, kind: usize) -> String {
    let line = DATA.lines().nth(kind).unwrap();
    line.replace(
        &format!("\"sequence_num\":{}", 40 + kind),
        &format!("\"sequence_num\":{n}"),
    )
}

fn sample() -> Vec<String> {
    let mut v = vec![row(0, 0), ACK.into()];
    v.extend((2..SAMPLE).map(|n| row(n, 1)));
    v
}

#[test]
fn sequenced_ack_changes_no_levels() {
    let mut b = BtcUsd::public(J.feed);
    b.ingest(row(0, 0).as_bytes()).unwrap();
    let before = b.best(Side::Buy);
    let ack = b.ingest(ACK.as_bytes()).unwrap();
    assert!(ack.changes.is_empty() && b.acknowledged());
    assert_eq!(before, b.best(Side::Buy));
    b.ingest(row(2, 1).as_bytes()).unwrap();
    assert_ne!(before, b.best(Side::Buy));
    assert!(BtcUsd::new(J.feed).ingest(ACK.as_bytes()).is_err());
}

#[test]
fn public_round_trip_in_both_startup_orders() {
    for first in [false, true] {
        let mut v = sample();
        if first {
            v[0] = ACK.replace(":1,", ":0,");
            v[1] = row(1, 0);
        }
        let mut bytes = vec![];
        let book = J
            .write_frames(Source::Public, &mut bytes, (0..).zip(v).map(Ok))
            .unwrap();
        assert_eq!((book.frames, book.sequence), (64, 63));
        assert_eq!(J.read_frames(Source::Public, &bytes[..]).unwrap(), book);
        assert!(J.decode(&bytes[..]).is_err());
        assert!(J.read_frames(Source::Public, &fixture().0[..]).is_err());
        bytes[40] ^= 1;
        assert!(
            J.read_frames(Source::Public, &bytes[..])
                .unwrap_err()
                .is_corruption()
        );
    }
}

#[test]
fn reject_bad_control_or_sequence_and_retire_depth() {
    for bad in [
        ACK.replace("BTC-USD", "ETH-USD"),
        ACK.replace("level2", "ticker"),
        ACK.replace(":1,", ":2,"),
        ACK.replace("\"BTC-USD\"", "\"BTC-USD\",\"ETH-USD\""),
        ACK.replace("subscriptions", "heartbeats"),
        row(2, 1),
        row(1, 0),
    ] {
        let mut b = BtcUsd::public(J.feed);
        b.ingest(row(0, 0).as_bytes()).unwrap();
        assert!(b.ingest(bad.as_bytes()).is_err());
        assert!(b.best(Side::Buy).is_none());
        assert!(b.ingest(ACK.as_bytes()).is_err());
    }
}

#[test]
fn reject_wrong_start_missing_or_duplicate_ack_and_wrong_counts() {
    for (i, line) in [
        (0, row(1, 0)),
        (0, row(0, 1)),
        (1, row(1, 1)),
        (2, ACK.replace(":1,", ":2,")),
    ] {
        let mut v = sample();
        v[i] = line;
        assert!(
            J.write_frames(Source::Public, Vec::new(), (0..).zip(v).map(Ok))
                .is_err()
        );
    }
    for n in [63, 65] {
        let mut v = sample();
        v.push(row(64, 1));
        assert!(
            J.write_frames(Source::Public, Vec::new(), (0..).zip(v).take(n).map(Ok))
                .is_err()
        );
    }
}

#[test]
fn transport_failure_cannot_seal_a_prefix() {
    let mut bytes = vec![];
    let rows = (0..)
        .zip(sample())
        .take(63)
        .map(Ok)
        .chain([Err(std::io::ErrorKind::TimedOut.into())]);
    let err = J
        .write_frames(Source::Public, &mut bytes, rows)
        .unwrap_err();
    assert_eq!(err.io_kind(), Some(std::io::ErrorKind::TimedOut));
    assert!(
        J.read_frames(Source::Public, &bytes[..])
            .unwrap_err()
            .is_truncation()
    );
}

#[test]
fn size_budget_includes_prefix_crc_and_seal() {
    let mut h = J.header();
    h[7] = 1;
    let mut state = State::new(J, &h);
    let data = row(0, 0);
    state.offset = (32 << 20) - 16 - 24 - data.len() as u64 + 1;
    assert!(matches!(
        state.apply(0, data.as_bytes()),
        Err(Error::InvalidRecord { .. })
    ));
    state.offset -= 1;
    state.apply(0, data.as_bytes()).unwrap();
}

#[test]
fn dated_isolation_v1() {
    let (data, _) = fixture();
    assert_eq!(&data[..8], b"MXCBL2\x01\0");
    assert_eq!(J.decode(&data[..]).unwrap().bids[0].0.raw(), 4691750);
    let raw = DATA.replace("BTC-USD", "BIT-29JAN27-CDE");
    assert!(J.encode(Vec::new(), (1..).zip(raw.lines())).is_err());
}
