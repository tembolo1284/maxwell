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
