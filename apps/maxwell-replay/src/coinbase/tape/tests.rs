use super::*;
const WALL: u64 = 1_798_286_400_000_000_000;
const FIRST: usize = 16 + 3 * 45;

fn fixture(drill: bool) -> Tape {
    let mut t = Tape::new(42, drill).unwrap();
    for (p, id) in t.plan.0.clone() {
        let mut w = Watch::for_product(
            FeedId::new(StreamId::new(p.monitor_stream()), SessionId::new(id)),
            p,
        );
        let mut data = include_str!("../../../tests/data/btc-l2.jsonl").lines();
        let frames=[
            r#"{"channel":"subscriptions","sequence_num":0,"timestamp":"2026-12-26T12:00:00Z","events":[{"subscriptions":{"level2":["BTC-USD"]}}]}"#.to_owned(),
            r#"{"channel":"subscriptions","sequence_num":1,"timestamp":"2026-12-26T12:00:00Z","events":[{"subscriptions":{"level2":["BTC-USD"],"heartbeats":["heartbeats"]}}]}"#.to_owned(),
            data.next().unwrap().replace(":40,",":2,"),
            data.next().unwrap().replace(":41,",":3,"),
            r#"{"channel":"heartbeats","sequence_num":4,"timestamp":"2026-12-26T12:00:00Z","events":[{"current_time":"now","heartbeat_counter":7}]}"#.to_owned()
        ];
        for (n, raw) in frames.iter().enumerate() {
            let raw = raw
                .replace("BTC-USD", p.id())
                .replace("0.02", &format!("0.{id}"));
            let at = Duration::from_millis(n as u64 + 1);
            let wall = WALL + n as u64;
            let obs = w.observe(at, wall, raw.as_bytes()).unwrap();
            let end = (n == 4).then(|| Depth::capture(&mut w, at, wall, obs.offset_ns).unwrap());
            t.push(p, id, at, wall, raw.as_bytes(), end).unwrap();
        }
    }
    t
}

#[test]
fn repeatable_normal_and_drill() {
    for drill in [false, true] {
        let (data, books) = fixture(drill).seal().unwrap();
        assert_eq!(books.len(), 3 + usize::from(drill));
        assert_eq!(data, fixture(drill).seal().unwrap().0);
        assert_eq!(decode(42, &data).unwrap(), books);
        for b in books {
            assert_eq!(
                (b.sequence, b.receive_ns, b.exchange_ns),
                (4, WALL + 4, WALL)
            );
            assert_eq!((b.bids.len(), b.asks.len()), (2, 2));
            assert_eq!(b.bids[0].0.raw(), 4_691_750_000_000);
            assert_eq!(b.bids[0].1.raw(), b.session * 1_000_000);
        }
    }
}

#[test]
fn refuses_partial_extra_or_altered_bytes() {
    let (mut b, _) = fixture(false).seal().unwrap();
    for n in [0, 15, FIRST, b.len() / 2, b.len() - 1] {
        assert!(decode(42, &b[..n]).is_err())
    }
    b.push(0);
    assert!(decode(42, &b).is_err());
    b.pop();
    b[FIRST + 30] ^= 1;
    assert!(decode(42, &b).is_err());
}

// Recompute the outer CRC so that each semantic check is exercised.
fn refuse(mut b: Vec<u8>, at: usize, v: u8) {
    assert_ne!(b[at], v);
    b[at] = v;
    let k = b.len() - 4;
    let c = crc32c(&b[..k]);
    b[k..].copy_from_slice(&c.to_le_bytes());
    assert!(decode(42, &b).is_err(), "byte {at}");
}

#[test]
fn binds_version_identity_stream_and_units() {
    let b = fixture(false).seal().unwrap().0;
    assert!(decode(43, &b).is_err());
    for j in [0, 6, 7, 8, 16, 23, 27, 35, 36, 37, 45, 53] {
        refuse(b.clone(), j, 255)
    }
}

#[test]
fn rejects_bad_records_and_seals() {
    let b = fixture(false).seal().unwrap().0;
    for (j, v) in [
        (0, 3),
        (0, 1),
        (1, 2),
        (1, 1),
        (5, 255),
        (13, 255),
        (21, 255),
    ] {
        refuse(b.clone(), FIRST + j, v);
    }
    refuse(b.clone(), b.len() - 12, 14);
    refuse(b.clone(), b.len() - 8, b[b.len() - 8] ^ 1);
}

#[test]
fn refuses_sequence_gap_and_regressing_clocks() {
    let b = fixture(false).seal().unwrap().0;
    let key = br#""sequence_num":3"#;
    let j = b.windows(key.len()).position(|w| w == key).unwrap();
    refuse(b.clone(), j + key.len() - 1, b'5');
    let second =
        FIRST + 22 + u32::from_le_bytes(b[FIRST + 2..FIRST + 6].try_into().unwrap()) as usize;
    refuse(b.clone(), second + 8, 0);
    refuse(b.clone(), second + 21, 0);
}

#[test]
fn requires_all_sessions_and_exact_live_depth() {
    let mut t = fixture(true);
    t.ends[1].as_mut().unwrap().asks.pop();
    assert!(t.seal().is_err());
    let mut t = fixture(true);
    t.ends[3] = None;
    assert!(t.seal().is_err());
}

#[test]
fn enforces_restart_order_and_terminal_state() {
    let mut t = Tape::new(42, true).unwrap();
    let p = Product::EthUsd;
    assert!(t.push(p, 46, Duration::ZERO, WALL, b"x", None).is_err());
    assert!(t.push(p, 42, Duration::ZERO, WALL, b"x", None).is_err());
    assert!(
        fixture(true)
            .push(p, 45, Duration::ZERO, WALL, b"x", None)
            .is_err()
    );
    let b = fixture(true).seal().unwrap().0;
    refuse(b, 16 + 45 * 4, 3);
}

#[test]
fn bounds_before_append() {
    assert!(Tape::new(u64::MAX - 7, false).is_err());
    let mut t = Tape::new(42, false).unwrap();
    let size = t.bytes.len();
    t.count = LIMIT;
    assert!(
        t.push(Product::BtcUsd, 42, Duration::ZERO, WALL, b"x", None)
            .is_err()
    );
    assert_eq!(size, t.bytes.len());
    t.count = 0;
    assert!(
        t.push(Product::BtcUsd, 42, Duration::ZERO, WALL, b"", None)
            .is_err()
    );
    assert_eq!(size, t.bytes.len());
}

#[test]
fn dated_isolation_v2() {
    let (b, _) = fixture(false).seal().unwrap();
    assert_eq!(&b[..7], b"MXCBL2\x02");
    let mut events = vec![];
    let books = walk(42, &b, Some(&mut events)).unwrap();
    assert_eq!(books[0].bids[0].0.raw(), 4_691_750_000_000);
    assert_eq!(events.len(), 15);
    for (i, id) in ["BTC-USD", "ETH-USD", "SOL-USD"].iter().enumerate() {
        let s = events[5 * i];
        assert_eq!(s.product.id(), *id);
        assert_eq!(s.feed.stream_id.raw(), 9 + i as u32);
    }
}
