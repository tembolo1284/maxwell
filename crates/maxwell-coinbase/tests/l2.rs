use maxwell_coinbase::{BtcUsd, Error};
use maxwell_core::{FeedId, Price, Quantity, SessionId, Side, StreamId};
use serde_json::{Value, json};

const FEED: FeedId = FeedId::new(StreamId::new(7), SessionId::new(42));
const TIME: &str = "2026-12-26T12:00:00.123456789Z";

fn row(side: &str, price: &str, qty: &str) -> Value {
    json!({"side":side, "price_level":price, "new_quantity":qty,
           "event_time":"1970-01-01T00:00:00Z"})
}

fn message(seq: u64, kind: &str, rows: &[Value]) -> Value {
    json!({"channel":"l2_data","client_id":"","timestamp":TIME,"sequence_num":seq,
        "events":[{"type":kind,"product_id":"BTC-USD","updates":rows}]})
}

fn start(seq: u64) -> Value {
    message(
        seq,
        "snapshot",
        &[
            row("bid", "46917.9900", "0.003"),
            row("bid", "46917", "0.5"),
            row("offer", "46918", "0.01"),
        ],
    )
}

fn fresh() -> BtcUsd {
    let mut b = BtcUsd::new(FEED);
    b.ingest(start(0).to_string().as_bytes()).unwrap();
    b
}

#[test]
fn exact_snapshot_and_repeatable_normalization() {
    let raw = start(0).to_string();
    let mut b = BtcUsd::new(FEED);
    assert_eq!(b.best(Side::Buy), None);
    let f = b.ingest(raw.as_bytes()).unwrap();
    assert_eq!(f, BtcUsd::new(FEED).ingest(raw.as_bytes()).unwrap());
    assert_eq!(
        (f.feed, f.snapshot, f.sequence.raw(), f.changes.len()),
        (FEED, true, 0, 3)
    );
    assert_eq!(f.timestamp.raw() % 1_000_000_000, 123456789);
    assert_eq!(f.changes[0].0.raw(), 0);
    assert_eq!(f.changes[0].1.order_count, None);
    assert_eq!(
        b.best(Side::Buy),
        Some((Price::new(4_691_799), Quantity::new(300_000)))
    );
    assert_eq!(
        b.best(Side::Sell),
        Some((Price::new(4_691_800), Quantity::new(1_000_000)))
    );
}

#[test]
fn absolute_replacement_and_removal_reveal_next_bid() {
    let mut b = fresh();
    let mut m = message(1, "update", &[row("bid", "46917.99", "2")]);
    m["events"][0]["updates"][0]["event_time"] = json!(TIME);
    let more = message(1, "update", &[row("bid", "46917.99", "0.00000001")]);
    m["events"]
        .as_array_mut()
        .unwrap()
        .push(more["events"][0].clone());
    let f = b.ingest(m.to_string().as_bytes()).unwrap();
    assert_eq!(f.changes[0].0, f.timestamp);
    assert_eq!(b.best(Side::Buy).unwrap().1, Quantity::ONE);
    let remove = message(2, "update", &[row("bid", "46917.99", "0")]);
    b.ingest(remove.to_string().as_bytes()).unwrap();
    assert_eq!(b.best(Side::Buy).unwrap().0, Price::new(4_691_700));
}

#[test]
fn no_intermediate_quote_and_no_stale_book_after_failure() {
    let mut b = fresh();
    let m = message(
        1,
        "update",
        &[row("bid", "46918", "1"), row("offer", "46918", "0")],
    );
    b.ingest(m.to_string().as_bytes()).unwrap();
    assert_eq!(b.best(Side::Sell), None);
    let bad = message(
        2,
        "update",
        &[row("bid", "46919", "1"), row("offer", "46918", "1")],
    );
    assert_eq!(
        b.ingest(bad.to_string().as_bytes()),
        Err(Error::LockedOrCrossed)
    );
    assert_eq!(b.best(Side::Buy), None);
    assert_eq!(b.best(Side::Sell), None);
    assert_eq!(
        b.ingest(start(0).to_string().as_bytes()),
        Err(Error::Closed)
    );
}

#[test]
fn refuses_gaps_duplicates_regressions_and_wrap() {
    for (base, next) in [(3, 5), (3, 3), (3, 2), (u64::MAX, 0)] {
        let mut b = BtcUsd::new(FEED);
        b.ingest(start(base).to_string().as_bytes()).unwrap();
        let m = message(next, "update", &[row("bid", "40", "1")]);
        assert!(matches!(
            b.ingest(m.to_string().as_bytes()),
            Err(Error::Sequence(_))
        ));
        assert_eq!(b.best(Side::Buy), None);
    }
}

#[test]
fn snapshot_is_required_once_and_levels_are_unique() {
    for m in [
        message(0, "update", &[row("bid", "1", "1")]),
        message(
            0,
            "snapshot",
            &[row("bid", "1", "1"), row("bid", "1.0", "2")],
        ),
        message(0, "snapshot", &[row("bid", "1", "0")]),
    ] {
        assert_eq!(
            BtcUsd::new(FEED).ingest(m.to_string().as_bytes()),
            Err(Error::Snapshot)
        );
    }
    assert_eq!(
        fresh().ingest(start(1).to_string().as_bytes()),
        Err(Error::Snapshot)
    );
}

#[test]
fn rejects_bad_decimals_without_exposing_a_partial_frame() {
    for (p, q) in [
        ("0", "1"),
        ("1.001", "1"),
        ("92233720368547758.08", "1"),
        ("1", "184467440737.09551616"),
        ("1", "-1"),
        ("1", "1e-8"),
        ("1", "0.000000001"),
        ("1", "1."),
        ("1", ".1"),
        ("1", " 1"),
    ] {
        let mut b = fresh();
        let m = message(
            1,
            "update",
            &[row("bid", "46917.99", "5"), row("bid", p, q)],
        );
        assert_eq!(b.ingest(m.to_string().as_bytes()), Err(Error::Decimal));
        assert_eq!(b.best(Side::Buy), None);
    }
}

#[test]
fn rejects_misrouted_and_malformed_frames() {
    let v = start(0).to_string();
    let array = r#"["l2_data",0,"2026-12-26T12:00:00Z",[["snapshot","BTC-USD",[["bid","1970-01-01T00:00:00Z","1","1"]]]]]"#;
    for bad in [
        v.replace("BTC-USD", "ETH-USD"),
        v.replace("l2_data", "level2"),
        v.replace("offer", "sell"),
        v.replace(TIME, "yesterday"),
        v.replace("snapshot", "unknown"),
        v.replace("\"0.003\"", "0.003"),
        v.replace(
            "\"sequence_num\":0",
            "\"sequence_num\":0,\"sequence_num\":1",
        ),
        format!("{v}x"),
        array.into(),
    ] {
        assert!(BtcUsd::new(FEED).ingest(bad.as_bytes()).is_err(), "{bad}");
    }
    assert_eq!(
        fresh().ingest(&vec![0; 16 * 1024 * 1024 + 1]),
        Err(Error::Capacity)
    );
}

#[test]
fn accepts_exact_integer_limits() {
    let m = message(
        0,
        "snapshot",
        &[row(
            "offer",
            "92233720368547758.07",
            "184467440737.09551615",
        )],
    );
    let mut b = BtcUsd::new(FEED);
    b.ingest(m.to_string().as_bytes()).unwrap();
    assert_eq!(b.best(Side::Sell), Some((Price::MAX, Quantity::MAX)));
}

#[test]
fn later_wrong_product_invalidates_the_whole_message() {
    let mut b = fresh();
    let mut m = message(1, "update", &[row("bid", "46917.99", "1")]);
    let mut wrong = m["events"][0].clone();
    wrong["product_id"] = json!("ETH-USD");
    m["events"].as_array_mut().unwrap().push(wrong);
    assert_eq!(b.ingest(m.to_string().as_bytes()), Err(Error::Stream));
    assert_eq!(b.best(Side::Buy), None);
}
