use maxwell_coinbase::{
    BtcUsd,
    watch::{Fault, Watch},
};
use maxwell_core::{FeedId, SessionId, StreamId};
use serde_json::json;
use std::time::Duration;

const WALL: u64 = 10_000_000_000;
const TIME: &str = "1970-01-01T00:00:10Z";
fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}
fn feed(id: u64) -> FeedId {
    FeedId::new(StreamId::new(9), SessionId::new(id))
}
fn raw(seq: u64, kind: &str, count: u64) -> Vec<u8> {
    let (channel, event) = match kind {
        "ack" => (
            "subscriptions",
            json!({"subscriptions":{"level2":["BTC-USD"]}}),
        ),
        "both" => (
            "subscriptions",
            json!({"subscriptions":{"level2":["BTC-USD"],"heartbeats":["heartbeats"]}}),
        ),
        "beat" => (
            "heartbeats",
            json!({"current_time":"now","heartbeat_counter":count}),
        ),
        _ => (
            "l2_data",
            json!({"type":kind,"product_id":"BTC-USD","updates":[
                {"side":"bid","price_level":"1","new_quantity":"2","event_time":TIME},
                {"side":"offer","price_level":"2","new_quantity":count.to_string(),"event_time":TIME}
            ]}),
        ),
    };
    serde_json::to_vec(
        &json!({"channel":channel,"sequence_num":seq,"timestamp":TIME,"events":[event]}),
    )
    .unwrap()
}

fn ready() -> Watch {
    let mut w = Watch::new(feed(1));
    for (seq, k) in ["snapshot", "update", "ack", "both", "beat"]
        .into_iter()
        .enumerate()
    {
        assert!(w.quote(ms(0)).unwrap().is_none());
        assert_eq!(
            w.ingest(ms(0), WALL, &raw(seq as u64, k, 8)).unwrap(),
            k == "beat"
        );
    }
    w
}

#[test]
fn separate_sequence_and_counter() {
    let mut w = ready();
    let q = w.quote(ms(0)).unwrap().unwrap();
    assert_eq!((q.sequence, q.counter, q.updates), (4, 8, 1));
    w.ingest(ms(500), WALL, &raw(5, "beat", 9)).unwrap();
    let b = w.quote(ms(510)).unwrap().unwrap();
    assert_eq!((q.bid, q.ask), (b.bid, b.ask));
    assert_eq!((b.book_age, b.beat_age), (ms(510), ms(10)));
    assert_eq!(w.remaining(ms(510)).unwrap(), ms(2490));
}

#[test]
fn heartbeat_cannot_revive_or_refresh_depth() {
    let mut w = ready();
    w.ingest(ms(1500), WALL, &raw(5, "beat", 9)).unwrap();
    assert!(w.quote(ms(2999)).unwrap().is_some());
    assert_eq!(
        w.ingest(ms(3000), WALL, &raw(6, "update", 1)),
        Err(Fault::StaleBook)
    );
    assert_eq!(w.quote(ms(3000)).unwrap_err(), Fault::Closed);
}

#[test]
fn active_book_cannot_mask_missing_heartbeats() {
    let mut w = ready();
    w.ingest(ms(2000), WALL, &raw(5, "update", 3)).unwrap();
    assert_eq!(w.remaining(ms(2999)).unwrap(), ms(1));
    assert_eq!(
        w.ingest(ms(3000), WALL, &raw(6, "beat", 9)),
        Err(Fault::StaleHeartbeat)
    );
    assert!(w.quote(ms(3000)).is_err());
}

#[test]
fn retire_on_counter_or_envelope_failure() {
    for bad in [
        raw(5, "beat", 7),
        raw(5, "beat", 8),
        raw(5, "beat", 10),
        raw(6, "beat", 9),
        raw(4, "update", 2),
        raw(5, "both", 0),
        raw(5, "snapshot", 1),
        vec![0],
    ] {
        let mut w = ready();
        assert!(w.ingest(ms(1), WALL, &bad).is_err());
        assert_eq!(w.quote(ms(1)).unwrap_err(), Fault::Closed);
    }
}

#[test]
fn new_session_requires_snapshot_and_both_sides() {
    let mut old = ready();
    old.retire();
    assert_eq!(old.quote(ms(1)).unwrap_err(), Fault::Closed);
    let mut w = Watch::new(feed(2));
    assert!(w.ingest(ms(0), WALL, &raw(0, "update", 2)).is_err());
    let mut w = Watch::new(feed(3));
    for (i, k) in ["ack", "both", "beat", "snapshot"].into_iter().enumerate() {
        w.ingest(ms(0), WALL, &raw(i as u64, k, 1)).unwrap();
    }
    assert!(w.quote(ms(0)).unwrap().is_none());
    w.ingest(ms(1), WALL, &raw(4, "update", 0)).unwrap();
    assert!(w.quote(ms(1)).unwrap().is_none());
    w.ingest(ms(2), WALL, &raw(5, "update", 3)).unwrap();
    assert_eq!(w.quote(ms(2)).unwrap().unwrap().feed, feed(3));
}

#[test]
fn wall_offset_and_monotonic_deadlines() {
    for recv in [WALL - 3_000_000_000, WALL + 3_000_000_000] {
        let mut w = ready();
        assert_eq!(
            w.ingest(ms(1), recv, &raw(5, "update", 1)),
            Err(Fault::ClockOffset)
        );
        assert!(w.quote(ms(1)).is_err());
    }
    let mut w = ready();
    w.ingest(ms(500), WALL + 2_000_000_000, &raw(5, "update", 1))
        .unwrap();
    assert_eq!(w.remaining(ms(500)).unwrap(), ms(1000));
    assert_eq!(w.quote(ms(1500)).unwrap_err(), Fault::StaleBook);
    let mut w = ready();
    w.quote(ms(2)).unwrap();
    assert_eq!(w.quote(ms(1)).unwrap_err(), Fault::ClockRegression);
}

#[test]
fn v1_unchanged_and_combined_ack_strict() {
    let mut b = BtcUsd::public(feed(1));
    b.ingest(&raw(0, "ack", 0)).unwrap();
    assert!(b.ingest(&raw(1, "both", 0)).is_err());
    let mut w = Watch::new(feed(1));
    w.ingest(ms(0), WALL, &raw(0, "ack", 0)).unwrap();
    let bad = String::from_utf8(raw(1, "both", 0))
        .unwrap()
        .replace("BTC-USD", "ETH-USD");
    assert!(w.ingest(ms(0), WALL, bad.as_bytes()).is_err());
}

#[test]
fn startup_timeout_and_counter_wrap_are_terminal() {
    let mut w = Watch::new(feed(4));
    assert_eq!(w.quote(ms(3000)).unwrap_err(), Fault::StaleBook);
    assert!(w.ingest(ms(3001), WALL, &raw(0, "snapshot", 1)).is_err());
    let mut w = Watch::new(feed(5));
    for (i, k) in ["snapshot", "ack", "both", "update", "beat"]
        .into_iter()
        .enumerate()
    {
        w.ingest(
            ms(0),
            WALL,
            &raw(i as u64, k, if k == "beat" { u64::MAX } else { 1 }),
        )
        .unwrap();
    }
    assert!(w.ingest(ms(1), WALL, &raw(5, "beat", 0)).is_err());
    assert!(w.quote(ms(1)).is_err());
}

#[test]
fn observations_follow_validated_frames() {
    use maxwell_coinbase::watch::Kind::*;
    let mut w = Watch::new(feed(5));
    for (i, (name, kind, n)) in [
        ("snapshot", Snapshot, 2),
        ("update", Update, 2),
        ("ack", Ack, 0),
        ("both", Ack, 0),
        ("beat", Heartbeat, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let s = w.observe(ms(0), WALL - 8, &raw(i as u64, name, 1)).unwrap();
        assert_eq!((s.kind, s.changes, s.offset_ns), (kind, n, -8));
    }
    assert_eq!(w.quote(ms(0)).unwrap().unwrap().updates, 1);
}
#[test]
fn no_observation_after_a_gap() {
    let mut w = ready();
    assert!(w.observe(ms(1), WALL, &raw(6, "update", 1)).is_err());
    assert_eq!(
        w.observe(ms(2), WALL, &raw(5, "update", 1)).unwrap_err(),
        Fault::Closed
    );
}
