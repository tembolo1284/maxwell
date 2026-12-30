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

mod products {
    use super::*;
    use Product::{EthUsd, SolUsd};
    use maxwell_coinbase::{Book, Error, Product};
    use maxwell_core::Side;

    fn msg(p: Product, n: u64, k: &str) -> Vec<u8> {
        String::from_utf8(raw(n, k, 3))
            .unwrap()
            .replace("BTC-USD", p.id())
            .into_bytes()
    }
    fn active(p: Product) -> Watch {
        let mut w = Watch::for_product(
            FeedId::new(StreamId::new(p.monitor_stream()), SessionId::new(55)),
            p,
        );
        for (n, k) in ["snapshot", "ack", "both", "update", "beat"]
            .into_iter()
            .enumerate()
        {
            w.ingest(ms(0), WALL, &msg(p, n as u64, k)).unwrap();
        }
        w
    }
    #[test]
    fn exact_ids_and_distinct_streams() {
        assert_eq!(
            Product::ALL.map(Product::id),
            ["BTC-USD", "ETH-USD", "SOL-USD"]
        );
        assert_eq!(Product::ALL.map(Product::monitor_stream), [9, 10, 11]);
        for p in Product::ALL {
            assert_eq!(p.id().parse(), Ok(p));
        }
        for bad in [
            "ETH",
            "ETH-USDC",
            "BTC-USD ",
            "sol-usd",
            "SOL/USD",
            "BTC-USD,ETH-USD",
            "",
        ] {
            assert!(bad.parse::<Product>().is_err());
        }
    }
    #[test]
    fn metadata_cannot_silently_change_units() {
        let d = json!({"product_id":"ETH-USD","product_type":"SPOT","alias":"",
            "base_currency_id":"ETH","quote_currency_id":"USD",
            "price_increment":"0.0100","base_increment":"0.00000001","quote_increment":"0.01"});
        EthUsd.check_metadata(d.to_string().as_bytes()).unwrap();
        for (k, v) in [
            ("product_id", "BTC-USD"),
            ("product_type", "FUTURE"),
            ("alias", "ETH-USDC"),
            ("base_currency_id", "SOL"),
            ("quote_currency_id", "USDC"),
            ("price_increment", "0.1"),
            ("price_increment", "0.001"),
            ("base_increment", "1e-8"),
            ("base_increment", "0.000001"),
            ("quote_increment", "0"),
        ] {
            let mut bad = d.clone();
            bad[k] = json!(v);
            assert!(EthUsd.check_metadata(bad.to_string().as_bytes()).is_err());
        }
        assert_eq!(EthUsd.check_metadata(&vec![0; 65537]), Err(Error::Capacity));
    }
    #[test]
    fn all_products_use_exact_units() {
        for p in Product::ALL {
            let mut b = Book::new(feed(1), p);
            let mut d: serde_json::Value = serde_json::from_slice(&msg(p, 0, "snapshot")).unwrap();
            let row = &mut d["events"][0]["updates"][0];
            row["price_level"] = json!("1.23");
            row["new_quantity"] = json!("0.00000001");
            let f = b.ingest(d.to_string().as_bytes()).unwrap();
            assert_eq!((f.product, b.product()), (p, p));
            assert_eq!(f.price_decimals(), 8);
            assert_eq!(f.changes[0].1.price.raw(), 123_000_000);
            let q = active(p).quote(ms(0)).unwrap().unwrap();
            assert_eq!((q.bid.0.raw(), q.ask.0.raw()), (100_000_000, 200_000_000));
            let (price, qty) = b.best(Side::Buy).unwrap();
            assert_eq!((price.raw(), qty.raw()), (123_000_000, 1));
        }
    }
    #[test]
    fn every_ack_is_bound() {
        for p in Product::ALL {
            for other in Product::ALL {
                if p == other {
                    continue;
                }
                let mut w = Watch::for_product(feed(2), p);
                assert!(w.ingest(ms(0), WALL, &msg(other, 0, "ack")).is_err());
                let mut w = Watch::for_product(feed(3), p);
                w.ingest(ms(0), WALL, &msg(p, 0, "ack")).unwrap();
                assert!(w.ingest(ms(0), WALL, &msg(other, 1, "both")).is_err());
                assert_eq!(w.quote(ms(0)).unwrap_err(), Fault::Closed);
            }
        }
    }
    #[test]
    fn mixed_update_retires_book() {
        let mut b = Book::new(feed(4), SolUsd);
        b.ingest(&msg(SolUsd, 0, "snapshot")).unwrap();
        let mut d: serde_json::Value = serde_json::from_slice(&msg(SolUsd, 1, "update")).unwrap();
        let mut bad = d["events"][0].clone();
        bad["product_id"] = json!("ETH-USD");
        d["events"].as_array_mut().unwrap().push(bad);
        assert_eq!(b.ingest(d.to_string().as_bytes()), Err(Error::Stream));
        assert!(b.best(Side::Buy).is_none());
        assert_eq!(b.ingest(&msg(SolUsd, 1, "update")), Err(Error::Closed));
    }
    #[test]
    fn independent_cursors_and_retirement() {
        let mut watches = Product::ALL.map(active);
        assert!(
            watches[1]
                .ingest(ms(1), WALL, &msg(EthUsd, 6, "update"))
                .is_err()
        );
        assert_eq!(watches[1].quote(ms(1)).unwrap_err(), Fault::Closed);
        for i in [0, 2] {
            let p = Product::ALL[i];
            watches[i]
                .ingest(ms(1), WALL, &msg(p, 5, "update"))
                .unwrap();
            let q = watches[i].quote(ms(2)).unwrap().unwrap();
            assert_eq!(
                (q.product, q.feed.stream_id.raw(), q.sequence, q.updates),
                (p, p.monitor_stream(), 5, 2)
            );
        }
    }
    #[test]
    fn legacy_paths_stay_btc_only() {
        for p in [EthUsd, SolUsd] {
            assert_eq!(
                BtcUsd::new(feed(5)).ingest(&msg(p, 0, "snapshot")),
                Err(Error::Stream)
            );
            assert!(
                Watch::new(feed(6))
                    .ingest(ms(0), WALL, &msg(p, 0, "ack"))
                    .is_err()
            );
        }
    }
}

mod publication {
    use super::*;
    use maxwell_coinbase::watch::{Kind, State};
    #[test]
    fn warmup_and_end_have_no_prices() {
        let mut w = Watch::new(feed(5));
        assert!(w.spot(ms(0), false).unwrap().is_none());
        w.ingest(ms(0), WALL, &raw(0, "snapshot", 1)).unwrap();
        assert_eq!(
            w.spot(ms(0), false).unwrap().unwrap().state,
            State::Unavailable
        );
        assert_eq!(
            ready().spot(ms(5), true).unwrap().unwrap().state,
            State::End
        );
    }
    #[test]
    fn heartbeat_reports_original_depth_age_and_deadline() {
        let mut w = ready();
        w.ingest(ms(500), WALL + 500_000_000, &raw(5, "beat", 9))
            .unwrap();
        let s = w.spot(ms(600), false).unwrap().unwrap();
        assert_eq!(
            (s.kind, s.sequence, s.exchange_ns, s.receive_ns),
            (Kind::Heartbeat, 5, WALL, WALL + 500_000_000)
        );
        assert!(matches!(
            s.state,
            State::Quote {
                book_age_ns: 500_000_000,
                ttl_ns: 2_500_000_000,
                ..
            }
        ));
        assert_eq!(s, w.spot(ms(800), false).unwrap().unwrap());
        assert_eq!(w.spot(ms(3000), false), Err(Fault::StaleBook));
    }
    #[test]
    fn positive_lag_shortens_lifetime() {
        let mut w = ready();
        w.ingest(ms(100), WALL + 750_000_000, &raw(5, "update", 2))
            .unwrap();
        let s = w.spot(ms(130), false).unwrap().unwrap();
        assert!(matches!(
            s.state,
            State::Quote {
                book_age_ns: 0,
                ttl_ns: 2_250_000_000,
                ..
            }
        ));
    }
    #[test]
    fn one_sided_book_withdraws_until_restored() {
        let mut w = ready();
        w.ingest(ms(1), WALL, &raw(5, "update", 0)).unwrap();
        assert_eq!(
            w.spot(ms(1), false).unwrap().unwrap().state,
            State::Unavailable
        );
        w.ingest(ms(2), WALL, &raw(6, "update", 2)).unwrap();
        assert!(matches!(
            w.spot(ms(2), false).unwrap().unwrap().state,
            State::Quote { .. }
        ));
        assert!(w.ingest(ms(3), WALL, &raw(8, "update", 1)).is_err());
        assert_eq!(w.spot(ms(3), false), Err(Fault::Closed));
    }
}

#[test]
fn align_heartbeat() {
    use maxwell_coinbase::{
        Product,
        align::*,
        perp::{Ages, Perp},
    };
    let mut w = ready();
    let at = AsOf {
        product: Product::BtcUsd,
        session: SessionId::new(1),
        now_ns: WALL,
        spot_age_ns: 1,
        max_skew_ns: 0,
    };
    let ages = Ages {
        mark_ns: 1,
        index_ns: 1,
        funding_ns: 1,
    };
    let json = include_str!("data/perp.jsonl")
        .lines()
        .next()
        .unwrap()
        .replace("1798574446918", "10000");
    let p = Perp::Btc
        .observe(json.as_bytes(), WALL, WALL, ages)
        .unwrap();
    let fx = Fx {
        pair: "USDC-USD",
        stamp: Stamp {
            source_ns: WALL,
            received_ns: WALL,
        },
        usd_per_usdc_e8: 100_000_000,
    };
    let run = |s| at.perpetual(s, Some(p), ages, Some(fx), 1);
    assert_eq!(run(w.spot(ms(0), false).unwrap()), Err(Error::Book));
    w.ingest(ms(0), WALL, &raw(5, "update", 3)).unwrap();
    run(w.spot(ms(0), false).unwrap()).unwrap();
    assert_eq!(run(w.spot(ms(0), true).unwrap()), Err(Error::Book));
}
