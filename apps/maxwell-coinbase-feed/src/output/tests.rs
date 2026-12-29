use super::*;
use maxwell_coinbase::watch::Kind;
use maxwell_core::{FeedId, Price, Quantity, SessionId, StreamId};
fn spot() -> Spot {
    Spot {
        product: Product::EthUsd,
        feed: FeedId::new(StreamId::new(10), SessionId::new(99)),
        sequence: 53,
        receive_ns: 201,
        exchange_ns: 200,
        kind: Kind::Update,
        state: State::Quote {
            bid: (Price::new(100_000_000), Quantity::new(1)),
            ask: (Price::new(101_000_000), Quantity::new(2)),
            book_age_ns: 0,
            ttl_ns: 17,
        },
    }
}
#[test]
fn publication_and_source_sequences_are_distinct() {
    let mut b = bus(1).unwrap();
    post(&mut b, spot()).unwrap();
    let e = b.pop(OUT).unwrap().unwrap();
    assert_eq!(
        (e.sequence, e.instrument, e.timestamp_ns, e.kind),
        (1, Some(10), 201, EventKind::Quote)
    );
    assert_eq!(e.payload, spot());
}
#[test]
fn full_queue_never_discards_or_skips() {
    let mut b = bus(1).unwrap();
    post(&mut b, spot()).unwrap();
    let mut end = spot();
    end.state = State::End;
    assert!(post(&mut b, end).is_err());
    assert_eq!(b.last_sequence(), 1);
    assert_eq!(b.pop(OUT).unwrap().unwrap().payload, spot());
    post(&mut b, end).unwrap();
    let e = b.pop(OUT).unwrap().unwrap();
    assert_eq!((e.sequence, e.kind), (2, EventKind::InstrumentStatus));
}
#[test]
fn worker_fault_only_withdraws_the_active_session_once() {
    let queue = Arc::new(Mutex::new(bus(2).unwrap()));
    let (wake, _rx) = mpsc::sync_channel(1);
    let mut o = Output {
        queue: queue.clone(),
        wake,
        last: [None; 3],
    };
    o.send(spot()).unwrap();
    o.fault(1, 98).unwrap();
    o.fault(0, 99).unwrap();
    o.fault(1, 99).unwrap();
    o.fault(1, 99).unwrap();
    let mut bytes = vec![];
    drain(&queue, &mut bytes).unwrap();
    let text = String::from_utf8(bytes).unwrap();
    let rows: Vec<_> = text.lines().collect();
    assert_eq!(rows.len(), 2);
    assert!(
        rows[0]
            .contains("state=quote bid_e8=100000000 bid_size_e8=1 ask_e8=101000000 ask_size_e8=2")
    );
    assert!(rows[1].ends_with("state=invalid reason=Fault"));
    assert!(!rows[1].contains("_e8="));
}
#[test]
fn output_errors_propagate() {
    let mut b = bus(1).unwrap();
    post(&mut b, spot()).unwrap();
    assert!(drain(&Mutex::new(b), &mut &mut [0u8; 1][..]).is_err());
}
#[test]
fn disconnected_writer_stops_producer() {
    let (wake, rx) = mpsc::sync_channel(1);
    drop(rx);
    let mut o = Output {
        queue: Arc::new(Mutex::new(bus(1).unwrap())),
        wake,
        last: [None; 3],
    };
    assert!(o.send(spot()).is_err());
}

#[test]
fn actual_capacity_preserves_every_accepted_publication() {
    let queue = Arc::new(Mutex::new(bus(CAP).unwrap()));
    let (wake, _rx) = mpsc::sync_channel(1);
    let mut o = Output {
        queue: queue.clone(),
        wake,
        last: [None; 3],
    };
    for n in 1..=CAP {
        assert_eq!(o.send(spot()).unwrap(), n);
    }
    assert!(o.send(spot()).is_err());
    let mut b = queue.lock().unwrap();
    for n in 1..=CAP {
        assert_eq!(b.pop(OUT).unwrap().unwrap().sequence, n as u64);
    }
    assert!(b.pop(OUT).unwrap().is_none());
}
#[test]
fn soak_rejects_invalid_requests_before_network() {
    for (id, seconds) in [(1, 7), (1, 1801), (u64::MAX, 60)] {
        assert!(soak(id, seconds, false).is_err());
    }
}

#[test]
fn dated_isolation_spot1() {
    let mut b = bus(1).unwrap();
    post(&mut b, spot()).unwrap();
    let mut out = vec![];
    drain(&Mutex::new(b), &mut out).unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "SPOT1 n=1 product=ETH-USD stream=10 session=99 sequence=53 receive_ns=201 exchange_ns=200 price_dp=8 size_dp=8 frame=Update state=quote bid_e8=100000000 bid_size_e8=1 ask_e8=101000000 ask_size_e8=2 book_age_ns=0 ttl_ns=17\n"
    );
}
