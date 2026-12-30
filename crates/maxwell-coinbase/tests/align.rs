#[path = "../fixtures/alignment.rs"]
mod data;
use data::*;
use maxwell_coinbase::{align::*, dated, perp, watch::State};
use maxwell_core::{Price, Quantity, SessionId, StreamId};

#[test]
fn align_three() {
    for i in 0..3 {
        let x = sample(i);
        let run = || {
            x.at.monthly(Some(x.spot), &mut strip(i), Some(x.quote), AGE)
                .unwrap()
        };
        let f = run();
        assert_eq!(run(), f);
        assert_eq!(f.leg.multiplier_e8, [1_000_000, 10_000_000, 500_000_000][i]);
        assert_eq!(
            (f.source_span_ns, f.receipt_span_ns),
            (35_000_000, 5_000_000)
        );
        let p = x.perp().unwrap();
        assert_eq!(x.perp().unwrap(), p);
        assert_eq!(p.spot, f.spot);
        assert_eq!(p.leg.ticker, x.ticker);
        assert_eq!(p.source_span_ns, [58_000_000, 97_000_000, 48_000_000][i]);
        assert_eq!(p.receipt_span_ns, 40_000_000);
    }
    let p = sample(0).perp().unwrap();
    assert_eq!(p.leg.mark_usd_e16, 478425657434735000000);
    assert_eq!(p.leg.index_usd_e16, 478307569243554000000);
}
#[test]
fn align_missing() {
    let x = sample(0);
    let s = Some(x.spot);
    assert_eq!(
        x.at.monthly(None, &mut strip(0), Some(x.quote), AGE),
        Err(Error::MissingSpot)
    );
    assert_eq!(
        x.at.monthly(s, &mut strip(0), None, AGE),
        Err(Error::MissingFuture)
    );
    assert_eq!(
        x.at.perpetual(s, None, AGES, Some(x.fx), AGE),
        Err(Error::MissingPerp)
    );
    assert_eq!(
        x.at.perpetual(s, Some(x.ticker), AGES, None, AGE),
        Err(Error::MissingFx)
    );
}
#[test]
fn align_identity() {
    let mut x = sample(0);
    let s = Some(x.spot);
    let other = sample(1);
    assert_eq!(
        x.at.monthly(s, &mut strip(1), Some(other.quote), AGE),
        Err(Error::Identity)
    );
    x.ticker = other.ticker;
    assert_eq!(x.perp(), Err(Error::Identity));
    let mut x = sample(0);
    x.fx.pair = "USD-USDC";
    assert_eq!(x.perp(), Err(Error::Identity));
    x.fx = sample(0).fx;
    x.fx.usd_per_usdc_e8 = 0;
    assert_eq!(x.perp(), Err(Error::Grid));
}
#[test]
fn align_spot() {
    let mut x = sample(0);
    for state in [State::Unavailable, State::Fault, State::End] {
        x.spot.state = state;
        assert_eq!(x.perp(), Err(Error::Book));
    }
    x.spot = sample(0).spot;
    x.spot.feed.stream_id = StreamId::new(8);
    assert_eq!(x.perp(), Err(Error::Identity));
    x.spot = sample(0).spot;
    x.spot.feed.session_id = SessionId::new(8);
    assert_eq!(x.perp(), Err(Error::Identity));
    x.spot = sample(1).spot;
    assert_eq!(x.perp(), Err(Error::Identity));
}
#[test]
fn align_grid() {
    let mut x = sample(0);
    let run = |q| x.at.monthly(Some(x.spot), &mut strip(0), Some(q), AGE);
    assert_eq!(
        run(FutureQuote {
            bid_e8: x.quote.bid_e8 + 1,
            ..x.quote
        }),
        Err(Error::Grid)
    );
    assert_eq!(
        run(FutureQuote {
            ask_e8: x.quote.bid_e8,
            ..x.quote
        }),
        Err(Error::Grid)
    );
    let State::Quote { bid, ask, .. } = x.spot.state else {
        unreachable!()
    };
    for (b, e) in [
        (ask, Error::Book),
        ((bid.0, Quantity::new(0)), Error::Book),
        ((Price::new(1), bid.1), Error::Grid),
    ] {
        x.spot.state = State::Quote {
            bid: b,
            ask,
            book_age_ns: 0,
            ttl_ns: AGE,
        };
        assert_eq!(x.perp(), Err(e));
    }
}
#[test]
fn align_age() {
    let mut x = sample(0);
    let s = Some(x.spot);
    assert_eq!(
        x.at.monthly(s, &mut strip(0), Some(x.quote), 65_000_000),
        Err(Error::StaleFuture)
    );
    assert_eq!(
        x.at.perpetual(s, Some(x.ticker), AGES, Some(x.fx), 140_000_000),
        Err(Error::StaleFx)
    );
    x.at.spot_age_ns = 100_000_000;
    assert_eq!(x.perp(), Err(Error::StaleSpot));
    x.at.spot_age_ns += 1;
    x.perp().unwrap();
    if let State::Quote { ref mut ttl_ns, .. } = x.spot.state {
        *ttl_ns = 40_000_000;
    }
    assert_eq!(x.perp(), Err(Error::StaleSpot));
}
#[test]
fn align_recheck() {
    let mut x = sample(0);
    let ages = perp::Ages {
        funding_ns: 82_000_000,
        ..AGES
    };
    assert_eq!(
        x.at.perpetual(Some(x.spot), Some(x.ticker), ages, Some(x.fx), AGE),
        Err(Error::Perp(perp::Error::StaleFunding))
    );
    x.ticker.funding.effective_ns += 1;
    assert_eq!(x.perp(), Err(Error::Perp(perp::Error::Clock)));
    x.ticker = sample(0).ticker;
    x.ticker.mark_e8 = -1;
    assert_eq!(x.perp(), Err(Error::Perp(perp::Error::Decimal)));
}
#[test]
fn align_spans() {
    let mut x = sample(0);
    x.at.max_skew_ns = 58_000_000;
    x.perp().unwrap();
    x.at.max_skew_ns -= 1;
    assert_eq!(x.perp(), Err(Error::SourceSkew));
    x.fx.stamp.source_ns = x.ticker.source_ns;
    x.fx.stamp.received_ns = NOW - 60_000_000;
    assert_eq!(x.perp(), Err(Error::ReceiptSkew));
}
#[test]
fn align_clock() {
    let mut x = sample(0);
    x.fx.stamp.received_ns = NOW + 1;
    assert_eq!(x.perp(), Err(Error::Clock));
    x.fx = sample(0).fx;
    x.spot.exchange_ns = x.spot.receive_ns + 1;
    assert_eq!(x.perp(), Err(Error::Clock));
    x.quote.stamp.source_ns = 0;
    assert_eq!(
        x.at.monthly(Some(sample(0).spot), &mut strip(0), Some(x.quote), AGE),
        Err(Error::Clock)
    );
}
#[test]
fn align_roll() {
    let mut x = sample(0);
    let mut months = strip(0);
    let cut = months.history()[0].expiry_ns();
    let next = months.history()[1].id();
    months.advance(cut - 1).unwrap();
    months.bind(x.quote.id, ()).unwrap();
    x.at.now_ns = cut;
    x.spot.receive_ns = cut;
    x.spot.exchange_ns = cut;
    let s = Some(x.spot);
    let mut run = |q| x.at.monthly(s, &mut months, Some(q), AGE);
    assert_eq!(run(x.quote), Err(Error::Identity));
    x.quote.id = next;
    x.quote.stamp = Stamp {
        source_ns: cut - 1,
        received_ns: cut,
    };
    assert_eq!(run(x.quote), Err(Error::BeforeRoll));
    x.quote.stamp.source_ns = cut;
    assert_eq!(run(x.quote).unwrap().leg.quote.id, next);
    assert!(months.state().is_none());
    x.at.now_ns -= 1;
    assert_eq!(
        x.at.monthly(s, &mut months, None, AGE),
        Err(Error::Dated(dated::Error::Clock))
    );
    x.at.now_ns = months.history()[2].expiry_ns();
    assert_eq!(x.at.monthly(s, &mut months, None, AGE), Err(Error::Expired));
}
