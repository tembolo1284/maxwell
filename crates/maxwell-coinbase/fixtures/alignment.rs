//! Public metadata and tickers with synthetic books, FX and replay clocks.
use maxwell_coinbase::{
    Product,
    align::*,
    dated::Strip,
    perp::{Ages, Observation, Perp},
    watch::{Kind, Spot, State},
};
use maxwell_core::{FeedId, Price, Quantity, SessionId, StreamId};
pub const NOW: u64 = 1_798_574_447_000_000_000;
pub const AGE: u64 = 250_000_000;
pub const AGES: Ages = Ages {
    mark_ns: AGE,
    index_ns: AGE,
    funding_ns: AGE,
};
pub fn strip(i: usize) -> Strip<'static, ()> {
    let mut rows = include_str!("../tests/data/cde.jsonl").lines().skip(i * 3);
    Strip::new(
        NOW - AGE,
        std::array::from_fn(|_| rows.next().unwrap().as_bytes()),
    )
    .unwrap()
}
pub struct Sample {
    pub at: AsOf,
    pub spot: Spot,
    pub quote: FutureQuote<'static>,
    pub ticker: Observation,
    pub fx: Fx<'static>,
}
impl Sample {
    pub fn perp(&self) -> Result<Pair<Converted<'static>>, Error> {
        self.at
            .perpetual(Some(self.spot), Some(self.ticker), AGES, Some(self.fx), AGE)
    }
}
pub fn sample(i: usize) -> Sample {
    let product = Product::ALL[i];
    let session = SessionId::new(7);
    let at = AsOf {
        product,
        session,
        now_ns: NOW,
        spot_age_ns: AGE,
        max_skew_ns: 100_000_000,
    };
    let bid = [47835, 1530, 59][i] * 100_000_000i64;
    let side = |p| (Price::new(p), Quantity::new(10));
    let spot = Spot {
        product,
        feed: FeedId::new(StreamId::new(product.monitor_stream()), session),
        sequence: 5,
        receive_ns: NOW - 40_000_000,
        exchange_ns: NOW - 100_000_000,
        kind: Kind::Update,
        state: State::Quote {
            bid: side(bid),
            ask: side(bid + 1_000_000),
            book_age_ns: 0,
            ttl_ns: AGE,
        },
    };
    let months = strip(i);
    let c = &months.history()[0];
    let bid_e8 = bid as u64 + c.tick_e8();
    let quote = FutureQuote {
        id: c.id(),
        bid_e8,
        ask_e8: bid_e8 + c.tick_e8(),
        stamp: Stamp {
            source_ns: NOW - 65_000_000,
            received_ns: NOW - 35_000_000,
        },
    };
    let wire = include_str!("../tests/data/perp.jsonl")
        .lines()
        .nth(i)
        .unwrap();
    let ticker = [Perp::Btc, Perp::Eth, Perp::Sol][i]
        .observe(wire.as_bytes(), NOW, NOW, AGES)
        .unwrap();
    let fx = Fx {
        pair: "USDC-USD",
        stamp: Stamp {
            source_ns: NOW - 140_000_000,
            received_ns: NOW - 10_000_000,
        },
        usd_per_usdc_e8: 99_990_001,
    };
    Sample {
        at,
        spot,
        quote,
        ticker,
        fx,
    }
}
