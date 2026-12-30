//! As-of joins for research. All timestamps are UTC Unix nanoseconds.
use crate::{
    Product,
    dated::{self, Strip},
    perp::{self, Perp},
    watch::{Kind, Spot, State},
};
use maxwell_core::SessionId;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    MissingSpot,
    MissingFuture,
    MissingPerp,
    MissingFx,
    Identity,
    Book,
    Grid,
    Clock,
    StaleSpot,
    StaleFuture,
    StaleFx,
    SourceSkew,
    ReceiptSkew,
    Expired,
    BeforeRoll,
    Dated(dated::Error),
    Perp(perp::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Alignment {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub source_ns: u64,
    pub received_ns: u64,
}
impl Stamp {
    fn age(self, now: u64) -> Result<u64, Error> {
        if self.source_ns == 0 || self.source_ns > self.received_ns || self.received_ns > now {
            return Err(Error::Clock);
        }
        Ok(now - self.source_ns)
    }
}

/// USD per unit of the underlying. Both prices must be on the CDE grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FutureQuote<'a> {
    pub id: &'a str,
    pub stamp: Stamp,
    pub bid_e8: u64,
    pub ask_e8: u64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Front<'a> {
    pub quote: FutureQuote<'a>,
    pub expiry_ns: u64,
    pub multiplier_e8: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fx<'a> {
    pub pair: &'a str,
    pub stamp: Stamp,
    pub usd_per_usdc_e8: u64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Converted<'a> {
    pub ticker: perp::Observation,
    pub fx: Fx<'a>,
    pub mark_usd_e16: u128,
    pub index_usd_e16: u128,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Pair<T> {
    pub as_of_ns: u64,
    pub spot: Spot,
    pub leg: T,
    pub source_span_ns: u64,
    pub receipt_span_ns: u64,
}

/// Ages and spot TTL are exclusive. Maximum skew is inclusive.
#[derive(Debug, Clone, Copy)]
pub struct AsOf {
    pub product: Product,
    pub session: SessionId,
    pub now_ns: u64,
    pub spot_age_ns: u64,
    pub max_skew_ns: u64,
}
impl AsOf {
    fn join<T>(self, spot: Option<Spot>, leg: T, others: &[Stamp]) -> Result<Pair<T>, Error> {
        let s = spot.ok_or(Error::MissingSpot)?;
        if s.product != self.product
            || s.feed.stream_id.raw() != self.product.monitor_stream()
            || s.feed.session_id != self.session
            || self.session.raw() == 0
        {
            return Err(Error::Identity);
        }
        let State::Quote {
            bid,
            ask,
            ttl_ns,
            book_age_ns: 0,
        } = s.state
        else {
            return Err(Error::Book);
        };
        if s.kind != Kind::Update
            || bid.0.raw() <= 0
            || bid.0.raw() >= ask.0.raw()
            || bid.1.raw() == 0
            || ask.1.raw() == 0
        {
            return Err(Error::Book);
        }
        let tick = self.product.increments().price_e8;
        if ![bid, ask]
            .iter()
            .all(|l| (l.0.raw() as u64).is_multiple_of(tick))
        {
            return Err(Error::Grid);
        }
        let time = Stamp {
            source_ns: s.exchange_ns,
            received_ns: s.receive_ns,
        };
        if time.age(self.now_ns)? >= self.spot_age_ns || self.now_ns - s.receive_ns >= ttl_ns {
            return Err(Error::StaleSpot);
        }
        let span = |key: fn(Stamp) -> u64| {
            let mut lo = key(time);
            let mut hi = lo;
            for &t in others {
                lo = lo.min(key(t));
                hi = hi.max(key(t));
            }
            hi - lo
        };
        let source_span_ns = span(|t| t.source_ns);
        let receipt_span_ns = span(|t| t.received_ns);
        if source_span_ns > self.max_skew_ns {
            return Err(Error::SourceSkew);
        }
        if receipt_span_ns > self.max_skew_ns {
            return Err(Error::ReceiptSkew);
        }
        Ok(Pair {
            as_of_ns: self.now_ns,
            spot: s,
            leg,
            source_span_ns,
            receipt_span_ns,
        })
    }

    /// Advance even if a quote is missing so expiration still retires state.
    pub fn monthly<'a, T>(
        self,
        spot: Option<Spot>,
        strip: &mut Strip<'_, T>,
        quote: Option<FutureQuote<'a>>,
        age_ns: u64,
    ) -> Result<Pair<Front<'a>>, Error> {
        let c = strip
            .advance(self.now_ns)
            .map_err(Error::Dated)?
            .ok_or(Error::Expired)?;
        let q = quote.ok_or(Error::MissingFuture)?;
        if self.product.id().strip_suffix("-USD") != Some(c.underlying()) || q.id != c.id() {
            return Err(Error::Identity);
        }
        if q.bid_e8 == 0
            || q.bid_e8 >= q.ask_e8
            || !q.bid_e8.is_multiple_of(c.tick_e8())
            || !q.ask_e8.is_multiple_of(c.tick_e8())
        {
            return Err(Error::Grid);
        }
        if q.stamp.age(self.now_ns)? >= age_ns {
            return Err(Error::StaleFuture);
        }
        let front = Front {
            quote: q,
            expiry_ns: c.expiry_ns(),
            multiplier_e8: c.multiplier_e8(),
        };
        if strip
            .history()
            .iter()
            .any(|r| q.stamp.source_ns < r.expiry_ns() && r.expiry_ns() <= self.now_ns)
        {
            return Err(Error::BeforeRoll);
        }
        self.join(spot, front, &[q.stamp])
    }

    /// FX is a timestamped reference rate. Keep the unrounded USD products.
    pub fn perpetual<'a>(
        self,
        spot: Option<Spot>,
        ticker: Option<perp::Observation>,
        ages: perp::Ages,
        fx: Option<Fx<'a>>,
        fx_age_ns: u64,
    ) -> Result<Pair<Converted<'a>>, Error> {
        let t = ticker.ok_or(Error::MissingPerp)?;
        let fx = fx.ok_or(Error::MissingFx)?;
        let expected = match self.product {
            Product::BtcUsd => Perp::Btc,
            Product::EthUsd => Perp::Eth,
            Product::SolUsd => Perp::Sol,
        };
        if t.instrument != expected || fx.pair != "USDC-USD" {
            return Err(Error::Identity);
        }
        t.check(self.now_ns, ages).map_err(Error::Perp)?;
        if fx.usd_per_usdc_e8 == 0 {
            return Err(Error::Grid);
        }
        if fx.stamp.age(self.now_ns)? >= fx_age_ns {
            return Err(Error::StaleFx);
        }
        let time = Stamp {
            source_ns: t.source_ns,
            received_ns: t.received_ns,
        };
        let rate = u128::from(fx.usd_per_usdc_e8);
        let leg = Converted {
            ticker: t,
            fx,
            mark_usd_e16: t.mark_e8 as u128 * rate,
            index_usd_e16: t.index_e8 as u128 * rate,
        };
        self.join(spot, leg, &[time, fx.stamp])
    }
}
