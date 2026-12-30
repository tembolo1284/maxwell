//! Complete, ordered snapshots for one registered Deribit option family.
pub mod stream;
use crate::{
    options::{Contract, Family, Key, Registry, Right},
    wire,
};
use serde::Deserialize;
use serde_json::value::RawValue as Raw;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Session,
    Conflict,
    Capacity,
    Schema,
    Identity,
    Closed,
    Clock,
    Expired,
    Stale,
    Span,
    Number,
    Side,
    Crossed,
    Greeks,
    Duplicate,
    Incomplete,
}
#[derive(Clone, Copy)]
pub struct Frame<'a> {
    pub received_ns: u64,
    pub raw: &'a [u8],
}
#[derive(Clone, Copy)]
pub struct Limits {
    pub age_ns: u64,
    pub span_ns: u64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Side {
    pub price_e8: i64,
    pub amount_e8: i64,
    pub iv_pct_e8: Option<i64>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Greeks {
    pub delta_e8: i64,
    pub gamma_e8: i64,
    pub vega_e8: i64,
    pub theta_e8: i64,
    pub rho_e8: i64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Quote<'a, S = u64> {
    pub contract: &'a Contract<'a>,
    pub source_ns: u64,
    pub sent_ns: S,
    pub received_ns: u64,
    pub bid: Option<Side>,
    pub ask: Option<Side>,
    pub mark_e8: i64,
    pub mark_iv_pct_e8: i64,
    pub index_e8: i64,
    pub underlying_e8: i64,
    pub open_interest_e8: i64,
    pub volume_24h_e8: i64,
    pub greeks: Greeks,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rpc<'a> {
    jsonrpc: &'a str,
    id: u64,
    testnet: bool,
    #[serde(rename = "usOut")]
    sent_us: u64,
    #[serde(rename = "usIn")]
    _start: Option<u64>,
    #[serde(rename = "usDiff")]
    _duration: Option<u64>,
    #[serde(borrow)]
    result: Ticker<'a>,
}
#[derive(Deserialize)]
struct Ticker<'a> {
    instrument_name: &'a str,
    state: &'a str,
    timestamp: u64,
    underlying_index: &'a str,
    best_bid_price: &'a Raw,
    best_ask_price: &'a Raw,
    best_bid_amount: &'a Raw,
    best_ask_amount: &'a Raw,
    bid_iv: &'a Raw,
    ask_iv: &'a Raw,
    mark_iv: &'a Raw,
    mark_price: &'a Raw,
    index_price: &'a Raw,
    underlying_price: &'a Raw,
    open_interest: &'a Raw,
    #[serde(borrow)]
    stats: Stats<'a>,
    #[serde(borrow)]
    greeks: Risk<'a>,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}
#[derive(Deserialize)]
struct Stats<'a> {
    #[serde(borrow)]
    volume: &'a Raw,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}
#[derive(Deserialize)]
struct Risk<'a> {
    #[serde(borrow)]
    delta: &'a Raw,
    gamma: &'a Raw,
    vega: &'a Raw,
    theta: &'a Raw,
    rho: &'a Raw,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}

fn exact(r: &Raw) -> Result<i64, Error> {
    wire::exact(r, 8).map_err(|_| Error::Number)
}
fn nonnegative(r: &Raw) -> Result<i64, Error> {
    let x = exact(r)?;
    if x < 0 { Err(Error::Number) } else { Ok(x) }
}
fn positive(r: &Raw) -> Result<i64, Error> {
    let x = exact(r)?;
    if x <= 0 { Err(Error::Number) } else { Ok(x) }
}
fn side(c: &Contract<'_>, p: &Raw, q: &Raw, iv: &Raw) -> Result<Option<Side>, Error> {
    let amount_e8 = nonnegative(q)?;
    let iv_pct_e8 = if iv.get() == "null" {
        None
    } else {
        Some(nonnegative(iv)?)
    };
    let price_e8 = if p.get() == "null" {
        0
    } else {
        nonnegative(p)?
    };
    if price_e8 == 0 {
        if amount_e8 != 0 || iv_pct_e8.unwrap_or_default() != 0 {
            return Err(Error::Side);
        }
        return Ok(None);
    }
    if price_e8 % c.premium_tick_e8(price_e8) != 0
        || amount_e8 == 0
        || amount_e8 % c.min_amount_e8 != 0
    {
        return Err(Error::Side);
    }
    Ok(Some(Side {
        price_e8,
        amount_e8,
        iv_pct_e8,
    }))
}

fn decode<'a>(
    book: &'a Registry<'a>,
    family: Family,
    frame: Frame<'_>,
) -> Result<Quote<'a>, Error> {
    if frame.raw.len() > 65536 {
        return Err(Error::Capacity);
    }
    if !frame.raw.trim_ascii_start().starts_with(b"{") {
        return Err(Error::Schema);
    }
    let rpc: Rpc = serde_json::from_slice(frame.raw).map_err(|_| Error::Schema)?;
    if rpc.jsonrpc != "2.0" || rpc.testnet {
        return Err(Error::Schema);
    }
    let t = rpc.result;
    if t.state != "open" {
        return Err(Error::Closed);
    }
    let received_ns = frame.received_ns;
    let source_ns = t.timestamp.checked_mul(1_000_000).ok_or(Error::Clock)?;
    let sent_ns = rpc.sent_us.checked_mul(1000).ok_or(Error::Clock)?;
    if source_ns == 0 || source_ns > sent_ns || sent_ns > received_ns {
        return Err(Error::Clock);
    }
    // Request ID is the registered instrument ID in this capture profile.
    let c = book
        .at(t.instrument_name, rpc.id, source_ns)
        .map_err(|e| match e {
            crate::options::Error::Clock => Error::Clock,
            crate::options::Error::Expiry => Error::Expired,
            _ => Error::Identity,
        })?;
    if c.key.family != family {
        return Err(Error::Identity);
    }
    values(t, c, source_ns, sent_ns, received_ns)
}

fn values<'a, S>(
    t: Ticker<'_>,
    c: &'a Contract<'a>,
    source_ns: u64,
    sent_ns: S,
    received_ns: u64,
) -> Result<Quote<'a, S>, Error> {
    let series = c.name.rsplitn(3, '-').nth(2).ok_or(Error::Identity)?;
    if t.underlying_index != series {
        return Err(Error::Identity);
    }
    let bid = side(c, t.best_bid_price, t.best_bid_amount, t.bid_iv)?;
    let ask = side(c, t.best_ask_price, t.best_ask_amount, t.ask_iv)?;
    if matches!((&bid,&ask),(Some(b),Some(a)) if b.price_e8>=a.price_e8) {
        return Err(Error::Crossed);
    }
    let g = t.greeks;
    let delta_e8 = exact(g.delta)?;
    let range = match c.key.right {
        Right::Call => 0..=100_000_000,
        Right::Put => -100_000_000..=0,
    };
    if !range.contains(&delta_e8) {
        return Err(Error::Greeks);
    }
    let greeks = Greeks {
        delta_e8,
        gamma_e8: nonnegative(g.gamma)?,
        vega_e8: nonnegative(g.vega)?,
        theta_e8: exact(g.theta)?,
        rho_e8: exact(g.rho)?,
    };
    Ok(Quote {
        contract: c,
        source_ns,
        sent_ns,
        received_ns,
        bid,
        ask,
        greeks,
        mark_e8: nonnegative(t.mark_price)?,
        mark_iv_pct_e8: nonnegative(t.mark_iv)?,
        index_e8: positive(t.index_price)?,
        underlying_e8: positive(t.underlying_price)?,
        open_interest_e8: nonnegative(t.open_interest)?,
        volume_24h_e8: nonnegative(t.stats.volume)?,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct Chain<'a> {
    rows: BTreeMap<Key, Quote<'a>>,
    as_of_ns: u64,
    oldest: u64,
    span: u64,
    expiry: u64,
}
impl<'a> Chain<'a> {
    /// Exactly one ticker per registered member of the requested family.
    pub fn build(
        book: &'a Registry<'a>,
        family: Family,
        frames: &[Frame<'_>],
        as_of_ns: u64,
        limits: Limits,
    ) -> Result<Self, Error> {
        if frames.len() > 4096 {
            return Err(Error::Capacity);
        }
        if frames.is_empty()
            || frames.len() != book.history().filter(|c| c.key.family == family).count()
        {
            return Err(Error::Incomplete);
        }
        let mut rows = BTreeMap::new();
        let (mut first, mut last, mut start, mut end, mut expiry) =
            (u64::MAX, 0, u64::MAX, 0, u64::MAX);
        for &frame in frames {
            let q = decode(book, family, frame)?;
            if q.received_ns > as_of_ns {
                return Err(Error::Clock);
            }
            first = first.min(q.source_ns);
            last = last.max(q.source_ns);
            start = start.min(q.received_ns);
            end = end.max(q.received_ns);
            expiry = expiry.min(q.contract.key.expiry_ns);
            if rows.insert(q.contract.key, q).is_some() {
                return Err(Error::Duplicate);
            }
        }
        let chain = Self {
            rows,
            as_of_ns,
            oldest: first,
            span: (last - first).max(end - start),
            expiry,
        };
        chain.check(as_of_ns, limits)?;
        Ok(chain)
    }
    pub fn check(&self, now_ns: u64, limits: Limits) -> Result<(), Error> {
        if now_ns < self.as_of_ns {
            return Err(Error::Clock);
        }
        if now_ns >= self.expiry {
            return Err(Error::Expired);
        }
        if now_ns - self.oldest >= limits.age_ns {
            return Err(Error::Stale);
        }
        if self.span >= limits.span_ns {
            return Err(Error::Span);
        }
        Ok(())
    }
    pub fn as_of_ns(&self) -> u64 {
        self.as_of_ns
    }
    pub fn span_ns(&self) -> u64 {
        self.span
    }
    pub fn history(&self) -> impl ExactSizeIterator<Item = &Quote<'a>> {
        self.rows.values()
    }
    pub fn get(&self, key: &Key) -> Option<&Quote<'a>> {
        self.rows.get(key)
    }
}
