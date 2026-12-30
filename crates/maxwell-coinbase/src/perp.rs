//! Deribit linear USDC perpetual tickers. All absolute times are UTC Unix ns.
use crate::wire::atoms;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Schema,
    Identity,
    Closed,
    Decimal,
    Clock,
    StaleMark,
    StaleIndex,
    StaleFunding,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Deribit ticker {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Perp {
    Btc,
    Eth,
    Sol,
}
impl Perp {
    pub const VENUE: &'static str = "DERIBIT";
    pub const QUOTE: &'static str = "USDC";
    pub const fn id(self) -> &'static str {
        match self {
            Self::Btc => "BTC_USDC-PERPETUAL",
            Self::Eth => "ETH_USDC-PERPETUAL",
            Self::Sol => "SOL_USDC-PERPETUAL",
        }
    }
}
impl std::str::FromStr for Perp {
    type Err = Error;
    fn from_str(id: &str) -> Result<Self, Error> {
        [Self::Btc, Self::Eth, Self::Sol]
            .into_iter()
            .find(|p| p.id() == id)
            .ok_or(Error::Identity)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Response<'a> {
    jsonrpc: &'a str,
    id: u64,
    testnet: bool,
    result: &'a RawValue,
    #[serde(rename = "usIn")]
    _start: Option<u64>,
    #[serde(rename = "usOut")]
    _end: Option<u64>,
    #[serde(rename = "usDiff")]
    _elapsed: Option<u64>,
}
#[derive(Deserialize)]
struct Ticker<'a> {
    instrument_name: &'a str,
    state: &'a str,
    timestamp: u64,
    mark_price: &'a RawValue,
    index_price: &'a RawValue,
    current_funding: &'a RawValue,
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}

// Raw JSON number tokens preserve exponents and avoid binary rounding.
fn exact(raw: &RawValue, dp: i32) -> Result<i64, Error> {
    let text = raw.get();
    if text.len() > 64 {
        return Err(Error::Decimal);
    }
    let (negative, s) = text.strip_prefix('-').map_or((false, text), |s| (true, s));
    let (m, e) = match s.split_once(['e', 'E']) {
        None => (s, 0),
        Some((m, e)) => (m, e.parse::<i8>().map_err(|_| Error::Decimal)?),
    };
    let scale = dp + i32::from(e);
    let mut n = atoms(m, scale.max(0) as usize).map_err(|_| Error::Decimal)?;
    if scale < 0 && n != 0 {
        let divisor = 10u64
            .checked_pow(scale.unsigned_abs())
            .ok_or(Error::Decimal)?;
        if !n.is_multiple_of(divisor) {
            return Err(Error::Decimal);
        }
        n /= divisor;
    }
    let value = i64::try_from(n).map_err(|_| Error::Decimal)?;
    Ok(if negative { -value } else { value })
}

/// Independent exclusive age limits from the shared venue timestamp.
#[derive(Debug, Copy, Clone)]
pub struct Ages {
    pub mark_ns: u64,
    pub index_ns: u64,
    pub funding_ns: u64,
}

/// Indicative current fraction on an eight-hour basis. No payment is inferred.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Funding {
    pub rate_e12: i64,
    pub effective_ns: u64,
}
impl Funding {
    pub const BASIS_NS: u64 = 28_800_000_000_000;
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Observation {
    pub instrument: Perp,
    pub source_ns: u64,
    pub received_ns: u64,
    pub mark_e8: i64,
    pub index_e8: i64,
    pub funding: Funding,
}
impl Observation {
    /// Recheck at the consumer's decision time, including transport delay.
    pub fn check(&self, now_ns: u64, limits: Ages) -> Result<(), Error> {
        if self.mark_e8 <= 0
            || self.index_e8 <= 0
            || self.funding.rate_e12.unsigned_abs() > 50_000_000_000
        {
            return Err(Error::Decimal);
        }
        if self.source_ns == 0
            || self.source_ns > self.received_ns
            || self.received_ns > now_ns
            || self.funding.effective_ns != self.source_ns
        {
            return Err(Error::Clock);
        }
        let age = now_ns - self.source_ns;
        if age >= limits.mark_ns {
            return Err(Error::StaleMark);
        }
        if age >= limits.index_ns {
            return Err(Error::StaleIndex);
        }
        if age >= limits.funding_ns {
            return Err(Error::StaleFunding);
        }
        Ok(())
    }
}

impl Perp {
    /// One public/ticker response with request ID 1. Never merge across replies.
    pub fn observe(
        self,
        raw: &[u8],
        received_ns: u64,
        now_ns: u64,
        limits: Ages,
    ) -> Result<Observation, Error> {
        if raw.len() > 65536 {
            return Err(Error::Capacity);
        }
        if !raw.trim_ascii_start().starts_with(b"{") {
            return Err(Error::Schema);
        }
        let r: Response = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
        if r.jsonrpc != "2.0" || r.testnet || r.id != 1 {
            return Err(Error::Schema);
        }
        let t: Ticker = serde_json::from_str(r.result.get()).map_err(|_| Error::Schema)?;
        if t.instrument_name != self.id() {
            return Err(Error::Identity);
        }
        if t.state != "open" {
            return Err(Error::Closed);
        }
        let source_ns = t.timestamp.checked_mul(1_000_000).ok_or(Error::Clock)?;
        let mark_e8 = exact(t.mark_price, 8)?;
        let index_e8 = exact(t.index_price, 8)?;
        let rate_e12 = exact(t.current_funding, 12)?;
        let o = Observation {
            instrument: self,
            source_ns,
            received_ns,
            mark_e8,
            index_e8,
            funding: Funding {
                rate_e12,
                effective_ns: source_ns,
            },
        };
        o.check(now_ns, limits)?;
        Ok(o)
    }
}
