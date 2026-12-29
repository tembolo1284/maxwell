//! Read-only CDE monthly futures. Every time is UTC Unix nanoseconds.
use crate::wire::{atoms, time};
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Schema,
    Identity,
    Expiry,
    Grid,
    Duplicate,
    Mixed,
    Clock,
    Overflow,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CDE monthly metadata {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Deserialize)]
struct Row<'a> {
    product_id: &'a str,
    product_type: &'a str,
    product_venue: &'a str,
    alias: &'a str,
    #[serde(rename = "alias_to")]
    _aliases: [(); 0],
    base_currency_id: &'a str,
    quote_currency_id: &'a str,
    price_increment: &'a str,
    base_increment: &'a str,
    #[serde(borrow)]
    future_product_details: Future<'a>,
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}
#[derive(Deserialize)]
struct Future<'a> {
    venue: &'a str,
    non_crypto: bool,
    contract_code: &'a str,
    contract_root_unit: &'a str,
    contract_size: &'a str,
    contract_expiry_type: &'a str,
    contract_expiry: &'a str,
    contract_expiry_name: &'a str,
    funding_rate: &'a str,
    #[serde(rename = "funding_interval")]
    _interval: (),
    #[serde(rename = "funding_time")]
    _time: (),
    #[serde(borrow)]
    perpetual_details: Funding<'a>,
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}
#[derive(Deserialize)]
struct Funding<'a> {
    funding_rate: &'a str,
    #[serde(rename = "funding_time")]
    _time: (),
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}

/// Price is USD per underlying unit. Quantities count whole contracts.
#[derive(Debug, PartialEq, Eq)]
pub struct Contract<'a> {
    id: &'a str,
    underlying: &'a str,
    expiry_ns: u64,
    multiplier_e8: u64,
    tick_e8: u64,
}
impl<'a> Contract<'a> {
    pub const VENUE: &'static str = "CDE";
    pub const QUOTE: &'static str = "USD";
    pub const SETTLEMENT_CURRENCY: &'static str = "USD";
    pub const SETTLEMENT: &'static str = "cash_final_index";
    pub const STEP_CONTRACTS: u64 = 1;

    pub fn id(&self) -> &'a str {
        self.id
    }
    pub fn underlying(&self) -> &'a str {
        self.underlying
    }
    pub fn expiry_ns(&self) -> u64 {
        self.expiry_ns
    }
    pub fn multiplier_e8(&self) -> u64 {
        self.multiplier_e8
    }
    pub fn tick_e8(&self) -> u64 {
        self.tick_e8
    }

    pub fn parse(raw: &'a [u8]) -> Result<Self, Error> {
        if raw.len() > 65536 {
            return Err(Error::Capacity);
        }
        let p: Row<'_> = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
        let d = p.future_product_details;
        if d.non_crypto
            || !p.base_currency_id.is_empty()
            || p.product_type != "FUTURE"
            || p.product_venue != "FCM"
            || d.venue != "cde"
            || p.quote_currency_id != Self::QUOTE
            || !p.alias.is_empty()
            || d.contract_expiry_type != "EXPIRING"
            || !d.funding_rate.is_empty()
            || !d.perpetual_details.funding_rate.is_empty()
        {
            return Err(Error::Identity);
        }
        let (multiplier_e8, tick_e8) = match (d.contract_code, d.contract_root_unit) {
            ("BIT", "BTC") => (1_000_000, 500_000_000),
            ("ET", "ETH") => (10_000_000, 50_000_000),
            ("SOL", "SOL") => (500_000_000, 1_000_000),
            _ => return Err(Error::Identity),
        };
        let expiry = match p.product_id.strip_prefix(d.contract_code) {
            Some("-29JAN27-CDE") => "2027-01-29T16:00:00Z",
            Some("-26FEB27-CDE") => "2027-02-26T16:00:00Z",
            Some("-25MAR27-CDE") => "2027-03-25T16:00:00Z",
            _ => return Err(Error::Identity),
        };
        if d.contract_expiry != expiry || d.contract_expiry_name != &expiry[..7] {
            return Err(Error::Expiry);
        }
        if atoms(d.contract_size, 8) != Ok(multiplier_e8)
            || atoms(p.price_increment, 8) != Ok(tick_e8)
            || atoms(p.base_increment, 0) != Ok(Self::STEP_CONTRACTS)
        {
            return Err(Error::Grid);
        }
        Ok(Self {
            id: p.product_id,
            underlying: d.contract_root_unit,
            expiry_ns: time(expiry).map_err(|_| Error::Expiry)?.raw(),
            multiplier_e8,
            tick_e8,
        })
    }
    pub fn underlying_e8(&self, contracts: u64) -> Result<u64, Error> {
        contracts
            .checked_mul(self.multiplier_e8)
            .ok_or(Error::Overflow)
    }
}

/// Three observed months for one root. T owns all transient book and sequence state.
pub struct Strip<'a, T> {
    rows: [Contract<'a>; 3],
    last_ns: u64,
    active: Option<usize>,
    state: Option<T>,
}
impl<'a, T> Strip<'a, T> {
    pub fn new(observed_ns: u64, rows: [&'a [u8]; 3]) -> Result<Self, Error> {
        if observed_ns == 0 {
            return Err(Error::Clock);
        }
        let [a, b, c] = rows.map(Contract::parse);
        let mut rows = [a?, b?, c?];
        rows.sort_unstable_by_key(|c| c.expiry_ns);
        for pair in rows.windows(2) {
            if pair[0].underlying != pair[1].underlying {
                return Err(Error::Mixed);
            }
            if pair[0].id == pair[1].id {
                return Err(Error::Duplicate);
            }
        }
        Ok(Self {
            rows,
            last_ns: observed_ns,
            active: None,
            state: None,
        })
    }
    pub fn history(&self) -> &[Contract<'a>; 3] {
        &self.rows
    }

    /// Discard state on a clock regression, expiry, skipped month or exhaustion.
    pub fn advance(&mut self, at_ns: u64) -> Result<Option<&Contract<'a>>, Error> {
        if at_ns < self.last_ns {
            self.state = None;
            self.active = None;
            return Err(Error::Clock);
        }
        self.last_ns = at_ns;
        let next = self.rows.iter().position(|c| at_ns < c.expiry_ns);
        if next != self.active {
            self.state = None;
            self.active = next;
        }
        Ok(next.map(|i| &self.rows[i]))
    }
    pub fn state(&self) -> Option<&T> {
        self.state.as_ref()
    }
    pub fn bind(&mut self, id: &str, state: T) -> Result<(), Error> {
        if self.active.is_none_or(|i| self.rows[i].id != id) {
            return Err(Error::Identity);
        }
        self.state = Some(state);
        Ok(())
    }
}
