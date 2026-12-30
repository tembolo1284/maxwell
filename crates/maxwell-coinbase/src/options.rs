//! Bounded, immutable Deribit option metadata snapshots.
use crate::wire;
use chrono::{DateTime, Datelike};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

pub const MAX_BYTES: usize = 4 * 1024 * 1024;
const E8: i64 = 100_000_000;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Schema,
    Identity,
    Inactive,
    Clock,
    Expiry,
    Decimal,
    Terms,
    Duplicate,
    Empty,
    Unknown,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Deribit options {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Family {
    BtcUsdc,
    EthUsdc,
    SolUsdc,
    BtcInverse,
    EthInverse,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Right {
    Call,
    Put,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub family: Family,
    pub expiry_ns: u64,
    pub strike_e8: i64,
    pub right: Right,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Contract<'a> {
    pub sent_ns: u64,
    pub received_ns: u64,
    pub key: Key,
    pub id: u64,
    pub name: &'a str,
    pub base: &'a str,
    pub index: &'a str,
    pub strike_currency: &'a str,
    pub premium_currency: &'a str,
    pub settlement: &'a str,
    pub multiplier_e8: i64,
    pub min_amount_e8: i64,
    pub tick_e8: i64,
    /// (exclusive premium threshold, next tick), in premium currency.
    pub step_e8: Option<(i64, i64)>,
}
impl Contract<'_> {
    pub const VENUE: &'static str = "DERIBIT";
    pub fn premium_tick_e8(&self, price: i64) -> i64 {
        match self.step_e8 {
            Some((above, tick)) if price > above => tick,
            _ => self.tick_e8,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply<'a> {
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
    result: Vec<Row<'a>>,
}
#[derive(Deserialize)]
struct Row<'a> {
    instrument_name: &'a str,
    instrument_id: u64,
    kind: &'a str,
    underlying_type: &'a str,
    instrument_type: &'a str,
    option_type: &'a str,
    price_index: &'a str,
    base_currency: &'a str,
    quote_currency: &'a str,
    counter_currency: &'a str,
    settlement_currency: &'a str,
    state: &'a str,
    is_active: bool,
    creation_timestamp: u64,
    expiration_timestamp: u64,
    strike: &'a RawValue,
    contract_size: &'a RawValue,
    min_trade_amount: &'a RawValue,
    tick_size: &'a RawValue,
    #[serde(borrow)]
    tick_size_steps: Vec<Step<'a>>,
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}
#[derive(Deserialize)]
struct Step<'a> {
    #[serde(borrow)]
    above_price: &'a RawValue,
    tick_size: &'a RawValue,
    #[serde(flatten)]
    _other: serde::de::IgnoredAny,
}
fn value(v: &RawValue) -> Result<i64, Error> {
    wire::exact(v, 8)
        .ok()
        .filter(|x| *x > 0)
        .ok_or(Error::Decimal)
}
fn ns(ms: u64) -> Result<u64, Error> {
    ms.checked_mul(1_000_000)
        .filter(|v| *v != 0)
        .ok_or(Error::Clock)
}

impl<'a> Row<'a> {
    fn contract(self, sent: u64, received: u64) -> Result<Contract<'a>, Error> {
        use Family::*;
        let base = self.base_currency;
        let (family, prefix, index, mult, min, tick, step) = match (base, self.instrument_type) {
            ("BTC", "linear") => (
                BtcUsdc,
                "BTC_USDC",
                "btc_usdc",
                E8,
                E8 / 100,
                5 * E8,
                Some((3000 * E8, 20 * E8)),
            ),
            ("ETH", "linear") => (
                EthUsdc,
                "ETH_USDC",
                "eth_usdc",
                E8,
                E8 / 10,
                E8 / 5,
                Some((50 * E8, E8)),
            ),
            ("SOL", "linear") => (
                SolUsdc,
                "SOL_USDC",
                "sol_usdc",
                10 * E8,
                10 * E8,
                E8 / 100,
                None,
            ),
            ("BTC", "reversed") => (
                BtcInverse,
                "BTC",
                "btc_usd",
                E8,
                E8 / 10,
                10_000,
                Some((500_000, 50_000)),
            ),
            ("ETH", "reversed") => (
                EthInverse,
                "ETH",
                "eth_usd",
                E8,
                E8,
                10_000,
                Some((500_000, 50_000)),
            ),
            _ => return Err(Error::Identity),
        };
        let (strike_currency, premium_currency) = if self.instrument_type == "linear" {
            ("USDC", "USDC")
        } else {
            ("USD", base)
        };
        if self.instrument_id == 0
            || self.price_index != index
            || self.quote_currency != premium_currency
            || self.settlement_currency != premium_currency
            || self.counter_currency != strike_currency
        {
            return Err(Error::Identity);
        }
        if self.state != "open" || !self.is_active {
            return Err(Error::Inactive);
        }
        let expiry_ns = ns(self.expiration_timestamp)?;
        if ns(self.creation_timestamp)? > sent {
            return Err(Error::Clock);
        }
        if received >= expiry_ns || self.expiration_timestamp % 86_400_000 != 28_800_000 {
            return Err(Error::Expiry);
        }
        let dt = DateTime::from_timestamp_millis(self.expiration_timestamp as i64)
            .ok_or(Error::Expiry)?;
        if !(2000..2100).contains(&dt.year()) {
            return Err(Error::Expiry);
        }
        let month = [
            "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
        ][dt.month0() as usize];
        let (right, suffix) = match self.option_type {
            "call" => (Right::Call, "C"),
            "put" => (Right::Put, "P"),
            _ => return Err(Error::Identity),
        };
        let strike_e8 = value(self.strike)?;
        let mut k = (strike_e8 / E8).to_string();
        if strike_e8 % E8 != 0 {
            k.push('d');
            k.push_str(format!("{:08}", strike_e8 % E8).trim_end_matches('0'));
        }
        let name = self.instrument_name;
        if name
            != format!(
                "{prefix}-{}{month}{:02}-{k}-{suffix}",
                dt.day(),
                dt.year() % 100
            )
        {
            return Err(Error::Identity);
        }
        let steps = match self.tick_size_steps.as_slice() {
            [] => None,
            [s] => Some((value(s.above_price)?, value(s.tick_size)?)),
            _ => return Err(Error::Terms),
        };
        if (
            value(self.contract_size)?,
            value(self.min_trade_amount)?,
            value(self.tick_size)?,
            steps,
        ) != (mult, min, tick, step)
        {
            return Err(Error::Terms);
        }
        Ok(Contract {
            sent_ns: sent,
            received_ns: received,
            key: Key {
                family,
                expiry_ns,
                strike_e8,
                right,
            },
            id: self.instrument_id,
            name,
            base,
            index,
            strike_currency,
            premium_currency,
            settlement: self.settlement_currency,
            multiplier_e8: mult,
            min_amount_e8: min,
            tick_e8: tick,
            step_e8: step,
        })
    }
}

#[derive(Debug)]
pub struct Registry<'a> {
    received: u64,
    contracts: BTreeMap<Key, Contract<'a>>,
    ids: BTreeMap<u64, Key>,
    names: BTreeMap<&'a str, Key>,
    skipped: usize,
}
impl<'a> Registry<'a> {
    /// Load one to three public/get_instruments replies. Delivery time is for the entire set.
    pub fn load(received: u64, replies: &[&'a [u8]]) -> Result<Self, Error> {
        if replies.is_empty() || replies.len() > 3 {
            return Err(Error::Capacity);
        }
        let mut out = Self {
            received,
            contracts: BTreeMap::new(),
            ids: BTreeMap::new(),
            names: BTreeMap::new(),
            skipped: 0,
        };
        for raw in replies {
            if raw.len() > MAX_BYTES {
                return Err(Error::Capacity);
            }
            if !raw.trim_ascii_start().starts_with(b"{") {
                return Err(Error::Schema);
            }
            let r: Reply = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
            if r.jsonrpc != "2.0" || r.id != 1 || r.testnet {
                return Err(Error::Schema);
            }
            let sent = r
                .sent_us
                .checked_mul(1000)
                .filter(|v| *v > 0 && *v <= received)
                .ok_or(Error::Clock)?;
            if r.result.is_empty() {
                return Err(Error::Empty);
            }
            if r.result.len() > 4096 {
                return Err(Error::Capacity);
            }
            for row in r.result {
                if row.kind != "option" || row.underlying_type != "crypto" {
                    return Err(Error::Identity);
                }
                if matches!(row.base_currency, "AVAX" | "HYPE" | "TRX" | "XRP")
                    && row
                        .instrument_name
                        .strip_prefix(row.base_currency)
                        .is_some_and(|s| s.starts_with("_USDC-"))
                {
                    out.skipped += 1;
                    continue;
                }
                let c = row.contract(sent, received)?;
                if out.contracts.len() >= 4096 {
                    return Err(Error::Capacity);
                }
                if out.names.insert(c.name, c.key).is_some()
                    || out.ids.insert(c.id, c.key).is_some()
                    || out.contracts.insert(c.key, c).is_some()
                {
                    return Err(Error::Duplicate);
                }
            }
        }
        if out.contracts.is_empty() {
            return Err(Error::Empty);
        }
        Ok(out)
    }
    pub fn skipped(&self) -> usize {
        self.skipped
    }
    /// Historical view, ordered by family, expiry, strike and right.
    pub fn history(&self) -> impl ExactSizeIterator<Item = &Contract<'a>> {
        self.contracts.values()
    }
    pub fn at(&self, name: &str, id: u64, now: u64) -> Result<&Contract<'a>, Error> {
        if now < self.received {
            return Err(Error::Clock);
        }
        let k = self.names.get(name).ok_or(Error::Unknown)?;
        if self.ids.get(&id) != Some(k) {
            return Err(Error::Identity);
        }
        if now >= k.expiry_ns {
            return Err(Error::Expiry);
        }
        Ok(&self.contracts[k])
    }
}
