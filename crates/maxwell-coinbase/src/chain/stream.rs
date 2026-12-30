//! Single-owner 100 ms full ticker replacements. WebSocket has no usOut per quote.
use super::{Contract, Deserialize, Error, Frame, Quote, Raw, Ticker, values};
use std::collections::BTreeMap;

pub const MAX_FRAME: usize = 65536;
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Ready,
    Update(u64),
    Repeat(u64),
    Late(u64),
    Invalid(u64, Error),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ack<'a> {
    jsonrpc: &'a str,
    id: u64,
    testnet: bool,
    #[serde(rename = "usOut")]
    sent: u64,
    #[serde(rename = "usIn")]
    _start: Option<u64>,
    #[serde(rename = "usDiff")]
    _elapsed: Option<u64>,
    #[serde(borrow)]
    result: Vec<&'a str>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Notice<'a> {
    jsonrpc: &'a str,
    method: &'a str,
    params: &'a Raw,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params<'a> {
    channel: &'a str,
    data: &'a Raw,
}
fn object<'a, T: Deserialize<'a>>(raw: &'a [u8]) -> Result<T, Error> {
    if !raw.trim_ascii_start().starts_with(b"{") {
        return Err(Error::Schema);
    }
    serde_json::from_slice(raw).map_err(|_| Error::Schema)
}
struct Slot<'a> {
    c: &'a Contract<'a>,
    last: u64,
    q: Option<Quote<'a, ()>>,
}
impl Slot<'_> {
    fn put(&mut self, raw: &Raw, now: u64, age: u64) -> Result<Event, Error> {
        let c = self.c;
        let t: Ticker = object(raw.get().as_bytes())?;
        if t.instrument_name != c.name {
            return Err(Error::Identity);
        }
        let ts = t.timestamp.checked_mul(1_000_000).ok_or(Error::Clock)?;
        if ts < c.received_ns || ts > now {
            return Err(Error::Clock);
        }
        if ts < self.last {
            return Ok(Event::Late(c.id));
        }
        let same = ts == self.last;
        self.last = ts;
        if t.state != "open" {
            return Err(Error::Closed);
        }
        if now >= c.key.expiry_ns {
            return Err(Error::Expired);
        }
        if now - ts >= age {
            return Err(Error::Stale);
        }
        let mut q = values(t, c, ts, (), now)?;
        if same {
            if let Some(old) = &self.q {
                q.received_ns = old.received_ns;
                if &q == old {
                    return Ok(Event::Repeat(c.id));
                }
            }
            return Err(Error::Conflict);
        }
        self.q = Some(q);
        Ok(Event::Update(c.id))
    }
}

pub struct Stream<'a> {
    slots: BTreeMap<String, Slot<'a>>,
    age: u64,
    epoch: u64,
    now: u64,
    active: bool,
    ready: bool,
}
impl<'a> Stream<'a> {
    pub fn new(books: &[&'a super::Registry<'a>], age_ns: u64) -> Result<Self, Error> {
        let mut slots = BTreeMap::new();
        if age_ns == 0 {
            return Err(Error::Clock);
        }
        for c in books.iter().flat_map(|b| b.history()) {
            if slots.len() >= 64 {
                return Err(Error::Capacity);
            }
            let key = format!("ticker.{}.100ms", c.name);
            if slots
                .values()
                .any(|s: &Slot<'_>| s.c.id == c.id || s.c.key == c.key)
                || slots
                    .insert(
                        key,
                        Slot {
                            c,
                            last: 0,
                            q: None,
                        },
                    )
                    .is_some()
            {
                return Err(Error::Duplicate);
            }
        }
        if slots.is_empty() {
            return Err(Error::Incomplete);
        }
        Ok(Self {
            slots,
            age: age_ns,
            epoch: 0,
            now: 0,
            active: false,
            ready: false,
        })
    }
    /// Retire the prior socket before writing this subscription to its replacement.
    pub fn start(&mut self, epoch: u64) -> Result<String, Error> {
        if epoch <= self.epoch {
            return Err(Error::Session);
        }
        self.disconnect();
        self.epoch = epoch;
        self.active = true;
        let channels: Vec<_> = self.slots.keys().collect();
        Ok(serde_json::json!({"jsonrpc":"2.0","id":epoch,"method":"public/subscribe","params":{"channels":channels}}).to_string())
    }
    pub fn disconnect(&mut self) {
        self.active = false;
        self.ready = false;
        for s in self.slots.values_mut() {
            s.q = None;
            s.last = 0;
        }
    }
    /// Advance during silence and before consuming the current view.
    pub fn advance(&mut self, now: u64) -> Result<Vec<u64>, Error> {
        if !self.active {
            return Err(Error::Session);
        }
        if now < self.now {
            self.disconnect();
            return Err(Error::Clock);
        }
        self.now = now;
        let mut n = Vec::new();
        for s in self.slots.values_mut() {
            if s.q.is_some() && (now >= s.c.key.expiry_ns || now - s.last >= self.age) {
                s.q = None;
                n.push(s.c.id);
            }
        }
        Ok(n)
    }
    pub fn quotes(&self) -> impl Iterator<Item = &Quote<'a, ()>> {
        self.slots.values().filter_map(|s| s.q.as_ref())
    }
    pub fn complete(&self) -> bool {
        self.ready && self.quotes().count() == self.slots.len()
    }
    pub fn push(&mut self, epoch: u64, f: Frame<'_>) -> Result<Event, Error> {
        if epoch != self.epoch {
            return Err(Error::Session);
        }
        self.advance(f.received_ns)?;
        let r = self.apply(f.raw);
        if r.is_err() {
            self.disconnect()
        }
        r
    }
    fn apply(&mut self, raw: &[u8]) -> Result<Event, Error> {
        if raw.len() > MAX_FRAME {
            return Err(Error::Capacity);
        }
        if !self.ready {
            let mut a: Ack = object(raw)?;
            let sent = a.sent.checked_mul(1000).ok_or(Error::Clock)?;
            if sent == 0 || sent > self.now {
                return Err(Error::Clock);
            }
            a.result.sort_unstable();
            if a.jsonrpc != "2.0"
                || a.testnet
                || a.id != self.epoch
                || !a
                    .result
                    .into_iter()
                    .eq(self.slots.keys().map(String::as_str))
            {
                return Err(Error::Session);
            }
            self.ready = true;
            return Ok(Event::Ready);
        }
        let n: Notice = object(raw)?;
        if n.jsonrpc != "2.0" || n.method != "subscription" {
            return Err(Error::Schema);
        }
        let p: Params = object(n.params.get().as_bytes())?;
        let s = self.slots.get_mut(p.channel).ok_or(Error::Identity)?;
        Ok(match s.put(p.data, self.now, self.age) {
            Ok(e) => e,
            Err(e) => {
                s.q = None;
                Event::Invalid(s.c.id, e)
            }
        })
    }
}
