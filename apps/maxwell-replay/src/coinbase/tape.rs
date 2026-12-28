//! Bounded v2 spot recordings. The byte order is the recorder's append order.
use crate::format::{Crc32c, crc32c};
use maxwell_coinbase::watch::Spot;
use maxwell_coinbase::{Product, watch::Watch};
use maxwell_core::{FeedId, Price, Quantity, SessionId, Side, StreamId};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};

const CAP: usize = 64 << 20;
const LIMIT: u32 = 8192;
const FOOT: usize = 12;
fn bad(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_owned())
}
fn require(ok: bool, why: &str) -> io::Result<()> {
    if ok { Ok(()) } else { Err(bad(why)) }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Depth {
    pub product: Product,
    pub session: u64,
    pub sequence: u64,
    pub receive_ns: u64,
    pub exchange_ns: u64,
    pub bids: Vec<(Price, Quantity)>,
    pub asks: Vec<(Price, Quantity)>,
}
impl Depth {
    pub fn capture(w: &mut Watch, at: Duration, wall: u64, offset: i128) -> io::Result<Self> {
        let (q, book) = w
            .depth_at(at)
            .map_err(io::Error::other)?
            .ok_or_else(|| bad("incomplete book"))?;
        let exchange_ns = i128::from(wall)
            .checked_sub(offset)
            .and_then(|v| v.try_into().ok())
            .ok_or_else(|| bad("exchange time"))?;
        Ok(Self {
            product: q.product,
            session: q.feed.session_id.raw(),
            sequence: q.sequence,
            receive_ns: wall,
            exchange_ns,
            bids: book.levels(Side::Buy).rev().collect(),
            asks: book.levels(Side::Sell).collect(),
        })
    }
}

fn digest(books: &[Depth]) -> u32 {
    let mut c = Crc32c::new();
    for b in books {
        c.update(b.product.id().as_bytes());
        for n in [b.session, b.sequence, b.receive_ns, b.exchange_ns] {
            c.update(&n.to_le_bytes())
        }
        for side in [&b.bids, &b.asks] {
            c.update(&(side.len() as u64).to_le_bytes());
            for (p, q) in side {
                c.update(&p.raw().to_le_bytes());
                c.update(&q.raw().to_le_bytes());
            }
        }
    }
    c.finish()
}

struct Plan(Vec<(Product, u64)>);
impl Plan {
    fn new(id: u64, drill: bool) -> io::Result<Self> {
        id.checked_add(8).ok_or_else(|| bad("session overflow"))?;
        use Product::*;
        let mut v = vec![(BtcUsd, id), (EthUsd, id + 3), (SolUsd, id + 6)];
        if drill {
            v.push((EthUsd, id + 4))
        }
        Ok(Self(v))
    }
    fn header(&self) -> Vec<u8> {
        let mut h = b"MXCBL2\x02".to_vec();
        h.push(self.0.len() as u8);
        h.extend(self.0[0].1.to_le_bytes());
        for &(p, id) in &self.0 {
            h.extend(p.id().as_bytes());
            h.extend(p.monitor_stream().to_le_bytes());
            h.extend(id.to_le_bytes());
            h.extend([Product::PRICE_DECIMALS as u8, Product::SIZE_DECIMALS as u8]);
            let inc = p.increments();
            for x in [inc.price_e8, inc.base_e8, inc.quote_e8] {
                h.extend(x.to_le_bytes());
            }
        }
        h
    }
}

pub struct Tape {
    plan: Plan,
    bytes: Vec<u8>,
    count: u32,
    ends: [Option<Depth>; 4],
}
impl Tape {
    pub fn new(id: u64, drill: bool) -> io::Result<Self> {
        let plan = Plan::new(id, drill)?;
        let mut bytes = Vec::with_capacity(CAP);
        bytes.extend(plan.header());
        Ok(Self {
            plan,
            bytes,
            count: 0,
            ends: Default::default(),
        })
    }

    /// Append only accepted original text. A terminal frame carries the live depth.
    pub fn push(
        &mut self,
        p: Product,
        id: u64,
        at: Duration,
        wall: u64,
        raw: &[u8],
        end: Option<Depth>,
    ) -> io::Result<()> {
        let i = self
            .plan
            .0
            .iter()
            .position(|&key| key == (p, id))
            .ok_or_else(|| bad("unexpected session"))?;
        require(
            self.ends[i].is_none() && (i != 3 || self.ends[1].is_some()),
            "session boundary",
        )?;
        require(
            (1..=crate::config::MAX_PAYLOAD_BYTES).contains(&raw.len()),
            "message length",
        )?;
        require(
            self.count < LIMIT && self.bytes.len() + 22 + raw.len() + FOOT <= CAP,
            "recording limit",
        )?;
        let elapsed = u64::try_from(at.as_nanos()).map_err(|_| bad("elapsed overflow"))?;
        self.bytes.extend([i as u8, u8::from(end.is_some())]);
        self.bytes.extend((raw.len() as u32).to_le_bytes());
        self.bytes.extend(elapsed.to_le_bytes());
        self.bytes.extend(wall.to_le_bytes());
        self.bytes.extend(raw);
        self.ends[i] = end;
        self.count += 1;
        Ok(())
    }

    fn seal(mut self) -> io::Result<(Vec<u8>, Vec<Depth>)> {
        let books: Vec<_> = self.ends.into_iter().flatten().collect();
        require(books.len() == self.plan.0.len(), "missing terminal depth")?;
        self.bytes.extend(self.count.to_le_bytes());
        self.bytes.extend(digest(&books).to_le_bytes());
        self.bytes.extend(crc32c(&self.bytes).to_le_bytes());
        require(
            decode(self.plan.0[0].1, &self.bytes)? == books,
            "live depth mismatch",
        )?;
        Ok((self.bytes, books))
    }

    pub fn save(self, path: impl AsRef<Path>) -> io::Result<Vec<Depth>> {
        let (bytes, books) = self.seal()?;
        let mut f = File::create_new(path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        Ok(books)
    }
}

pub fn replay(id: u64, path: impl AsRef<Path>) -> io::Result<Vec<Depth>> {
    decode(id, &read(path)?)
}

/// No event escapes until the complete journal and its closing depth are verified.
pub fn events(id: u64, path: impl AsRef<Path>) -> io::Result<Vec<Spot>> {
    let mut events = Vec::with_capacity(LIMIT as usize);
    walk(id, &read(path)?, Some(&mut events))?;
    Ok(events)
}
fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let mut data = Vec::with_capacity(CAP + 1);
    File::open(path)?
        .take(CAP as u64 + 1)
        .read_to_end(&mut data)?;
    Ok(data)
}

fn take<const N: usize>(r: &mut &[u8]) -> io::Result<[u8; N]> {
    let mut field = [0; N];
    r.read_exact(&mut field)?;
    Ok(field)
}

fn decode(id: u64, data: &[u8]) -> io::Result<Vec<Depth>> {
    walk(id, data, None)
}
fn walk(id: u64, data: &[u8], mut events: Option<&mut Vec<Spot>>) -> io::Result<Vec<Depth>> {
    require((16 + FOOT..=CAP).contains(&data.len()), "invalid tape size")?;
    let (body, mut footer) = data.split_at(data.len() - FOOT);
    let count = u32::from_le_bytes(take(&mut footer)?);
    let expected = u32::from_le_bytes(take(&mut footer)?);
    let checksum = u32::from_le_bytes(take(&mut footer)?);
    require(crc32c(&data[..data.len() - 4]) == checksum, "tape checksum")?;
    require(count <= LIMIT, "too many records")?;
    let plan = Plan::new(id, body[7] == 4)?;
    let mut r = body
        .strip_prefix(plan.header().as_slice())
        .ok_or_else(|| bad("tape identity or units"))?;
    let mut watches: Vec<_> = plan
        .0
        .iter()
        .map(|&(p, s)| {
            Watch::for_product(
                FeedId::new(StreamId::new(p.monitor_stream()), SessionId::new(s)),
                p,
            )
        })
        .collect();
    let mut ends: [Option<Depth>; 4] = Default::default();
    let mut last = [0; 4];
    for _ in 0..count {
        let [index, end] = take(&mut r)?;
        let i = index as usize;
        require(
            i < watches.len() && end <= 1 && ends[i].is_none() && (i != 3 || ends[1].is_some()),
            "invalid session boundary",
        )?;
        let n = u32::from_le_bytes(take(&mut r)?) as usize;
        let at = Duration::from_nanos(u64::from_le_bytes(take(&mut r)?));
        let wall = u64::from_le_bytes(take(&mut r)?);
        require(
            at < Duration::from_secs(63) && wall > 0 && wall >= last[i],
            "invalid record time",
        )?;
        last[i] = wall;
        require(
            (1..=crate::config::MAX_PAYLOAD_BYTES).contains(&n) && n <= r.len(),
            "invalid frame size",
        )?;
        let (raw, rest) = r.split_at(n);
        r = rest;
        let w = &mut watches[i];
        let obs = w.observe(at, wall, raw).map_err(io::Error::other)?;
        if let Some(rows) = &mut events {
            rows.push(
                w.spot(at, end == 1)
                    .map_err(io::Error::other)?
                    .ok_or_else(|| bad("missing event"))?,
            );
        }
        if end == 1 {
            ends[i] = Some(Depth::capture(w, at, wall, obs.offset_ns)?);
            w.retire();
        }
    }
    let books: Vec<_> = ends.into_iter().flatten().collect();
    require(
        r.is_empty() && books.len() == plan.0.len() && digest(&books) == expected,
        "depth seal or trailing data",
    )?;
    Ok(books)
}

#[cfg(test)]
mod tests;
