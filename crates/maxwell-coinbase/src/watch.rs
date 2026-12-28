//! Freshness for a single USD spot level2 plus heartbeats connection.
use super::{Book, Error, FeedId, Frame, Price, Product, Quantity, SequenceNumber, Side, wire};
use serde::Deserialize;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(3);
type Extra = std::collections::BTreeMap<String, serde::de::IgnoredAny>;

#[derive(Deserialize)]
struct Envelope<T> {
    channel: String,
    timestamp: String,
    sequence_num: u64,
    events: [T; 1],
    #[serde(flatten)]
    extra: Extra,
}
#[derive(Deserialize)]
struct Ack {
    subscriptions: Both,
    #[serde(flatten)]
    extra: Extra,
}
#[derive(Deserialize)]
struct Both {
    level2: [String; 1],
    heartbeats: [String; 1],
    #[serde(flatten)]
    extra: Extra,
}
#[derive(Deserialize)]
struct Beat {
    heartbeat_counter: u64,
    current_time: String,
    #[serde(flatten)]
    extra: Extra,
}

#[derive(Default)]
pub(super) struct Controls {
    both: bool,
    counter: Option<u64>,
}

impl Controls {
    pub(super) fn decode<const DP: usize>(
        &mut self,
        feed: FeedId,
        product: Product,
        raw: &[u8],
    ) -> Result<Frame<DP>, Error> {
        let (seq, stamp) = if !self.both {
            let m: Envelope<Ack> = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
            let [a] = m.events;
            let s = a.subscriptions;
            if m.channel != "subscriptions"
                || s.level2[0] != product.id()
                || s.heartbeats[0] != "heartbeats"
                || !m.extra.is_empty()
                || !a.extra.is_empty()
                || !s.extra.is_empty()
            {
                return Err(Error::Stream);
            }
            self.both = true;
            (m.sequence_num, m.timestamp)
        } else {
            let m: Envelope<Beat> = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
            let [b] = m.events;
            if m.channel != "heartbeats"
                || b.current_time.is_empty()
                || !m.extra.is_empty()
                || !b.extra.is_empty()
                || self
                    .counter
                    .is_some_and(|v| v.checked_add(1) != Some(b.heartbeat_counter))
            {
                return Err(Error::Stream);
            }
            self.counter = Some(b.heartbeat_counter);
            (m.sequence_num, m.timestamp)
        };
        Ok(Frame {
            product,
            feed,
            sequence: SequenceNumber::new(seq),
            timestamp: wire::time(&stamp)?,
            snapshot: false,
            changes: Vec::new(),
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Fault {
    Closed,
    ClockRegression,
    ClockOffset,
    StaleBook,
    StaleHeartbeat,
    Feed(Error),
}
impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Fault {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Snapshot,
    Update,
    Ack,
    Heartbeat,
}

#[derive(Debug, Clone, Copy)]
pub struct Observation {
    pub kind: Kind,
    pub changes: usize,
    /// Local receive time minus exchange time, including clock error.
    pub offset_ns: i128,
}

#[derive(Debug)]
/// Both sides use eight decimals for price and base size, including Watch::new.
pub struct Quote {
    pub product: Product,
    pub feed: FeedId,
    pub sequence: u64,
    pub counter: u64,
    pub updates: u64,
    pub bid: (Price, Quantity),
    pub ask: (Price, Quantity),
    pub book_age: Duration,
    pub beat_age: Duration,
    pub offset_ns: i128,
}

/// Pass elapsed monotonic time since subscription. Any fault is terminal.
pub struct Watch {
    book: Option<Book>,
    controls: Controls,
    now: Duration,
    data: Duration,
    beat: Duration,
    offset: i128,
    sequence: u64,
    updates: u64,
}
impl Watch {
    pub fn new(feed: FeedId) -> Self {
        Self::for_product(feed, Product::BtcUsd)
    }
    pub fn for_product(feed: FeedId, product: Product) -> Self {
        Self {
            book: Some(Book::public(feed, product)),
            controls: Controls::default(),
            now: Duration::ZERO,
            data: Duration::ZERO,
            beat: Duration::ZERO,
            offset: 0,
            sequence: 0,
            updates: 0,
        }
    }

    pub fn retire(&mut self) {
        self.book = None;
    }

    fn check(&mut self, now: Duration) -> Result<(), Fault> {
        let fault = if self.book.is_none() {
            Fault::Closed
        } else if now < self.now {
            Fault::ClockRegression
        } else if now - self.data >= LIMIT
            || self.offset + (now - self.data).as_nanos() as i128 >= LIMIT.as_nanos() as i128
        {
            Fault::StaleBook
        } else if now - self.beat >= LIMIT {
            Fault::StaleHeartbeat
        } else {
            self.now = now;
            return Ok(());
        };
        self.retire();
        Err(fault)
    }

    /// Time left until the earlier freshness deadline.
    pub fn remaining(&mut self, now: Duration) -> Result<Duration, Fault> {
        self.check(now)?;
        let lag = Duration::from_nanos(self.offset.max(0) as u64);
        Ok(LIMIT - ((now - self.data) + lag).max(now - self.beat))
    }

    /// Returns true only for a sequenced heartbeat.
    pub fn ingest(&mut self, now: Duration, receive_ns: u64, raw: &[u8]) -> Result<bool, Fault> {
        Ok(self.observe(now, receive_ns, raw)?.kind == Kind::Heartbeat)
    }

    /// Classify a validated frame without a second decode.
    pub fn observe(
        &mut self,
        now: Duration,
        receive_ns: u64,
        raw: &[u8],
    ) -> Result<Observation, Fault> {
        self.check(now)?;
        let mut book = self.book.take().ok_or(Fault::Closed)?;
        let before = self.controls.counter;
        let f = book
            .ingest_with(raw, Some(&mut self.controls))
            .map_err(Fault::Feed)?;
        let offset = i128::from(receive_ns) - i128::from(f.timestamp.raw());
        if offset.unsigned_abs() >= LIMIT.as_nanos() {
            return Err(Fault::ClockOffset);
        }
        let heartbeat = self.controls.counter != before;
        if heartbeat {
            self.beat = now;
        }
        if !f.changes.is_empty() {
            self.data = now;
            self.offset = offset;
            if !f.snapshot {
                self.updates += 1;
            }
        }
        self.sequence = f.sequence.raw();
        self.book = Some(book);
        let kind = if heartbeat {
            Kind::Heartbeat
        } else if f.snapshot {
            Kind::Snapshot
        } else if f.changes.is_empty() {
            Kind::Ack
        } else {
            Kind::Update
        };
        Ok(Observation {
            kind,
            changes: f.changes.len(),
            offset_ns: offset,
        })
    }

    /// Full depth is accessible only while a two-sided quote is fresh.
    pub fn depth_at(&mut self, now: Duration) -> Result<Option<(Quote, &Book)>, Fault> {
        Ok(self.quote(now)?.zip(self.book.as_ref()))
    }

    pub fn quote(&mut self, now: Duration) -> Result<Option<Quote>, Fault> {
        self.check(now)?;
        let b = self.book.as_ref().ok_or(Fault::Closed)?;
        if self.updates == 0 {
            return Ok(None);
        }
        let (Some(counter), Some(bid), Some(ask)) =
            (self.controls.counter, b.best(Side::Buy), b.best(Side::Sell))
        else {
            return Ok(None);
        };
        Ok(Some(Quote {
            product: b.product(),
            feed: b.feed,
            sequence: self.sequence,
            counter,
            updates: self.updates,
            bid,
            ask,
            book_age: now - self.data,
            beat_age: now - self.beat,
            offset_ns: self.offset,
        }))
    }
}
