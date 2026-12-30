#![forbid(unsafe_code)]
//! Coinbase spot L2, CDE monthly metadata and Deribit perpetuals and options.

use maxwell_core::{
    ExchangeTimestamp, FeedId, Price, PriceLevelUpdated, Quantity, SequenceNumber, Side,
};
use maxwell_sequencer::{SequenceTracker, SequencerError};
use std::collections::BTreeMap;

pub mod align;
pub mod chain;
pub mod dated;
pub mod options;
pub mod perp;
mod product;
pub use product::{Increments, Product};
pub mod watch;
mod wire;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Schema,
    Stream,
    Decimal,
    Time,
    Snapshot,
    Capacity,
    LockedOrCrossed,
    Sequence(SequencerError),
    Closed,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Coinbase spot L2: {self:?}")
    }
}
impl std::error::Error for Error {}

/// The price scale is part of the frame type. Quantities always have eight decimals.
///
/// ```compile_fail
/// use maxwell_coinbase::Frame;
/// fn live(v1: Frame<2>) -> Frame<8> { v1 }
/// ```
///
/// A sequence identifies the entire message. Changes retain wire order and event time.
#[derive(Debug, PartialEq, Eq)]
pub struct Frame<const DP: usize = { Product::PRICE_DECIMALS }> {
    pub product: Product,
    pub feed: FeedId,
    pub sequence: SequenceNumber,
    pub timestamp: ExchangeTimestamp,
    pub snapshot: bool,
    pub changes: Vec<(ExchangeTimestamp, PriceLevelUpdated)>,
}

impl<const DP: usize> Frame<DP> {
    pub const fn price_decimals(&self) -> usize {
        DP
    }
}

#[derive(Default)]
struct Depth {
    sides: [BTreeMap<Price, Quantity>; 2],
    snapshot: bool,
    ack: bool,
    cursor: Option<SequenceTracker>,
}

/// BTC-only compatibility API for v1 journals.
pub struct BtcUsd(Book<2>);
impl BtcUsd {
    pub fn new(feed: FeedId) -> Self {
        Self(Book::bind(feed, Product::BtcUsd, false))
    }
    pub fn public(feed: FeedId) -> Self {
        Self(Book::bind(feed, Product::BtcUsd, true))
    }
    pub fn acknowledged(&self) -> bool {
        self.0.acknowledged()
    }
    pub fn levels(&self, side: Side) -> impl DoubleEndedIterator<Item = (Price, Quantity)> + '_ {
        self.0.levels(side)
    }
    pub fn best(&self, side: Side) -> Option<(Price, Quantity)> {
        self.0.best(side)
    }
    pub fn ingest(&mut self, raw: &[u8]) -> Result<Frame<2>, Error> {
        self.0.ingest(raw)
    }
}

/// One immutable product binding and one sequence domain.
/// Public constructors use eight price decimals. Only BtcUsd uses cents.
pub struct Book<const DP: usize = { Product::PRICE_DECIMALS }> {
    product: Product,
    feed: FeedId,
    public: bool,
    depth: Option<Depth>,
}

impl Book {
    pub fn new(feed: FeedId, product: Product) -> Self {
        Self::bind(feed, product, false)
    }

    /// One public level2 subscription with a sequenced acknowledgement.
    pub fn public(feed: FeedId, product: Product) -> Self {
        Self::bind(feed, product, true)
    }
}

impl<const DP: usize> Book<DP> {
    pub fn product(&self) -> Product {
        self.product
    }
    fn bind(feed: FeedId, product: Product, public: bool) -> Self {
        Self {
            product,
            feed,
            public,
            depth: Some(Depth::default()),
        }
    }

    pub fn acknowledged(&self) -> bool {
        self.depth.as_ref().is_some_and(|d| d.ack)
    }

    /// All resting levels in ascending price order. An unavailable book yields no levels.
    pub fn levels(&self, side: Side) -> impl DoubleEndedIterator<Item = (Price, Quantity)> + '_ {
        self.depth
            .iter()
            .flat_map(move |d| &d.sides[side.as_index()])
            .map(|(&p, &q)| (p, q))
    }

    /// None before the snapshot, on an empty side or after any error.
    pub fn best(&self, side: Side) -> Option<(Price, Quantity)> {
        let levels = &self.depth.as_ref()?.sides[side.as_index()];
        let (&price, &size) = match side {
            Side::Buy => levels.last_key_value(),
            Side::Sell => levels.first_key_value(),
        }?;
        Some((price, size))
    }

    /// Public mode also accepts one acknowledgement with no changes. An error drops the entire book.
    /// Start a fresh instance and session with a new snapshot to recover.
    pub fn ingest(&mut self, raw: &[u8]) -> Result<Frame<DP>, Error> {
        self.ingest_with(raw, None)
    }

    fn ingest_with(
        &mut self,
        raw: &[u8],
        controls: Option<&mut watch::Controls>,
    ) -> Result<Frame<DP>, Error> {
        let mut depth = self.depth.take().ok_or(Error::Closed)?;
        let frame = match wire::decode(self.feed, self.product, raw) {
            Err(Error::Schema) if self.public && !depth.ack && raw.len() <= 4096 => {
                let ack = wire::ack(self.feed, self.product, raw)?;
                depth.ack = true;
                ack
            }
            Err(Error::Schema) if self.public && depth.ack && raw.len() <= 4096 => controls
                .ok_or(Error::Schema)?
                .decode(self.feed, self.product, raw)?,
            result => {
                let data = result?;
                if data.snapshot == depth.snapshot {
                    return Err(Error::Snapshot);
                }
                depth.snapshot = true;
                data
            }
        };
        if self.public && depth.cursor.is_none() && frame.sequence.raw() != 0 {
            return Err(Error::Stream);
        }
        let cursor = depth
            .cursor
            .get_or_insert_with(|| SequenceTracker::new(frame.sequence));
        cursor.commit(frame.sequence).map_err(Error::Sequence)?;

        for (_, level) in &frame.changes {
            let side = &mut depth.sides[level.side.as_index()];
            if level.is_removal() {
                if frame.snapshot {
                    return Err(Error::Snapshot);
                }
                side.remove(&level.price);
            } else {
                let old = side.insert(level.price, level.quantity);
                if frame.snapshot && old.is_some() {
                    return Err(Error::Snapshot);
                }
                if side.len() > 100_000 {
                    return Err(Error::Capacity);
                }
            }
        }
        // A transient cross inside a frame is allowed.
        if let (Some((bid, _)), Some((ask, _))) = (
            depth.sides[Side::Buy.as_index()].last_key_value(),
            depth.sides[Side::Sell.as_index()].first_key_value(),
        ) && bid >= ask
        {
            return Err(Error::LockedOrCrossed);
        }
        self.depth = Some(depth);
        Ok(frame)
    }
}
