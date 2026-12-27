#![forbid(unsafe_code)]
//! Coinbase Advanced Trade L2. One BTC-USD subscription per instance.

use maxwell_core::{
    ExchangeTimestamp, FeedId, Price, PriceLevelUpdated, Quantity, SequenceNumber, Side,
};
use maxwell_sequencer::{SequenceTracker, SequencerError};
use std::collections::BTreeMap;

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
        write!(f, "Coinbase BTC-USD L2: {self:?}")
    }
}
impl std::error::Error for Error {}

/// A sequence identifies the entire message. Changes retain wire order and event time.
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    pub feed: FeedId,
    pub sequence: SequenceNumber,
    pub timestamp: ExchangeTimestamp,
    pub snapshot: bool,
    pub changes: Vec<(ExchangeTimestamp, PriceLevelUpdated)>,
}

#[derive(Default)]
struct Depth {
    sides: [BTreeMap<Price, Quantity>; 2],
    snapshot: bool,
    ack: bool,
    cursor: Option<SequenceTracker>,
}

pub struct BtcUsd {
    feed: FeedId,
    public: bool,
    depth: Option<Depth>,
}

impl BtcUsd {
    pub fn new(feed: FeedId) -> Self {
        Self {
            feed,
            public: false,
            depth: Some(Depth::default()),
        }
    }

    /// One public level2 subscription with a sequenced acknowledgement.
    pub fn public(feed: FeedId) -> Self {
        Self {
            public: true,
            ..Self::new(feed)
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
    pub fn ingest(&mut self, raw: &[u8]) -> Result<Frame, Error> {
        self.ingest_with(raw, None)
    }

    fn ingest_with(
        &mut self,
        raw: &[u8],
        controls: Option<&mut watch::Controls>,
    ) -> Result<Frame, Error> {
        let mut depth = self.depth.take().ok_or(Error::Closed)?;
        let frame = match wire::decode(self.feed, raw) {
            Err(Error::Schema) if self.public && !depth.ack && raw.len() <= 4096 => {
                let ack = wire::ack(self.feed, raw)?;
                depth.ack = true;
                ack
            }
            Err(Error::Schema) if self.public && depth.ack && raw.len() <= 4096 => {
                controls.ok_or(Error::Schema)?.decode(self.feed, raw)?
            }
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
