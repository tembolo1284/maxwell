#![forbid(unsafe_code)]
//! Offline Coinbase Advanced Trade L2. One BTC-USD subscription per instance.

use maxwell_core::{
    ExchangeTimestamp, FeedId, Price, PriceLevelUpdated, Quantity, SequenceNumber, Side,
};
use maxwell_sequencer::{SequenceTracker, SequencerError};
use std::collections::BTreeMap;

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
    cursor: Option<SequenceTracker>,
}

pub struct BtcUsd {
    feed: FeedId,
    depth: Option<Depth>,
}

impl BtcUsd {
    pub fn new(feed: FeedId) -> Self {
        Self {
            feed,
            depth: Some(Depth::default()),
        }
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

    /// Supply only complete l2_data messages. An error drops the entire book.
    /// Start a fresh instance and session with a new snapshot to recover.
    pub fn ingest(&mut self, raw: &[u8]) -> Result<Frame, Error> {
        let mut depth = self.depth.take().ok_or(Error::Closed)?;
        let frame = wire::decode(self.feed, raw)?;
        if frame.snapshot != depth.cursor.is_none() {
            return Err(Error::Snapshot);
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
