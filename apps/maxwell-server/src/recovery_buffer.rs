//! Bounded, single-owner live-event buffer used during TCP recovery.
//! Overflow and conflicting duplicates are fatal to the current attempt.
use crate::error::{ServerError, ServerResult};
use maxwell_core::{EventEnvelope, FeedId};

/// Sorted, preallocated storage. No allocation after construction.
/// Insertion/removal is O(n); intended for the recovery path only.
pub struct RecoveryBuffer {
    feed: FeedId,
    limit: usize,
    events: Vec<EventEnvelope>,
    observed: u64,
    poisoned: bool,
}

impl RecoveryBuffer {
    pub fn new(feed: FeedId, limit: usize, watermark: u64) -> ServerResult<Self> {
        if limit == 0 || watermark == u64::MAX {
            return Err(ServerError::InvalidConfig("invalid recovery buffer limits"));
        }
        let mut events = Vec::new();
        events
            .try_reserve_exact(limit)
            .map_err(|_| ServerError::AllocationFailed)?;
        Ok(Self {
            feed,
            limit,
            events,
            observed: watermark,
            poisoned: false,
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
    #[must_use]
    pub const fn observed_watermark(&self) -> u64 {
        self.observed
    }
    #[must_use]
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Observe an upstream heartbeat or another trusted watermark.
    pub fn observe(&mut self, watermark: u64) -> ServerResult<()> {
        if self.poisoned || watermark == u64::MAX {
            self.poisoned = true;
            return Err(ServerError::InvalidState("invalid recovery watermark"));
        }
        self.observed = self.observed.max(watermark);
        Ok(())
    }

    /// Returns true for a new event, false for an identical duplicate or
    /// an event already covered by the candidate cursor.
    pub fn push(&mut self, event: EventEnvelope, next_expected: u64) -> ServerResult<bool> {
        let seq = event.sequence().raw();
        if self.poisoned
            || event.feed() != self.feed
            || seq == 0
            || next_expected == 0
            || event.validate().is_err()
        {
            self.poisoned = true;
            return Err(ServerError::InvalidState("invalid recovery buffer event"));
        }
        self.observe(seq)?;
        if seq < next_expected {
            return Ok(false);
        }
        match self
            .events
            .binary_search_by_key(&seq, |entry| entry.sequence().raw())
        {
            Ok(index) if self.events[index] == event => Ok(false),
            Ok(_) => {
                self.poisoned = true;
                Err(ServerError::InvalidState("conflicting recovery duplicate"))
            }
            Err(index) => {
                if self.events.len() == self.limit {
                    self.poisoned = true;
                    return Err(ServerError::InvalidState("recovery buffer full"));
                }
                self.events.insert(index, event);
                Ok(true)
            }
        }
    }

    // Replay can race with the same sequence arriving on UDP. Compare
    // overlapping events before the candidate cursor can discard them.
    pub(crate) fn verify_overlap(
        &self,
        replay: &crate::planck_recovery::PlanckReplay,
    ) -> ServerResult<()> {
        let first = replay.first_sequence;
        let pos = self.events.partition_point(|e| e.sequence().raw() < first);
        let adapter = maxwell_planck::PlanckAdapter::new(self.feed);
        for live in &self.events[pos..] {
            let seq = live.sequence().raw();
            let Ok(offset) = usize::try_from(seq - first) else {
                break;
            };
            let Some(msg) = replay.messages.get(offset) else {
                break;
            };
            if adapter.translate_message(seq, msg).as_ref().ok() != Some(live) {
                return Err(ServerError::InvalidState(
                    "conflicting replay and live event",
                ));
            }
        }
        Ok(())
    }

    /// Discard only events already covered by the authoritative candidate.
    pub fn discard_before(&mut self, next_expected: u64) -> ServerResult<()> {
        if self.poisoned || next_expected == 0 {
            return Err(ServerError::InvalidState("invalid recovery buffer cursor"));
        }
        let count = self
            .events
            .partition_point(|event| event.sequence().raw() < next_expected);
        self.events.drain(..count);
        Ok(())
    }

    /// Remove exactly the next contiguous event, leaving gaps untouched.
    pub fn pop_next(&mut self, next_expected: u64) -> ServerResult<Option<EventEnvelope>> {
        self.discard_before(next_expected)?;
        if self
            .events
            .first()
            .is_some_and(|event| event.sequence().raw() == next_expected)
        {
            Ok(Some(self.events.remove(0)))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use maxwell_core::{SessionId, StreamId};
    use maxwell_planck::{
        PlanckAdapter,
        planck_wire::{MdAddOrder, MdMessage, Side},
    };
    fn feed() -> FeedId {
        FeedId::new(StreamId::new(2), SessionId::new(1))
    }
    fn event(seq: u64, id: u64) -> EventEnvelope {
        PlanckAdapter::new(feed())
            .translate_message(
                seq,
                &MdMessage::AddOrder(MdAddOrder {
                    symbol_id: 1,
                    order_id: id,
                    side: Side::Buy,
                    price: 100,
                    qty: 12,
                    timestamp: 0,
                }),
            )
            .unwrap()
    }
    #[test]
    fn out_of_order_and_duplicate() {
        let mut b = RecoveryBuffer::new(feed(), 2, 20).unwrap();
        assert!(b.push(event(22, 2), 21).unwrap());
        assert!(!b.push(event(22, 2), 21).unwrap());
        assert!(b.pop_next(21).unwrap().is_none());
        assert!(b.push(event(21, 1), 21).unwrap());
        assert_eq!(b.pop_next(21).unwrap(), Some(event(21, 1)));
        assert_eq!(b.pop_next(22).unwrap(), Some(event(22, 2)));
        assert!(b.is_empty());
        assert_eq!(b.observed_watermark(), 22);
    }
    #[test]
    fn discard_covered_and_track_heartbeat() {
        let mut b = RecoveryBuffer::new(feed(), 2, 20).unwrap();
        assert!(!b.push(event(19, 1), 21).unwrap());
        b.push(event(21, 2), 21).unwrap();
        b.push(event(23, 3), 21).unwrap();
        b.discard_before(23).unwrap();
        b.observe(30).unwrap();
        b.observe(25).unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b.pop_next(23).unwrap(), Some(event(23, 3)));
        assert_eq!(b.observed_watermark(), 30);
    }
    #[test]
    fn overflow_poisons_attempt() {
        let mut b = RecoveryBuffer::new(feed(), 1, 20).unwrap();
        b.push(event(21, 1), 21).unwrap();
        assert!(b.push(event(22, 2), 21).is_err());
        assert!(b.is_poisoned());
        assert!(b.pop_next(21).is_err());
    }
    #[test]
    fn conflicting_duplicate_poisons_attempt() {
        let mut b = RecoveryBuffer::new(feed(), 2, 20).unwrap();
        b.push(event(21, 1), 21).unwrap();
        assert!(b.push(event(21, 2), 21).is_err());
        assert!(b.is_poisoned());
    }
}
