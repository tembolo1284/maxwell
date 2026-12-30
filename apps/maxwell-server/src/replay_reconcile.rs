//! Isolated snapshot/replay reconstruction. Never publishes or changes the
//! active pipeline. A failed batch poisons the candidate; discard and retry.
use crate::error::{ServerError, ServerResult};
use crate::pipeline::normalize_event;
use crate::planck_recovery::{PlanckReplay, PlanckSnapshot};
use crate::snapshot_install::stage_snapshot;
use maxwell_book::BookManager;
use maxwell_core::{EventEnvelope, FeedId, SequenceNumber, StreamId};
use maxwell_planck::PlanckAdapter;

pub struct ReplayCandidate {
    start: maxwell_planck::VenueStart,
    books: BookManager,
    feed: FeedId,
    next: u64,
    poisoned: bool,
}

impl ReplayCandidate {
    /// `minimum_watermark` is the last globally committed upstream sequence.
    pub fn new(
        current: &BookManager,
        snapshot: &PlanckSnapshot,
        feed: FeedId,
        minimum_watermark: u64,
    ) -> ServerResult<Self> {
        if snapshot.last_sequence < minimum_watermark {
            return Err(ServerError::InvalidState("snapshot precedes global cursor"));
        }
        let next = snapshot
            .last_sequence
            .checked_add(1)
            .ok_or(ServerError::InvalidState("snapshot sequence overflow"))?;
        Ok(Self {
            start: snapshot.start,
            books: stage_snapshot(current, snapshot, feed)?,
            feed,
            next,
            poisoned: false,
        })
    }

    #[must_use]
    pub const fn next_expected(&self) -> SequenceNumber {
        SequenceNumber::new(self.next)
    }

    /// TCP batches must begin exactly at the candidate cursor. Partial
    /// responses are allowed; the caller requests the remaining suffix.
    pub fn apply_replay(&mut self, replay: &PlanckReplay) -> ServerResult<()> {
        if self.poisoned
            || replay.start != self.start
            || replay.messages.is_empty()
            || replay.first_sequence != self.next
            || self.feed.stream_id != StreamId::new(u32::from(replay.stream_id))
        {
            self.poisoned = true;
            return Err(ServerError::InvalidState("invalid replay batch"));
        }
        let adapter = PlanckAdapter::new(self.feed);
        for message in &replay.messages {
            let event = match adapter.translate_message(self.next, message) {
                Ok(event) => event,
                Err(_) => {
                    self.poisoned = true;
                    return Err(ServerError::InvalidState("invalid replay event"));
                }
            };
            self.apply_event(event)?;
        }
        Ok(())
    }

    /// Applies a contiguous buffered live event. Older events are skipped
    /// because the authoritative snapshot/replay already covers them.
    /// Returns false for an already covered event. Gaps are not consumed.
    pub fn apply_buffered(&mut self, event: EventEnvelope) -> ServerResult<bool> {
        if self.poisoned || event.feed() != self.feed || event.sequence().raw() == 0 {
            self.poisoned = true;
            return Err(ServerError::InvalidState("invalid buffered event"));
        }
        if event.sequence().raw() < self.next {
            return Ok(false);
        }
        if event.sequence().raw() != self.next {
            return Err(ServerError::InvalidState("buffered sequence gap"));
        }
        self.apply_event(event)?;
        Ok(true)
    }

    fn apply_event(&mut self, event: EventEnvelope) -> ServerResult<()> {
        // Mark unusable before any fallible mutation, including overflow.
        self.poisoned = true;
        let next = self
            .next
            .checked_add(1)
            .ok_or(ServerError::InvalidState("replay sequence overflow"))?;
        let (update, _) = normalize_event(event)?;
        self.books.apply(update)?;
        self.next = next;
        self.poisoned = false;
        Ok(())
    }

    /// Returns the isolated market only if it covers the observed watermark.
    /// The runtime must still reconcile the global coordinator and publication.
    pub fn finish(self, observed_watermark: u64) -> ServerResult<(BookManager, SequenceNumber)> {
        if self.poisoned || self.next <= observed_watermark {
            return Err(ServerError::InvalidState("candidate is not synchronized"));
        }
        for book in self.books.iter() {
            book.validate_consistency()?;
        }
        Ok((self.books, SequenceNumber::new(self.next)))
    }
}
