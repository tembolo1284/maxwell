//! Multi-instrument order book coordinator.
//!
//! Each instrument owns an independent order book.
//! Each book is bound to one authoritative feed session.

use std::collections::HashMap;

use maxwell_core::{FeedId, Instrument, InstrumentId};

use crate::book::OrderBook;
use crate::config::BookConfig;
use crate::error::{BookError, BookResult};
use crate::snapshot::BookSnapshot;
use crate::update::BookUpdate;

#[derive(Debug)]
pub struct BookManager {
    config: BookConfig,
    books: HashMap<InstrumentId, OrderBook>,
}

impl BookManager {
    /// Creates a manager with preallocated instrument slots.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid, or
    /// `AllocationFailed` if storage cannot be reserved.
    pub fn new(config: BookConfig) -> BookResult<Self> {
        config.validate()?;

        let mut books = HashMap::new();

        books
            .try_reserve(config.max_instruments)
            .map_err(|_| BookError::AllocationFailed)?;

        Ok(Self { config, books })
    }

    #[must_use]
    #[inline]
    pub const fn config(&self) -> BookConfig {
        self.config
    }

    #[must_use]
    #[inline]
    pub fn instrument_count(&self) -> usize {
        self.books.len()
    }

    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.books.is_empty()
    }

    /// Registers an instrument with an initially empty book.
    ///
    /// Registration belongs to the control path.
    ///
    /// # Errors
    ///
    /// Returns `InstrumentAlreadyRegistered` for a duplicate,
    /// `InstrumentCapacityExceeded` if no slot is free, or the
    /// error from constructing the book.
    pub fn register(&mut self, instrument: Instrument, feed: FeedId) -> BookResult<()> {
        let id = instrument.id();

        if self.books.contains_key(&id) {
            return Err(BookError::InstrumentAlreadyRegistered(id));
        }

        if self.books.len() >= self.config.max_instruments {
            return Err(BookError::InstrumentCapacityExceeded);
        }

        let book = OrderBook::new(instrument, feed, self.config)?;

        self.books.insert(id, book);

        Ok(())
    }

    #[must_use]
    #[inline]
    pub fn book(&self, id: InstrumentId) -> Option<&OrderBook> {
        self.books.get(&id)
    }

    pub fn remove(&mut self, id: InstrumentId) -> Option<OrderBook> {
        self.books.remove(&id)
    }

    /// Routes a sequenced update to its instrument.
    ///
    /// # Errors
    ///
    /// Returns `UnknownInstrument` if the instrument is not registered.
    /// Otherwise propagates the error from the book.
    #[inline]
    pub fn apply(&mut self, update: BookUpdate) -> BookResult<()> {
        let book = self
            .books
            .get_mut(&update.instrument_id)
            .ok_or(BookError::UnknownInstrument(update.instrument_id))?;

        book.apply(update)
    }

    /// Marks one instrument's book as requiring recovery.
    ///
    /// # Errors
    ///
    /// Returns `UnknownInstrument` if the instrument is not registered.
    pub fn require_recovery(&mut self, id: InstrumentId) -> BookResult<()> {
        let book = self
            .books
            .get_mut(&id)
            .ok_or(BookError::UnknownInstrument(id))?;

        book.require_recovery();

        Ok(())
    }

    /// Invalidates every instrument associated with a feed.
    ///
    /// A missing stream event could affect any instrument
    /// carried by that stream.
    pub fn require_feed_recovery(&mut self, feed: FeedId) {
        for book in self.books.values_mut() {
            if book.feed() == feed {
                book.require_recovery();
            }
        }
    }

    /// Drop the old session without declaring an empty market live.
    /// The owner must authorize the change and invalidate subscribers first.
    ///
    /// # Errors
    /// Returns `InvalidSnapshot` before changing any book if feeds are mixed,
    /// the stream changes, or the new session equals the old one.
    pub fn transition_session(&mut self, old: FeedId, new: FeedId) -> BookResult<()> {
        if new == old || old.stream_id != new.stream_id || self.iter().any(|b| b.feed() != old) {
            return Err(BookError::InvalidSnapshot);
        }
        for book in self.books.values_mut() {
            book.clear_for_recovery(new);
        }
        Ok(())
    }

    /// Captures a snapshot of one instrument's book.
    ///
    /// # Errors
    ///
    /// Returns `UnknownInstrument` if the instrument is not registered.
    /// Otherwise propagates the error from the capture.
    pub fn capture_snapshot(&self, id: InstrumentId) -> BookResult<BookSnapshot> {
        let book = self
            .books
            .get(&id)
            .ok_or(BookError::UnknownInstrument(id))?;

        BookSnapshot::capture(book)
    }

    /// Installs a snapshot into its registered book.
    ///
    /// # Errors
    ///
    /// Returns `UnknownInstrument` if the instrument is not registered.
    /// Otherwise propagates the error from the installation.
    pub fn install_snapshot(&mut self, snapshot: &BookSnapshot) -> BookResult<()> {
        let id = snapshot.instrument.id();

        let book = self
            .books
            .get_mut(&id)
            .ok_or(BookError::UnknownInstrument(id))?;

        snapshot.install(book)
    }

    /// Installs an authoritative snapshot for a new session.
    ///
    /// The caller must authenticate the new session and
    /// coordinate the transition with the sequencer.
    ///
    /// # Errors
    ///
    /// Returns `UnknownInstrument` if the instrument is not registered.
    /// Returns `InvalidSnapshot` if the instrument definition
    /// differs or the feed identity is unchanged, or the error from
    /// restoring the snapshot.
    pub fn install_new_session(&mut self, snapshot: &BookSnapshot) -> BookResult<()> {
        let id = snapshot.instrument.id();

        let current = self
            .books
            .get_mut(&id)
            .ok_or(BookError::UnknownInstrument(id))?;

        if snapshot.instrument != *current.instrument() || snapshot.feed == current.feed() {
            return Err(BookError::InvalidSnapshot);
        }

        let restored = snapshot.restore(self.config)?;

        *current = restored;

        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = &OrderBook> {
        self.books.values()
    }
}
