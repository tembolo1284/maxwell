//! Transactional installation of authoritative upstream market snapshots.
//!
//! All books are reconstructed in isolated storage before the active
//! market is replaced. Upstream sequencing must be reconciled separately.

use maxwell_book::{BookError, BookManager};
use maxwell_core::{FeedId, SequenceNumber};

use crate::error::{ServerError, ServerResult};
use crate::pipeline::Pipeline;
use crate::planck_recovery::PlanckSnapshot;
use crate::planck_snapshot::translate_snapshot;

/// Reconstructs a complete replacement for a single-feed market.
///
/// The current manager is never modified, even if restoration fails.
/// Existing instrument definitions and resource limits are retained.
/// A snapshot older than any existing book is rejected.
pub fn stage_snapshot(
    current: &BookManager,
    source: &PlanckSnapshot,
    feed: FeedId,
) -> ServerResult<BookManager> {
    let config = current.config();
    let watermark = if source.last_sequence == 0 {
        None
    } else {
        Some(SequenceNumber::new(source.last_sequence))
    };

    let mut instruments = Vec::new();
    instruments
        .try_reserve_exact(current.instrument_count())
        .map_err(|_| ServerError::AllocationFailed)?;

    for book in current.iter() {
        if book.feed() != feed || watermark < book.last_sequence() {
            return Err(BookError::InvalidSnapshot.into());
        }
        instruments.push(*book.instrument());
    }
    instruments.sort_unstable_by_key(|instrument| instrument.id());

    let snapshots = translate_snapshot(source, feed, &instruments, config)?;
    let mut staged = BookManager::new(config)?;

    for snapshot in &snapshots {
        staged.register(snapshot.instrument, snapshot.feed)?;
        staged.install_snapshot(snapshot)?;
    }

    if staged.instrument_count() != current.instrument_count() {
        return Err(ServerError::InvariantViolation(
            "snapshot changed the registered instrument count",
        ));
    }

    for book in staged.iter() {
        book.validate_consistency()?;
    }

    Ok(staged)
}

/// Installs a complete authoritative snapshot on the book-owning thread.
///
/// The caller must first validate the snapshot against the global upstream
/// cursor, authenticate the feed session, and prevent live event application
/// during installation. A per-book watermark is not a global cursor.
///
/// On success, downstream subscribers require resynchronization and the
/// pipeline remains invalid until upstream replay and sequencing converge.
/// On failure, this function leaves the pipeline unchanged.
pub fn install_snapshot(
    pipeline: &mut Pipeline,
    source: &PlanckSnapshot,
    feed: FeedId,
) -> ServerResult<()> {
    if pipeline.is_valid() || pipeline.has_pending_publication() {
        return Err(ServerError::InvalidState(
            "snapshot installation requires an invalidated pipeline",
        ));
    }

    let staged = stage_snapshot(pipeline.books(), source, feed)?;

    // All fallible work is complete. No live mutation may interleave
    // with this commit on the single book-owning thread.
    pipeline.invalidate();
    *pipeline.books_mut() = staged;

    Ok(())
}
