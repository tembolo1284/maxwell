//! Translation of authoritative Planck recovery snapshots.
//!
//! Snapshot priority values preserve relative venue order.
//! They are synthetic and are not historical event sequences.
//!
//! Translation does not mutate the active order books.

use std::collections::{HashMap, HashSet};

use maxwell_book::{BookConfig, BookError, BookResult, BookSnapshot, RestingOrder};
use maxwell_core::{FeedId, Instrument, InstrumentId, OrderId, Price, Quantity, SequenceNumber};
use maxwell_planck::translate_side;

use crate::planck_recovery::PlanckSnapshot;

/// Translates a complete upstream snapshot into individual
/// instrument snapshots.
///
/// Every configured instrument is included, even when empty.
///
/// # Errors
///
/// Rejects inconsistent stream identities, unknown instruments,
/// duplicate orders, invalid prices, zero quantities, invalid
/// watermarks and exceeded capacity limits.
pub fn translate_snapshot(
    source: &PlanckSnapshot,
    feed: FeedId,
    instruments: &[Instrument],
    config: BookConfig,
) -> BookResult<Vec<BookSnapshot>> {
    config.validate()?;

    if feed.stream_id != maxwell_core::StreamId::new(u32::from(source.stream_id)) {
        return Err(BookError::InvalidSnapshot);
    }

    if instruments.is_empty() || instruments.len() > config.max_instruments {
        return Err(BookError::InstrumentCapacityExceeded);
    }

    let capacity = instruments
        .len()
        .checked_mul(config.max_orders)
        .ok_or(BookError::OrderCapacityExceeded)?;

    if source.orders.len() > capacity {
        return Err(BookError::OrderCapacityExceeded);
    }

    let order_count =
        u64::try_from(source.orders.len()).map_err(|_| BookError::OrderCapacityExceeded)?;

    if order_count > source.last_sequence || source.last_sequence == u64::MAX {
        return Err(BookError::InvalidSnapshot);
    }

    let watermark = if source.last_sequence == 0 {
        None
    } else {
        Some(SequenceNumber::new(source.last_sequence))
    };

    let mut snapshots = Vec::new();

    snapshots
        .try_reserve_exact(instruments.len())
        .map_err(|_| BookError::AllocationFailed)?;

    let mut instrument_indices = HashMap::new();

    instrument_indices
        .try_reserve(instruments.len())
        .map_err(|_| BookError::AllocationFailed)?;

    for instrument in instruments {
        let id = instrument.id();

        if instrument_indices.insert(id, snapshots.len()).is_some() {
            return Err(BookError::InstrumentAlreadyRegistered(id));
        }

        snapshots.push(BookSnapshot {
            instrument: *instrument,
            feed,
            last_sequence: watermark,
            orders: Vec::new(),
        });
    }

    let mut seen_orders = HashSet::new();

    seen_orders
        .try_reserve(source.orders.len())
        .map_err(|_| BookError::AllocationFailed)?;

    // Synthetic priority values occupy the final N sequence
    // positions at or below the authoritative watermark.
    let priority_base = source.last_sequence - order_count;

    for (index, entry) in source.orders.iter().enumerate() {
        let instrument_id = InstrumentId::new(u32::from(entry.symbol_id));

        let snapshot_index = *instrument_indices
            .get(&instrument_id)
            .ok_or(BookError::UnknownInstrument(instrument_id))?;

        let snapshot = &mut snapshots[snapshot_index];

        if snapshot.orders.len() >= config.max_orders {
            return Err(BookError::OrderCapacityExceeded);
        }

        let order_id = OrderId::new(entry.order_id);

        if !seen_orders.insert(order_id) {
            return Err(BookError::DuplicateOrder(order_id));
        }

        let price = Price::new(i64::from(entry.price));
        let quantity = Quantity::new(u64::from(entry.qty));

        snapshot.instrument.validate_price(price)?;

        let priority_offset = u64::try_from(index).map_err(|_| BookError::InvalidSnapshot)?;

        let priority = SequenceNumber::new(priority_base + priority_offset + 1);

        let order = RestingOrder::new(
            order_id,
            translate_side(entry.side),
            price,
            quantity,
            priority,
        )?;

        snapshot
            .orders
            .try_reserve(1)
            .map_err(|_| BookError::AllocationFailed)?;

        snapshot.orders.push(order);
    }

    snapshots.sort_unstable_by_key(|snapshot| snapshot.instrument.id());

    Ok(snapshots)
}
