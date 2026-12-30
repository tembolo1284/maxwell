//! Replay candidate regression tests.
use maxwell_book::{BookConfig, BookManager};
use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, Price, Quantity, SequenceNumber, SessionId,
    StreamId,
};
use maxwell_planck::{
    PlanckAdapter,
    planck_wire::{MdAddOrder, MdMessage, Side as WireSide},
};
use maxwell_server::{
    planck_recovery::{PlanckReplay, PlanckSnapshot},
    replay_reconcile::ReplayCandidate,
};

fn feed() -> FeedId {
    FeedId::new(StreamId::new(2), SessionId::new(1))
}

fn instrument(id: u32) -> Instrument {
    Instrument::new(InstrumentConfig {
        id: InstrumentId::new(id),
        price_scale: 0,
        quantity_scale: 0,
        tick_size: Price::new(1),
        lot_size: Quantity::new(1),
        min_price: Price::new(0),
        max_price: Price::new(255),
        min_quantity: Quantity::new(1),
        max_quantity: Quantity::new(1000),
    })
    .unwrap()
}

fn config() -> BookConfig {
    BookConfig::new(256, 8, 3)
}

fn row(symbol_id: u16, order_id: u64) -> MdAddOrder {
    MdAddOrder {
        symbol_id,
        order_id,
        side: WireSide::Buy,
        price: 100,
        qty: 12,
        timestamp: 0,
    }
}

fn snapshot(last_sequence: u64, orders: Vec<MdAddOrder>) -> PlanckSnapshot {
    PlanckSnapshot {
        start: maxwell_planck::VenueStart {
            venue: maxwell_planck::planck_wire::VenueId {
                history_high: 1,
                history_low: 2,
                generation: 3,
            },
            epoch: 4,
        },
        stream_id: 2,
        last_sequence,
        orders,
    }
}
fn empty_manager() -> BookManager {
    let mut manager = BookManager::new(config()).unwrap();
    for id in 1..=3 {
        manager.register(instrument(id), feed()).unwrap();
    }
    manager
}

fn candidate(current: &BookManager) -> ReplayCandidate {
    ReplayCandidate::new(current, &snapshot(20, vec![row(1, 10)]), feed(), 20).unwrap()
}
fn batch(first_sequence: u64, ids: &[u64]) -> PlanckReplay {
    PlanckReplay {
        start: maxwell_planck::VenueStart {
            venue: maxwell_planck::planck_wire::VenueId {
                history_high: 1,
                history_low: 2,
                generation: 3,
            },
            epoch: 4,
        },
        stream_id: 2,
        first_sequence,
        messages: ids
            .iter()
            .map(|&id| MdMessage::AddOrder(row(1, id)))
            .collect(),
    }
}
fn event(sequence: u64, id: u64) -> maxwell_core::EventEnvelope {
    PlanckAdapter::new(feed())
        .translate_message(sequence, &MdMessage::AddOrder(row(1, id)))
        .unwrap()
}
#[test]
fn replay_then_buffered_live() {
    let current = empty_manager();
    let mut c = candidate(&current);
    c.apply_replay(&batch(21, &[11, 12])).unwrap();
    assert!(!c.apply_buffered(event(22, 12)).unwrap());
    assert!(c.apply_buffered(event(23, 13)).unwrap());
    let (books, next) = c.finish(23).unwrap();
    assert_eq!(next, SequenceNumber::new(24));
    assert_eq!(books.book(InstrumentId::new(1)).unwrap().order_count(), 4);
    assert_eq!(current.book(InstrumentId::new(1)).unwrap().order_count(), 0);
}
#[test]
fn gap_can_be_filled_before_retry() {
    let mut c = candidate(&empty_manager());
    assert!(c.apply_buffered(event(22, 12)).is_err());
    assert_eq!(c.next_expected(), SequenceNumber::new(21));
    c.apply_replay(&batch(21, &[11])).unwrap();
    assert!(c.apply_buffered(event(22, 12)).unwrap());
    assert!(c.finish(22).is_ok());
}
#[test]
fn incomplete_candidate_cannot_finish() {
    assert!(candidate(&empty_manager()).finish(21).is_err());
}
#[test]
fn stale_snapshot_rejected_against_global_cursor() {
    assert!(ReplayCandidate::new(&empty_manager(), &snapshot(20, vec![]), feed(), 21).is_err());
}
#[test]
fn malformed_batch_poisons_candidate() {
    let mut c = candidate(&empty_manager());
    assert!(c.apply_replay(&batch(22, &[11])).is_err());
    assert!(c.finish(20).is_err());
}
#[test]
fn partial_failure_cannot_escape_staging() {
    let current = empty_manager();
    let mut c = candidate(&current);
    assert!(c.apply_replay(&batch(21, &[11, 11])).is_err());
    assert!(c.finish(20).is_err());
    assert_eq!(current.book(InstrumentId::new(1)).unwrap().order_count(), 0);
}
#[test]
fn foreign_replay_rejected() {
    let mut c = candidate(&empty_manager());
    let mut replay = batch(21, &[11]);
    replay.stream_id = 3;
    assert!(c.apply_replay(&replay).is_err());
    assert!(c.finish(20).is_err());
}

#[test]
fn v5_mixed_replay_poisons_candidate() {
    let mut c = candidate(&empty_manager());
    let mut r = batch(21, &[11]);
    r.start.epoch += 1;
    assert!(c.apply_replay(&r).is_err());
    assert!(c.finish(20).is_err());
}
