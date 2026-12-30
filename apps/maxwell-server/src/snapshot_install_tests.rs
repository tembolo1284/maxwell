//! Transactional upstream snapshot installation regression tests.
use crate::{
    config::ServerConfig,
    pipeline::Pipeline,
    planck_recovery::PlanckSnapshot,
    snapshot_install::{install_snapshot, stage_snapshot},
};
use maxwell_book::{BookConfig, BookManager, BookSnapshot};
use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, OrderId, Price, Quantity, SequenceNumber,
    SessionId, StreamId,
};
use maxwell_planck::planck_wire::{MdAddOrder, Side as WireSide};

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
fn original() -> PlanckSnapshot {
    snapshot(20, vec![row(1, 10), row(2, 20), row(3, 30)])
}
fn replacement() -> PlanckSnapshot {
    snapshot(
        42,
        vec![
            row(1, 90),
            MdAddOrder {
                side: WireSide::Sell,
                price: 110,
                ..row(2, 80)
            },
            row(1, 3),
        ],
    )
}
fn populated() -> BookManager {
    stage_snapshot(&empty_manager(), &original(), feed()).unwrap()
}
fn capture(manager: &BookManager) -> Vec<BookSnapshot> {
    let mut books: Vec<_> = manager
        .iter()
        .map(|book| manager.capture_snapshot(book.instrument().id()).unwrap())
        .collect();
    books.sort_unstable_by_key(|book| book.instrument.id());
    books
}
fn consistent(manager: &BookManager) {
    for book in manager.iter() {
        book.validate_consistency().unwrap();
    }
}
fn pipeline() -> Pipeline {
    let mut pipeline = Pipeline::new(&ServerConfig {
        book: config(),
        ..ServerConfig::default()
    })
    .unwrap();
    *pipeline.books_mut() = populated();
    pipeline
}
#[test]
fn staging_is_independent() {
    let current = populated();
    let before = capture(&current);
    let staged = stage_snapshot(&current, &replacement(), feed()).unwrap();
    assert_eq!(capture(&current), before);
    assert_ne!(capture(&staged), before);
    consistent(&current);
    consistent(&staged);
}
#[test]
fn preserves_instruments() {
    let current = populated();
    let staged = stage_snapshot(&current, &replacement(), feed()).unwrap();
    assert_eq!(staged.instrument_count(), 3);
    for id in 1..=3 {
        let id = InstrumentId::new(id);
        let book = staged.book(id).unwrap();
        assert_eq!(book.instrument(), current.book(id).unwrap().instrument());
        assert_eq!(book.feed(), feed());
    }
}
#[test]
fn replaces_orders_and_preserves_priority() {
    let staged = stage_snapshot(&populated(), &replacement(), feed()).unwrap();
    let books = capture(&staged);
    assert_eq!(books[0].orders.len(), 2);
    assert_eq!(books[1].orders.len(), 1);
    assert!(books[2].orders.is_empty());
    for (id, priority) in [(90, 40), (3, 42)] {
        let order = books[0]
            .orders
            .iter()
            .find(|order| order.order_id() == OrderId::new(id))
            .unwrap();
        assert_eq!(order.priority_sequence(), SequenceNumber::new(priority));
    }
    assert_eq!(books[1].orders[0].order_id(), OrderId::new(80));
    consistent(&staged);
}
#[test]
fn watermark_on_every_book() {
    let staged = stage_snapshot(&populated(), &replacement(), feed()).unwrap();
    for book in staged.iter() {
        assert_eq!(book.last_sequence(), Some(SequenceNumber::new(42)));
    }
}
#[test]
fn authoritative_empty_market() {
    let staged = stage_snapshot(&populated(), &snapshot(42, vec![]), feed()).unwrap();
    assert_eq!(staged.instrument_count(), 3);
    for book in staged.iter() {
        assert_eq!(book.order_count(), 0);
        assert_eq!(book.last_sequence(), Some(SequenceNumber::new(42)));
    }
    consistent(&staged);
}
#[test]
fn initial_empty_market() {
    let staged = stage_snapshot(&empty_manager(), &snapshot(0, vec![]), feed()).unwrap();
    assert_eq!(staged.instrument_count(), 3);
    for book in staged.iter() {
        assert_eq!(book.order_count(), 0);
        assert_eq!(book.last_sequence(), None);
    }
    consistent(&staged);
}
fn reject(source: &PlanckSnapshot, identity: FeedId) {
    let current = populated();
    let before = capture(&current);
    assert!(stage_snapshot(&current, source, identity).is_err());
    assert_eq!(capture(&current), before);
    consistent(&current);
}
#[test]
fn rejects_stale_watermark() {
    reject(&snapshot(19, vec![row(1, 90)]), feed());
}
#[test]
fn rejects_foreign_session() {
    reject(
        &replacement(),
        FeedId::new(StreamId::new(2), SessionId::new(2)),
    );
}
#[test]
fn rejects_unknown_instrument() {
    reject(
        &snapshot(42, vec![row(1, 90), row(2, 80), row(4, 70)]),
        feed(),
    );
}
#[test]
fn rejects_duplicate_order() {
    reject(&snapshot(42, vec![row(1, 90), row(2, 90)]), feed());
}
#[test]
fn rejects_capacity_overflow() {
    reject(
        &snapshot(42, (1..=9).map(|id| row(1, id)).collect()),
        feed(),
    );
}
#[test]
fn installation_replaces_complete_market() {
    let mut pipeline = pipeline();
    let before = capture(pipeline.books());
    let expected = stage_snapshot(pipeline.books(), &replacement(), feed()).unwrap();
    install_snapshot(&mut pipeline, &replacement(), feed()).unwrap();
    assert_ne!(capture(pipeline.books()), before);
    assert_eq!(capture(pipeline.books()), capture(&expected));
    consistent(pipeline.books());
}
#[test]
fn installation_does_not_enable_publication() {
    let mut pipeline = pipeline();
    install_snapshot(&mut pipeline, &replacement(), feed()).unwrap();
    assert!(!pipeline.is_valid());
    assert!(!pipeline.has_pending_publication());
}
#[test]
fn failed_installation_preserves_market() {
    let mut pipeline = pipeline();
    let before = capture(pipeline.books());
    let invalid = snapshot(
        42,
        vec![
            row(1, 90),
            row(2, 80),
            MdAddOrder {
                qty: 0,
                ..row(3, 70)
            },
        ],
    );
    assert!(install_snapshot(&mut pipeline, &invalid, feed()).is_err());
    assert_eq!(capture(pipeline.books()), before);
    assert!(!pipeline.is_valid());
    assert!(!pipeline.has_pending_publication());
    consistent(pipeline.books());
}
#[test]
fn repeated_installation_rejects_older_snapshot() {
    let mut pipeline = pipeline();
    install_snapshot(&mut pipeline, &replacement(), feed()).unwrap();
    let before = capture(pipeline.books());
    assert!(install_snapshot(&mut pipeline, &original(), feed()).is_err());
    assert_eq!(capture(pipeline.books()), before);
    consistent(pipeline.books());
}
#[test]
fn rejects_installation_while_pipeline_valid() {
    let mut pipeline = pipeline();
    pipeline.mark_valid().unwrap();
    let before = capture(pipeline.books());
    assert!(install_snapshot(&mut pipeline, &replacement(), feed()).is_err());
    assert!(pipeline.is_valid());
    assert_eq!(capture(pipeline.books()), before);
}
