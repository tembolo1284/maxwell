//! Upstream snapshot translation regression tests.

use maxwell_book::{BookConfig, BookError};
use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, OrderId, Price, Quantity, SequenceNumber,
    SessionId, Side, StreamId,
};
use maxwell_planck::planck_wire::{MdAddOrder, Side as WireSide};
use maxwell_server::{planck_recovery::PlanckSnapshot, planck_snapshot::translate_snapshot};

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

fn snapshot(orders: Vec<MdAddOrder>) -> PlanckSnapshot {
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
        last_sequence: 42,
        orders,
    }
}

#[test]
fn translates_interleaved_instruments_and_preserves_priority() {
    let source = snapshot(vec![
        row(1, 90),
        MdAddOrder {
            side: WireSide::Sell,
            price: 110,
            ..row(2, 20)
        },
        row(1, 3),
    ]);
    let books = translate_snapshot(
        &source,
        feed(),
        &[instrument(3), instrument(2), instrument(1)],
        config(),
    )
    .unwrap();
    assert_eq!(books.len(), 3);
    for (book, id) in books.iter().zip(1..=3) {
        assert_eq!(book.instrument.id(), InstrumentId::new(id));
        assert_eq!(book.feed, feed());
        assert_eq!(book.last_sequence, Some(SequenceNumber::new(42)));
    }
    assert_eq!(books[0].orders.len(), 2);
    let first = books[0].orders[0];
    let second = books[0].orders[1];
    assert_eq!(first.order_id(), OrderId::new(90));
    assert_eq!(second.order_id(), OrderId::new(3));
    assert_eq!(first.priority_sequence(), SequenceNumber::new(40));
    assert_eq!(second.priority_sequence(), SequenceNumber::new(42));
    assert_eq!(first.side(), Side::Buy);
    assert_eq!(first.price(), Price::new(100));
    assert_eq!(first.quantity(), Quantity::new(12));
    assert_eq!(books[1].orders[0].side(), Side::Sell);
    assert_eq!(
        books[1].orders[0].priority_sequence(),
        SequenceNumber::new(41)
    );
    assert!(books[2].orders.is_empty());
    for book in books {
        let restored = book.restore(config()).unwrap();
        assert_eq!(restored.order_count(), book.orders.len());
        restored.validate_consistency().unwrap();
    }
}

#[test]
fn empty_initial_snapshot_has_no_watermark() {
    let source = PlanckSnapshot {
        last_sequence: 0,
        ..snapshot(vec![])
    };
    let books = translate_snapshot(&source, feed(), &[instrument(1)], config()).unwrap();
    assert_eq!(books[0].last_sequence, None);
    assert!(books[0].orders.is_empty());
}

#[test]
fn empty_later_snapshot_retains_watermark() {
    let books = translate_snapshot(&snapshot(vec![]), feed(), &[instrument(1)], config()).unwrap();
    assert_eq!(books[0].last_sequence, Some(SequenceNumber::new(42)));
}

#[test]
fn rejects_wrong_stream() {
    let source = PlanckSnapshot {
        stream_id: 3,
        ..snapshot(vec![])
    };
    assert_eq!(
        translate_snapshot(&source, feed(), &[instrument(1)], config()),
        Err(BookError::InvalidSnapshot)
    );
}

#[test]
fn rejects_unknown_instrument() {
    assert_eq!(
        translate_snapshot(
            &snapshot(vec![row(2, 1)]),
            feed(),
            &[instrument(1)],
            config()
        ),
        Err(BookError::UnknownInstrument(InstrumentId::new(2)))
    );
}

#[test]
fn rejects_duplicate_instrument() {
    assert_eq!(
        translate_snapshot(
            &snapshot(vec![]),
            feed(),
            &[instrument(1), instrument(1)],
            config()
        ),
        Err(BookError::InstrumentAlreadyRegistered(InstrumentId::new(1)))
    );
}

#[test]
fn rejects_duplicate_order_across_instruments() {
    assert_eq!(
        translate_snapshot(
            &snapshot(vec![row(1, 9), row(2, 9)]),
            feed(),
            &[instrument(1), instrument(2)],
            config()
        ),
        Err(BookError::DuplicateOrder(OrderId::new(9)))
    );
}

#[test]
fn rejects_per_instrument_capacity_even_when_total_fits() {
    let source = snapshot(vec![row(1, 1), row(1, 2), row(1, 3)]);
    assert_eq!(
        translate_snapshot(
            &source,
            feed(),
            &[instrument(1), instrument(2)],
            BookConfig::new(256, 2, 3)
        ),
        Err(BookError::OrderCapacityExceeded)
    );
}

#[test]
fn rejects_invalid_price_and_zero_quantity() {
    for entry in [
        MdAddOrder {
            price: 256,
            ..row(1, 1)
        },
        MdAddOrder {
            qty: 0,
            ..row(1, 1)
        },
    ] {
        assert!(
            translate_snapshot(&snapshot(vec![entry]), feed(), &[instrument(1)], config()).is_err()
        );
    }
}

#[test]
fn rejects_invalid_watermarks() {
    for last_sequence in [0, u64::MAX] {
        let source = PlanckSnapshot {
            last_sequence,
            ..snapshot(vec![row(1, 1)])
        };
        assert_eq!(
            translate_snapshot(&source, feed(), &[instrument(1)], config()),
            Err(BookError::InvalidSnapshot)
        );
    }
}
