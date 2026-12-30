//! Planck interoperability integration tests.
//!
//! These tests carry Planck market data datagrams, as bytes,
//! through the Planck adapter and the public server API, and
//! inspect the reconstructed order book.
//!
//! No socket is involved. Receiving a live Planck feed, and
//! recovering from loss on it, are not yet implemented.

use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, MonotonicTimestamp, OrderId, Price,
    Quantity, SequenceNumber, SessionId, StreamId,
};
use maxwell_planck::planck_wire::{MdAddOrder, MdDeleted, MdExecuted, PacketHeader, Side};
use maxwell_planck::{MAX_EVENTS_PER_DATAGRAM, PlanckAdapter};

use maxwell_server::config::ServerConfig;
use maxwell_server::recovery::RecoveryOutcome;
use maxwell_server::server::Server;

// ============================================================
// Test fixtures
// ============================================================

const STREAM: u16 = 1;
const SYMBOL: u16 = 7;

const ASK: u64 = 0x0001_0000_0000_0001;
const BID: u64 = 0x0001_0000_0000_0002;

fn feed() -> FeedId {
    FeedId::new(StreamId::new(u32::from(STREAM)), SessionId::new(1))
}

fn instrument_id() -> InstrumentId {
    InstrumentId::new(u32::from(SYMBOL))
}

/// A Maxwell instrument for a Planck symbol.
///
/// Planck prices are whole ticks and quantities whole units,
/// so the tick and the lot are both one.
///
/// The price range is the Planck price band. With the Planck
/// defaults, `--band-low 0` and `--band-ticks 65536`, it is
/// exactly as wide as the default Maxwell book. A wider band
/// requires a larger `BookConfig::max_price_levels`.
fn instrument() -> Instrument {
    Instrument::new(InstrumentConfig {
        id: instrument_id(),
        price_scale: 0,
        quantity_scale: 0,
        tick_size: Price::new(1),
        lot_size: Quantity::new(1),
        min_price: Price::new(0),
        max_price: Price::new(65_535),
        min_quantity: Quantity::new(1),
        max_quantity: Quantity::new(1_000_000),
    })
    .unwrap()
}

fn running_server() -> Server {
    let mut server = Server::new(ServerConfig::default(), feed()).unwrap();

    server.register_instrument(instrument()).unwrap();
    server.start_empty(MonotonicTimestamp::new(0)).unwrap();

    server
}

fn add(order_id: u64, side: Side, price: i32, qty: u32) -> [u8; 32] {
    MdAddOrder {
        symbol_id: SYMBOL,
        side,
        order_id,
        price,
        qty,
        timestamp: 1_700_000_000_000_000_000,
    }
    .to_bytes()
}

fn executed(order_id: u64, price: i32, qty: u32) -> [u8; 40] {
    MdExecuted {
        symbol_id: SYMBOL,
        order_id,
        match_id: 500,
        qty,
        price,
        timestamp: 1_700_000_000_000_000_001,
    }
    .to_bytes()
}

fn deleted(order_id: u64) -> [u8; 24] {
    MdDeleted {
        symbol_id: SYMBOL,
        order_id,
        timestamp: 1_700_000_000_000_000_002,
    }
    .to_bytes()
}

fn datagram(sequence: u64, messages: &[&[u8]]) -> Vec<u8> {
    let header = PacketHeader {
        venue: Default::default(),
        epoch: 0,
        sequence,
        count: u16::try_from(messages.len()).unwrap(),
        stream_id: STREAM,
    };

    let mut bytes = header.to_bytes().to_vec();

    for message in messages {
        bytes.extend_from_slice(message);
    }

    bytes
}

/// Feeds one Planck datagram to the server, as the upstream
/// runtime will: translate the whole datagram, then ingest
/// its events in order.
fn feed_datagram(server: &mut Server, bytes: &[u8]) {
    let adapter = PlanckAdapter::new(feed());
    let mut events = Vec::with_capacity(MAX_EVENTS_PER_DATAGRAM);

    adapter.translate_datagram(bytes, &mut events).unwrap();

    for event in events {
        let sequence = event.sequence().raw();

        let outcome = server
            .ingest_event(event, MonotonicTimestamp::new(sequence))
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Published { sequence });
    }
}

// ============================================================
// Book reconstruction
// ============================================================

#[test]
fn planck_datagrams_rebuild_the_book() {
    let mut server = running_server();

    feed_datagram(
        &mut server,
        &datagram(
            1,
            &[
                &add(ASK, Side::Sell, 10_050, 1_000),
                &add(BID, Side::Buy, 10_040, 500),
            ],
        ),
    );

    let book = server.pipeline().books().book(instrument_id()).unwrap();

    assert_eq!(book.order_count(), 2);

    let (ask_price, ask_level) = book.best_ask().unwrap();
    let (bid_price, bid_level) = book.best_bid().unwrap();

    assert_eq!(ask_price, Price::new(10_050));
    assert_eq!(ask_level.quantity(), Quantity::new(1_000));
    assert_eq!(bid_price, Price::new(10_040));
    assert_eq!(bid_level.quantity(), Quantity::new(500));
    assert_eq!(book.last_sequence(), Some(SequenceNumber::new(2)));
    assert_eq!(server.status().next_expected, SequenceNumber::new(3));
}

#[test]
fn partial_execution_reduces_the_resting_order() {
    let mut server = running_server();

    feed_datagram(
        &mut server,
        &datagram(1, &[&add(ASK, Side::Sell, 10_050, 1_000)]),
    );
    feed_datagram(&mut server, &datagram(2, &[&executed(ASK, 10_050, 250)]));

    let book = server.pipeline().books().book(instrument_id()).unwrap();
    let (_, level) = book.best_ask().unwrap();

    assert_eq!(level.quantity(), Quantity::new(750));
    assert_eq!(level.order_count(), 1);
    assert!(book.orders().get(OrderId::new(ASK)).is_some());
}

/// Planck sends no deletion for an order that an execution
/// fills completely. The book must remove it regardless.
#[test]
fn full_execution_removes_the_order_without_a_deletion() {
    let mut server = running_server();

    feed_datagram(
        &mut server,
        &datagram(
            1,
            &[
                &add(ASK, Side::Sell, 10_050, 1_000),
                &executed(ASK, 10_050, 250),
                &executed(ASK, 10_050, 750),
            ],
        ),
    );

    let book = server.pipeline().books().book(instrument_id()).unwrap();

    assert!(book.is_empty());
    assert!(book.best_ask().is_none());
    assert!(book.orders().get(OrderId::new(ASK)).is_none());
    assert!(book.validate_consistency().is_ok());
}

#[test]
fn deletion_removes_a_resting_order() {
    let mut server = running_server();

    feed_datagram(
        &mut server,
        &datagram(
            1,
            &[
                &add(ASK, Side::Sell, 10_050, 1_000),
                &add(BID, Side::Buy, 10_040, 500),
            ],
        ),
    );
    feed_datagram(&mut server, &datagram(3, &[&deleted(BID)]));

    let book = server.pipeline().books().book(instrument_id()).unwrap();

    assert_eq!(book.order_count(), 1);
    assert!(book.best_bid().is_none());
    assert!(book.best_ask().is_some());
}

#[test]
fn heartbeat_changes_nothing() {
    let mut server = running_server();

    feed_datagram(
        &mut server,
        &datagram(1, &[&add(ASK, Side::Sell, 10_050, 1_000)]),
    );
    feed_datagram(&mut server, &datagram(2, &[]));

    let book = server.pipeline().books().book(instrument_id()).unwrap();

    assert_eq!(book.order_count(), 1);
    assert_eq!(server.status().next_expected, SequenceNumber::new(2));
}
