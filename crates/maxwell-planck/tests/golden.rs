//! Cross-language golden tests.
//!
//! The byte strings below are copies of two fixture files from
//! the Planck repository, `tests/fixtures/wire/v3/`, taken at
//! commit `f29fd5d`, the commit `Cargo.lock` pins. Planck's
//! C++ test suite rebuilds those files from its own structs on
//! every run, so they are what a Planck venue really sends.
//!
//! These tests prove that Maxwell reads those exact bytes into
//! the expected Maxwell events. After moving `planck-wire` to
//! a commit that changes the wire protocol, copy the fixtures
//! again.

use maxwell_core::{
    EventEnvelope, ExchangeTimestamp, FeedId, InstrumentId, MarketEvent, OrderAdded, OrderDeleted,
    OrderExecuted, OrderId, Price, Quantity, SequenceNumber, SequenceRange, SessionId, Side,
    StreamId, TradeId,
};
use maxwell_planck::{
    AdapterError, MAX_DATAGRAM_SIZE, MAX_EVENTS_PER_DATAGRAM, PlanckAdapter, RetransmitRequest,
};

// ============================================================
// Planck fixture bytes
// ============================================================

/// `md_packet.bin`: a packet header with sequence 1000 on
/// stream 2, then `MdAddOrder`, `MdExecuted` and `MdDeleted`.
const MD_PACKET: &str = concat!(
    "e803000000000000",
    "0300020000000000",
    "2000400034120100",
    "0800000000000100",
    "42270000e8030000",
    "04002a36fe9c9717",
    "2800410034120000",
    "0800000000000100",
    "6400000000000000",
    "fa00000042270000",
    "05002a36fe9c9717",
    "1800420034120000",
    "0800000000000100",
    "06002a36fe9c9717",
);

/// `md_heartbeat.bin`: one datagram with no messages.
const MD_HEARTBEAT: &str = "eb030000000000000000020000000000";

// Values Planck's fixture generator writes into those files.
const STREAM: u16 = 2;
const SYMBOL: u16 = 0x1234;
const RESTING_ID: u64 = 0x0001_0000_0000_0008;
const T0: u64 = 1_700_000_000_000_000_000;

fn hex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);

    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

// ============================================================
// Maxwell side
// ============================================================

fn feed() -> FeedId {
    FeedId::new(StreamId::new(u32::from(STREAM)), SessionId::new(1))
}

fn adapter() -> PlanckAdapter {
    PlanckAdapter::new(feed())
}

fn events() -> Vec<EventEnvelope> {
    Vec::with_capacity(MAX_EVENTS_PER_DATAGRAM)
}

// ============================================================
// Tests
// ============================================================

#[test]
fn fixtures_have_the_sizes_planck_documents() {
    assert_eq!(hex(MD_PACKET).len(), 112);
    assert_eq!(hex(MD_HEARTBEAT).len(), 16);

    assert!(hex(MD_PACKET).len() <= MAX_DATAGRAM_SIZE);
}

#[test]
fn planck_packet_becomes_three_maxwell_events() {
    let mut events = events();

    let summary = adapter()
        .translate_datagram(&hex(MD_PACKET), &mut events)
        .unwrap();

    assert!(!summary.is_heartbeat());
    assert_eq!(summary.first_sequence, SequenceNumber::new(1_000));
    assert_eq!(summary.count, 3);
    assert_eq!(summary.next_sequence, SequenceNumber::new(1_003));

    assert_eq!(
        summary.range(),
        SequenceRange::new(SequenceNumber::new(1_000), SequenceNumber::new(1_002)),
    );

    assert_eq!(events.len(), 3);

    for (offset, event) in (0u64..).zip(&events) {
        assert_eq!(event.header.feed(), feed());
        assert_eq!(event.sequence(), SequenceNumber::new(1_000 + offset));

        assert_eq!(
            event.header.instrument_id,
            InstrumentId::new(u32::from(SYMBOL)),
        );

        assert_eq!(
            event.header.exchange_timestamp,
            Some(ExchangeTimestamp::new(T0 + 4 + offset)),
        );

        event.validate().unwrap();
    }

    assert_eq!(
        events[0].event,
        MarketEvent::OrderAdded(OrderAdded {
            order_id: OrderId::new(RESTING_ID),
            side: Side::Sell,
            price: Price::new(10_050),
            quantity: Quantity::new(1_000),
        }),
    );

    assert_eq!(
        events[1].event,
        MarketEvent::OrderExecuted(OrderExecuted {
            order_id: OrderId::new(RESTING_ID),
            trade_id: TradeId::new(100),
            execution_price: Price::new(10_050),
            executed_quantity: Quantity::new(250),
        }),
    );

    assert_eq!(
        events[2].event,
        MarketEvent::OrderDeleted(OrderDeleted {
            order_id: OrderId::new(RESTING_ID),
        }),
    );
}

#[test]
fn planck_heartbeat_reports_the_next_sequence() {
    let mut events = events();

    let summary = adapter()
        .translate_datagram(&hex(MD_HEARTBEAT), &mut events)
        .unwrap();

    assert!(summary.is_heartbeat());
    assert!(events.is_empty());
    assert_eq!(summary.range(), None);

    // The heartbeat fixture follows the packet fixture: it
    // names the sequence after the packet's last message.
    assert_eq!(summary.first_sequence, SequenceNumber::new(1_003));
    assert_eq!(summary.next_sequence, SequenceNumber::new(1_003));
}

#[test]
fn retransmit_request_has_the_heartbeat_layout() {
    // A request is a bare packet header, exactly like a
    // heartbeat. A request for the single sequence 1003 on the
    // same stream therefore differs from the heartbeat fixture
    // only in its count field.
    let range = SequenceRange::new(SequenceNumber::new(1_003), SequenceNumber::new(1_003)).unwrap();

    let request = RetransmitRequest::new(STREAM, range);

    let mut expected = hex(MD_HEARTBEAT);

    expected[8] = 1;

    assert_eq!(request.to_bytes().as_slice(), expected);
}

#[test]
fn retransmit_request_covers_the_packet_fixture() {
    let mut events = events();

    let summary = adapter()
        .translate_datagram(&hex(MD_PACKET), &mut events)
        .unwrap();

    // Asking again for exactly what the packet carried.
    let request = RetransmitRequest::new(STREAM, summary.range().unwrap());

    assert_eq!(request.first_sequence(), summary.first_sequence);
    assert_eq!(request.count(), summary.count);

    // The request bytes equal the packet's own header.
    assert_eq!(request.to_bytes().as_slice(), &hex(MD_PACKET)[..16]);
}

#[test]
fn fixture_for_another_stream_is_rejected() {
    let other = PlanckAdapter::new(FeedId::new(StreamId::new(5), SessionId::new(1)));
    let mut events = events();

    assert_eq!(
        other.translate_datagram(&hex(MD_PACKET), &mut events),
        Err(AdapterError::UnexpectedStream {
            expected: 5,
            received: STREAM,
        }),
    );

    assert!(events.is_empty());
}

#[test]
fn damaged_fixture_yields_no_events() {
    let adapter = adapter();

    for cut in [1, 16, 40, 111] {
        let mut events = events();
        let bytes = hex(MD_PACKET);

        assert!(
            adapter
                .translate_datagram(&bytes[..cut], &mut events)
                .is_err(),
            "prefix of {cut} bytes was accepted",
        );

        assert!(events.is_empty());
    }

    // A reserved header byte that is not zero.
    let mut bytes = hex(MD_PACKET);
    let mut events = events();

    bytes[12] = 1;

    assert!(adapter.translate_datagram(&bytes, &mut events).is_err());
    assert!(events.is_empty());
}
