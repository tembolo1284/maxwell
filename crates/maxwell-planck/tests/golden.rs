//! Unmodified Planck C++ wire fixtures from 5472b00.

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

const MD_PACKET: &[u8] = include_bytes!("../../../tests/fixtures/planck/v5/md_packet.bin");
const MD_HEARTBEAT: &[u8] = include_bytes!("../../../tests/fixtures/planck/v5/md_heartbeat.bin");
const START: maxwell_planck::VenueStart = maxwell_planck::VenueStart {
    venue: maxwell_planck::planck_wire::VenueId {
        history_high: 0x4142434445464748,
        history_low: 0x5152535455565758,
        generation: 3,
    },
    epoch: 0x2122232425262728,
};
// Values Planck's fixture generator writes into those files.
const STREAM: u16 = 2;
const SYMBOL: u16 = 0x1234;
const RESTING_ID: u64 = 0x0001_0000_0000_0008;
const T0: u64 = 1_700_000_000_000_000_000;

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
    assert_eq!(MD_PACKET.len(), 144);
    assert_eq!(MD_HEARTBEAT.len(), 48);

    assert!(MD_PACKET.len() <= MAX_DATAGRAM_SIZE);
}

#[test]
fn planck_packet_becomes_three_maxwell_events() {
    let mut events = events();

    let summary = adapter()
        .translate_datagram(MD_PACKET, &mut events)
        .unwrap();

    assert!(!summary.is_heartbeat());
    assert_eq!(summary.start, START);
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
        .translate_datagram(MD_HEARTBEAT, &mut events)
        .unwrap();

    assert!(summary.is_heartbeat());
    assert_eq!(summary.start, START);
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

    let request = RetransmitRequest::for_start(STREAM, range, START);

    let mut expected = MD_HEARTBEAT.to_vec();

    expected[8] = 1;

    assert_eq!(request.to_bytes().as_slice(), expected);
}

#[test]
fn retransmit_request_covers_the_packet_fixture() {
    let mut events = events();

    let summary = adapter()
        .translate_datagram(MD_PACKET, &mut events)
        .unwrap();

    // Asking again for exactly what the packet carried.
    let request = RetransmitRequest::for_start(STREAM, summary.range().unwrap(), summary.start);

    assert_eq!(request.first_sequence(), summary.first_sequence);
    assert_eq!(request.count(), summary.count);

    // The request bytes equal the packet's own header.
    assert_eq!(request.to_bytes().as_slice(), &MD_PACKET[..48]);
}

#[test]
fn fixture_for_another_stream_is_rejected() {
    let other = PlanckAdapter::new(FeedId::new(StreamId::new(5), SessionId::new(1)));
    let mut events = events();

    assert_eq!(
        other.translate_datagram(MD_PACKET, &mut events),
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

    for cut in 0..MD_PACKET.len() {
        let mut events = events();
        let bytes = MD_PACKET;

        assert!(
            adapter
                .translate_datagram(&bytes[..cut], &mut events)
                .is_err(),
            "prefix of {cut} bytes was accepted",
        );

        assert!(events.is_empty());
    }

    // A reserved header byte that is not zero.
    let mut bytes = MD_PACKET.to_vec();
    let mut events = events();

    bytes[14] = 1;

    assert!(adapter.translate_datagram(&bytes, &mut events).is_err());
    assert!(events.is_empty());
}

#[test]
fn v5_rejects_legacy_and_oversize() {
    let mut out = events();
    adapter().translate_datagram(MD_PACKET, &mut out).unwrap();
    let saved = out.clone();
    let mut invalid = MD_PACKET.to_vec();
    invalid[16..32].fill(0);
    let mut wrong = MD_PACKET.to_vec();
    wrong[12] = 4;
    let mut big = MD_PACKET[..48].to_vec();
    big[8] = 57;
    big.extend(MD_PACKET[120..].repeat(57));
    assert!(big.len() > MAX_DATAGRAM_SIZE);
    for d in [
        invalid,
        wrong,
        big,
        [&MD_PACKET[..12], &[0; 4], &MD_PACKET[48..]].concat(),
        [&MD_HEARTBEAT[..12], &[0; 4]].concat(),
    ] {
        assert!(adapter().translate_datagram(&d, &mut out).is_err());
        assert_eq!(out, saved);
    }
}
