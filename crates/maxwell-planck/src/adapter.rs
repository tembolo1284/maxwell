//! Datagram-level translation.
//!
//! Applies feed identity and sequence numbers to translated
//! Planck messages and enforces all-or-nothing delivery of
//! each datagram.

use maxwell_core::{
    EventEnvelope, EventHeader, EventId, ExchangeTimestamp, FeedId, SequenceNumber, SequenceRange,
};
use planck_wire::{MdMessage, Packet};

use crate::error::AdapterError;
use crate::translate::{instrument_of, translate_event};

// ============================================================
// Packet summary
// ============================================================

/// Describes the sequence numbers one datagram accounted for.
///
/// The recovery coordinator uses this to detect loss. A
/// heartbeat carries no events but still proves how far the
/// stream has advanced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketSummary {
    pub start: crate::VenueStart,
    /// Sequence number of the first message in the datagram.
    ///
    /// For a heartbeat, the number the next message will carry.
    pub first_sequence: SequenceNumber,

    /// Number of messages in the datagram.
    pub count: u16,

    /// Sequence number that follows the datagram.
    pub next_sequence: SequenceNumber,
}

impl PacketSummary {
    /// Returns true when the datagram carried no messages.
    #[must_use]
    #[inline]
    pub const fn is_heartbeat(self) -> bool {
        self.count == 0
    }

    /// Returns the sequence numbers the datagram carried.
    ///
    /// A heartbeat carries none.
    #[must_use]
    #[inline]
    pub const fn range(self) -> Option<SequenceRange> {
        if self.count == 0 {
            return None;
        }

        SequenceRange::from_count(self.first_sequence, self.count as u64)
    }
}

// ============================================================
// Planck adapter
// ============================================================

/// Translates the datagrams of one Planck stream.
///
/// One adapter serves one Planck matching shard. The feed
/// identity is fixed at construction: the stream identifier
/// must equal the shard's Planck stream identifier, and the
/// session identifier is assigned by the application because
/// the Planck feed carries none.
///
/// The adapter holds no mutable state. Translating the same
/// datagram twice yields the same events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanckAdapter {
    feed: FeedId,
}

impl PlanckAdapter {
    /// Constructs an adapter for one Planck stream.
    #[must_use]
    #[inline]
    pub const fn new(feed: FeedId) -> Self {
        Self { feed }
    }

    /// Returns the feed identity applied to every event.
    #[must_use]
    #[inline]
    pub const fn feed(&self) -> FeedId {
        self.feed
    }

    // --------------------------------------------------------
    // Message translation
    // --------------------------------------------------------

    /// Translates one Planck message carrying the supplied
    /// sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error when the sequence number is zero or
    /// the message violates a Maxwell event invariant, such as
    /// a resting order with no quantity.
    pub fn translate_message(
        &self,
        sequence: u64,
        message: &MdMessage,
    ) -> Result<EventEnvelope, AdapterError> {
        if sequence == 0 {
            return Err(AdapterError::ZeroSequence);
        }

        let header = EventHeader::new(
            EventId::new(self.feed, SequenceNumber::new(sequence)),
            instrument_of(message),
            Some(ExchangeTimestamp::new(message.timestamp())),
        );

        EventEnvelope::try_new(header, translate_event(message))
            .map_err(|error| AdapterError::Event { sequence, error })
    }

    // --------------------------------------------------------
    // Datagram translation
    // --------------------------------------------------------

    /// Translates one complete Planck datagram.
    ///
    /// Translated events are appended to `events` in sequence
    /// order. Existing contents are preserved, so a caller may
    /// reuse one buffer for the life of the process.
    ///
    /// Translation is all-or-nothing. When any part of the
    /// datagram is rejected, `events` is left exactly as it
    /// was supplied.
    ///
    /// Sequence continuity is deliberately not checked here.
    /// That responsibility belongs to the recovery coordinator,
    /// which receives the returned summary.
    ///
    /// # Errors
    ///
    /// Returns an error when the bytes are not a well-formed
    /// Planck datagram, when the datagram belongs to another
    /// stream, when it carries sequence number zero, or when a
    /// message violates a Maxwell event invariant.
    pub fn translate_datagram(
        &self,
        datagram: &[u8],
        events: &mut Vec<EventEnvelope>,
    ) -> Result<PacketSummary, AdapterError> {
        if datagram.len() > crate::MAX_DATAGRAM_SIZE {
            return Err(planck_wire::WireError::BadPacket("oversize datagram").into());
        }
        let packet = Packet::parse(datagram)?;
        let header = packet.header;

        if u32::from(header.stream_id) != self.feed.stream_id.raw() {
            return Err(AdapterError::UnexpectedStream {
                expected: self.feed.stream_id.raw(),
                received: header.stream_id,
            });
        }

        if header.sequence == 0 {
            return Err(AdapterError::ZeroSequence);
        }

        let retained = events.len();

        for (sequence, message) in packet.messages() {
            match self.translate_message(sequence, &message) {
                Ok(event) => events.push(event),

                Err(error) => {
                    events.truncate(retained);

                    return Err(error);
                }
            }
        }

        Ok(PacketSummary {
            start: crate::VenueStart {
                venue: header.venue,
                epoch: header.epoch,
            },
            first_sequence: SequenceNumber::new(header.sequence),
            count: header.count,
            next_sequence: SequenceNumber::new(header.next_sequence()),
        })
    }
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;
    use maxwell_core::event::EventError;
    use maxwell_core::{
        EventKind, InstrumentId, MarketEvent, OrderId, Quantity, SessionId, StreamId,
    };
    use planck_wire::{MdAddOrder, MdDeleted, MdExecuted, PacketHeader, WireError};

    const STREAM: u16 = 2;
    const SYMBOL: u16 = 0x1234;
    const ORDER: u64 = 0x0001_0000_0000_0008;
    const T0: u64 = 1_700_000_000_000_000_000;

    fn feed() -> FeedId {
        FeedId::new(StreamId::new(u32::from(STREAM)), SessionId::new(9))
    }

    fn adapter() -> PlanckAdapter {
        PlanckAdapter::new(feed())
    }

    fn add(qty: u32) -> MdAddOrder {
        MdAddOrder {
            symbol_id: SYMBOL,
            side: planck_wire::Side::Sell,
            order_id: ORDER,
            price: 10_050,
            qty,
            timestamp: T0 + 4,
        }
    }

    fn executed(qty: u32) -> MdExecuted {
        MdExecuted {
            symbol_id: SYMBOL,
            order_id: ORDER,
            match_id: 100,
            qty,
            price: 10_050,
            timestamp: T0 + 5,
        }
    }

    fn deleted() -> MdDeleted {
        MdDeleted {
            symbol_id: SYMBOL,
            order_id: ORDER,
            timestamp: T0 + 6,
        }
    }

    fn datagram(sequence: u64, stream_id: u16, messages: &[&[u8]]) -> Vec<u8> {
        let header = PacketHeader {
            venue: Default::default(),
            epoch: 0,
            sequence,
            count: u16::try_from(messages.len()).unwrap(),
            stream_id,
        };

        let mut bytes = header.to_bytes().to_vec();

        for message in messages {
            bytes.extend_from_slice(message);
        }

        bytes
    }

    fn three_messages() -> Vec<u8> {
        datagram(
            1000,
            STREAM,
            &[
                &add(1_000).to_bytes(),
                &executed(250).to_bytes(),
                &deleted().to_bytes(),
            ],
        )
    }

    // --------------------------------------------------------
    // Datagram translation
    // --------------------------------------------------------

    #[test]
    fn translates_every_message_in_sequence_order() {
        let mut events = Vec::new();

        let summary = adapter()
            .translate_datagram(&three_messages(), &mut events)
            .unwrap();

        assert_eq!(events.len(), 3);
        assert_eq!(
            events.iter().map(|event| event.kind()).collect::<Vec<_>>(),
            [
                EventKind::OrderAdded,
                EventKind::OrderExecuted,
                EventKind::OrderDeleted
            ]
        );
        assert_eq!(
            events
                .iter()
                .map(|event| event.sequence().raw())
                .collect::<Vec<_>>(),
            [1000, 1001, 1002]
        );
        assert_eq!(summary.first_sequence, SequenceNumber::new(1000));
        assert_eq!(summary.count, 3);
        assert_eq!(summary.next_sequence, SequenceNumber::new(1003));
        assert!(!summary.is_heartbeat());

        let range = summary.range().unwrap();

        assert_eq!(range.start(), SequenceNumber::new(1000));
        assert_eq!(range.end(), SequenceNumber::new(1002));
    }

    #[test]
    fn stamps_feed_instrument_and_exchange_time() {
        let mut events = Vec::new();

        adapter()
            .translate_datagram(&three_messages(), &mut events)
            .unwrap();

        for event in &events {
            assert_eq!(event.feed(), feed());
            assert_eq!(event.instrument_id(), InstrumentId::new(u32::from(SYMBOL)));
        }

        assert_eq!(
            events[0].exchange_timestamp(),
            Some(ExchangeTimestamp::new(T0 + 4))
        );
        assert_eq!(
            events[2].exchange_timestamp(),
            Some(ExchangeTimestamp::new(T0 + 6))
        );
    }

    #[test]
    fn carries_payloads_through() {
        let mut events = Vec::new();

        adapter()
            .translate_datagram(&three_messages(), &mut events)
            .unwrap();

        let MarketEvent::OrderExecuted(execution) = events[1].event else {
            panic!("expected an execution");
        };

        assert_eq!(execution.order_id, OrderId::new(ORDER));
        assert_eq!(execution.executed_quantity, Quantity::new(250));
    }

    #[test]
    fn heartbeat_yields_no_events_and_reports_progress() {
        let mut events = Vec::new();

        let summary = adapter()
            .translate_datagram(&datagram(1003, STREAM, &[]), &mut events)
            .unwrap();

        assert!(events.is_empty());
        assert!(summary.is_heartbeat());
        assert_eq!(summary.range(), None);
        assert_eq!(summary.first_sequence, SequenceNumber::new(1003));
        assert_eq!(summary.next_sequence, SequenceNumber::new(1003));
    }

    #[test]
    fn appends_after_existing_events() {
        let mut events = Vec::new();
        let adapter = adapter();

        adapter
            .translate_datagram(&datagram(1, STREAM, &[&add(10).to_bytes()]), &mut events)
            .unwrap();
        adapter
            .translate_datagram(&datagram(2, STREAM, &[&deleted().to_bytes()]), &mut events)
            .unwrap();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].sequence(), SequenceNumber::new(1));
        assert_eq!(events[1].sequence(), SequenceNumber::new(2));
    }

    #[test]
    fn translation_is_repeatable() {
        let mut first = Vec::new();
        let mut second = Vec::new();

        adapter()
            .translate_datagram(&three_messages(), &mut first)
            .unwrap();
        adapter()
            .translate_datagram(&three_messages(), &mut second)
            .unwrap();

        assert_eq!(first, second);
    }

    #[test]
    fn largest_datagram_fits_the_documented_capacity() {
        let message = deleted().to_bytes();
        let messages = vec![message.as_slice(); crate::MAX_EVENTS_PER_DATAGRAM];
        let bytes = datagram(1, STREAM, &messages);

        assert!(bytes.len() <= crate::MAX_DATAGRAM_SIZE);
        assert!(bytes.len() + message.len() > crate::MAX_DATAGRAM_SIZE);

        let mut events = Vec::with_capacity(crate::MAX_EVENTS_PER_DATAGRAM);

        adapter().translate_datagram(&bytes, &mut events).unwrap();

        assert_eq!(events.len(), crate::MAX_EVENTS_PER_DATAGRAM);
        assert_eq!(events.capacity(), crate::MAX_EVENTS_PER_DATAGRAM);
    }

    // --------------------------------------------------------
    // Rejection
    // --------------------------------------------------------

    #[test]
    fn rejects_another_stream() {
        let mut events = Vec::new();

        let result = adapter().translate_datagram(
            &datagram(1, STREAM + 1, &[&add(10).to_bytes()]),
            &mut events,
        );

        assert_eq!(
            result,
            Err(AdapterError::UnexpectedStream {
                expected: u32::from(STREAM),
                received: STREAM + 1,
            })
        );
        assert!(events.is_empty());
    }

    #[test]
    fn rejects_a_stream_identifier_planck_cannot_send() {
        let wide = PlanckAdapter::new(FeedId::new(StreamId::new(70_000), SessionId::new(9)));
        let mut events = Vec::new();

        // 70_000 truncated to sixteen bits is 4_464. A match on
        // the truncated value would be a silent misrouting.
        let result =
            wide.translate_datagram(&datagram(1, 4_464, &[&add(10).to_bytes()]), &mut events);

        assert!(matches!(result, Err(AdapterError::UnexpectedStream { .. })));
    }

    #[test]
    fn rejects_sequence_zero() {
        let mut events = Vec::new();

        assert_eq!(
            adapter().translate_datagram(&datagram(0, STREAM, &[]), &mut events),
            Err(AdapterError::ZeroSequence)
        );
        assert_eq!(
            adapter().translate_message(0, &MdMessage::Deleted(deleted())),
            Err(AdapterError::ZeroSequence)
        );
    }

    #[test]
    fn rejects_malformed_bytes() {
        let mut events = Vec::new();

        assert!(matches!(
            adapter().translate_datagram(&[0; 7], &mut events),
            Err(AdapterError::Wire(WireError::Truncated { .. }))
        ));

        let mut bytes = three_messages();

        bytes.truncate(bytes.len() - 1);

        assert!(matches!(
            adapter().translate_datagram(&bytes, &mut events),
            Err(AdapterError::Wire(_))
        ));
        assert!(events.is_empty());
    }

    #[test]
    fn rejects_an_order_resting_with_no_quantity() {
        let mut events = Vec::new();

        assert_eq!(
            adapter().translate_datagram(&datagram(5, STREAM, &[&add(0).to_bytes()]), &mut events),
            Err(AdapterError::Event {
                sequence: 5,
                error: EventError::ZeroOrderQuantity,
            })
        );
    }

    #[test]
    fn rejects_an_execution_of_nothing() {
        let mut events = Vec::new();

        assert_eq!(
            adapter().translate_datagram(
                &datagram(5, STREAM, &[&executed(0).to_bytes()]),
                &mut events
            ),
            Err(AdapterError::Event {
                sequence: 5,
                error: EventError::ZeroExecutionQuantity,
            })
        );
    }

    #[test]
    fn a_rejected_datagram_contributes_no_events() {
        let adapter = adapter();
        let mut events = Vec::new();

        adapter
            .translate_datagram(&datagram(1, STREAM, &[&add(10).to_bytes()]), &mut events)
            .unwrap();

        let retained = events.clone();

        // Two good messages, then one that Maxwell rejects.
        let result = adapter.translate_datagram(
            &datagram(
                2,
                STREAM,
                &[
                    &executed(5).to_bytes(),
                    &executed(5).to_bytes(),
                    &add(0).to_bytes(),
                ],
            ),
            &mut events,
        );

        assert_eq!(
            result,
            Err(AdapterError::Event {
                sequence: 4,
                error: EventError::ZeroOrderQuantity,
            })
        );
        assert_eq!(events, retained);
    }
}
