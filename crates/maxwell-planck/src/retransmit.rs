//! Retransmission request encoding.
//!
//! A Planck retransmission request is one 48 byte packet
//! header, sent as a UDP datagram to the venue's retransmit
//! port. The venue answers with ordinary market data
//! datagrams, sent to the address the request came from.
//!
//! This module only encodes the request. Deciding when to ask,
//! sending the datagram and timing out an unanswered request
//! remain the responsibility of the application and the
//! recovery coordinator.
//!
//! The venue answers nothing when the range is older than its
//! retransmission history or has not been published yet. An
//! unanswered request can therefore only be detected by a
//! timeout.

use maxwell_core::{SequenceNumber, SequenceRange};
use planck_wire::PacketHeader;

// ============================================================
// Limits
// ============================================================

/// Most messages a Planck venue sends in answer to one
/// request.
pub const MAX_RETRANSMIT_COUNT: u16 = 512;

/// Encoded size of a retransmission request.
pub const RETRANSMIT_REQUEST_SIZE: usize = PacketHeader::SIZE;

// ============================================================
// Retransmission request
// ============================================================

/// One request for a contiguous run of past messages.
///
/// A request never asks for more than
/// [`MAX_RETRANSMIT_COUNT`] messages. A longer range is cut to
/// that length, and [`RetransmitRequest::range`] reports the
/// part that was kept. The remainder needs a further request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetransmitRequest {
    header: PacketHeader,
    range: SequenceRange,
}

impl RetransmitRequest {
    /// Constructs a request for the start of `range` on one
    /// Planck stream.
    #[must_use]
    pub fn new(stream_id: u16, range: SequenceRange) -> Self {
        Self::for_start(stream_id, range, crate::VenueStart::default())
    }
    /// Request messages from the start followed by the subscriber.
    #[must_use]
    pub fn for_start(stream_id: u16, range: SequenceRange, id: crate::VenueStart) -> Self {
        let count = u16::try_from(range.count())
            .unwrap_or(MAX_RETRANSMIT_COUNT)
            .min(MAX_RETRANSMIT_COUNT);

        let start = range.start();

        // A range holds at least one sequence number, and the
        // requested part ends inside the supplied range, so
        // the original range is never needed as a fallback.
        let requested = SequenceRange::from_count(start, u64::from(count)).unwrap_or(range);

        Self {
            header: PacketHeader {
                venue: id.venue,
                epoch: id.epoch,
                sequence: start.raw(),
                count,
                stream_id,
            },
            range: requested,
        }
    }

    /// Returns the Planck stream the request is for.
    #[must_use]
    #[inline]
    pub const fn stream_id(&self) -> u16 {
        self.header.stream_id
    }

    /// Returns the sequence numbers the request asks for.
    #[must_use]
    #[inline]
    pub const fn range(&self) -> SequenceRange {
        self.range
    }

    /// Returns the first sequence number the request asks for.
    #[must_use]
    #[inline]
    pub const fn first_sequence(&self) -> SequenceNumber {
        self.range.start()
    }

    /// Returns the number of messages the request asks for.
    #[must_use]
    #[inline]
    pub const fn count(&self) -> u16 {
        self.header.count
    }

    /// Returns true when `range` is fully covered by this
    /// request, so no further request is needed for it.
    #[must_use]
    #[inline]
    pub fn covers(&self, range: SequenceRange) -> bool {
        self.range.start() <= range.start() && range.end() <= self.range.end()
    }

    /// Returns the datagram to send to the retransmit port.
    #[must_use]
    #[inline]
    pub fn to_bytes(&self) -> [u8; RETRANSMIT_REQUEST_SIZE] {
        self.header.to_bytes()
    }
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn range(first: u64, last: u64) -> SequenceRange {
        SequenceRange::new(SequenceNumber::new(first), SequenceNumber::new(last)).unwrap()
    }

    fn decoded(request: &RetransmitRequest) -> PacketHeader {
        PacketHeader::decode(&request.to_bytes()).unwrap()
    }

    #[test]
    fn request_is_a_planck_packet_header() {
        let request = RetransmitRequest::new(3, range(1_000, 1_009));

        assert_eq!(
            decoded(&request),
            PacketHeader {
                venue: Default::default(),
                epoch: 0,
                sequence: 1_000,
                count: 10,
                stream_id: 3,
            }
        );

        assert_eq!(request.to_bytes().len(), 48);
        assert_eq!(RETRANSMIT_REQUEST_SIZE, 48);
    }

    #[test]
    fn layout_matches_the_planck_specification() {
        let request = RetransmitRequest::new(0x0102, range(0x1122_3344_5566_7788, u64::MAX));

        let mut expected = [0u8; 48];

        expected[..8].copy_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
        expected[8..10].copy_from_slice(&512u16.to_le_bytes());
        expected[10..12].copy_from_slice(&0x0102u16.to_le_bytes());

        expected[12..14].copy_from_slice(&5u16.to_le_bytes());
        // The reserved bytes stay zero.
        assert_eq!(request.to_bytes(), expected);
    }

    #[test]
    fn accessors_describe_the_request() {
        let request = RetransmitRequest::new(7, range(20, 24));

        assert_eq!(request.stream_id(), 7);
        assert_eq!(request.first_sequence(), SequenceNumber::new(20));
        assert_eq!(request.count(), 5);
        assert_eq!(request.range(), range(20, 24));
    }

    #[test]
    fn single_message_request() {
        let request = RetransmitRequest::new(0, range(7, 7));

        assert_eq!(decoded(&request).sequence, 7);
        assert_eq!(decoded(&request).count, 1);
        assert_eq!(request.range(), range(7, 7));
    }

    #[test]
    fn exactly_the_limit_is_not_cut() {
        let request = RetransmitRequest::new(0, range(1, 512));

        assert_eq!(request.count(), MAX_RETRANSMIT_COUNT);
        assert_eq!(request.range(), range(1, 512));
        assert!(request.covers(range(1, 512)));
    }

    #[test]
    fn one_past_the_limit_is_cut() {
        let request = RetransmitRequest::new(0, range(1, 513));

        assert_eq!(request.count(), MAX_RETRANSMIT_COUNT);
        assert_eq!(request.range(), range(1, 512));
        assert!(!request.covers(range(1, 513)));
    }

    #[test]
    fn long_ranges_are_cut_to_the_limit() {
        let request = RetransmitRequest::new(0, range(100, 100_000));

        assert_eq!(decoded(&request).sequence, 100);
        assert_eq!(decoded(&request).count, MAX_RETRANSMIT_COUNT);
        assert_eq!(request.range(), range(100, 611));

        // A range wider than sixteen bits is cut the same way.
        let request = RetransmitRequest::new(0, range(1, u64::MAX));

        assert_eq!(request.count(), MAX_RETRANSMIT_COUNT);
        assert_eq!(request.range(), range(1, 512));
    }

    #[test]
    fn range_at_the_top_of_the_sequence_space() {
        let request = RetransmitRequest::new(1, range(u64::MAX - 1, u64::MAX));

        assert_eq!(decoded(&request).sequence, u64::MAX - 1);
        assert_eq!(decoded(&request).count, 2);
        assert_eq!(request.range(), range(u64::MAX - 1, u64::MAX));
    }

    #[test]
    fn covers_reports_what_one_request_satisfies() {
        let request = RetransmitRequest::new(0, range(100, 199));

        assert!(request.covers(range(100, 199)));
        assert!(request.covers(range(150, 160)));
        assert!(request.covers(range(199, 199)));

        assert!(!request.covers(range(99, 150)));
        assert!(!request.covers(range(150, 200)));
        assert!(!request.covers(range(300, 310)));
    }

    #[test]
    fn following_requests_walk_a_long_gap() {
        let gap = range(1, 1_300);

        let first = RetransmitRequest::new(0, gap);
        let second = RetransmitRequest::new(0, range(first.range().end().raw() + 1, 1_300));
        let third = RetransmitRequest::new(0, range(second.range().end().raw() + 1, 1_300));

        assert_eq!(first.range(), range(1, 512));
        assert_eq!(second.range(), range(513, 1_024));
        assert_eq!(third.range(), range(1_025, 1_300));

        assert_eq!(
            u32::from(first.count()) + u32::from(second.count()) + u32::from(third.count()),
            1_300
        );
    }
}
