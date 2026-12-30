//! Planck market data adapter for Maxwell.
//!
//! Translates the Planck order-by-order feed into canonical
//! Maxwell market events.
//!
//! This crate is the only component that knows both
//! vocabularies. The `planck-wire` crate understands Planck
//! bytes and nothing about Maxwell. The `maxwell-core` crate
//! defines Maxwell events and nothing about Planck.
//!
//! The adapter is a pure translation. It performs no I/O,
//! keeps no book, tracks no sequence cursor and requests no
//! retransmission. Those remain the responsibility of the
//! application and the recovery coordinator.
//!
//! The [`retransmit`] module encodes the request the
//! application sends once the coordinator has found a gap.
//!
//! # Mapping
//!
//! | Planck                | Maxwell                         |
//! |-----------------------|---------------------------------|
//! | `MdAddOrder`          | `OrderAdded`                    |
//! | `MdExecuted`          | `OrderExecuted`                 |
//! | `MdDeleted`           | `OrderDeleted`                  |
//! | packet `stream_id`    | `StreamId`, checked             |
//! | message sequence      | `SequenceNumber`, unchanged     |
//! | `symbol_id`           | `InstrumentId`, unchanged       |
//! | price in ticks        | `Price`, unchanged              |
//! | `timestamp`           | `ExchangeTimestamp`             |
//! | nothing               | `SessionId`, from configuration |
//!
//! Planck sends no deletion for an order that an execution
//! fills completely. Maxwell books remove an order whose
//! remaining quantity reaches zero, so the two agree without
//! a synthetic event.

#![forbid(unsafe_code)]

pub mod adapter;
pub mod error;
pub mod retransmit;
pub mod translate;

/// The Planck wire protocol, re-exported so that users of the
/// adapter need not declare the dependency a second time.
pub use planck_wire;

/// Identifies one start of a Planck venue on both transports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VenueStart {
    pub venue: planck_wire::VenueId,
    pub epoch: u64,
}

pub use adapter::{PacketSummary, PlanckAdapter};
pub use error::AdapterError;
pub use retransmit::{MAX_RETRANSMIT_COUNT, RETRANSMIT_REQUEST_SIZE, RetransmitRequest};
pub use translate::{instrument_of, translate_event, translate_side};

/// Largest Planck market data datagram.
pub const MAX_DATAGRAM_SIZE: usize = planck_wire::MAX_DATAGRAM_SIZE;

/// Most messages one Planck datagram can carry.
///
/// A datagram holds a 48 byte header followed by messages of
/// at least 24 bytes each. A buffer of this many events never
/// reallocates while translating a datagram.
pub const MAX_EVENTS_PER_DATAGRAM: usize =
    (MAX_DATAGRAM_SIZE - planck_wire::PacketHeader::SIZE) / 24;
