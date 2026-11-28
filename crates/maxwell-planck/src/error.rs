//! Planck adapter errors.

use core::fmt;

use maxwell_core::event::EventError;
use planck_wire::WireError;

// ============================================================
// Adapter error
// ============================================================

/// Describes why a Planck datagram could not be translated.
///
/// Every error leaves the output buffer exactly as it was
/// before the call. A rejected datagram contributes no events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdapterError {
    /// The bytes are not a well-formed Planck datagram.
    Wire(WireError),

    /// The datagram belongs to another Planck stream.
    ///
    /// One adapter serves one matching shard. A datagram from
    /// another shard is rejected rather than merged, because
    /// each shard numbers its messages independently.
    UnexpectedStream {
        /// Stream configured for this adapter.
        expected: u32,
        /// Stream named by the datagram.
        received: u16,
    },

    /// The datagram carries sequence number zero.
    ///
    /// Planck numbers messages from one. Zero never
    /// identifies a message.
    ZeroSequence,

    /// A message violates a Maxwell event invariant.
    Event {
        /// Planck sequence number of the offending message.
        sequence: u64,
        /// Violated invariant.
        error: EventError,
    },
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(error) => write!(f, "malformed Planck datagram: {error}"),
            Self::UnexpectedStream { expected, received } => write!(
                f,
                "Planck datagram for stream {received}, expected stream {expected}"
            ),
            Self::ZeroSequence => f.write_str("Planck datagram carries sequence number zero"),
            Self::Event { sequence, error } => {
                write!(f, "Planck message {sequence} rejected: {error}")
            }
        }
    }
}

impl std::error::Error for AdapterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Wire(error) => Some(error),
            Self::Event { error, .. } => Some(error),
            Self::UnexpectedStream { .. } | Self::ZeroSequence => None,
        }
    }
}

impl From<WireError> for AdapterError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}
