//! Bounded, synchronous client for Planck's TCP recovery service.
//!
//! Each request owns a fresh connection and an absolute deadline. Responses
//! are staged completely before being returned; this module never mutates books.
//! Call from a recovery worker, not the live UDP processing loop.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use maxwell_planck::planck_wire::{
    HEADER_SIZE, MAX_MESSAGE_SIZE, MdAddOrder, MdMessage, RecoveryMessage, RecoveryRejectReason,
    ReplayRequest, SnapshotRequest, WireError, next_frame,
};

#[derive(Debug)]
pub enum RecoveryClientError {
    Io(io::Error),
    Wire(WireError),
    Rejected(RecoveryRejectReason),
    Invalid(&'static str),
    Capacity,
    Deadline,
}

impl fmt::Display for RecoveryClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "recovery I/O: {error}"),
            Self::Wire(error) => write!(f, "recovery wire: {error:?}"),
            Self::Rejected(reason) => write!(f, "recovery rejected: {reason:?}"),
            Self::Invalid(reason) => write!(f, "invalid recovery response: {reason}"),
            Self::Capacity => f.write_str("recovery capacity exceeded"),
            Self::Deadline => f.write_str("recovery deadline exceeded"),
        }
    }
}

impl std::error::Error for RecoveryClientError {}

impl From<io::Error> for RecoveryClientError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<WireError> for RecoveryClientError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

type Result<T> = std::result::Result<T, RecoveryClientError>;

/// Snapshot rows retain venue order, including FIFO ordering within levels.
#[derive(Debug)]
pub struct PlanckSnapshot {
    pub start: maxwell_planck::VenueStart,
    pub stream_id: u16,
    pub last_sequence: u64,
    pub orders: Vec<MdAddOrder>,
}

/// Replay messages have implicit consecutive upstream sequence numbers.
#[derive(Debug)]
pub struct PlanckReplay {
    pub start: maxwell_planck::VenueStart,
    pub stream_id: u16,
    pub first_sequence: u64,
    pub messages: Vec<MdMessage>,
}

#[derive(Debug, Clone, Copy)]
pub struct PlanckRecoveryClient {
    address: SocketAddr,
    timeout: Duration,
    max_snapshot_orders: u32,
    max_replay_messages: u32,
}

impl PlanckRecoveryClient {
    pub fn new(
        address: SocketAddr,
        timeout: Duration,
        max_snapshot_orders: u32,
        max_replay_messages: u32,
    ) -> Result<Self> {
        if timeout.is_zero() || max_snapshot_orders == 0 || max_replay_messages == 0 {
            return Err(RecoveryClientError::Invalid("zero recovery limit"));
        }
        Ok(Self {
            address,
            timeout,
            max_snapshot_orders,
            max_replay_messages,
        })
    }

    pub fn snapshot(&self, stream_id: u16) -> Result<PlanckSnapshot> {
        let mut connection = self.connect()?;
        connection.send(&SnapshotRequest::new(stream_id).to_bytes())?;
        let RecoveryMessage::SnapshotBegin(begin) = connection.receive()? else {
            return Err(RecoveryClientError::Invalid("expected snapshot begin"));
        };
        if begin.stream_id != stream_id || begin.last_sequence == u64::MAX {
            return Err(RecoveryClientError::Invalid(
                "snapshot identity or sequence",
            ));
        }
        if begin.orders > self.max_snapshot_orders {
            return Err(RecoveryClientError::Capacity);
        }
        let mut orders = Vec::new();
        orders
            .try_reserve_exact(begin.orders as usize)
            .map_err(|_| RecoveryClientError::Capacity)?;
        for _ in 0..begin.orders {
            let RecoveryMessage::Add(order) = connection.receive()? else {
                return Err(RecoveryClientError::Invalid("expected snapshot order"));
            };
            if order.qty == 0 {
                return Err(RecoveryClientError::Invalid("zero snapshot quantity"));
            }
            orders.push(order);
        }
        let RecoveryMessage::SnapshotEnd(end) = connection.receive()? else {
            return Err(RecoveryClientError::Invalid("expected snapshot end"));
        };
        if end.stream_id != stream_id || end.last_sequence != begin.last_sequence {
            return Err(RecoveryClientError::Invalid("snapshot end mismatch"));
        }
        Ok(PlanckSnapshot {
            start: maxwell_planck::VenueStart {
                venue: begin.venue,
                epoch: begin.epoch,
            },
            stream_id,
            last_sequence: begin.last_sequence,
            orders,
        })
    }

    pub fn replay(&self, stream_id: u16, first_sequence: u64, count: u32) -> Result<PlanckReplay> {
        if count == 0
            || first_sequence == 0
            || first_sequence.checked_add(u64::from(count)).is_none()
        {
            return Err(RecoveryClientError::Invalid("invalid replay range"));
        }
        if count > self.max_replay_messages {
            return Err(RecoveryClientError::Capacity);
        }
        let mut connection = self.connect()?;
        connection.send(&ReplayRequest::new(stream_id, first_sequence, count).to_bytes())?;
        let RecoveryMessage::ReplayBegin(begin) = connection.receive()? else {
            return Err(RecoveryClientError::Invalid("expected replay begin"));
        };
        if begin.stream_id != stream_id
            || begin.first_sequence != first_sequence
            || begin.count == 0
            || begin.count > count
        {
            return Err(RecoveryClientError::Invalid("replay range mismatch"));
        }
        let mut messages = Vec::new();
        messages
            .try_reserve_exact(begin.count as usize)
            .map_err(|_| RecoveryClientError::Capacity)?;
        for _ in 0..begin.count {
            messages.push(match connection.receive()? {
                RecoveryMessage::Add(order) => MdMessage::AddOrder(order),
                RecoveryMessage::Executed(order) => MdMessage::Executed(order),
                RecoveryMessage::Deleted(order) => MdMessage::Deleted(order),
                _ => return Err(RecoveryClientError::Invalid("expected replay event")),
            });
        }
        Ok(PlanckReplay {
            start: maxwell_planck::VenueStart {
                venue: begin.venue,
                epoch: begin.epoch,
            },
            stream_id,
            first_sequence,
            messages,
        })
    }

    fn connect(&self) -> Result<Connection> {
        let deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or(RecoveryClientError::Deadline)?;
        let stream = TcpStream::connect_timeout(&self.address, self.timeout)?;
        stream.set_nodelay(true)?;
        Ok(Connection { stream, deadline })
    }
}

struct Connection {
    stream: TcpStream,
    deadline: Instant,
}

impl Connection {
    fn remaining(&self) -> Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(RecoveryClientError::Deadline)
        } else {
            Ok(remaining)
        }
    }

    fn send(&mut self, mut bytes: &[u8]) -> Result<()> {
        while !bytes.is_empty() {
            self.stream.set_write_timeout(Some(self.remaining()?))?;
            match self.stream.write(bytes) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(n) => bytes = &bytes[n..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn read(&mut self, mut bytes: &mut [u8]) -> Result<()> {
        while !bytes.is_empty() {
            self.stream.set_read_timeout(Some(self.remaining()?))?;
            match self.stream.read(bytes) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
                Ok(n) => bytes = &mut bytes[n..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn receive(&mut self) -> Result<RecoveryMessage> {
        let mut bytes = [0; MAX_MESSAGE_SIZE];
        self.read(&mut bytes[..HEADER_SIZE])?;
        let length = usize::from(u16::from_le_bytes([bytes[0], bytes[1]]));
        if !(HEADER_SIZE..=MAX_MESSAGE_SIZE).contains(&length) {
            return Err(RecoveryClientError::Invalid("frame length"));
        }
        // Validate type, fixed size and reserved header before reading payload.
        next_frame(&bytes[..HEADER_SIZE])?;
        self.read(&mut bytes[HEADER_SIZE..length])?;
        let frame = next_frame(&bytes[..length])?
            .ok_or(RecoveryClientError::Invalid("incomplete frame"))?;
        match RecoveryMessage::decode(frame)? {
            RecoveryMessage::Rejected(rejected) => {
                Err(RecoveryClientError::Rejected(rejected.reason))
            }
            message => Ok(message),
        }
    }
}
