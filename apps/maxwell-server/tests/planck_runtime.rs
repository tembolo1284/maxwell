//! Integration tests for the UDP runtime on a Planck feed.
//!
//! A stand-in venue plays Planck's two roles with two sockets:
//! one sends the market data feed, the other is the retransmit
//! port. Every datagram is built with the Planck wire codec,
//! so the runtime sees the bytes a real venue would send.
//!
//! The sockets are real loopback UDP sockets. A live `planckd`
//! is not required.

use std::io;
use std::net::SocketAddr;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use maxwell_core::{FeedId, InstrumentId, OrderId, Price, SequenceNumber, SessionId, StreamId};
use maxwell_planck::planck_wire::{MdAddOrder, MdDeleted, MdExecuted, PacketHeader, Side};
use maxwell_transport::{DatagramReceiver, DatagramSender, ReceiveBuffer, UdpConfig, UdpUnicast};

use maxwell_server::config::ServerConfig;
use maxwell_server::error::{ServerError, ServerResult};
use maxwell_server::runtime::{
    FeedFormat, PlanckMarketSpec, RunSummary, Runtime, RuntimeConfig, StopReason,
};
use maxwell_server::state::ServerState;

// ============================================================
// Fixtures
// ============================================================

const STREAM: u16 = 0;
const SYMBOL: u16 = 1;

fn feed() -> FeedId {
    FeedId::new(StreamId::new(u32::from(STREAM)), SessionId::new(1))
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn market() -> PlanckMarketSpec {
    PlanckMarketSpec {
        symbols: 2,
        band_low: 0,
        band_ticks: 1 << 10,
        max_orders_per_instrument: 1_024,
    }
}

fn socket() -> UdpUnicast {
    let mut socket = UdpUnicast::bind(loopback(), UdpConfig::default()).unwrap();

    socket.set_nonblocking(false).unwrap();

    socket
        .socket()
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    socket
}

// ============================================================
// Planck messages
// ============================================================

fn add(order_id: u64, side: Side, price: i32, qty: u32) -> Vec<u8> {
    MdAddOrder {
        symbol_id: SYMBOL,
        side,
        order_id,
        price,
        qty,
        timestamp: 1,
    }
    .to_bytes()
    .to_vec()
}

/// A resting buy order whose identifier is its sequence.
fn bid(sequence: u64) -> Vec<u8> {
    add(sequence, Side::Buy, 100, 10)
}

fn executed(order_id: u64, qty: u32) -> Vec<u8> {
    MdExecuted {
        symbol_id: SYMBOL,
        order_id,
        match_id: 1,
        qty,
        price: 100,
        timestamp: 2,
    }
    .to_bytes()
    .to_vec()
}

fn deleted(order_id: u64) -> Vec<u8> {
    MdDeleted {
        symbol_id: SYMBOL,
        order_id,
        timestamp: 3,
    }
    .to_bytes()
    .to_vec()
}

fn datagram(stream_id: u16, sequence: u64, messages: &[Vec<u8>]) -> Vec<u8> {
    let header = PacketHeader {
        sequence,
        venue: ID,
        epoch: 4,
        count: u16::try_from(messages.len()).unwrap(),
        stream_id,
    };

    let mut bytes = header.to_bytes().to_vec();

    for message in messages {
        bytes.extend_from_slice(message);
    }

    bytes
}

// ============================================================
// Stand-in venue
// ============================================================

struct Venue {
    feed: UdpUnicast,
    retransmit: UdpUnicast,
    buffer: ReceiveBuffer,
    server: SocketAddr,
}

impl Venue {
    fn new() -> Self {
        let feed = socket();
        let retransmit = socket();
        let buffer = retransmit.create_receive_buffer().unwrap();

        Self {
            feed,
            retransmit,
            buffer,
            // Set once the server is bound.
            server: loopback(),
        }
    }

    fn feed_address(&self) -> SocketAddr {
        self.feed.local_addr().unwrap()
    }

    fn retransmit_address(&self) -> SocketAddr {
        self.retransmit.local_addr().unwrap()
    }

    /// Publishes one datagram on the feed.
    fn publish(&mut self, sequence: u64, messages: &[Vec<u8>]) {
        let bytes = datagram(STREAM, sequence, messages);

        self.feed.send_to(&bytes, self.server).unwrap();
    }

    /// Publishes a heartbeat naming the next sequence.
    fn heartbeat(&mut self, next_sequence: u64) {
        self.publish(next_sequence, &[]);
    }

    fn publish_raw(&mut self, bytes: &[u8]) {
        self.feed.send_to(bytes, self.server).unwrap();
    }

    /// Waits for one request on the retransmit port.
    fn request(&mut self) -> PacketHeader {
        let datagram = self
            .retransmit
            .receive_into(&mut self.buffer)
            .unwrap()
            .expect("no retransmission request within the timeout");

        assert_eq!(datagram.source, self.server);
        assert_eq!(self.buffer.as_slice().len(), PacketHeader::SIZE);

        PacketHeader::decode(self.buffer.as_slice()).unwrap()
    }

    fn expect_request(&mut self, sequence: u64, count: u16) {
        assert_eq!(
            self.request(),
            PacketHeader {
                sequence,
                venue: ID,
                epoch: 4,
                count,
                stream_id: STREAM,
            },
        );
    }

    /// Answers from the retransmit port, as Planck does.
    fn answer(&mut self, sequence: u64, messages: &[Vec<u8>]) {
        let bytes = datagram(STREAM, sequence, messages);

        self.retransmit.send_to(&bytes, self.server).unwrap();
    }

    /// Answers a request with one resting bid per sequence.
    fn answer_with_bids(&mut self, request: PacketHeader) {
        let end = request.sequence + u64::from(request.count);

        // Planck packs several messages into each datagram.
        let mut sequence = request.sequence;

        while sequence < end {
            let last = (sequence + 16).min(end);
            let messages: Vec<_> = (sequence..last).map(bid).collect();

            self.answer(sequence, &messages);

            sequence = last;
        }
    }
}

// ============================================================
// Server thread
// ============================================================

struct ServerThread {
    handle: JoinHandle<(Runtime, ServerResult<RunSummary>)>,
}

fn config(venue: &Venue) -> RuntimeConfig {
    let mut config = RuntimeConfig::new(loopback(), feed());

    config.format = FeedFormat::Planck;
    config.retransmit = Some(venue.retransmit_address());
    config.idle_timeout = Some(Duration::from_millis(400));

    config
}

fn server_config(request_batch: u64) -> ServerConfig {
    let mut server_config = ServerConfig::default();

    market().size_books(&mut server_config).unwrap();
    server_config.recovery.max_request_batch = request_batch;

    server_config
}

impl ServerThread {
    fn start(venue: &mut Venue, configure: impl FnOnce(&mut RuntimeConfig)) -> Self {
        let mut config = config(venue);

        configure(&mut config);

        let mut runtime =
            Runtime::bind(config, server_config(128), &market().instruments().unwrap()).unwrap();

        venue.server = runtime.local_addr().unwrap();

        let handle = thread::spawn(move || {
            let result = runtime.run(&mut io::sink());

            (runtime, result)
        });

        Self { handle }
    }

    fn join(self) -> (Runtime, ServerResult<RunSummary>) {
        self.handle.join().unwrap()
    }
}

fn order_count(runtime: &Runtime) -> usize {
    runtime
        .server()
        .pipeline()
        .books()
        .book(InstrumentId::new(u32::from(SYMBOL)))
        .unwrap()
        .order_count()
}

fn remaining(runtime: &Runtime, order_id: u64) -> Option<u64> {
    runtime
        .server()
        .pipeline()
        .books()
        .book(InstrumentId::new(u32::from(SYMBOL)))
        .unwrap()
        .orders()
        .get(OrderId::new(order_id))
        .map(|order| order.quantity().raw())
}

// ============================================================
// Ordinary delivery
// ============================================================

#[test]
fn planck_datagrams_rebuild_the_book() {
    let mut venue = Venue::new();
    let server = ServerThread::start(&mut venue, |_| {});

    venue.publish(
        1,
        &[
            add(1, Side::Buy, 99, 100),
            add(2, Side::Sell, 101, 50),
            add(3, Side::Sell, 102, 70),
        ],
    );

    // A partial fill, then a fill that takes the order to zero.
    venue.publish(4, &[executed(2, 20), executed(2, 30)]);
    venue.publish(6, &[deleted(3)]);
    venue.heartbeat(7);

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert_eq!(summary.reason, StopReason::Idle);
    assert!(summary.synchronized);
    assert_eq!(summary.next_expected, SequenceNumber::new(7));
    assert_eq!(summary.publication_watermark, 6);

    assert_eq!(summary.stats.datagrams, 4);
    assert_eq!(summary.stats.events, 6);
    assert_eq!(summary.stats.heartbeats, 1);
    assert_eq!(summary.stats.rejected, 0);
    assert_eq!(summary.stats.retransmit_requests, 0);

    assert_eq!(order_count(&runtime), 1);
    assert_eq!(remaining(&runtime, 1), Some(100));
    assert_eq!(remaining(&runtime, 2), None);
    assert_eq!(remaining(&runtime, 3), None);

    let book = runtime
        .server()
        .pipeline()
        .books()
        .book(InstrumentId::new(u32::from(SYMBOL)))
        .unwrap();

    assert_eq!(book.best_bid().unwrap().0, Price::new(99));
    assert!(book.best_ask().is_none());

    book.validate_consistency().unwrap();

    assert_eq!(runtime.server().state(), ServerState::Stopped);
}

// ============================================================
// Recovery
// ============================================================

#[test]
fn gap_is_requested_at_the_retransmit_port_and_healed() {
    let mut venue = Venue::new();
    let feed_address = venue.feed_address();

    // With a producer filter set, answers from the retransmit
    // port must still be accepted.
    let server = ServerThread::start(&mut venue, |config| {
        config.producer = Some(feed_address);
    });

    venue.publish(1, &[bid(1), bid(2)]);

    // The datagram carrying sequences three and four is lost.
    venue.publish(5, &[bid(5)]);

    venue.expect_request(3, 2);
    venue.answer(3, &[bid(3), bid(4)]);

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert!(summary.synchronized);
    assert_eq!(summary.next_expected, SequenceNumber::new(6));
    assert_eq!(summary.stats.foreign, 0);
    assert_eq!(summary.stats.buffered, 1);
    assert_eq!(summary.stats.retransmit_requests, 1);
    assert_eq!(summary.stats.resynchronizations, 1);
    assert_eq!(order_count(&runtime), 5);
}

#[test]
fn heartbeat_reveals_trailing_loss() {
    let mut venue = Venue::new();
    let server = ServerThread::start(&mut venue, |_| {});

    venue.publish(1, &[bid(1), bid(2), bid(3)]);

    // Sequences four and five were lost and nothing follows
    // them. Only the heartbeat's next sequence shows it.
    venue.heartbeat(6);

    venue.expect_request(4, 2);
    venue.answer(4, &[bid(4), bid(5)]);

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert!(summary.synchronized);
    assert_eq!(summary.next_expected, SequenceNumber::new(6));
    assert_eq!(order_count(&runtime), 5);
}

#[test]
fn late_start_recovers_everything_in_bounded_requests() {
    let mut venue = Venue::new();
    let server = ServerThread::start(&mut venue, |_| {});

    // The server saw nothing of the first 300 messages.
    venue.heartbeat(301);

    // Each request asks for at most one batch, and the next
    // one starts where the previous answer ended.
    for (sequence, count) in [(1, 128), (129, 128), (257, 44)] {
        let request = venue.request();

        assert_eq!(
            request,
            PacketHeader {
                sequence,
                venue: ID,
                epoch: 4,
                count,
                stream_id: STREAM,
            },
        );

        venue.answer_with_bids(request);
    }

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert!(summary.synchronized);
    assert_eq!(summary.next_expected, SequenceNumber::new(301));
    assert_eq!(summary.stats.events, 300);
    assert_eq!(summary.stats.duplicates, 0);
    assert_eq!(summary.stats.retransmit_requests, 3);
    assert_eq!(order_count(&runtime), 300);
}

#[test]
fn unanswered_request_is_retried_then_fails() {
    let mut venue = Venue::new();

    let server = ServerThread::start(&mut venue, |config| {
        config.idle_timeout = Some(Duration::from_secs(10));
    });

    venue.publish(3, &[bid(3)]);

    // Planck stays silent for a range it cannot serve, so the
    // same range is asked for again.
    venue.expect_request(1, 2);
    venue.expect_request(1, 2);

    // The feed has no snapshot source to fall back on.
    let (runtime, result) = server.join();

    assert!(matches!(result, Err(ServerError::RecoveryUnavailable)));
    assert!(!runtime.server().is_synchronized());
    assert_eq!(order_count(&runtime), 0);
}

// ============================================================
// Invalid input
// ============================================================

#[test]
fn unusable_datagrams_are_counted_and_skipped() {
    let mut venue = Venue::new();
    let server = ServerThread::start(&mut venue, |_| {});

    venue.publish(1, &[bid(1)]);

    // Not a Planck datagram.
    venue.publish_raw(b"garbage");

    // A datagram cut short in the middle of a message.
    let cut = datagram(STREAM, 2, &[bid(2)]);
    venue.publish_raw(&cut[..cut.len() - 1]);

    // Another shard's stream, data and heartbeat.
    venue.publish_raw(&datagram(7, 2, &[bid(2)]));
    venue.publish_raw(&datagram(7, 900, &[]));

    // A native Maxwell control datagram.
    venue.publish_raw(&[b'M', b'C', 1, 1, 0, 0, 0, 0]);

    venue.publish(2, &[bid(2)]);

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert!(summary.synchronized);
    assert_eq!(summary.next_expected, SequenceNumber::new(3));
    assert_eq!(summary.stats.datagrams, 7);
    assert_eq!(summary.stats.events, 2);
    assert_eq!(summary.stats.rejected, 5);
    assert_eq!(summary.stats.heartbeats, 0);
    assert_eq!(summary.stats.retransmit_requests, 0);
    assert_eq!(order_count(&runtime), 2);
}

#[test]
fn a_bad_message_rejects_its_whole_datagram() {
    let mut venue = Venue::new();
    let server = ServerThread::start(&mut venue, |_| {});

    // The second message has no quantity, which Planck never
    // sends. The first message of the datagram must not be
    // applied on its own.
    venue.publish(1, &[bid(1), add(2, Side::Buy, 100, 0)]);

    let (runtime, result) = server.join();
    let summary = result.unwrap();

    assert_eq!(summary.stats.rejected, 1);
    assert_eq!(summary.stats.events, 0);
    assert_eq!(summary.next_expected, SequenceNumber::ONE);
    assert_eq!(order_count(&runtime), 0);
}

// ============================================================
// Configuration
// ============================================================

#[test]
fn planck_configuration_is_validated() {
    let venue = Venue::new();
    let instruments = market().instruments().unwrap();

    // No retransmit address.
    let mut invalid = config(&venue);
    invalid.retransmit = None;

    assert!(matches!(
        Runtime::bind(invalid, server_config(128), &instruments),
        Err(ServerError::InvalidConfig(_)),
    ));

    // Planck has no final watermark.
    let mut invalid = config(&venue);
    invalid.exit_on_final = true;

    assert!(matches!(
        Runtime::bind(invalid, server_config(128), &instruments),
        Err(ServerError::InvalidConfig(_)),
    ));

    // A Planck stream identifier is sixteen bits.
    let mut invalid = config(&venue);
    invalid.feed = FeedId::new(StreamId::new(70_000), SessionId::new(1));

    assert!(matches!(
        Runtime::bind(invalid, server_config(128), &instruments),
        Err(ServerError::InvalidConfig(_)),
    ));

    // The venue answers at most 512 messages per request.
    assert!(matches!(
        Runtime::bind(config(&venue), server_config(513), &instruments),
        Err(ServerError::InvalidConfig(_)),
    ));

    assert!(Runtime::bind(config(&venue), server_config(512), &instruments).is_ok());
}

const ID: maxwell_planck::planck_wire::VenueId = maxwell_planck::planck_wire::VenueId {
    history_high: 1,
    history_low: 2,
    generation: 3,
};

fn beat(id: maxwell_planck::planck_wire::VenueId, epoch: u64, next: u64) -> [u8; 48] {
    PacketHeader {
        venue: id,
        epoch,
        sequence: next,
        count: 0,
        stream_id: STREAM,
    }
    .to_bytes()
}
#[test]
fn v5_rejected_heartbeats() {
    use maxwell_planck::planck_wire::{VenueId, Verdict};
    let mut v = Venue::new();
    let server = ServerThread::start(&mut v, |_| {});
    v.publish(1, &[bid(1)]);
    v.publish_raw(&beat(
        VenueId {
            history_low: 9,
            ..ID
        },
        4,
        91,
    ));
    v.publish_raw(&beat(
        VenueId {
            generation: 2,
            ..ID
        },
        4,
        92,
    ));
    v.publish_raw(&beat(ID, 5, 93));
    v.publish(2, &[bid(2)]);
    let (r, result) = server.join();
    let s = result.unwrap().stats;
    assert_eq!(s.last_venue_refusal, Some(Verdict::Twin));
    assert_eq!(
        (
            s.rejected,
            s.heartbeats,
            s.retransmit_requests,
            order_count(&r)
        ),
        (3, 0, 0, 2)
    );
}
#[test]
fn v5_newer_stops() {
    let mut v = Venue::new();
    let server = ServerThread::start(&mut v, |_| {});
    v.publish(1, &[bid(1)]);
    let mut id = ID;
    id.generation += 1;
    v.publish_raw(&beat(id, 5, 1));
    let (r, result) = server.join();
    assert!(matches!(result, Err(ServerError::RecoveryUnavailable)));
    assert!(!r.server().is_synchronized());
}
#[test]
fn v5_unmanaged_opt_in() {
    for allow in [false, true] {
        let mut v = Venue::new();
        let server = ServerThread::start(&mut v, |cfg| cfg.allow_unmanaged_planck = allow);
        v.publish_raw(&beat(Default::default(), 0, 1));
        let s = server.join().1.unwrap().stats;
        assert_eq!(
            (s.rejected, s.heartbeats),
            (u64::from(!allow), u64::from(allow))
        );
    }
}

#[path = "planck_runtime/restart.rs"]
mod restart;
