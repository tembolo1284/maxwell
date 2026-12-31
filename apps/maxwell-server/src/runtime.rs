//! Socket-driven server runtime.
//!
//! The runtime owns one UDP socket and one [`Server`]. It turns
//! received datagrams into server calls, sends retransmission
//! requests to the producer, and decides when to stop.
//!
//! Everything runs on the calling thread. The socket uses a
//! short read timeout so that timers are serviced while the
//! feed is quiet.
//!
//! # Datagram feed contract
//!
//! - One datagram carries one native market event or one feed
//!   control message.
//! - Retransmitted events arrive as ordinary event datagrams
//!   and are admitted through ordinary sequencing.
//! - Snapshots are not available over this transport. A gap
//!   that retransmission cannot heal stops the runtime.
//!
//! # Planck feed
//!
//! With [`FeedFormat::Planck`] the socket carries the Planck
//! venue's market data feed instead.
//!
//! - One datagram carries a packet header and any number of
//!   messages. The `maxwell-planck` crate translates it, and
//!   the events enter the server one at a time.
//! - A datagram with no messages is a heartbeat that names the
//!   next sequence, which gives the upstream watermark.
//! - Retransmission requests go to the venue's retransmit
//!   address, which differs from the feed's source address.
//! - The application assigns sessions. TCP recovery is optional.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub use crate::floor::FloorMode;
use crate::floor::{Floor, next_session};
use maxwell_core::{
    EventEnvelope, FeedId, Instrument, InstrumentConfig, InstrumentId, MonotonicTimestamp, Price,
    Quantity, SequenceNumber, SessionId, StreamId,
};
use maxwell_planck::planck_wire::Verdict;
use maxwell_planck::{
    MAX_EVENTS_PER_DATAGRAM, MAX_RETRANSMIT_COUNT, PlanckAdapter,
    RetransmitRequest as PlanckRetransmitRequest,
};
use maxwell_protocol::{CONTROL_SIZE, Complete, ControlMessage, Heartbeat, RetransmitRequest};
use maxwell_recovery::{RecoveryRequest, RequestId};
use maxwell_transport::{
    DatagramReceiver, DatagramSender, ReceiveBuffer, UdpConfig, UdpUnicast, WriteOutcome,
};

use crate::config::ServerConfig;
use crate::error::{ServerError, ServerResult};
use crate::recovery::RecoveryOutcome;
use crate::recovery_coordinator::RecoveryState as TcpRecoveryState;
use crate::server::Server;
use crate::state::ServerState;
use crate::tcp_recovery_config::TcpRecoveryConfig;
use crate::tcp_recovery_runtime::TcpRecoveryRuntime;

// ============================================================
// Defaults
// ============================================================

/// Longest wait for a datagram before timers are serviced.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Most datagrams consumed between two timer services.
pub const DEFAULT_RECEIVE_BUDGET: usize = 64;

/// Most events requested by one retransmission request.
///
/// The recovery default suits a stream transport. A datagram
/// reply of that size would overflow ordinary socket buffers.
pub const DEFAULT_REQUEST_BATCH: u64 = 128;

// ============================================================
// Market specification
// ============================================================

/// Instrument definitions shared with the producer.
///
/// Instrument reference data does not travel on the feed, so
/// both sides derive it from the same parameters. The defaults
/// and the price band rule match the Maxwell simulator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketSpec {
    pub instrument_count: usize,
    pub max_orders_per_instrument: usize,
    pub reference_price: i64,
    pub tick_size: i64,
    pub lot_size: u64,
    pub max_price_distance_ticks: u32,
    pub max_order_quantity_lots: u32,
}

impl Default for MarketSpec {
    fn default() -> Self {
        Self {
            instrument_count: 10,
            max_orders_per_instrument: 1_024,
            reference_price: 1_000_000,
            tick_size: 100,
            lot_size: 1,
            max_price_distance_ticks: 100,
            max_order_quantity_lots: 100,
        }
    }
}

impl MarketSpec {
    /// Builds the instrument with the given one-based index.
    fn instrument(&self, index: usize) -> ServerResult<Instrument> {
        const INVALID: ServerError = ServerError::InvalidConfig("invalid market specification");

        let id = u32::try_from(index).map_err(|_| INVALID)?;

        let distance = self
            .tick_size
            .checked_mul(i64::from(self.max_price_distance_ticks))
            .ok_or(INVALID)?;

        let min_price = self.reference_price.checked_sub(distance).ok_or(INVALID)?;
        let max_price = self.reference_price.checked_add(distance).ok_or(INVALID)?;

        let max_quantity = self
            .lot_size
            .checked_mul(u64::from(self.max_order_quantity_lots))
            .ok_or(INVALID)?;

        Instrument::new(InstrumentConfig {
            id: InstrumentId::new(id),
            price_scale: 4,
            quantity_scale: 0,
            tick_size: Price::new(self.tick_size),
            lot_size: Quantity::new(self.lot_size),
            min_price: Price::new(min_price),
            max_price: Price::new(max_price),
            min_quantity: Quantity::new(self.lot_size),
            max_quantity: Quantity::new(max_quantity),
        })
        .map_err(|_| INVALID)
    }

    /// Builds every instrument, numbered from one.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` if the parameters do not describe
    /// a valid instrument, or `AllocationFailed`.
    pub fn instruments(&self) -> ServerResult<Vec<Instrument>> {
        if self.instrument_count == 0 || self.max_orders_per_instrument == 0 {
            return Err(ServerError::InvalidConfig(
                "market needs at least one instrument and one order",
            ));
        }

        let mut instruments = Vec::new();

        instruments
            .try_reserve_exact(self.instrument_count)
            .map_err(|_| ServerError::AllocationFailed)?;

        for index in 1..=self.instrument_count {
            instruments.push(self.instrument(index)?);
        }

        Ok(instruments)
    }

    /// Sizes the book limits in `config` for this market.
    ///
    /// Maxwell uses dense price ladders, so the level capacity
    /// must cover the whole price band.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` for an invalid specification.
    pub fn size_books(&self, config: &mut ServerConfig) -> ServerResult<()> {
        let levels = self
            .instrument(1)?
            .price_level_count()
            .and_then(|count| usize::try_from(count).ok())
            .ok_or(ServerError::InvalidConfig("price band is too large"))?;

        config.book.max_instruments = self.instrument_count;
        config.book.max_orders = self.max_orders_per_instrument;
        config.book.max_price_levels = levels;

        Ok(())
    }
}

// ============================================================
// Planck market specification
// ============================================================

/// Instrument definitions for a Planck venue.
///
/// The fields mirror the `planckd` options of the same names.
/// Planck numbers its symbols from one and gives every symbol
/// the same price band. The Planck adapter carries symbol
/// identifiers and tick prices across unchanged, so each
/// instrument here uses the symbol identifier as its own and
/// a tick size of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanckMarketSpec {
    /// Number of symbols. Identifiers run from one to this.
    pub symbols: u32,

    /// Lowest price, in ticks, the venue accepts.
    pub band_low: i32,

    /// Number of price ticks in the band.
    pub band_ticks: u32,

    pub max_orders_per_instrument: usize,
}

impl Default for PlanckMarketSpec {
    fn default() -> Self {
        Self {
            symbols: 8,
            band_low: 0,
            band_ticks: 1 << 16,
            max_orders_per_instrument: 65_536,
        }
    }
}

impl PlanckMarketSpec {
    const INVALID: ServerError = ServerError::InvalidConfig("invalid planck market specification");

    fn instrument(&self, symbol_id: u32) -> ServerResult<Instrument> {
        let min_price = i64::from(self.band_low);
        let max_price = min_price + i64::from(self.band_ticks) - 1;

        Instrument::new(InstrumentConfig {
            id: InstrumentId::new(symbol_id),
            price_scale: 0,
            quantity_scale: 0,
            tick_size: Price::new(1),
            lot_size: Quantity::new(1),
            min_price: Price::new(min_price),
            max_price: Price::new(max_price),
            min_quantity: Quantity::new(1),
            max_quantity: Quantity::new(u64::from(u32::MAX)),
        })
        .map_err(|_| Self::INVALID)
    }

    /// Builds one instrument per Planck symbol.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` if the parameters do not describe
    /// a valid instrument, or `AllocationFailed`.
    pub fn instruments(&self) -> ServerResult<Vec<Instrument>> {
        if self.symbols == 0 || self.band_ticks == 0 || self.max_orders_per_instrument == 0 {
            return Err(Self::INVALID);
        }

        let count = usize::try_from(self.symbols).map_err(|_| Self::INVALID)?;

        let mut instruments = Vec::new();

        instruments
            .try_reserve_exact(count)
            .map_err(|_| ServerError::AllocationFailed)?;

        for symbol_id in 1..=self.symbols {
            instruments.push(self.instrument(symbol_id)?);
        }

        Ok(instruments)
    }

    /// Sizes the book limits in `config` for this market.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` for an invalid specification.
    pub fn size_books(&self, config: &mut ServerConfig) -> ServerResult<()> {
        config.book.max_instruments = usize::try_from(self.symbols).map_err(|_| Self::INVALID)?;
        config.book.max_orders = self.max_orders_per_instrument;
        config.book.max_price_levels =
            usize::try_from(self.band_ticks).map_err(|_| Self::INVALID)?;

        Ok(())
    }
}

// ============================================================
// Feed format
// ============================================================

/// Wire format of the upstream feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedFormat {
    /// Native Maxwell events and feed control datagrams.
    Native,

    /// The Planck venue's market data feed.
    Planck,
}

impl FeedFormat {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Planck => "planck",
        }
    }
}

// ============================================================
// Runtime configuration
// ============================================================

/// Network and stopping configuration for one feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Local address the feed socket binds to.
    pub listen: SocketAddr,

    /// Producer address the feed is expected from.
    ///
    /// When set, datagrams from any other address are ignored,
    /// except those from the retransmit address. When unset,
    /// the source of the latest accepted datagram is used.
    pub producer: Option<SocketAddr>,

    /// Address retransmission requests are sent to.
    ///
    /// A native feed defaults to the producer address. A
    /// Planck feed has a separate retransmit port, so the
    /// address is required.
    pub retransmit: Option<SocketAddr>,
    pub tcp_recovery: Option<TcpRecoveryConfig>,

    pub format: FeedFormat,
    /// Permit unmanaged venues in a closed lab.
    pub allow_unmanaged_planck: bool,
    pub feed: FeedId,
    pub udp: UdpConfig,
    pub poll_interval: Duration,
    pub receive_budget: usize,

    /// Stop once the producer's final watermark is applied.
    pub exit_on_final: bool,

    /// Stop after this long without any datagram.
    ///
    /// The clock starts at the first datagram. A server that
    /// starts before its producer waits for it indefinitely.
    pub idle_timeout: Option<Duration>,

    /// Interval between status lines written by [`Runtime::run`].
    pub status_interval: Option<Duration>,
}

impl RuntimeConfig {
    /// Creates a configuration with default tuning.
    #[must_use]
    pub fn new(listen: SocketAddr, feed: FeedId) -> Self {
        Self {
            listen,
            producer: None,
            retransmit: None,
            tcp_recovery: None,
            format: FeedFormat::Native,
            allow_unmanaged_planck: false,
            feed,
            udp: UdpConfig::default(),
            poll_interval: DEFAULT_POLL_INTERVAL,
            receive_budget: DEFAULT_RECEIVE_BUDGET,
            exit_on_final: false,
            idle_timeout: None,
            status_interval: None,
        }
    }

    /// Validates the runtime parameters.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` for a zero interval or budget,
    /// or for a Planck feed without a retransmit address, with
    /// a stream identifier above sixteen bits, or asked to
    /// stop on a final watermark.
    pub fn validate(&self) -> ServerResult<()> {
        if self.allow_unmanaged_planck && self.format != FeedFormat::Planck {
            return Err(ServerError::InvalidConfig(
                "--allow-unmanaged-planck needs --feed planck",
            ));
        }
        if let Some(config) = self.tcp_recovery {
            if self.format != FeedFormat::Planck {
                return Err(ServerError::InvalidConfig(
                    "TCP recovery requires Planck feed",
                ));
            }
            config.client()?;
        }
        if self.format == FeedFormat::Planck {
            if self.retransmit.is_none() {
                return Err(ServerError::InvalidConfig(
                    "planck feed requires a retransmit address",
                ));
            }

            if u16::try_from(self.feed.stream_id.raw()).is_err() {
                return Err(ServerError::InvalidConfig(
                    "planck stream identifier must fit in sixteen bits",
                ));
            }

            if self.exit_on_final {
                return Err(ServerError::InvalidConfig(
                    "planck feed has no final watermark to stop on",
                ));
            }
        }

        if self.poll_interval.is_zero() {
            return Err(ServerError::InvalidConfig(
                "poll interval must be greater than zero",
            ));
        }

        if self.receive_budget == 0 {
            return Err(ServerError::InvalidConfig(
                "receive budget must be greater than zero",
            ));
        }

        if self.idle_timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(ServerError::InvalidConfig(
                "idle timeout must be greater than zero",
            ));
        }

        if self
            .status_interval
            .is_some_and(|interval| interval.is_zero())
        {
            return Err(ServerError::InvalidConfig(
                "status interval must be greater than zero",
            ));
        }

        Ok(())
    }
}

// ============================================================
// Runtime observation
// ============================================================

/// Cumulative counters for one runtime.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeStats {
    /// Datagrams read from the socket.
    pub datagrams: u64,

    /// Event datagrams the server consumed.
    pub events: u64,

    /// Consumed events that were already applied.
    pub duplicates: u64,

    /// Consumed events held for a gap ahead of them.
    pub buffered: u64,

    /// Heartbeats accepted from the producer.
    pub heartbeats: u64,

    /// Datagrams that failed decoding or validation.
    pub rejected: u64,
    /// Most recent Planck identity rejection.
    pub last_venue_refusal: Option<Verdict>,

    /// Datagrams from an address other than the producer.
    pub foreign: u64,

    /// Events dropped because publication was blocked.
    pub blocked: u64,

    /// Retransmission requests sent to the producer.
    pub retransmit_requests: u64,

    /// Times the server regained a synchronized baseline.
    pub resynchronizations: u64,
    /// Confirmed Planck generation transitions.
    pub generation_changes: u64,
}

/// Reason a runtime stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The producer's final watermark was fully applied.
    FeedComplete,

    /// The feed went quiet for the idle timeout after at
    /// least one datagram had arrived.
    Idle,

    /// The stop flag was raised, normally by a signal.
    Requested,
}

impl StopReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FeedComplete => "feed complete",
            Self::Idle => "idle timeout",
            Self::Requested => "stop requested",
        }
    }
}

/// Final observation of a stopped runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunSummary {
    pub reason: StopReason,
    pub stats: RuntimeStats,
    pub synchronized: bool,
    pub next_expected: SequenceNumber,
    pub publication_watermark: u64,
    pub elapsed: Duration,
}

// ============================================================
// Runtime
// ============================================================

/// Single-threaded UDP runtime for one upstream feed.
pub struct Runtime {
    config: RuntimeConfig,
    server: Server,
    socket: UdpUnicast,
    buffer: ReceiveBuffer,
    control: [u8; CONTROL_SIZE],
    planck: Option<PlanckAdapter>,
    floor: Floor,
    planck_events: Vec<EventEnvelope>,
    tcp_attempt: Option<TcpRecoveryRuntime>,
    started: Instant,
    last_datagram: Option<Instant>,
    producer: Option<SocketAddr>,
    final_watermark: Option<Option<SequenceNumber>>,
    deferred_request: Option<RequestId>,
    stop: Option<Arc<AtomicBool>>,
    stats: RuntimeStats,
}

impl Runtime {
    /// Binds the feed socket and starts the server from an
    /// empty market at sequence one.
    ///
    /// # Errors
    ///
    /// Returns an error if a configuration is invalid, an
    /// instrument cannot be registered, or the socket cannot
    /// be bound.
    pub fn bind(
        config: RuntimeConfig,
        server_config: ServerConfig,
        instruments: &[Instrument],
    ) -> ServerResult<Self> {
        config.validate()?;

        let mut planck = None;
        let mut planck_events = Vec::new();

        if config.format == FeedFormat::Planck {
            // The venue answers at most this many messages per
            // request. A larger request could never complete.
            if server_config.recovery.max_request_batch > u64::from(MAX_RETRANSMIT_COUNT) {
                return Err(ServerError::InvalidConfig(
                    "planck retransmission requests are limited to 512 messages",
                ));
            }

            planck_events
                .try_reserve_exact(MAX_EVENTS_PER_DATAGRAM)
                .map_err(|_| ServerError::AllocationFailed)?;

            planck = Some(PlanckAdapter::new(config.feed));
        }

        let mut server = Server::new(server_config, config.feed)?;

        for instrument in instruments {
            server.register_instrument(*instrument)?;
        }

        let mut socket = UdpUnicast::bind(config.listen, config.udp)?;

        // Block for at most one poll interval per receive, so
        // a quiet feed does not spin the processor.
        socket.set_nonblocking(false)?;

        socket
            .socket()
            .set_read_timeout(Some(config.poll_interval))?;

        let buffer = socket.create_receive_buffer()?;
        let started = Instant::now();

        server.start_empty(MonotonicTimestamp::new(0))?;

        Ok(Self {
            config,
            server,
            socket,
            buffer,
            control: [0; CONTROL_SIZE],
            planck,
            planck_events,
            floor: Floor::volatile(config.allow_unmanaged_planck),
            tcp_attempt: None,
            started,
            last_datagram: None,
            producer: config.producer,
            final_watermark: None,
            deferred_request: None,
            stop: None,
            stats: RuntimeStats::default(),
        })
    }

    /// Makes the runtime stop once `flag` becomes true.
    ///
    /// The flag is the one piece of state shared with another
    /// context. A signal handler cannot reach the runtime any
    /// other way, and it only ever stores `true`. The runtime
    /// reads the flag once per step, so a raised flag takes
    /// effect within one poll interval.
    pub fn stop_on(&mut self, flag: Arc<AtomicBool>) {
        self.stop = Some(flag);
    }

    // --------------------------------------------------------
    // Observation
    // --------------------------------------------------------

    #[must_use]
    pub const fn server(&self) -> &Server {
        &self.server
    }

    #[must_use]
    pub const fn stats(&self) -> RuntimeStats {
        self.stats
    }

    /// Returns the address the feed socket is bound to.
    ///
    /// # Errors
    ///
    /// Returns an error if the operating system cannot report it.
    pub fn local_addr(&self) -> ServerResult<SocketAddr> {
        Ok(self.socket.local_addr()?)
    }

    fn now(&self) -> MonotonicTimestamp {
        let elapsed = self.started.elapsed().as_nanos();

        MonotonicTimestamp::new(u64::try_from(elapsed).unwrap_or(u64::MAX))
    }

    fn summary(&self, reason: StopReason) -> RunSummary {
        let status = self.server.status();

        RunSummary {
            reason,
            stats: self.stats,
            synchronized: status.synchronized,
            next_expected: status.next_expected,
            publication_watermark: status.publication_watermark,
            elapsed: self.started.elapsed(),
        }
    }

    // --------------------------------------------------------
    // Datagram admission
    // --------------------------------------------------------

    /// Applies the source address policy to one datagram.
    ///
    /// Retransmitted events may come from the retransmit
    /// address, so that source is accepted as well.
    fn accept_source(&mut self, source: SocketAddr) -> bool {
        match self.config.producer {
            Some(expected) if expected != source && self.config.retransmit != Some(source) => {
                self.stats.foreign += 1;
                false
            }
            _ => true,
        }
    }

    /// A rejected datagram is counted and skipped unless the
    /// failure stopped the server.
    fn reject(&mut self, error: ServerError) -> ServerResult<()> {
        if self.server.state() == ServerState::Failed {
            return Err(error);
        }

        self.stats.rejected += 1;

        Ok(())
    }

    fn handle_control(&mut self, source: SocketAddr, now: MonotonicTimestamp) -> ServerResult<()> {
        let message = match ControlMessage::decode(self.buffer.as_slice()) {
            Ok(message) => message,
            Err(error) => return self.reject(error.into()),
        };

        // Only the producer's heartbeat is meaningful here.
        let ControlMessage::Heartbeat(Heartbeat {
            feed,
            last_sequence,
            is_final,
        }) = message
        else {
            self.stats.rejected += 1;
            return Ok(());
        };

        if feed != self.config.feed {
            self.stats.rejected += 1;
            return Ok(());
        }

        self.stats.heartbeats += 1;
        self.producer = Some(source);

        if let Some(last_sequence) = last_sequence {
            self.server.observe_upstream_watermark(last_sequence, now)?;
        }

        if is_final {
            self.final_watermark = Some(last_sequence);
        }

        Ok(())
    }

    /// Decides when a retransmission request leaves.
    ///
    /// A gap first seen behind a newly arrived event may be
    /// nothing more than two datagrams that swapped places, so
    /// the request waits for one more datagram. A gap that is
    /// still open after an event was applied in order, or
    /// after buffered events were replayed, is already old and
    /// is requested at once. That keeps recovery ahead of a
    /// lossy feed and lets a long catch-up proceed without
    /// waiting on the poll interval between requests.
    fn schedule_recovery(&mut self, outcome: RecoveryOutcome) -> ServerResult<()> {
        let Some(request) = self.server.recovery().pending_request() else {
            self.deferred_request = None;
            return Ok(());
        };

        let seen_before = self.deferred_request == Some(request.id());

        if seen_before || outcome != RecoveryOutcome::Buffered {
            return self.dispatch_recovery();
        }

        self.deferred_request = Some(request.id());

        Ok(())
    }

    /// Offers one event to the server.
    ///
    /// A translated event is passed in. `None` means the
    /// receive buffer holds one native event still to decode.
    fn ingest(
        &mut self,
        event: Option<EventEnvelope>,
        now: MonotonicTimestamp,
    ) -> ServerResult<RecoveryOutcome> {
        match event {
            Some(event) => self.server.ingest_event(event, now),
            None => self.server.ingest_payload(self.buffer.as_slice(), now),
        }
    }

    /// Admits one event and schedules any recovery it reveals.
    ///
    /// Returns whether the server consumed the event.
    fn admit(
        &mut self,
        event: Option<EventEnvelope>,
        source: SocketAddr,
        now: MonotonicTimestamp,
    ) -> ServerResult<bool> {
        if let Some(attempt) = self.tcp_attempt.as_mut() {
            let event = event.ok_or(ServerError::InvalidState(
                "native event during TCP recovery",
            ))?;
            attempt.push_live(event)?;
            self.producer = Some(source);
            self.stats.events += 1;
            self.stats.buffered += 1;
            return Ok(true);
        }
        let mut outcome = self.ingest(event, now);

        if matches!(outcome, Ok(RecoveryOutcome::InputBlocked)) {
            // A pending publication holds new input back. Try
            // to clear it once before giving the event up.
            self.server.retry_publication()?;

            outcome = self.ingest(event, now);
        }

        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => return self.reject(error).map(|()| false),
        };

        if outcome == RecoveryOutcome::InputBlocked {
            // The event cannot be retained. Recovery will
            // request it again once the gap is visible.
            self.stats.blocked += 1;
            return Ok(false);
        }

        self.stats.events += 1;
        self.producer = Some(source);

        match outcome {
            RecoveryOutcome::Duplicate => self.stats.duplicates += 1,
            RecoveryOutcome::Buffered => self.stats.buffered += 1,
            RecoveryOutcome::Resynchronized => self.stats.resynchronizations += 1,
            _ => {}
        }

        self.schedule_recovery(outcome)?;

        Ok(true)
    }

    fn handle_event(&mut self, source: SocketAddr, now: MonotonicTimestamp) -> ServerResult<()> {
        self.admit(None, source, now).map(drop)
    }

    /// Translates one Planck datagram and admits its events.
    fn handle_planck(
        &mut self,
        adapter: PlanckAdapter,
        source: SocketAddr,
        now: MonotonicTimestamp,
    ) -> ServerResult<()> {
        // The buffer is taken for the duration of the call and
        // put back afterwards, so its storage is reused.
        let mut events = std::mem::take(&mut self.planck_events);

        events.clear();

        let result = self.admit_planck(adapter, &mut events, source, now);

        self.planck_events = events;

        result
    }

    fn restart_planck(&mut self, now: MonotonicTimestamp) -> ServerResult<()> {
        if let Err(e) = self.start_generation(now) {
            self.server.fail_restart();
            return Err(e);
        }
        Ok(())
    }

    fn start_generation(&mut self, now: MonotonicTimestamp) -> ServerResult<()> {
        let config = self
            .config
            .tcp_recovery
            .ok_or(ServerError::RecoveryUnavailable)?;
        let old = self.config.feed;
        let stream =
            u16::try_from(old.stream_id.raw()).map_err(|_| ServerError::RecoveryUnavailable)?;
        let feed = FeedId::new(old.stream_id, next_session(old.session_id)?);
        self.server.restart_planck(feed, now)?;
        self.deferred_request = None;
        self.config.feed = feed;
        self.planck = Some(PlanckAdapter::new(feed));
        let mut coordinator =
            crate::recovery_coordinator::RecoveryCoordinator::new(config, feed, stream, 0, 0)?;
        coordinator.following = self.floor.live;
        if let Some(attempt) = self.tcp_attempt.as_mut() {
            attempt.replace_session(coordinator);
        } else {
            self.tcp_attempt = Some(TcpRecoveryRuntime::new(
                coordinator,
                config,
                Duration::from_secs(60),
            )?);
        }
        self.stats.generation_changes += 1;
        Ok(())
    }

    fn admit_planck(
        &mut self,
        adapter: PlanckAdapter,
        events: &mut Vec<EventEnvelope>,
        source: SocketAddr,
        now: MonotonicTimestamp,
    ) -> ServerResult<()> {
        let Ok(summary) = adapter.translate_datagram(self.buffer.as_slice(), events) else {
            self.stats.rejected += 1;
            return Ok(());
        };

        // Check even empty packets before they can move a watermark.
        let verdict = self
            .floor
            .observe(summary.start, self.config.feed)
            .inspect_err(|_| self.server.fail_restart())?;
        match verdict {
            Verdict::Same | Verdict::First => {}
            Verdict::Newer => {
                self.restart_planck(now)?;
                // The triggering datagram was decoded with the previous adapter.
                for event in events.iter_mut() {
                    event.header.id.feed = self.config.feed;
                }
            }
            reason => {
                self.stats.rejected += 1;
                self.stats.last_venue_refusal = Some(reason);
                return Ok(());
            }
        }

        if summary.is_heartbeat() {
            self.stats.heartbeats += 1;
            self.producer = Some(source);

            // A heartbeat names the next sequence to be sent,
            // so the last published one is the one before it.
            let next = summary.next_sequence.raw();

            if next > 1 {
                if let Some(attempt) = self.tcp_attempt.as_mut() {
                    attempt.observe(next - 1)?;
                } else {
                    self.server
                        .observe_upstream_watermark(SequenceNumber::new(next - 1), now)?;
                    if self.config.tcp_recovery.is_some() {
                        self.dispatch_recovery()?;
                    }
                }
            }

            return Ok(());
        }

        for event in events.iter() {
            // An event the server does not consume leaves a
            // gap. The rest of the datagram would only be
            // buffered behind it, so it is left to recovery.
            if !self.admit(Some(*event), source, now)? {
                break;
            }
        }

        Ok(())
    }

    /// Reads datagrams until the budget is spent or the socket
    /// stays quiet for one poll interval.
    fn receive(&mut self) -> ServerResult<()> {
        for _ in 0..self.config.receive_budget {
            let Some(datagram) = self.socket.receive_into(&mut self.buffer)? else {
                break;
            };

            self.stats.datagrams += 1;
            self.last_datagram = Some(Instant::now());

            if !self.accept_source(datagram.source) {
                continue;
            }

            let now = self.now();

            if let Some(adapter) = self.planck {
                self.handle_planck(adapter, datagram.source, now)?;
            } else if ControlMessage::matches(self.buffer.as_slice()) {
                self.handle_control(datagram.source, now)?;
            } else {
                self.handle_event(datagram.source, now)?;
            }
        }

        Ok(())
    }

    // --------------------------------------------------------
    // Recovery requests
    // --------------------------------------------------------

    fn send_control(
        &mut self,
        message: ControlMessage,
        destination: SocketAddr,
    ) -> ServerResult<bool> {
        let length = message.encode(&mut self.control)?;

        let outcome = self.socket.send_to(&self.control[..length], destination)?;

        Ok(matches!(outcome, WriteOutcome::Written(_)))
    }

    /// Sends the pending recovery request, if any.
    ///
    /// A request that cannot be sent yet stays pending and is
    /// attempted again on the next step.
    fn dispatch_recovery(&mut self) -> ServerResult<()> {
        if self.tcp_attempt.is_some() {
            return Ok(());
        }
        let Some(request) = self.server.recovery().pending_request() else {
            return Ok(());
        };

        let request = match request {
            RecoveryRequest::Retransmission(request) => request,
            RecoveryRequest::Snapshot(_) => {
                let config = self
                    .config
                    .tcp_recovery
                    .ok_or(ServerError::RecoveryUnavailable)?;
                let stream = u16::try_from(self.config.feed.stream_id.raw())
                    .map_err(|_| ServerError::InvalidConfig("invalid TCP recovery stream"))?;
                let now = self.now();
                let mut coordinator = self.server.begin_tcp_recovery(config, stream, 0, now)?;
                coordinator.following = self.floor.live;
                match TcpRecoveryRuntime::new(coordinator, config, Duration::from_secs(60)) {
                    Ok(attempt) => self.tcp_attempt = Some(attempt),
                    Err(error) => {
                        let _ = self.server.abort_tcp_recovery();
                        return Err(error);
                    }
                }
                self.deferred_request = None;
                return Ok(());
            }
        };

        let Some(destination) = self.config.retransmit.or(self.producer) else {
            return Ok(());
        };

        let sent = if self.planck.is_some() {
            // Validation proved that the stream fits, and that
            // one request never exceeds what the venue answers.
            let stream_id = u16::try_from(request.feed.stream_id.raw())
                .map_err(|_| ServerError::InvalidConfig("planck stream identifier too large"))?;

            let datagram = PlanckRetransmitRequest::for_start(
                stream_id,
                request.range,
                maxwell_planck::VenueStart {
                    venue: self.floor.live.venue,
                    epoch: self.floor.live.epoch,
                },
            )
            .to_bytes();

            matches!(
                self.socket.send_to(&datagram, destination)?,
                WriteOutcome::Written(_),
            )
        } else {
            let message = ControlMessage::RetransmitRequest(RetransmitRequest {
                feed: request.feed,
                request_id: request.id.raw(),
                range: request.range,
            });

            self.send_control(message, destination)?
        };

        if sent {
            self.server.acknowledge_recovery_request(request.id)?;
            self.stats.retransmit_requests += 1;
            self.deferred_request = None;
        }

        Ok(())
    }

    // --------------------------------------------------------
    // Stopping
    // --------------------------------------------------------

    /// Reports whether the producer's final watermark has been
    /// applied with nothing left to recover.
    fn feed_complete(&self) -> bool {
        let Some(final_watermark) = self.final_watermark else {
            return false;
        };

        if !self.server.is_synchronized() {
            return false;
        }

        final_watermark.is_none_or(|last| self.server.status().next_expected > last)
    }

    fn stop_reason(&self) -> Option<StopReason> {
        if self
            .stop
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return Some(StopReason::Requested);
        }

        if self.config.exit_on_final && self.feed_complete() {
            return Some(StopReason::FeedComplete);
        }

        // The idle clock runs only once the feed has started,
        // so the server may be started before its producer.
        let last_datagram = self.last_datagram?;

        match self.config.idle_timeout {
            Some(timeout) if last_datagram.elapsed() >= timeout => Some(StopReason::Idle),
            _ => None,
        }
    }

    /// Tells the producer that the complete stream was applied.
    ///
    /// The notice is a courtesy that lets the producer stop
    /// waiting for requests. Its loss is harmless.
    fn notify_complete(&mut self) {
        let (Some(producer), Some(Some(last_sequence))) = (self.producer, self.final_watermark)
        else {
            return;
        };

        let message = ControlMessage::Complete(Complete {
            feed: self.config.feed,
            last_sequence,
        });

        let _ = self.send_control(message, producer);
    }

    // --------------------------------------------------------
    // Execution
    // --------------------------------------------------------

    /// Runs one iteration: receive, service timers, and send
    /// any pending recovery request.
    ///
    /// Returns the reason to stop once a stop condition holds.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket fails, the server enters
    /// its failed state, or recovery needs a snapshot.
    pub fn step(&mut self) -> ServerResult<Option<StopReason>> {
        if self.server.state().is_terminal() {
            return Err(ServerError::InvalidState("runtime stopped"));
        }
        let result = self.step_inner();
        if (result.is_err() || matches!(&result, Ok(Some(_))))
            && let Some(attempt) = self.tcp_attempt.take()
        {
            attempt.abort();
            let _ = self.server.abort_tcp_recovery();
            result?;
            return Err(ServerError::RecoveryUnavailable);
        }
        result
    }

    fn step_inner(&mut self) -> ServerResult<Option<StopReason>> {
        self.receive()?;
        let now = self.now();
        self.server.poll(now)?;
        self.dispatch_recovery()?;

        if let Some(attempt) = self.tcp_attempt.as_mut() {
            match attempt.poll_inner(
                self.server.pipeline().books(),
                Some((&mut self.floor, self.config.feed)),
            )? {
                None => {
                    self.restart_planck(self.now())?;
                    return Ok(self.stop_reason());
                }
                Some(TcpRecoveryState::Ready) => {}
                Some(_) => return Ok(self.stop_reason()),
            }

            let attempt = self
                .tcp_attempt
                .take()
                .ok_or(ServerError::InvariantViolation("missing TCP attempt"))?;
            let candidate = match attempt.into_ready() {
                Ok(candidate) => candidate,
                Err(error) => {
                    let _ = self.server.abort_tcp_recovery();
                    return Err(error);
                }
            };

            // UDP may have learned the epoch while the worker was running.
            let mut check = self.floor.live;
            if !candidate.matches_live_start(&mut check) || check != self.floor.live {
                let _ = self.server.abort_tcp_recovery();
                return Err(ServerError::RecoveryUnavailable);
            }
            self.server.commit_tcp_recovery(candidate, self.now())?;
            self.stats.resynchronizations += 1;
        }
        Ok(self.stop_reason())
    }

    fn write_status(&self, log: &mut dyn Write) -> io::Result<()> {
        let status = self.server.status();
        let stats = self.stats;

        writeln!(
            log,
            "status elapsed_ms={} lifecycle={} synchronized={} next_expected={} \
             datagrams={} events={} duplicates={} rejected={} retransmit_requests={} venue_refusal={:?} generation={} session={} transitions={} resyncs={}",
            self.started.elapsed().as_millis(),
            status.lifecycle,
            status.synchronized,
            status.next_expected.raw(),
            stats.datagrams,
            stats.events,
            stats.duplicates,
            stats.rejected,
            stats.retransmit_requests,
            stats.last_venue_refusal,
            self.floor.live.venue.generation,
            self.config.feed.session_id.raw(),
            stats.generation_changes,
            stats.resynchronizations,
        )
    }

    /// Runs until a stop condition holds, then shuts the
    /// server down.
    ///
    /// Status lines go to `log` at the configured interval.
    ///
    /// # Errors
    ///
    /// Returns the first error from [`Self::step`], from
    /// writing a status line, or from shutdown.
    pub fn run(&mut self, log: &mut dyn Write) -> ServerResult<RunSummary> {
        let mut last_status = Instant::now();

        let reason = loop {
            if let Some(reason) = self.step()? {
                break reason;
            }

            if let Some(interval) = self.config.status_interval
                && last_status.elapsed() >= interval
            {
                self.write_status(log)?;
                last_status = Instant::now();
            }
        };

        if reason == StopReason::FeedComplete {
            self.notify_complete();
        }

        let summary = self.summary(reason);

        self.server.begin_shutdown(self.now())?;
        self.server.finish_shutdown(self.now())?;

        Ok(summary)
    }
}

// ============================================================
// Command-line options
// ============================================================

/// Options for the `run` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunOptions {
    pub runtime: RuntimeConfig,

    /// Market for a native feed.
    pub market: MarketSpec,

    /// Market for a Planck feed.
    pub planck_market: PlanckMarketSpec,

    pub request_batch: u64,
}

fn value<T: std::str::FromStr>(
    args: &mut impl Iterator<Item = String>,
    message: &'static str,
) -> ServerResult<T> {
    args.next()
        .and_then(|value| value.parse().ok())
        .ok_or(ServerError::InvalidConfig(message))
}

impl RunOptions {
    /// Parses the arguments that follow the `run` command.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` for an unknown option, a missing
    /// or malformed value, a missing `--listen` address, or an
    /// option that does not apply to the selected feed format.
    #[allow(clippy::too_many_lines)]
    pub fn parse(args: impl IntoIterator<Item = String>) -> ServerResult<Self> {
        let mut args = args.into_iter();

        let mut listen: Option<SocketAddr> = None;
        let mut producer = None;
        let mut retransmit = None;
        let mut tcp_recovery = None;
        let mut format = FeedFormat::Native;
        let mut stream_id: Option<u32> = None;
        let mut session_id = 1u64;
        let mut max_orders: Option<usize> = None;
        let mut planck_market = PlanckMarketSpec::default();

        // Market options belong to one feed format each. Using
        // one with the other format is reported, not ignored.
        let mut native_market_option = false;
        let mut planck_market_option = false;
        let mut allow_unmanaged_planck = false;
        let mut exit_on_final = false;
        let mut idle_timeout = None;
        let mut status_interval = None;
        let mut request_batch = DEFAULT_REQUEST_BATCH;
        let mut market = MarketSpec::default();

        while let Some(option) = args.next() {
            let args = &mut args;

            match option.as_str() {
                "--listen" => listen = Some(value(args, "invalid --listen address")?),
                "--producer" => producer = Some(value(args, "invalid --producer address")?),
                "--retransmit" => {
                    retransmit = Some(value(args, "invalid --retransmit address")?);
                }
                "--tcp-recovery" => {
                    tcp_recovery = Some(TcpRecoveryConfig::new(value(
                        args,
                        "invalid --tcp-recovery address",
                    )?));
                }
                "--feed" => {
                    format = match args.next().as_deref() {
                        Some("native") => FeedFormat::Native,
                        Some("planck") => FeedFormat::Planck,
                        _ => {
                            return Err(ServerError::InvalidConfig(
                                "--feed must be native or planck",
                            ));
                        }
                    };
                }
                "--stream-id" => stream_id = Some(value(args, "invalid --stream-id")?),
                "--session-id" => session_id = value(args, "invalid --session-id")?,
                "--exit-on-final" => exit_on_final = true,
                "--allow-unmanaged-planck" => allow_unmanaged_planck = true,
                "--idle-timeout-ms" => {
                    idle_timeout = Some(Duration::from_millis(value(
                        args,
                        "invalid --idle-timeout-ms",
                    )?));
                }
                "--status-interval-ms" => {
                    status_interval = Some(Duration::from_millis(value(
                        args,
                        "invalid --status-interval-ms",
                    )?));
                }
                "--request-batch" => request_batch = value(args, "invalid --request-batch")?,
                "--max-orders" => max_orders = Some(value(args, "invalid --max-orders")?),
                "--instruments" => {
                    market.instrument_count = value(args, "invalid --instruments")?;
                    native_market_option = true;
                }
                "--reference-price" => {
                    market.reference_price = value(args, "invalid --reference-price")?;
                    native_market_option = true;
                }
                "--tick-size" => {
                    market.tick_size = value(args, "invalid --tick-size")?;
                    native_market_option = true;
                }
                "--lot-size" => {
                    market.lot_size = value(args, "invalid --lot-size")?;
                    native_market_option = true;
                }
                "--max-price-distance-ticks" => {
                    market.max_price_distance_ticks =
                        value(args, "invalid --max-price-distance-ticks")?;
                    native_market_option = true;
                }
                "--max-order-quantity-lots" => {
                    market.max_order_quantity_lots =
                        value(args, "invalid --max-order-quantity-lots")?;
                    native_market_option = true;
                }
                "--symbols" => {
                    planck_market.symbols = value(args, "invalid --symbols")?;
                    planck_market_option = true;
                }
                "--band-low" => {
                    planck_market.band_low = value(args, "invalid --band-low")?;
                    planck_market_option = true;
                }
                "--band-ticks" => {
                    planck_market.band_ticks = value(args, "invalid --band-ticks")?;
                    planck_market_option = true;
                }
                _ => return Err(ServerError::InvalidConfig("unknown run option")),
            }
        }

        match format {
            FeedFormat::Native if planck_market_option => {
                return Err(ServerError::InvalidConfig(
                    "--symbols, --band-low and --band-ticks need --feed planck",
                ));
            }
            FeedFormat::Planck if native_market_option => {
                return Err(ServerError::InvalidConfig(
                    "native market options cannot be used with --feed planck",
                ));
            }
            _ => {}
        }

        if let Some(max_orders) = max_orders {
            market.max_orders_per_instrument = max_orders;
            planck_market.max_orders_per_instrument = max_orders;
        }

        let listen = listen.ok_or(ServerError::InvalidConfig("run requires --listen <ADDR>"))?;

        if request_batch == 0 {
            return Err(ServerError::InvalidConfig(
                "request batch must be greater than zero",
            ));
        }

        if format == FeedFormat::Planck && request_batch > u64::from(MAX_RETRANSMIT_COUNT) {
            return Err(ServerError::InvalidConfig(
                "--request-batch cannot exceed 512 with --feed planck",
            ));
        }

        // Planck numbers its streams by shard, from zero.
        let stream_id = stream_id.unwrap_or(match format {
            FeedFormat::Native => 1,
            FeedFormat::Planck => 0,
        });

        let feed = FeedId::new(StreamId::new(stream_id), SessionId::new(session_id));

        let mut runtime = RuntimeConfig::new(listen, feed);

        runtime.format = format;
        runtime.allow_unmanaged_planck = allow_unmanaged_planck;
        runtime.producer = producer;
        runtime.retransmit = retransmit;
        runtime.tcp_recovery = tcp_recovery;
        runtime.exit_on_final = exit_on_final;
        runtime.idle_timeout = idle_timeout;
        runtime.status_interval = status_interval;
        runtime.validate()?;

        Ok(Self {
            runtime,
            market,
            planck_market,
            request_batch,
        })
    }

    /// Builds the server configuration for these options.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` for an invalid market.
    pub fn server_config(&self) -> ServerResult<ServerConfig> {
        let mut config = ServerConfig::default();

        match self.runtime.format {
            FeedFormat::Native => self.market.size_books(&mut config)?,
            FeedFormat::Planck => self.planck_market.size_books(&mut config)?,
        }

        config.recovery.max_request_batch = self.request_batch;
        config.validate()?;

        Ok(config)
    }

    /// Lock the stream directory and require a new snapshot before publication.
    ///
    /// # Errors
    /// Returns an error for unmanaged feeds, missing TCP recovery, invalid
    /// state, lock contention, storage failures or runtime setup errors.
    pub fn bind_with_floor(&self, mode: &FloorMode) -> ServerResult<Runtime> {
        let mut options = *self;
        let cfg = &mut options.runtime;
        cfg.validate()?;
        if cfg.format != FeedFormat::Planck || cfg.allow_unmanaged_planck {
            return Err(ServerError::InvalidConfig("floor requires managed Planck"));
        }
        let tcp = cfg
            .tcp_recovery
            .ok_or(ServerError::InvalidConfig("floor requires --tcp-recovery"))?;
        let stream = u16::try_from(cfg.feed.stream_id.raw())
            .map_err(|_| ServerError::InvalidConfig("invalid stream"))?;
        let mut floor = Floor::open(mode, &mut cfg.feed)?;
        let mut r = options.bind()?;
        let mut c = r.server.begin_tcp_recovery(tcp, stream, 0, r.now())?;
        c.following = floor.live;
        r.tcp_attempt = Some(TcpRecoveryRuntime::new(c, tcp, Duration::from_secs(60))?);
        floor.reserve(r.config.feed)?;
        r.floor = floor;
        Ok(r)
    }

    /// Binds a runtime for these options.
    ///
    /// # Errors
    ///
    /// Returns any error from [`Runtime::bind`].
    pub fn bind(&self) -> ServerResult<Runtime> {
        let instruments = match self.runtime.format {
            FeedFormat::Native => self.market.instruments()?,
            FeedFormat::Planck => self.planck_market.instruments()?,
        };

        Runtime::bind(self.runtime, self.server_config()?, &instruments)
    }
}

/// Usage text for the `run` command.
pub const RUN_USAGE: &str = "\
Usage:
  maxwell-server run --listen <ADDR> [OPTIONS]

Feed:
  --listen <ADDR>                 Local UDP address for the feed
  --feed <FORMAT>                 native or planck. Default: native
  --allow-unmanaged-planck        Accept unmanaged v5 venues in a closed lab
  --producer <ADDR>               Producer address. Other sources are ignored.
                                  Default: learned from the feed.
  --retransmit <ADDR>             Where retransmission requests are sent.
                                  Default: the producer. Required for planck.
  --tcp-recovery <ADDR>           Optional Planck TCP snapshot/replay endpoint.
  --stream-id <N>                 Feed stream identifier.
                                  Default: 1, or 0 for planck (the shard)
  --session-id <N>                Feed session identifier. Default: 1
  --request-batch <N>             Events per retransmission request.
                                  Default: 128. At most 512 for planck.

Stopping:
  --exit-on-final                 Stop once the producer's final watermark is
                                  applied. Native feed only.
  --idle-timeout-ms <N>           Stop after N milliseconds without a datagram,
                                  counted from the first datagram received
  --status-interval-ms <N>        Write a status line every N milliseconds

Market, native feed (must match the producer):
  --instruments <N>               Default: 10
  --max-orders <N>                Resting orders per instrument. Default: 1024
  --reference-price <N>           Default: 1000000
  --tick-size <N>                 Default: 100
  --lot-size <N>                  Default: 1
  --max-price-distance-ticks <N>  Default: 100
  --max-order-quantity-lots <N>   Default: 100

Market, planck feed (must match the planckd options of the same names):
  --symbols <N>                   Symbols, numbered from 1. Default: 8
  --band-low <N>                  Lowest price in ticks. Default: 0
  --band-ticks <N>                Ticks in the price band. Default: 65536
  --max-orders <N>                Resting orders per symbol. Default: 65536";

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> ServerResult<RunOptions> {
        RunOptions::parse(args.iter().map(ToString::to_string))
    }

    #[test]
    fn market_defaults_describe_valid_instruments() {
        let market = MarketSpec::default();
        let instruments = market.instruments().unwrap();

        assert_eq!(instruments.len(), 10);
        assert_eq!(instruments[0].id(), InstrumentId::new(1));
        assert_eq!(instruments[9].id(), InstrumentId::new(10));
        assert_eq!(instruments[0].min_price(), Price::new(990_000));
        assert_eq!(instruments[0].max_price(), Price::new(1_010_000));
    }

    #[test]
    fn market_sizes_book_limits() {
        let market = MarketSpec {
            instrument_count: 3,
            max_orders_per_instrument: 64,
            ..MarketSpec::default()
        };

        let mut config = ServerConfig::default();

        market.size_books(&mut config).unwrap();

        assert_eq!(config.book.max_instruments, 3);
        assert_eq!(config.book.max_orders, 64);
        assert_eq!(config.book.max_price_levels, 201);

        config.validate().unwrap();
    }

    #[test]
    fn market_rejects_invalid_parameters() {
        let empty = MarketSpec {
            instrument_count: 0,
            ..MarketSpec::default()
        };

        assert!(empty.instruments().is_err());

        let overflow = MarketSpec {
            tick_size: i64::MAX,
            ..MarketSpec::default()
        };

        assert!(overflow.instruments().is_err());
    }

    #[test]
    fn parses_minimal_options() {
        let options = parse(&["--listen", "127.0.0.1:9100"]).unwrap();

        assert_eq!(options.runtime.listen, "127.0.0.1:9100".parse().unwrap(),);
        assert_eq!(options.runtime.producer, None);
        assert!(!options.runtime.exit_on_final);
        assert_eq!(options.runtime.idle_timeout, None);
        assert_eq!(options.request_batch, DEFAULT_REQUEST_BATCH);
        assert_eq!(options.market, MarketSpec::default());

        assert_eq!(
            options.runtime.feed,
            FeedId::new(StreamId::new(1), SessionId::new(1)),
        );
    }

    #[test]
    fn parses_all_options() {
        let options = parse(&[
            "--listen",
            "0.0.0.0:9100",
            "--producer",
            "10.0.0.5:9101",
            "--stream-id",
            "3",
            "--session-id",
            "8",
            "--exit-on-final",
            "--idle-timeout-ms",
            "2500",
            "--status-interval-ms",
            "1000",
            "--request-batch",
            "64",
            "--instruments",
            "2",
            "--max-orders",
            "64",
            "--reference-price",
            "500000",
            "--tick-size",
            "50",
            "--lot-size",
            "10",
            "--max-price-distance-ticks",
            "20",
            "--max-order-quantity-lots",
            "5",
        ])
        .unwrap();

        assert_eq!(
            options.runtime.producer,
            Some("10.0.0.5:9101".parse().unwrap()),
        );

        assert_eq!(
            options.runtime.feed,
            FeedId::new(StreamId::new(3), SessionId::new(8)),
        );

        assert!(options.runtime.exit_on_final);

        assert_eq!(
            options.runtime.idle_timeout,
            Some(Duration::from_millis(2_500)),
        );

        assert_eq!(
            options.runtime.status_interval,
            Some(Duration::from_secs(1)),
        );

        assert_eq!(options.request_batch, 64);

        assert_eq!(
            options.market,
            MarketSpec {
                instrument_count: 2,
                max_orders_per_instrument: 64,
                reference_price: 500_000,
                tick_size: 50,
                lot_size: 10,
                max_price_distance_ticks: 20,
                max_order_quantity_lots: 5,
            },
        );

        assert_eq!(
            options.server_config().unwrap().recovery.max_request_batch,
            64,
        );
    }

    #[test]
    fn rejects_invalid_options() {
        assert!(parse(&[]).is_err());
        assert!(parse(&["--listen"]).is_err());
        assert!(parse(&["--listen", "not-an-address"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:9100", "--unknown"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:9100", "--request-batch", "0"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:9100", "--idle-timeout-ms", "0"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:9100", "--instruments", "x"]).is_err());
    }

    #[test]
    fn planck_market_mirrors_planckd_defaults() {
        let market = PlanckMarketSpec::default();
        let instruments = market.instruments().unwrap();

        // Planck numbers symbols from one and uses one band.
        assert_eq!(instruments.len(), 8);
        assert_eq!(instruments[0].id(), InstrumentId::new(1));
        assert_eq!(instruments[7].id(), InstrumentId::new(8));

        for instrument in &instruments {
            assert_eq!(instrument.tick_size(), Price::new(1));
            assert_eq!(instrument.min_price(), Price::new(0));
            assert_eq!(instrument.max_price(), Price::new(65_535));
            assert_eq!(instrument.price_level_count(), Some(65_536));
        }

        let mut config = ServerConfig::default();

        market.size_books(&mut config).unwrap();

        assert_eq!(config.book.max_instruments, 8);
        assert_eq!(config.book.max_price_levels, 65_536);
        assert_eq!(config.book.max_orders, 65_536);

        config.validate().unwrap();
    }

    #[test]
    fn planck_market_supports_a_negative_band() {
        let market = PlanckMarketSpec {
            symbols: 1,
            band_low: -512,
            band_ticks: 1_024,
            max_orders_per_instrument: 16,
        };

        let instrument = market.instruments().unwrap()[0];

        assert_eq!(instrument.min_price(), Price::new(-512));
        assert_eq!(instrument.max_price(), Price::new(511));
    }

    #[test]
    fn planck_market_rejects_invalid_parameters() {
        let valid = PlanckMarketSpec::default();

        for invalid in [
            PlanckMarketSpec {
                symbols: 0,
                ..valid
            },
            PlanckMarketSpec {
                band_ticks: 0,
                ..valid
            },
            PlanckMarketSpec {
                max_orders_per_instrument: 0,
                ..valid
            },
        ] {
            assert!(invalid.instruments().is_err());
        }
    }

    #[test]
    fn parses_planck_options() {
        assert!(parse(&["--listen", "127.0.0.1:30001", "--allow-unmanaged-planck"]).is_err());
        let options = parse(&[
            "--listen",
            "127.0.0.1:30001",
            "--feed",
            "planck",
            "--retransmit",
            "127.0.0.1:30000",
            "--symbols",
            "4",
            "--band-low",
            "-100",
            "--band-ticks",
            "4096",
            "--max-orders",
            "2048",
        ])
        .unwrap();

        assert_eq!(options.runtime.format, FeedFormat::Planck);
        assert!(!options.runtime.allow_unmanaged_planck);

        assert_eq!(
            options.runtime.retransmit,
            Some("127.0.0.1:30000".parse().unwrap()),
        );

        // Planck streams are numbered by shard, from zero.
        assert_eq!(
            options.runtime.feed,
            FeedId::new(StreamId::new(0), SessionId::new(1)),
        );

        assert_eq!(
            options.planck_market,
            PlanckMarketSpec {
                symbols: 4,
                band_low: -100,
                band_ticks: 4_096,
                max_orders_per_instrument: 2_048,
            },
        );

        let config = options.server_config().unwrap();

        assert_eq!(config.book.max_instruments, 4);
        assert_eq!(config.book.max_price_levels, 4_096);
        assert_eq!(config.book.max_orders, 2_048);
    }

    #[test]
    fn planck_stream_can_be_chosen() {
        let options = parse(&[
            "--listen",
            "127.0.0.1:30003",
            "--feed",
            "planck",
            "--retransmit",
            "127.0.0.1:30000",
            "--stream-id",
            "2",
            "--session-id",
            "9",
        ])
        .unwrap();

        assert_eq!(
            options.runtime.feed,
            FeedId::new(StreamId::new(2), SessionId::new(9)),
        );

        assert_eq!(options.planck_market, PlanckMarketSpec::default());
    }

    #[test]
    fn parses_tcp_recovery_endpoint() {
        let options = parse(&[
            "--listen",
            "127.0.0.1:9100",
            "--feed",
            "planck",
            "--retransmit",
            "127.0.0.1:30000",
            "--tcp-recovery",
            "127.0.0.1:30002",
        ])
        .unwrap();
        assert_eq!(
            options.runtime.tcp_recovery.unwrap().address,
            "127.0.0.1:30002".parse().unwrap()
        );
        assert!(
            parse(&[
                "--listen",
                "127.0.0.1:9100",
                "--tcp-recovery",
                "127.0.0.1:30002"
            ])
            .is_err()
        );
    }

    #[test]
    fn native_feed_is_the_default() {
        let options = parse(&["--listen", "127.0.0.1:9100"]).unwrap();

        assert_eq!(options.runtime.format, FeedFormat::Native);
        assert_eq!(options.runtime.retransmit, None);
        assert_eq!(FeedFormat::Native.as_str(), "native");
        assert_eq!(FeedFormat::Planck.as_str(), "planck");
    }

    #[test]
    fn rejects_invalid_planck_options() {
        const BASE: [&str; 6] = [
            "--listen",
            "127.0.0.1:30001",
            "--feed",
            "planck",
            "--retransmit",
            "127.0.0.1:30000",
        ];

        let with = |extra: &[&str]| {
            let mut args = BASE.to_vec();
            args.extend_from_slice(extra);
            parse(&args)
        };

        assert!(with(&[]).is_ok());

        // Planck needs somewhere to send gap requests.
        assert!(parse(&["--listen", "127.0.0.1:30001", "--feed", "planck"]).is_err());

        assert!(parse(&["--listen", "127.0.0.1:30001", "--feed", "other"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:30001", "--feed"]).is_err());

        // Planck has no final watermark and a request limit.
        assert!(with(&["--exit-on-final"]).is_err());
        assert!(with(&["--request-batch", "513"]).is_err());
        assert!(with(&["--request-batch", "512"]).is_ok());
        assert!(with(&["--stream-id", "65536"]).is_err());

        // Market options belong to one feed format each.
        assert!(with(&["--instruments", "4"]).is_err());
        assert!(with(&["--tick-size", "5"]).is_err());

        assert!(parse(&["--listen", "127.0.0.1:9100", "--symbols", "4"]).is_err());
        assert!(parse(&["--listen", "127.0.0.1:9100", "--band-ticks", "64"]).is_err());
    }

    #[test]
    fn runtime_configuration_validation() {
        let feed = FeedId::new(StreamId::new(1), SessionId::new(1));
        let valid = RuntimeConfig::new("127.0.0.1:0".parse().unwrap(), feed);

        valid.validate().unwrap();

        let mut config = valid;
        config.poll_interval = Duration::ZERO;
        assert!(config.validate().is_err());

        let mut config = valid;
        config.receive_budget = 0;
        assert!(config.validate().is_err());

        let mut config = valid;
        config.status_interval = Some(Duration::ZERO);
        assert!(config.validate().is_err());
    }

    fn idle_options() -> RunOptions {
        parse(&[
            "--listen",
            "127.0.0.1:0",
            "--idle-timeout-ms",
            "20",
            "--instruments",
            "1",
            "--max-orders",
            "8",
        ])
        .unwrap()
    }

    #[test]
    fn idle_clock_waits_for_the_first_datagram() {
        let mut runtime = idle_options().bind().unwrap();

        assert_ne!(runtime.local_addr().unwrap().port(), 0);

        // Far longer than the idle timeout, with no producer.
        let deadline = Instant::now() + Duration::from_millis(150);

        while Instant::now() < deadline {
            assert_eq!(runtime.step().unwrap(), None);
        }

        assert_eq!(runtime.stats(), RuntimeStats::default());
        assert_eq!(runtime.server().state(), ServerState::Running);
    }

    #[test]
    fn raised_flag_stops_and_shuts_down() {
        let mut runtime = idle_options().bind().unwrap();
        let flag = Arc::new(AtomicBool::new(false));

        runtime.stop_on(Arc::clone(&flag));

        // Nothing stops the runtime until the flag is raised.
        for _ in 0..3 {
            assert_eq!(runtime.step().unwrap(), None);
        }

        let raiser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            flag.store(true, Ordering::Relaxed);
        });

        let summary = runtime.run(&mut io::sink()).unwrap();

        raiser.join().unwrap();

        assert_eq!(summary.reason, StopReason::Requested);
        assert_eq!(summary.reason.as_str(), "stop requested");
        assert_eq!(summary.stats, RuntimeStats::default());
        assert_eq!(runtime.server().state(), ServerState::Stopped);
    }

    #[test]
    fn quiet_feed_stops_and_shuts_down() {
        let mut runtime = idle_options().bind().unwrap();

        // Any datagram starts the idle clock, usable or not.
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();

        sender
            .send_to(b"not a feed datagram", runtime.local_addr().unwrap())
            .unwrap();

        let summary = runtime.run(&mut io::sink()).unwrap();

        assert_eq!(summary.reason, StopReason::Idle);
        assert_eq!(summary.stats.datagrams, 1);
        assert_eq!(summary.stats.rejected, 1);
        assert_eq!(summary.stats.events, 0);
        assert!(summary.synchronized);
        assert_eq!(summary.next_expected, SequenceNumber::ONE);
        assert_eq!(runtime.server().state(), ServerState::Stopped);
    }
}
