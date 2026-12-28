# Maxwell Crate Reference

## 1. Purpose

This document describes the responsibilities, ownership
boundaries, and principal invariants of each Maxwell
workspace package.

The workspace contains ten foundational library crates,
two interoperability adapters and five applications.

Public Rust interfaces and Cargo manifests remain the
authoritative references for exact signatures and
compile-time dependencies.

## 2. Workspace Directory

| Package | Location | Responsibility |
|---------|----------|----------------|
| maxwell-core | crates/maxwell-core | Financial domain primitives |
| maxwell-protocol | crates/maxwell-protocol | Binary protocol |
| maxwell-sequencer | crates/maxwell-sequencer | Sequence validation |
| maxwell-book | crates/maxwell-book | Market reconstruction |
| maxwell-transport | crates/maxwell-transport | Communication primitives |
| maxwell-recovery | crates/maxwell-recovery | Recovery coordination |
| maxwell-publisher | crates/maxwell-publisher | Market data distribution |
| maxwell-gateway | crates/maxwell-gateway | Downstream sessions |
| maxwell-client | crates/maxwell-client | Consumer market state |
| maxwell-metrics | crates/maxwell-metrics | Instrumentation |
| maxwell-planck | crates/maxwell-planck | Planck feed translation |
| maxwell-coinbase | crates/maxwell-coinbase | BTC-USD, ETH-USD and SOL-USD L2 |
| maxwell-coinbase-feed | apps/maxwell-coinbase-feed | Public capture and replay |
| maxwell-server | apps/maxwell-server | Integrated server |
| maxwell-simulator | apps/maxwell-simulator | Synthetic market generation |
| maxwell-replay | apps/maxwell-replay | Recording and replay |
| maxwell-cli | apps/maxwell-cli | Operational CLI |

## 3. maxwell-core

### Responsibility

Defines shared financial and market data domain types.

### Capabilities

- Instrument identifiers and definitions.
- Order and trade identifiers.
- Fixed-point prices and quantities.
- Feed, stream, and session identifiers.
- Sequence numbers.
- Exchange and monotonic timestamps.
- Market event representations.
- Event envelopes.

### Invariants

- Financial values must preserve domain constraints.
- Identifier types must not be accidentally interchanged.
- Arithmetic must handle invalid values and overflow.
- Domain types must remain independent of networking,
  persistence, and application orchestration.

### Ownership

Domain values rather than mutable application state.

## 4. maxwell-protocol

### Responsibility

Defines Maxwell's native binary message representation.

### Capabilities

- Versioned protocol headers.
- Message-kind identification.
- Binary encoding and decoding.
- Message-length validation.
- Event payload serialization.
- Caller-provided encoding buffers.

### Invariants

- Wire representations must be explicit.
- Rust memory layout must not define the wire format.
- Unsupported versions and malformed messages must be
  rejected.
- Decoding must not read beyond message boundaries.
- Encoding and decoding must preserve logical event values.

### Ownership

Protocol message representations and temporary encoding
or decoding state.

## 5. maxwell-sequencer

### Responsibility

Validates event ordering and identifies sequence anomalies.

### Capabilities

- Expected sequence tracking.
- Duplicate detection.
- Gap detection.
- Missing sequence range representation.
- Sequence-related state transitions.

### Invariants

- Sequence advancement must follow the acceptance contract.
- Duplicates must not advance the expected cursor.
- Missing ranges must preserve correct boundaries.
- Sequence arithmetic must not silently wrap.

### Ownership

Sequence-validation state.

Within the integrated server, upstream sequence ownership
is coordinated by the recovery manager.

## 6. maxwell-book

### Responsibility

Reconstructs market state from validated events.

### Capabilities

- Instrument registration.
- Resting order storage.
- Dense price-level structures.
- Order addition and modification.
- Cancellation, deletion, and execution.
- Price-level aggregation.
- Book consistency validation.

### Invariants

- Order identifiers remain unique within their scope.
- Resting quantities remain valid.
- Prices remain within instrument constraints.
- Price-level aggregates reconcile with resting orders.
- Failed mutations preserve consistency.
- Logical order limits remain enforced.

### Ownership

Mutable instrument and order book state.

### Engineering Notes

Dense ladder capacity must accommodate the complete
instrument price band.

The current order registry uses hash-based storage with
logical capacity enforcement and fallible reservation.

A fixed-capacity registry and additional FIFO-priority
verification remain future improvements.

## 7. maxwell-transport

### Responsibility

Provides communication, framing, and buffering primitives.

### Capabilities

- Stream and datagram communication abstractions.
- Message framing.
- Bounded buffering.
- Transport-level error handling.

### Invariants

- Partial reads must not be treated as complete messages.
- Partial writes must not silently discard pending data.
- Frame lengths must be validated.
- Resource limits must remain explicit.

### Ownership

Transport state and communication buffers.

### Integration Status

Production server socket orchestration remains Phase III
work. Transport primitives alone do not constitute a
complete distributed market data service.

## 8. maxwell-recovery

### Responsibility

Coordinates restoration of synchronized market state.

### Capabilities

- Upstream sequence coordination.
- Missing-range identification.
- Bounded event buffering.
- Retransmission recovery.
- Snapshot recovery coordination.
- Recovery lifecycle management.

### Invariants

- Recovered events must preserve authoritative ordering.
- Duplicate events must not be applied twice.
- Failed application must not advance recovery progress.
- Synchronization must only be restored after satisfying
  the recovery contract.

### Ownership

Recovery state, upstream sequence cursor, and recovery
buffers.

### Integration Status

Correlated remote recovery requests and complete upstream
snapshot installation require further application
integration.

## 9. maxwell-publisher

### Responsibility

Distributes market data publications to subscribers.

### Capabilities

- Subscription registration.
- Instrument and event filtering.
- Bounded subscriber queues.
- Publication sequence tracking.
- Subscriber activation.
- Backpressure policies.
- Subscriber invalidation.

### Invariants

- Accepted publications preserve their defined ordering.
- Rejected atomic publications must not partially fan out.
- Invalidated subscribers require resynchronization.
- Failed sink delivery must retain pending data.
- Publication sequences remain independent of upstream
  and connection sequences.

### Ownership

Subscriber definitions, publication queues, and
publication sequence state.

## 10. maxwell-gateway

### Responsibility

Coordinates downstream sessions and subscriber lifecycle.

### Capabilities

- Session registration.
- Subscription coordination.
- Synchronization state management.
- Connection sequence tracking.
- Downstream delivery coordination.
- Session cleanup.

### Invariants

- Session identities must remain unambiguous.
- Incremental delivery must respect synchronization state.
- Connection sequences must remain independent of
  publication and upstream sequences.
- Invalidated sessions must not resume normal delivery
  without satisfying their recovery contract.

### Ownership

Downstream session state.

## 11. maxwell-client

### Responsibility

Provides consumer-side market data processing.

### Capabilities

- Downstream message consumption.
- Client-side sequence validation.
- Snapshot and incremental coordination.
- Local market state reconstruction.
- Synchronization tracking.

### Invariants

- Invalid or missing data must affect synchronization
  status appropriately.
- Initialization must establish a valid baseline.
- Subsequent increments must respect the baseline
  watermark.
- Unsynchronized client state must not be advertised
  as authoritative.

### Ownership

Consumer-side market state and synchronization state.

## 12. maxwell-metrics

### Responsibility

Provides operational instrumentation primitives.

### Capabilities

- Counters.
- Atomic counters.
- Gauges.
- Fixed-capacity latency histograms.
- Metric registration.
- Metric snapshots.
- Prometheus-compatible text representation.

### Invariants

- Counter overflow must follow documented semantics.
- Histogram bounds must remain consistent.
- Histogram aggregation requires compatible configurations.
- Instrumentation must not mutate financial market state.

### Ownership

Metric values and registry state.

Production monitoring endpoints and cloud exporters
remain separate integration concerns.

## 12A. maxwell-planck

### Responsibility

Translates the Planck market data feed into canonical
Maxwell events.

It is the only package that knows both vocabularies.

### Capabilities

- Whole-datagram translation into event envelopes.
- Single-message translation.
- Stream identity checking.
- Sequence and exchange timestamp propagation.
- A summary of the sequence numbers each datagram covered.
- Heartbeat recognition.

### Invariants

- Translation is all-or-nothing for each datagram.
- A rejected datagram leaves the output buffer unchanged.
- Translation is stateless and repeatable.
- No allocation occurs when the caller supplies a buffer
  of MAX_EVENTS_PER_DATAGRAM events.
- Maxwell discriminants are never derived from wire values
  by casting.

### Ownership

None. The adapter holds a feed identity and no mutable state.

Sequence continuity, loss detection and retransmission
belong to the recovery coordinator.

### Dependencies

maxwell-core, and planck-wire from the Planck repository.

planck-wire is the Rust implementation of the Planck wire
protocol. It is maintained beside the C++ headers it mirrors
and is verified against bytes the C++ code produces. It has
no dependencies of its own.

Cargo.lock pins the Planck commit. To adopt a newer one:

```bash
cargo update -p planck-wire
```

### Current Boundaries

The adapter translates bytes it is given. It opens no socket.

Receiving the live Planck feed, requesting retransmission
in Planck's format, and choosing a session identifier when
a venue restarts remain future work.

## 12B. maxwell-coinbase

Book::new(feed, product) binds an offline book. Book::public and
Watch::for_product use a dedicated public connection per product.
The legacy BtcUsd and Watch::new constructors stay BTC-only. Use a
fresh FeedId per subscription. Frames and quotes identify the product.
Both acknowledgements and every event must match the selected pair.

In offline mode pass complete l2_data messages
to ingest. Route control traffic separately. The first message must be
a snapshot. Each following message advances the sequence once, even
when it updates multiple levels. Quantities use hundred-millionths of the base asset.
Book and Watch prices now use hundred-millionths of a USD. For example,
1.23 USD is 123000000. Migrate any raw-price consumers that assumed cents.
The default Frame is Frame<8>. BtcUsd retains Frame<2> and cent prices
for v1 including the original integer range and depth checksum. Keep the
scale with extracted Price values, since the core integer has no unit tag.

Product::increments pins price tick, base step and quote increment separately.
All three spot products currently use 1000000, 1 and 1000000 respectively
in units of 10^-8. Reject nonpositive prices, off-grid levels, overflow and
excess nonzero precision. Redundant trailing zeroes are accepted.
Zero quantity removes a level. Any failure retires the book and requires a new
session and snapshot. One side may be empty.

Decoder limits are 16 MiB per message, 200,000 changes per message and
100,000 levels per side. The sparse book allocates. It never synthesizes
orders for the L3 server. Downstream distribution to Dirac remains open.
The coinbase module in maxwell-replay handles offline and public BTC-USD journals.

Run cargo test --locked -p maxwell-coinbase to exercise synthetic data.

### Offline journal v1

The .mxl2 format stores one BTC-USD session. The 28-byte header holds
MXCBL2, version byte 1, offline byte 0, stream u32, session u64 and
recording ID u64. Integers are little endian. Each record has a u32
length, u64 receive time in ns, the original JSON bytes and a cumulative
CRC32C. Checksums cover the header and records, excluding stored CRCs.
Each JSON message carries its own sequence and exchange time.

A zero length starts the mandatory seal. It holds the u64 frame count,
u64 last sequence and a final CRC32C. Extend the running checksum with
the first 20 seal bytes and the reconstructed bids then asks, best first.
Each side contributes its u64 count followed by i64 cents and u64
satoshis per level. The depth bytes enter the checksum only.

Record a finite offline input to a new file. Success flushes and syncs
the file. Directory durability and crash recovery of unfinished files
are outside this format. Replay requires the expected header, a valid
seal and exact EOF. Native .mxj commands remain unchanged.

## 12C. maxwell-coinbase-feed

Use cargo run --locked -p maxwell-coinbase-feed -- capture ID FILE
with a fresh decimal u64 ID and a new path. Replace capture with replay
for offline verification. ID identifies both recording and session on
stream 8. Output includes every resting level in cents and satoshis.

One public Advanced Trade level2 BTC-USD subscription, no keys or orders.
The public v1 profile sets header byte at offset 7 to 1. It requires
64 contiguous messages from sequence zero, including one subscriptions
acknowledgement, one snapshot before all updates and 62 updates. The
acknowledgement advances the cursor without mutating depth. Receive time
is sampled in userspace after each complete WebSocket message.
A profile byte identifies the format and does not authenticate origin.

The journal limit is 32 MiB including the seal. Socket I/O timeout is
8 seconds and messages arriving after 30 seconds are rejected. Use an
external deadline for DNS and connection setup. Optional WSS_PROXY
supports an HTTP CONNECT proxy at http://host:port without credentials.
On failure retain the file for diagnosis and retry with a fresh ID and path.
Capture and replay retain the original single-subscription v1 format.

For watch and drill, append BTC-USD (default), ETH-USD or SOL-USD
after SECONDS. The monitor uses stream 9, 10 or 11 respectively.
Run cargo run --release --locked -p maxwell-coinbase-feed -- watch 101 20 ETH-USD
Watch and drill track one pair per process. HEALTHY reports bid_e8, ask_e8 and price_dp=8.
Legacy bid_cents and ask_cents appear only if both conversions are exact. V1 capture
and replay have no product field and retain the BTC-only command syntax.

Pass the public Coinbase product JSON on stdin to check-product PRODUCT
to check the exact USD spot identity, price, quote and base increments.
The batch checks these before live sampling. The monitor itself uses
pinned units and does not fetch REST metadata or assess trade eligibility.

Use cargo run --locked -p maxwell-coinbase-feed -- watch ID SECONDS
for a separate read-only monitor. Use a fresh starting ID and 4 to 1800
seconds per watch attempt. Drill accepts 4 to 300 seconds. The drill command closes the first healthy socket
and requires another session. Allow an external process deadline for
connection setup. Three attempts use consecutive IDs on the selected stream,
with 250 and 500 ms pauses. Each starts from empty depth and sequence 0.

The monitor requests level2 then heartbeats. Both acknowledgements,
heartbeats and book messages advance one cursor. The heartbeat counter
must also be contiguous. Quotes require a snapshot, an update, both
acknowledgements, a heartbeat and both sides. Three seconds of silence
on either channel retires the session. The signed difference between
local receive time and exchange time includes clock error and queuing.
A magnitude of three seconds also fails closed. Keep clocks synchronized.
Monotonic time drives expiry. Heartbeats never refresh depth.

Monitor output is diagnostic only. It does not write journals, publish
downstream or send orders. Discard prior quotes on retirement.

### Normalized Coinbase spot publication

Run the release maxwell-coinbase-feed binary with
**publish-group ID SECONDS FILE [drill]**. This uses the group v2 limits
below and creates a new journal on success. **replay-events ID FILE**
validates an entire v2 file before emitting the same lines offline.
Treat replay as historical. Keep replay separate from live inputs.

Each stdout line begins with SPOT1 and space-separated key=value fields.
Parse integers exactly. n starts at 1 per run in journal append order.
Scope sequence to product, stream and session. frame identifies the
accepted source message. receive_ns and exchange_ns are Unix nanoseconds
for that frame. Each accepted frame yields one event. A heartbeat
can enable a quote but does not reset book_age_ns. Price and base
quantity use the explicit price_dp and size_dp scales (both 8).
Quotes carry bid_e8, ask_e8, bid_size_e8 and ask_size_e8.
A quote expires ttl_ns after source receipt. Account for delivery delay,
clock uncertainty and local monotonic expiry. Never restart the full
lifetime on receipt downstream.

Clear the matching quote on state=invalid. Unavailable covers warm-up
and missing sides. End replaces the terminal frame quote, including
the old ETH session in a drill. On a worker error with an open quote
Fault reuses the last accepted frame metadata and advances n only.
A new session starts empty. Clear all on a gap in n, malformed input,
EOF or writer failure. Independent streams have no common exchange clock.

The live Maxwell publisher has one 256-entry subscriber. A full queue
rejects the publication and fails capture. The writer drains outside the
recording lock. A blocked pipe can delay shutdown, so supervise the CLI.
Live output can precede a failed capture. Only a successful exit
confirms the complete recording. No order submission is involved.

### Group journal v2

Run the release maxwell-coinbase-feed binary with
**capture-group ID SECONDS FILE [drill]** for 8 to 60 seconds.
Use **replay-group ID FILE** offline. Both print BOOK and all bid and
ask levels in E8 units for each session in header order. The times and
sequence refer to the last accepted frame, which can be a heartbeat.
These are independent closing books. They do not represent simultaneous quotes.

The recorder buffers at most 8192 messages and 64 MiB of encoded data.
A worker fault aborts capture. Only a planned ETH restart is supported.
After a healthy run, replay must match every live level before exclusive
file creation and sync. A crash can lose the run or leave a partial file.
Replay rejects incomplete files. CRC32C detects accidental corruption.

All integers are little endian. MXCBL2, byte 2, session count (3 or 4)
and u64 ID precede 45-byte rows for BTC, ETH, SOL and optional new ETH.
Rows hold seven product bytes, u32 stream, u64 session (ID plus 0, 3, 6
or 4), two decimal-count bytes and u64 tick, base and quote steps.
In append order each record has a zero-based row byte, terminal byte
(0 or 1), u32 length, u64 session elapsed ns, u64 receive Unix ns and
unchanged JSON including sequence and exchange time. A terminal frame
closes its row. The new ETH row starts only after the old one closes.
Three u32 fields finish the file with count, closing depth CRC32C and
CRC32C of all preceding bytes. The depth checksum covers each product,
session, sequence, receive and exchange times, then descending bids and
ascending asks with counts and price/quantity pairs, all numbers 64-bit.

### Concurrent spot health

Run cargo run --release --locked -p maxwell-coinbase-feed -- group 100 20 drill
for a planned ETH disconnect. Omit drill for normal monitoring. Allow 8 to
1800 seconds including connection setup. Reserve nine fresh session IDs
starting at the supplied ID. BTC uses offsets 0 to 2, ETH 3 to 5 and SOL
6 to 8 on streams 9, 10 and 11. Each worker owns its socket, Watch and
statistics. Each attempt starts with empty depth. Failures withdraw the
quote before retrying. At most three attempts run per product.

GROUP samples the latest tops every 200 ms. Each product has either a dash
or session:sequence:updates:bid_e8:ask_e8. A short mutex protects three
fixed slots. Intermediate tops are overwritten. No queue or lock spans
network reads, decoding or output. A missing side or expired depth or
heartbeat makes that product unavailable. Ready requires all three fresh
at sample time. This is a diagnostic view across independent exchange
times. It supplies neither synchronized trading signals nor a replay log.

After one second of ready samples the drill retires ETH and waits 1.5 s
before reconnecting. The retired field gives its old session or zero
before the cut. Success requires a final second of ready samples, a new
ETH session after any planned cut and clean worker exits. GROUP_END
invalidates all quotes. Workers finish cooperatively on the next frame.
Use an external timeout for DNS, blocking socket setup and shutdown.

### Feed statistics

Run `cargo run --release --locked -p maxwell-coinbase-feed -- watch ID 60`
with a fresh numeric ID. Keep stdout for quotes and stderr for telemetry.
SESSION and DIST describe one attempt. RUN counts retries across attempts.
A planned disconnect counts as a reconnect when the next attempt starts.
Elapsed time runs from the end of subscription sends to session exit.
It excludes connection setup and backoff. Rates count validated text messages, update
envelopes and incremental price-level changes per second.

Fixed histograms record nanoseconds without allocating per observation.
Ingestion covers `Watch::observe` after a full text read, excluding metrics
and output. The legacy `peak_ingest_us` still combines message types.
Use `snapshot_ns` and `update_ns` for separate costs. Min and max are
exact. Percentiles use nearest-rank bucket upper bounds,
capped at the observed maximum. Timing buckets have 32 subdivisions per
doubling starting at 32 ns. Signed receive-minus-exchange offsets use
1 ms buckets over +/-3 seconds. Overflow falls back to the observed
maximum. Empty distributions report only n=0. Inspect the count before
interpreting tail estimates.

`jitter_ns` measures absolute deviation from a one-second heartbeat interval.
Compare `update_offset_ns` with `beat_offset_ns` for channel differences.
Local clock drift compares wall and monotonic elapsed time from the
first text frame. A 10 ms peak discrepancy or backward wall step flags
the session. Clock diagnostics include rejected text frames. They
cannot identify a constant clock error or isolate network transit.
No quote or freshness decisions depend on these statistics.

## 13. maxwell-server

### Responsibility

Integrates the foundational crates into a coherent
market data processing application.

### Capabilities

- Configuration and lifecycle management.
- Instrument registration.
- Empty-market initialization.
- Upstream event ingestion.
- Recovery coordination.
- Market mutation.
- Publication generation.
- Subscriber coordination.
- Pending publication handling.
- Operational status reporting.

### Invariants

- The server owns its integrated mutable processing state.
- The recovery manager owns the upstream sequence cursor.
- An accepted event must not be applied twice.
- Publication backpressure must not cause repeated
  market mutation.
- Unsynchronized state must not be advertised as valid.
- Snapshot activation must preserve watermark consistency.

### Ownership

Integrated market processing state and lifecycle.

### Current Boundaries

The initial application supports in-process integration.

Production socket orchestration, remote recovery
correlation, and complete upstream snapshot installation
remain future work.

## 14. maxwell-simulator

### Responsibility

Generates deterministic synthetic market workloads.

### Capabilities

- Independent authoritative synthetic market.
- Seeded random event generation.
- Configurable event distributions.
- Multiple instruments.
- Delivery fault injection.
- Bounded delivery queues.
- Retained event history.
- Snapshot generation.
- Virtual, unbounded, and real-time pacing.
- Operational workload statistics.

### Scenarios

| Scenario | Purpose |
|----------|---------|
| clean | Baseline ordered workload |
| smoke | Small correctness workload |
| high-throughput | Large unpaced workload |
| packet-loss | Missing event recovery |
| duplicates | Duplicate event handling |
| out-of-order | Reordering and sequencing |
| mixed-faults | Combined delivery faults |
| recovery-stress | Frequent recovery conditions |
| order-churn | Frequent insertion and removal |
| capacity-stress | Resource capacity testing |

### Invariants

- The authoritative market remains independent of the
  server's reconstructed market.
- Market and fault randomness remain independent.
- Identical seeds and configurations produce reproducible
  logical workloads.
- Delivery faults must not corrupt the authoritative market.
- Blocked delivery must retain the pending event.
- Generated and delivered events must be accounted for.

### Ownership

Synthetic market state, random generator state, retained
history, delivery queues, and simulation statistics.

## 15. maxwell-replay

### Responsibility

Provides historical market event persistence, validation,
and playback.

### Principal Components

| Component | Responsibility |
|-----------|----------------|
| config | Journal and replay configuration |
| error | Persistence and playback errors |
| format | Binary journal representation |
| record | Journal records and stream validation |
| writer | Buffered append-only recording |
| reader | Sequential validation and decoding |
| index | Sparse sequence and timestamp indexing |
| clock | Playback timing |
| filter | Record selection |
| replay | Playback orchestration |
| recorder | Recording lifecycle |
| coinbase | BTC v1 and grouped spot v2 recording and full-depth replay |
| stats | Recording and replay statistics |

### Capabilities

- Versioned binary journal headers.
- CRC32C record integrity checks.
- Authoritative and raw-capture journals.
- Configurable buffering and durability.
- Strict and incomplete-tail reading policies.
- Sparse indexing.
- Sequence and timestamp seeking.
- Instrument, event, sequence, and timestamp filtering.
- Virtual, unbounded, real-time, and scaled playback.
- Explicit replay sink backpressure.

### Invariants

- Original upstream event identity must be preserved.
- Authoritative records must remain contiguous.
- Recording timestamps must not regress.
- Raw capture preserves arrival order.
- Corruption must not be silently accepted.
- Backpressured records remain pending until accepted.
- Filtered or seeked replay is not automatically
  authoritative.
- Failed writer operations may poison the recording session.

### Ownership

Journal file handles, encoding buffers, reader state,
sparse indexes, playback clocks, and pending records.

### Current Boundaries

- One feed identity per journal.
- No reopening an existing journal for append.
- In-memory sparse indexing.
- No production journal rotation or remote storage.
- No transactional coupling between market mutation
  and persistence.
- No durable checkpoint or snapshot catalog.

## 16. maxwell-cli

### Responsibility

Provides the unified Maxwell operational command line.

The package produces an executable named maxwell.

### Commands

| Command | Responsibility |
|---------|----------------|
| help | Display command usage |
| version | Display application version |
| scenarios | List predefined workloads |
| simulate | Execute a local simulation |
| record | Record simulated market events |
| inspect | Inspect journal metadata |
| validate | Validate journal contents |
| replay | Replay historical events |
| benchmark | Measure simulator throughput |

### Principal Components

| Component | Responsibility |
|-----------|----------------|
| args | Strict command-line parsing |
| config | Command-specific configuration |
| error | Unified operational errors |
| output | Human-readable reporting |
| commands | Command dispatch and orchestration |

### Invariants

- Domain logic remains in the underlying libraries.
- Invalid arguments are rejected explicitly.
- Existing journal files must not be overwritten.
- Authoritative replay restrictions must be enforced.
- Benchmark results must identify their measurement scope.
- Operational failures must return nonzero exit codes.

### Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | Operational failure |
| 2 | Invalid command or usage |

### Current Boundaries

The initial CLI is local and human-readable.

Remote administration, structured JSON reporting, and
distributed operational commands remain future extensions.

## 17. Component Ownership Matrix

| State | Primary Owner |
|-------|---------------|
| Upstream sequence cursor | Recovery manager |
| Resting market orders | Book |
| Publication sequence | Publisher |
| Subscriber queues | Publisher |
| Connection sequence | Gateway session |
| Consumer market state | Client |
| Integrated lifecycle | Server |
| Synthetic authoritative market | Simulator |
| Random generator state | Simulator |
| Journal writer state | Replay writer |
| Historical read position | Replay reader |
| Pending replay record | Replay engine |
| Command configuration | CLI |
| Planck feed translation | Planck adapter, stateless |

Mutable state should not have multiple independent owners.

## 18. Change Impact Matrix

| Changed Component | Review Related Components |
|-------------------|---------------------------|
| Core | All domain consumers, Planck adapter |
| Protocol | Transport, server, replay, Planck adapter |
| Sequencer | Recovery, server, client |
| Book | Server, recovery, reconstruction tests |
| Transport | Server, gateway, client |
| Recovery | Server, simulator, client |
| Publisher | Server, gateway, client |
| Gateway | Server, publisher, client |
| Client | Gateway, protocol |
| Metrics | Server, simulator, operational reporting |
| Planck adapter | Server upstream runtime, Planck wire protocol |
| Server | Simulator integration, replay reconstruction |
| Simulator | Server integration, recording, benchmarks |
| Replay | CLI, reconstruction tests |
| CLI | Simulator and replay interfaces |

## 19. Adding or Modifying a Component

A component change should identify:

- Its responsibility.
- Its public interface.
- Its mutable state owner.
- Its resource limits.
- Its failure semantics.
- Its sequence requirements.
- Its synchronization requirements.
- Its integration dependencies.
- Its validation strategy.

Avoid introducing application orchestration into foundational
domain crates.

## 20. Validation

Generate the public API documentation:

    cargo doc --workspace --no-deps

Inspect workspace dependencies:

    cargo tree --workspace

Validate an individual package:

    cargo test -p maxwell-replay

Validate the complete workspace:

    cargo test --workspace
    cargo clippy --workspace --all-targets -- -D warnings

## 21. Related Documentation

- [Architecture](architecture.md)
- [Concurrency](concurrency.md)
- [Protocol](protocol.md)
- [Design Decisions](decisions.md)
- [Testing](testing.md)
