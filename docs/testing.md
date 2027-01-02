# Maxwell Testing

## 1. Purpose

This document defines Maxwell's correctness validation,
integration testing, deterministic reconstruction,
resource exhaustion testing, and future automated
validation strategy.

Correctness takes priority over performance optimization.

## 2. Testing Layers

```mermaid
flowchart TD
    UNIT["Unit Tests"]
    COMPONENT["Component Tests"]
    INTEGRATION["Application Integration Tests"]
    RECON["Historical Reconstruction Tests"]
    SYSTEM["Distributed System Tests"]
    SOAK["Performance and Soak Tests"]

    UNIT --> COMPONENT
    COMPONENT --> INTEGRATION
    INTEGRATION --> RECON
    RECON --> SYSTEM
    SYSTEM --> SOAK
```

The foundational and local application layers have initial
test implementations.

Distributed system testing remains a Phase III objective.

## 3. Test Organization

Rust unit tests are generally located alongside their
implementation modules.

Integration tests are located in package-level tests
directories.

Important application test locations include:

    apps/maxwell-server/tests/
    apps/maxwell-simulator/tests/
    apps/maxwell-replay/tests/
    apps/maxwell-cli/tests/

Planck interoperability tests include the following

    crates/maxwell-planck/src/        translation, on bytes
    apps/maxwell-server/tests/planck*.rs  bytes to book and recovery
    scripts/planck_restart.py             managed venue restarts

Replay test categories include:

    journal.rs
    playback.rs
    integration.rs
    reconstruction.rs

The reconstruction suite connects the simulator, recorder,
replay engine, and independent server instances.

## 4. Validation Commands

Complete workspace validation:

```bash
cargo fmt --all -- --check
cargo check --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

Release-mode validation:

```bash
cargo test --workspace --release
```

Generate API documentation:

```bash
cargo doc --workspace --no-deps
```

Run an individual package:

```bash
cargo test -p maxwell-replay
```

Run a dedicated integration suite:

```bash
cargo test -p maxwell-replay --test reconstruction
```

Run the Planck interoperability tests:

```bash
cargo test -p maxwell-planck
cargo test -p maxwell-server --test planck
```

Display test output:

```bash
cargo test -p maxwell-cli -- --nocapture
```

## 5. Component Validation Matrix

| Component | Primary Validation |
|-----------|--------------------|
| Core | Financial arithmetic and domain constraints |
| Protocol | Encoding, decoding, malformed messages |
| Sequencer | Ordering, duplicates, missing ranges |
| Book | Market mutation and consistency |
| Transport | Framing, buffering, resource limits |
| Recovery | Recovery transitions and ordered application |
| Publisher | Filtering, ordering, backpressure |
| Gateway | Session and synchronization lifecycle |
| Client | Consumer-side reconstruction |
| Metrics | Counter, gauge, and histogram correctness |
| Planck adapter | Field mapping, all-or-nothing datagrams, rejection |
| Server | Integrated processing and lifecycle |
| Simulator | Determinism, fault injection, accounting |
| Replay | Persistence, integrity, timing, backpressure |
| CLI | Parsing, orchestration, exit codes |

This matrix defines validation responsibilities rather
than asserting exhaustive coverage of every possible case.

## 6. Financial Domain Testing

Verify:

- Minimum and maximum supported values.
- Invalid price and quantity handling.
- Fixed-point arithmetic.
- Overflow detection.
- Identifier constraints.
- Instrument price-band constraints.
- Tick-size alignment.
- Sequence arithmetic.

Boundary cases should be tested explicitly.

## 7. Protocol Testing

Verify:

- Header encoding and decoding.
- Supported protocol versions.
- Message-kind handling.
- Payload lengths.
- Round-trip event equality.
- Truncated messages.
- Unsupported message types.
- Invalid domain values.
- Unexpected trailing bytes.
- Insufficient encoding buffers.

Cross-language binary golden vectors are required before
claiming live Planck interoperability.

Those vectors exist. They are the fixture files in the
Planck repository under tests/fixtures/wire/, checked by
Planck's C++ suite and by the planck-wire crate's tests.
Maxwell also checks six copies from Planck 5472b00 under
tests/fixtures/planck/v5. Run cargo test --locked -p maxwell-planck
-p maxwell-server for byte, loopback and identity checks.

Maxwell's own Planck tests verify:

- Each Planck message maps to the expected Maxwell event.
- Sequence numbers, feed identity, instrument and exchange
  timestamp are carried into every envelope.
- A heartbeat yields no events and reports stream progress.
- A datagram for another stream is rejected.
- Sequence number zero is rejected.
- Malformed bytes are rejected.
- A rejected datagram leaves the output buffer unchanged.
- The largest datagram fits the documented buffer capacity.
- Planck datagrams rebuild a server book, including an
  order removed by a full execution with no deletion.

Run python3 -I -B scripts/planck_restart.py MAXWELL_SERVER PLANCKD with
the two binary paths. The loopback drill uses a temporary managed
journal and no orders. One Maxwell process observes generations 1, 2,
4 and 7, with a new TCP snapshot on each transition. The planck_runtime
restart tests cover nonempty books, live traffic and replay.
Run python3 -I -B scripts/planck_floor.py MAXWELL_SERVER PLANCKD to
kill the subscriber, resume it, then resume after a venue restart.
Both drills use disposable loopback state.

Run the populated book drill with the two matching Planck binaries
from the pinned revision and a new output directory.

    python3 -I -B scripts/planck_books.py MAXWELL_SERVER PLANCKD PLANCK_CLIENT OUT

The drill starts a disposable managed venue on loopback, one shard
and two symbols. Synthetic clients stay connected until venue shutdown.
Disconnecting earlier would cancel their orders. During each comparison
order flow is paused. Planck exports its authoritative order store and
Maxwell exports its consistent, synchronized books. OUT retains six CSVs.

- Compare seven resting orders at six price levels after ten live events
  with both the venue and a subscriber restarted on the same floor.
  The restarted process must reach sequence 11 with zero live events.
- Keep Maxwell running over a venue restart. The venue replays ten events
  and cancels seven orders. Require an empty export at next sequence 18.
- Enter four fresh orders while Maxwell is offline. Resume by snapshot,
  sweep two bids, cancel and add. Compare all three remaining orders at
  next sequence 26 with the second venue export.

Check IDs, instrument, side, ticks, remaining quantity and aggregate
quantity per price level. The exports do not encode queue position.
This drill covers quiescent comparisons on loopback. Distributed ownership
and the coordinated paper rehearsal remain open.

### Active Planck recovery

    python3 -I -B scripts/planck_load.py MAXWELL_SERVER PLANCKD PLANCK_CLIENT OUT

Use the pinned binaries and a new output directory on Linux. Two synthetic
clients rotate 64 resting orders across two symbols. Each of 2,048 rounds
also executes a fresh order fully or partially. The driver allows at least
7.5 ms per round. The reported rate includes durable writes, client round
trips, Python and pacing. Server capacity needs a separate benchmark.

A loopback relay drops two single-order adds. Both orders must survive
in the final book. The relay checks packet sequence and venue identity.

- At sequence 2,369 the relay withholds three retransmission requests.
  Require an unsynchronized sample as later events arrive, a second TCP
  snapshot after startup and a return to live service before the next gap.
- At sequence 6,978 forward the request to Planck and compare each UDP
  response byte for byte with the omitted datagram. Require synchronized
  progress again before the last event.

Require 9,282 original events and next sequence 9,283. A snapshot covers
the first omission, so the UDP event count with one reply is 9,281.
Check venue counters and both shutdown exports against expected orders
and aggregate depth. OUT contains server and venue logs and both CSVs.
Comparisons cover the drained books. Queue priority, publication of every
update to downstream subscribers and distributed ownership remain outside
this drill.

## 8. Sequencing Tests

Representative input:

    Expected sequence: 100
    Received sequence: 100
    Result: Accept

    Expected sequence: 101
    Received sequence: 100
    Result: Duplicate

    Expected sequence: 101
    Received sequence: 104
    Result: Missing range 101 through 103

Verify that rejected or duplicate events do not
incorrectly advance the sequence cursor.

Sequence arithmetic must handle boundary conditions
without silent overflow.

## 9. Order Book Testing

Verify:

- Order addition.
- Duplicate order rejection.
- Order modification.
- Partial cancellation.
- Full cancellation or deletion.
- Partial execution.
- Full execution.
- Price-level aggregation.
- Order count reconciliation.
- Invalid price rejection.
- Capacity enforcement.
- Failed mutation consistency.

Canonical comparisons should include order identity,
side, price, quantity, and instrument scope.

FIFO priority requires additional explicit verification
beyond comparing resting order sets.

## 10. Recovery Testing

Verify:

- Missing sequence detection.
- Recovery range construction.
- Buffered event ordering.
- Duplicate recovered event handling.
- Recovery buffer exhaustion.
- Invalid recovery responses.
- Failed application behavior.
- Synchronization restoration.

Representative recovery scenario:

    Expected sequence: 100
    Received sequence: 103
    Missing sequences: 100, 101, 102

Recovered events must be applied in authoritative order.

The buffered event at sequence 103 becomes eligible only
after the required preceding events have been resolved.

Remote recovery correlation and snapshot installation
require additional integration tests.

## 11. Publisher Testing

Verify:

- Wildcard and selected subscriptions.
- Instrument filtering.
- Event filtering.
- FIFO subscriber delivery.
- Publication sequence behavior.
- Pending subscriber activation.
- Invalid watermark rejection.
- Queue capacity.
- Subscriber invalidation.
- Successful delivery retry.

Under an atomic rejection policy, a rejected publication
must not partially fan out.

Under a resynchronization policy, an overloaded subscriber
must not continue ordinary incremental delivery after
invalidation.

## 12. Gateway and Client Testing

Verify:

- Session establishment.
- Subscription acceptance and rejection.
- Synchronization transitions.
- Snapshot activation.
- Incremental delivery.
- Connection sequence validation.
- Session invalidation.
- Resource cleanup.

Future network integration must additionally test:

- Partial writes.
- Partial reads.
- Disconnects.
- Reconnection.
- Remote snapshot exchange.
- Slow network consumers.

## 13. Server Integration Testing

The server integrates sequencing, recovery, market mutation,
publication, and downstream coordination.

Important cases include:

- Clean event ingestion.
- Duplicate event handling.
- Missing sequence recovery.
- Instrument registration.
- Server lifecycle transitions.
- Pending publication handling.
- Subscriber invalidation.
- Consistent synchronization status.

A critical regression case is publication backpressure
after successful market mutation.

The test must verify that retrying publication does not
apply the original event a second time.

## 14. Simulator Testing

The simulator maintains an independent authoritative
synthetic market.

Verify:

- Reproducible seeded generation.
- Independent market and fault randomness.
- Valid generated financial values.
- Market consistency.
- Event distribution.
- Event loss.
- Event duplication.
- Event reordering.
- Bounded delivery.
- Retained history.
- Snapshot generation.
- Backpressure.
- Event accounting.

The simulator's authoritative market should be compared
against the server's reconstructed state.

A simulator must not use the system under test as its
only source of expected results.

## 15. Journal Testing

Verify:

- Empty journal handling.
- Header round-trip.
- Record round-trip.
- Authoritative sequence continuity.
- Timestamp ordering.
- Feed identity.
- Raw capture ordering.
- Duplicate raw records.
- Checksum corruption.
- Truncated headers.
- Truncated records.
- Strict reading.
- Incomplete-tail reading.
- Existing-file protection.
- Reader rewind.

A journal validation failure must not be silently
converted into successful playback.

## 16. Playback Testing

Verify:

- Unbounded playback.
- Virtual playback.
- Scaled timing calculations.
- Record filtering.
- Inclusive filter boundaries.
- Sequence seeking.
- Timestamp seeking.
- Sparse index behavior.
- Pending record retention.
- Backpressure budget behavior.
- Replay rewind.
- Accepted-record statistics.

A sink reporting backpressure must not cause the engine
to discard or count the pending record as delivered.

Timing-sensitive tests should prefer controlled clocks
or deterministic calculations over arbitrary sleeps.

## 17. Historical Reconstruction

Historical reconstruction is a principal Phase II
integration requirement.

```mermaid
flowchart TD
    SIM["Independent Simulator"]
    LIVE["Original Server"]
    REC["Recorder"]
    FILE["Journal"]
    REPLAY["Replay Engine"]
    FRESH["Fresh Server"]
    COMPARE["Compare Canonical State"]

    SIM --> LIVE
    SIM --> REC --> FILE --> REPLAY --> FRESH

    SIM --> COMPARE
    LIVE --> COMPARE
    FRESH --> COMPARE
```

The reconstruction procedure is:

1. Construct a deterministic simulator.
2. Register equivalent instruments in the original server.
3. Deliver clean authoritative events to the server.
4. Record those events in an authoritative journal.
5. Construct a fresh server with the same initial state.
6. Replay the complete journal into the fresh server.
7. Compare both server states with the simulator market.

The comparison should include:

- Instrument definitions.
- Upstream sequence cursor.
- Per-instrument sequence state.
- Resting order identifiers.
- Order sides.
- Order prices.
- Resting quantities.
- Order counts.
- Book consistency.
- Publication watermark where applicable.

Additional explicit price-level, best-bid/offer, and FIFO
priority comparisons should be maintained as coverage
improvements.

### 17.1 Batch-Size Independence

Reconstruct the same journal using multiple processing
batch sizes.

Representative sizes:

    1
    7
    64
    256
    4096

The final logical state must remain equivalent.

### 17.2 Repeated Reconstruction

Replay the same journal into multiple independent
server instances.

Every execution should converge to equivalent canonical
market state.

### 17.3 Sequence Continuity

Verify that the recorded stream preserves contiguous
upstream sequence ordering and nondecreasing recording
timestamps.

### 17.4 Validation Command

```bash
cargo test -p maxwell-replay --test reconstruction
```

Successful compilation and execution of this suite are
required before claiming the corresponding end-to-end
reconstruction guarantees have been validated.

## 18. CLI Testing

Verify:

- Help and version commands.
- Scenario listing.
- Valid argument parsing.
- Unknown command rejection.
- Unknown option rejection.
- Duplicate option rejection.
- Missing option values.
- Invalid numeric values.
- Conflicting durability options.
- Invalid playback speed.
- Conflicting seek options.
- Authoritative replay restrictions.
- Simulation completion.
- Journal creation.
- Journal inspection.
- Full journal validation.
- Historical replay.
- Raw capture.
- Existing-file protection.
- Benchmark reporting.

Executable tests should verify process exit codes:

| Code | Expected Meaning |
|------|------------------|
| 0 | Success |
| 1 | Operational failure |
| 2 | Usage failure |

## 19. Deterministic Testing

Identical logical inputs and initial state should produce
equivalent logical results.

Record:

- Random seed.
- Scenario.
- Instrument configuration.
- Feed identity.
- Input sequence.
- Initial market state.
- Final market state.
- Relevant error outcomes.

Canonical comparisons must not depend on:

- Pointer addresses.
- Hash table iteration order.
- Wall-clock execution time.
- Uninitialized padding.
- Nondeterministic diagnostic ordering.

Journal creation timestamps may differ between otherwise
equivalent deterministic recordings.

## 20. Concurrency Testing

Future concurrent components should verify:

- No lost updates.
- No duplicate ownership transfer.
- Queue ordering.
- Queue capacity.
- Correct atomic behavior.
- Snapshot consistency.
- Shutdown completion.

Avoid relying exclusively on arbitrary sleeps.

Prefer explicit synchronization, controlled clocks,
barriers, channels, and thread joins.

Repeated successful stress tests are not a formal proof
of concurrency correctness.

Potential future tools include Loom, Miri, and supported
sanitizers.

## 21. Resource Exhaustion Testing

Bounded components should be tested at:

- Invalid zero capacity where applicable.
- Capacity minus one.
- Exact capacity.
- Capacity plus one.
- Repeated fill and drain cycles.
- Repeated reset cycles.

Verify that exhaustion does not trigger unrestricted
fallback growth.

Logical capacity tests do not prove allocation-free
operation.

Allocation behavior requires additional instrumentation.

## 22. Failure Injection

Currently supported simulator delivery faults include:

- Missing events.
- Duplicate events.
- Reordered events.
- Combined delivery faults.

Future distributed failure injection should include:

- Malformed network frames.
- Partial network writes.
- Transport disconnects.
- Recovery timeouts.
- Invalid recovery responses.
- Snapshot corruption.
- Subscriber slowdown.
- Process termination.
- Disk exhaustion.
- Reconnect storms.

Every failure scenario should define its expected
state transition and recovery requirements.

## 23. Performance and Soak Testing

Use release builds.

Record:

- Source commit.
- Toolchain version.
- Hardware.
- Operating system.
- Scenario and seed.
- Event count.
- Resource configuration.
- Throughput.
- Latency distribution where available.
- Memory usage.
- Queue occupancy.
- Error and recovery counts.

Long-running tests should verify stable resource usage
and correct cleanup.

See [Performance](performance.md).

## 24. Proposed Continuous Integration

A future GitHub Actions workflow should validate:

- Formatting.
- Workspace compilation.
- Strict Clippy.
- Development tests.
- Release tests.
- API documentation.

Suggested workflow location:

    .github/workflows/ci.yml

Example starting point:

```yaml
name: Maxwell CI

on:
  push:
  pull_request:

permissions:
  contents: read

jobs:
  validate:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install Rust
        run: |
          rustup toolchain install stable
          rustup component add rustfmt clippy

      - name: Formatting
        run: cargo fmt --all -- --check

      - name: Check
        run: cargo check --workspace --locked

      - name: Clippy
        run: cargo clippy --workspace --all-targets --locked -- -D warnings

      - name: Tests
        run: cargo test --workspace --locked

      - name: Release tests
        run: cargo test --workspace --release --locked

      - name: Documentation
        run: cargo doc --workspace --no-deps --locked
```

This is a proposed workflow.

Review toolchain pinning, action version pinning,
permissions, and caching before adoption.

## 25. Regression Policy

Every confirmed correctness defect should receive a
regression test where practical.

The test should:

1. Reproduce the original defect.
2. Fail before the correction.
3. Pass after the correction.
4. Remain part of routine validation.

Do not remove failing tests merely to restore a green
build.

## 26. Definition of Done

- [ ] Formatting passes.
- [ ] Compilation passes.
- [ ] Strict Clippy passes.
- [ ] Relevant unit tests pass.
- [ ] Relevant integration tests pass.
- [ ] Workspace tests pass.
- [ ] Release tests pass.
- [ ] Failure cases are tested.
- [ ] Resource limits are preserved.
- [ ] Determinism requirements are preserved.
- [ ] Documentation is updated.
- [ ] Performance impact is measured where relevant.

## 27. Related Documentation

- [Architecture](architecture.md)
- [Concurrency](concurrency.md)
- [Protocol](protocol.md)
- [Performance](performance.md)
- [Roadmap](roadmap.md)

## In-memory ingestion under downstream pressure

Run the release backpressure test with MAXWELL_PRESSURE=stall/250000
and the arguments --exact sustained::sweep --nocapture after Cargo's --.
Use open or stall with 50000, 100000, 250000, 500000, 1000000, 2000000
events/s or 0 for unpaced. Each case warms up on 8256 events then
starts a fresh single-owner server for 524352 events. Synthetic decoded
adds and deletes alternate in groups of 64. The logical server clock
advances one nanosecond per event. Wall time only drives pacing and metrics.

Both subscribers use RejectPublication. In stall mode the second reader
retains 16 frames while another eight publications queue. Event 25
must wait for publication. Drain the reader and retry publication once.
Expect 21847 retries, 174784 blocked service calls and 524352 ordered
increments per reader. The final 64 orders total 6190 units.

Work measures a full driver iteration including generation, ingestion,
service, retries and checks. Schedule measures iteration finish relative
to the original due time, including accumulated lag. Both report nearest
rank p50, p95, p99 and p99.9 in ns. Throughput includes the final drain.
This measures the instrumented in-process path. It excludes sockets,
decoding and persistence. Timing has no pass threshold.

### Longer in-memory trials on Linux

Build the release backpressure test with
`cargo test --offline --locked --release -p maxwell-server --test backpressure --no-run`.
Pass its executable and a new output directory to
`python3 -I -B scripts/pressure_trials.py BINARY OUT`. Five rounds alternate
forward and reverse order over open and stalled readers, unpaced and at 2M/s.
Each process warms up on 65,600 events and measures 8,388,672 on a fresh server.
Expect 349,527 retries and 2,796,224 blocked calls per stalled trial.

All times in JSON are ns unless labeled otherwise. Ingest covers the initial
call only. Work includes both readers, instrumentation and any retry within
one iteration. Start and finish measure delay from the original due time.
A and B measure first submission through each reader's dequeue, including
the final drain. A_due and B_due start at the original due time. Unpaced
runs omit due times. Throughput includes the final drain.

Eight fixed histograms use 3.44 MiB plus a 32-slot ring for timestamps.
Nearest-rank estimates use upper bin edges capped at the exact maximum.
Resolution is 1 ns through 2047 ns, then 1024 bins per doubling.
Compare distributions within this instrumented test. Clock reads affect
throughput. Linux wait4 statistics include startup and warmup. The CPU
list is the inherited affinity mask. Guest context switches cannot explain
all WSL host delays. No timing thresholds apply. There is no network,
decoding, persistence or independent consumer thread in this measurement.

### Guest CPU affinity

Run `python3 -I -B scripts/pressure_affinity.py BINARY OUT` with the release
backpressure executable and a new directory. Each of five rounds pairs the
inherited mask, CPU 4 and CPU 20 at 1M, 2M and 3M events/s with each reader
policy. Seed 26 determines order. Each process uses the same warmup and
8,388,672 measured events as the longer trials.

MAXWELL_SCHED enables Linux test-thread affinity and schedstat samples
bracketing the timed loop and drain. Runtime and run-queue wait are in ns.
Slices count scheduling intervals. The two procfs samples include some
boundary overhead. Guest CPU placement cannot guarantee host core placement.
A zero wait counter can also mean accounting was unavailable. Process-wide
resource counts include warmup. The summary takes medians over rounds.
The paired delta is the median of within-round differences in start p99.9
relative to the inherited mask. Negative values mean lower delay.

### Threaded subscriber pressure

    MAXWELL_THREADS=1 cargo test --offline --locked --release -p maxwell-server --test backpressure -- --exact sustained::threaded::trials --nocapture

One producer, one server owner and two consumers use bounded standard
channels with one sender per channel. The owner keeps both connections.
Normal sends can block. Each gated group holds B for up to 40 frames
(16 channel, 16 connection, 8 publisher). A confirms consumption before
B resumes on a pending publication. Only publication is retried.
The final group drains on shutdown. Both readers check actual frames.

Each THREADED JSON array gives stall, events, retries, blocked B services,
wall ns through joins and four arrays of p50/p95/p99/p99.9/max ns.
Producer timestamps precede blocking input sends. Ingress ends at owner
receive. Ingest times the server call alone. A and B end at consumer
receive before validation. These unpaced, instrumented trials include
scheduling and flow control. They exclude sockets and persistence.

### Isolating open-path handoff costs on Linux

Run the release backpressure test executable through
    python3 scripts/pressure_handoff.py BINARY NEW_REPORT.json
on the ASUS guest. Each process warms up on 4,160 events on the inherited
mask. Each trial measures 131,136 events from producer release through
the last reader validation. Startup, joins and rank calculation are excluded.
Use the within-round timed control for comparisons with the other modes.

Timed uses 30-second receives on three capacity-16 channels. Input,
readers and block switch the indicated receives to blocking (block means
all three). Burst follows a timed receive with up to 15 opportunistic
reads per lane. It never waits to fill a batch. Cap4 and cap64 resize
all three channels. Plain disables per-event timing and histograms.
Relay and relay-block copy the same frame type and validate both streams
without server processing in the measured loop. Pin uses taskset on
guest CPUs 4,12,20,28 for producer, owner, A and B, respectively.

Rows contain round, mode, events, wall ns, per-thread counters in that
role order, burst hits (ingress, A, B) and latency ranks (ingress, ingest,
A, B). Counters are Linux run ns, runnable wait ns, slices, voluntary
and involuntary switches. They include the ready handshake. Ranks are
p50/p95/p99/p99.9/max ns, or empty when unmeasured. Producer timestamps
precede input sends. Readers timestamp receipt before validation.

### Batched channel transfers

Run the release backpressure binary with the following command.

    python3 scripts/pressure_batches.py BINARY NEW_REPORT.json

Each unpaced trial warms up on 4,160 events and measures 131,136.
The one, two, four, eight and sixteen cases move that many events per
channel send. In8 groups only input. Out8 groups only reader deliveries.
Each channel queues up to 16 events, excluding the local groups being
filled and consumed. The i4/i64, a4/a64 and b4/b64 controls change only
one channel's event budget at width one. Memory in bytes can vary.
Groups flush when full or at end of input. Sparse feeds need a separate
flush deadline before this approach could be used in a live path.

Rows contain round, case, events, wall ns, widths (input, output),
event budgets and send counts (input, A, B), thread counters as in the
handoff trial and nine sets of p50/p95/p99/p99.9/max ns. Input fill
ends just before send. Ingress ends at group receipt. Ingest measures
the server call. A/B receipt and validation completion start at event
creation after payload generation. A/B hold measures local output group
assembly before send. Wall time runs from producer release through both
readers' validation. Compare against one in the same randomized round.

### Subscriber order and bounded polling

    python3 scripts/pressure_dispatch.py BINARY NEW_REPORT.json

Five shuffled rounds use a 4,160-event warmup and 131,136 measured events.
All three channels hold 16 events in groups of 8 or 16. The owner serves A
first, B first or alternates by group starting with A. Each reader makes
0, 32 or 256 nonblocking attempts before falling back to a timed receive.
The producer and owner retain blocking sends. Ratios compare with zero
polls at the same order and width. Hits measure successful polling per
reader group. Fallback can also return immediately.

Rows give round, order, width, polls, events, wall ns, groups per lane,
A-first groups, reader hits, thread counters in handoff order and six
sets of p50/p95/p99/p99.9/max ns. Hold A/B ends just before group send.
Done A/B runs from producer timestamp through reader validation. Send A/B
times the final insertion and send per group. Estimated cores divide
summed guest thread run time by wall time. Counter windows include setup
synchronization and can differ slightly from the measured event window.

The separate idle test uses a 2 ms input collection deadline and waits
for both readers before sending another event. Partial input groups cause
both outputs to flush. This tests progress under silence. It provides
no hard delivery bound under scheduling delays or blocked sends.

### Blocking single-producer, single-consumer handoff

Run `python3 -B scripts/pressure_ring.py BINARY NEW_REPORT.json` on Linux with
the release backpressure test executable. The three data lanes use either
`sync_channel` or a preallocated VecDeque ring with one mutex, two condition
variables and non-cloneable endpoints. Both use the same adapter. This is
a test-only blocking queue. A full queue waits for space, closing a reader
returns the unsent value, and a closed producer allows queued groups to drain.
Control messages and the quiet feed still use standard channels.

Five rounds shuffle the four order/width combinations. Each block shuffles
the standard control, input ring only, both reader rings only and all rings.
Each process warms 4,160 events and measures 131,136 with zero reader polls.
Each lane admits 16 queued events in two groups of eight or one of sixteen.
The limit excludes groups currently being filled, sent or consumed.

Each trial entry starts with round, transport and actual ring slots for
input, A and B (zero means standard), followed by the DISPATCH row. Compare
against the standard transport within the same block. The ratio is the
median of paired speedups. A joint win requires higher throughput and a
lower maximum of the two reader completion p99.9 values in that round.
That maximum is computed before taking the median. CPU sums four guest
thread run counters including readiness overhead. This unpaced test excludes
sockets, persistence and offered-rate lag.
