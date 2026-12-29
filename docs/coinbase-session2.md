# Maxwell Session 2 handoff

Start from the published Session 1 Batch 12 commit. Verify local main,
origin/main, GitHub main and the recorded tree before editing. The last
pre-soak baseline was 476d7fae2021cdd6f9075432bda325b3c09ed1b5.
Use an isolated worktree and validate the staged tree before publishing.

## What works

Maxwell owns public market data. Separate workers maintain BTC-USD,
ETH-USD and SOL-USD spot depth, sequences and freshness. BTC v1 keeps
cent prices. Group v2 preserves original frames, E8 units and sessions.
SPOT1 publishes a quote or invalidation for each accepted frame.
See [the contract](crates.md#normalized-coinbase-spot-publication).
Expiry runs from source receipt. Clear state on gaps, EOF and faults.

## Reproduce on Linux or WSL

Use Rust 1.97.0, Python 3.10+, procfs and public network access.
No account credentials are needed. From the repository root run

    cargo build --release --locked -p maxwell-coinbase-feed
    python3 -I -B scripts/coinbase_soak.py target/release/maxwell-coinbase-feed /tmp/maxwell-new-run 180 256

Use a fresh output directory. The last two arguments are seconds
(60 to 1800 for this harness) and a sampled resident memory budget
in MiB. The separate CLI mode **soak ID SECONDS [drill]** accepts
8 to 1800 seconds, streams SPOT1 and allocates no v2 tape.
An unexpected worker error fails this run. Only the planned ETH
restart is allowed. Ordinary group monitoring retains its retries.

First the harness stalls a pipe until the live 256-entry queue refuses
a publication. It drains the prefix and checks that no journal was saved.
Supervise readers and enforce expiry locally. A blocked write can delay
shutdown. The second run checks all publication and exchange sequences,
both ETH sessions, continued BTC and SOL quotes and complete shutdown.

## Interpret evidence

Keep report.json, samples.json, events.log, stats.log and pressure.log
outside Git. Session histograms are upper bounds in ns. update_ns times
Watch processing on depth updates. submit_ns spans WebSocket read return
through successful publisher submission for all accepted frames. Neither
measures consumer delivery. Peak queue is shared occupancy just after
insertion, sampled by each session. ETH gap includes the deliberate pause
and ends with a fresh replacement quote. Treat short-session tails with
caution. Use [clock diagnostics](coinbase-clock.md) before and after.
Never infer one-way network latency from exchange offsets.

Samples contain elapsed seconds, RSS KiB, high-water KiB and open descriptor
count. RSS delta compares median seconds 20 to 40 with the final 20 seconds.
A short run cannot establish leak freedom, sustainable maximum throughput
or production latency targets. The recorder remains limited to 60 seconds,
8192 frames and 64 MiB. Live publication can precede capture failure.
Continuous durable recording and downstream integration remain open.

## Next scope

13. Add read-only dated futures metadata and fixtures. Pin venue, instrument,
    quote and settlement currencies, multiplier, tick, lot, expiry and roll.
14. Add perpetual mark, index and funding observations with explicit time
    intervals and stale-data handling.
15. Align spot and derivative legs for Dirac and FerrumQuant. Reject stale,
    mismatched or unavailable observations.

Coordinate units with RiskRT and Pauli before integration. Leave margin,
approvals, order routing and execution outside Maxwell.
