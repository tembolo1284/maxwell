# Deribit linear USDC perpetual observations

Run offline from the workspace root with Rust 1.97.0.

    cargo test --locked -p maxwell-coinbase --test perp
    head -1 crates/maxwell-coinbase/tests/data/perp.jsonl | cargo run --locked -q -p maxwell-coinbase-feed -- check-perp BTC_USDC-PERPETUAL 1798574447000000000 1798574447000000000 1000000000

Supply the exact instrument, receipt, evaluation time and exclusive maximum
age. All times use Unix UTC nanoseconds and durations use nanoseconds.
The example uses synthetic replay clocks. A failure exits without a record.

## Scope and units

One [public/ticker](https://docs.cdp.coinbase.com/api-reference/market-data/public-ticker)
JSON-RPC 2.0 response up to 65536 bytes from drb.coinbase.com/api/v2,
request id 1, production, state open. Use a single outstanding request.
BTC, ETH and SOL use the _USDC-PERPETUAL suffix. Public get_instrument
on 2026-12-29 confirmed linear perpetuals quoted and settled in USDC.
Keep distinct from CDE, USD spot, inverse contracts, v1, v2 and SPOT1.

Mark and index are separate positive E8 prices in USDC per underlying.
Use current_funding as a signed E12 fraction. Positive means longs pay.
[Linear funding](https://support.deribit.com/hc/en-us/articles/31424969384605-Linear-Perpetual)
accrues continuously with an eight-hour rate basis and a 5% absolute cap.
The effective time is the ticker observation time. It establishes neither
a payment nor the start of a guaranteed rate period. Ignore funding_8h,
last trade and settlement prices. Reject excess precision without rounding.

## Timing and provenance

One atomic response supplies all three fields at one source time in ms,
converted exactly to ns. Require 0 < source <= receipt <= evaluation.
Recheck Observation::check before use. Each age limit applies from source,
including transport time. The CLI uses one limit for all three. Missing,
late or malformed data invalidates the whole observation. Never fill gaps.
The caller owns clock quality, ordering and invalidation of earlier samples.
There is no live monitor, durable tape, FX conversion or execution here.
Batch 15 must require fresh conversion data for USD versus USDC comparisons.

Fixture projections retain original number tokens from 2026-12-29 around
20:00:46 UTC. Timestamp is in each row. Mutations and receipts are synthetic.
Original response SHA-256 values in BTC, ETH and SOL order follow.

    f41d1a8db8ef67ddf3cd94b6d01df89a0e93aeff8fd7e32013f846fa4ed2826f
    7eaadd72b3cf9d71ef1d47b1b62616d14e62f06c6646e5189a0e1c81f9438632
    4d7f31e7303439635be7e6312cb85e2d29fc93f5c95643259d2e34a4f4d081fc
