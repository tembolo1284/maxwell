# Aligning spot and derivative observations

Run offline from the repository root with Rust 1.97.0.

    cargo test --locked -p maxwell-coinbase align_
    cargo run --locked -q -p maxwell-coinbase --example alignment

The example uses the public [CDE metadata](coinbase-dated.md) and
[Deribit tickers](coinbase-perp.md) from the preceding batches. Spot and
monthly books, FX, session IDs and replay clocks are synthetic. DEMO
prints two independent pairs per underlying on one line, monthly first.
Each pair has its own time spans. A three-leg decision requires a separate
joint check. The example limits of 250 ms age and 100 ms skew are illustrative.

## Inputs

Construct align::AsOf with the expected spot product, session and decision
time. Supply an accepted watch::Spot update with a fresh two-sided book.
A heartbeat or acknowledgement timestamps a control frame. It cannot
supply a new book timestamp. Do not reuse quotes across invalidations,
gaps or sessions. The upstream consumer owns sequence continuity.

Both methods return a Pair for one instant. Missing legs produce errors.
Use a common UTC Unix nanosecond timeline with trusted clocks. Require
0 < source <= receipt <= decision. Age from source and TTL from spot
receipt must each be strictly below their limits. The full source span
and full receipt span must each be at most max_skew_ns, including FX.
Re-evaluate on every decision. Reject uncertain clocks upstream.
Keep live data separate from replay.

## Units and lifetime

- monthly advances the three-contract Strip, even on missing input.
  Require the active ID and a positive uncrossed USD E8 quote per unit
  on the contract grid. At expiry require a new front quote sourced at
  or after the roll. Preserve the E8 multiplier and exact expiry.
- perpetual rechecks the mark, index and signed E12 funding observation.
  Supply a fresh positive USDC-USD reference in USD per USDC E8. Preserve
  the original ticker and FX. Multiplying the E8 prices by FX yields exact
  u128 USD E16 values. Normalize scale before comparing to spot E8.
  No parity assumption, rate inversion or funding payment is implicit.

Maxwell supplies observations. Dirac and FerrumQuant own research and
valuation. Live dated and FX adapters, execution and risk are outside
this example. The v1, v2 and SPOT1 formats remain unchanged.
