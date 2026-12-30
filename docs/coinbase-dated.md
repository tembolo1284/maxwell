# Coinbase monthly futures metadata

Run from the workspace root with Rust 1.97.0.

    cargo test --locked -p maxwell-coinbase --test dated
    head -1 crates/maxwell-coinbase/tests/data/cde.jsonl | cargo run --locked -q -p maxwell-coinbase-feed -- check-dated

The CLI reads one product object up to 65,536 bytes. A failure returns a
nonzero status without a metadata record. DATED describes contract terms
only. It gives no trading status, market quote or approval.

## Source and units

The first nine JSON lines project [public products](https://api.coinbase.com/api/v3/brokerage/market/products?product_type=FUTURE&limit=250)
observed at 2026-12-29T16:12:41.592219016Z (local file completion, UTC).
Source response SHA-256 was 4506e3c6d0388616a2819cab5b2a4a2572e17cd2a0de182d2420a97451628b0f.
The endpoint changes. Tests read the projections offline. The last row
is the observed BIP perpetual rejection case. Other mutations are synthetic.

| CDE code | Underlying per contract | USD tick per underlying |
|---|---|---|
| BIT | 0.01 BTC | 5 |
| ET | 0.1 ETH | 0.5 |
| SOL | 5 SOL | 0.01 |

Use price_increment for ticks and base_increment for whole contracts.
The multiplier and price tick are scaled by 100,000,000. Three BIT
contracts represent 3,000,000 BTC atoms. Overflow returns an error.
[USD cash settlement at the final index](https://help.coinbase.com/en/prime/derivatives/contract-expiry-for-us-derivatives)
is a pinned family rule. The product response does not establish that rule.
The FCM product venue and nested cde exchange are both required.
BIP also reports EXPIRING. Restrict code, root, exact ID, UTC instant,
expiry month, alias and funding fields. Dated rows may contain a
perpetual_details object. Reject nonempty rates and non-null funding times.

## Replay

Strip::new requires all three distinct months for one root, in any order,
and a nonzero observation time. Advance in UTC Unix nanoseconds before
binding state. Select the earliest expiry strictly after the supplied
instant. Cutoffs are Jan 29, Feb 26 and Mar 25 of 2027 at 16:00 UTC,
taken directly from the response. Do not infer dates from weekdays.

At expiry drop the book and sequence together. Bind a fresh snapshot
under the new ID. A late old ID cannot replace its state. Time regression
clears state and preserves the previous time floor. Rebuild the strip to
rewind. Exhaustion yields None. History remains available for replay.
The caller owns time quality, snapshot validation and session sequencing.

This fixed set requires review before adding further maturities. Live
discovery, trading calendars, feed sessions, CDE perpetual marks and
live dated quotes remain open. Keep streams 8 through 11 and v1, v2 and
SPOT1 dedicated to spot. Maxwell never rolls a position or sends an order.
