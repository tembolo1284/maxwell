# Deribit option chain snapshots

Run cargo run --locked -p maxwell-coinbase --example chain offline.
The demo builds one snapshot per family, repeats in reverse input order
and checks equality. Each call to Chain::build requires exactly one
production public/ticker reply per contract of that family in the supplied
[registry](coinbase-options.md). Select the desired universe up front.
An incomplete selection, duplicate, invalid row or stale observation fails
the whole build. This does not establish coverage of all venue listings.

Send the registered instrument ID as the JSON-RPC request ID. Verify it
against the exact symbol and require the underlying index to match the
series prefix including expiry. Only open instruments are eligible.
Bound each frame to 64 KiB and each chain to 4,096 frames. The chain borrows
the registry. It owns its parsed values and drops all ticker references.

## Time policy

All API times in Rust are UTC Unix ns. Require metadata receipt by ticker
source time (timestamp in ms), followed by server send (usOut in us),
local receipt and snapshot decision in that order, allowing equality.
Age is measured from the oldest source. Span is the larger of the source
and receipt ranges. Both limits are exclusive. Call check at consumption
time before using get or history. These accessors also allow historical
inspection. The chain expires at its first expiry and must be rebuilt.
A venue ticker timestamp provides no independent age for individual fields.

## Wire units and output

All numeric measures are exact E8 integers. IVs retain percentage points
(49.44 is 4944000000). Greeks retain the venue conventions and signs.
Index and expiry underlying are separate, in the strike currency.
Premium and amount units follow the contract. Apply the premium tick
schedule and minimum amount grid only to posted sides. A zero or null
price needs zero amount and zero or null IV to represent an absent side.
A present price can have null IV. Reject locked or crossed markets.
A mark can be zero, off-grid or outside the spread.

After each CHAIN header, ordered rows contain symbol, ID, source ns, send
ns, receipt ns, bid price/amount/IV, ask price/amount/IV, mark price/IV,
index, expiry underlying, open interest, 24-hour volume, delta, gamma,
vega, theta and rho. The fixture contains two-sided quotes throughout.

## Fixture provenance

On 2026-12-30, 22 public/ticker replies were captured sequentially for
five families and two January expiries. Each chain.jsonl line pairs the
recorded local receipt ns with a projection of one response. Numeric
spellings are normalized. The extra BTC_USDC 49000 call and put metadata
come from the same USDC catalog as Batch 16. The example uses the last
receipt of each family and 30 s limits only for this offline collection.
These asynchronous samples are unsuitable for simultaneous spread pricing.
The adapter does no valuation, streaming or trading.

[Public ticker](https://docs.cdp.coinbase.com/api-reference/market-data/public-ticker)
