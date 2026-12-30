# Deribit option contract registry

This offline adapter belongs to the same market data crate as the Deribit
perpetual parser. Version 1 and 2 spot journals and SPOT1 remain unchanged.
Registry::load borrows one to three production public/get_instruments
replies with request ID 1. The caller supplies a common UTC Unix nanosecond
receipt time when the complete set became available. Use a separate registry
for each snapshot. This parser makes no network requests.

## Scope and units

| Family | Strike | Premium and settlement | Base units per contract | Minimum base amount |
|---|---|---|---:|---:|
| BTC_USDC | USDC | USDC | 1 | 0.01 |
| ETH_USDC | USDC | USDC | 1 | 0.1 |
| SOL_USDC | USDC | USDC | 10 | 10 |
| BTC inverse | USD | BTC | 1 | 0.1 |
| ETH inverse | USD | ETH | 1 | 1 |

All amounts, strikes and ticks use signed integers scaled by 100,000,000.
The SOL premium is per SOL. For example, 0.25 USDC per SOL corresponds to
2.50 USDC for one 10 SOL contract. A tick step applies strictly above its
threshold. Reject changes to pinned terms pending review. No USD/USDC parity
assumption, conversions, quotes, pricing, margin or execution are included.

The immutable key comprises family, expiry, strike and right. The canonical
symbol must also match the UTC date, strike (d for decimal) and C/P suffix.
Reject duplicate keys, names or IDs. Require active open contracts created
by server send time (usOut in microseconds), sent by receipt and expiring
at 08:00 UTC in 2000 through 2099. Creation and expiry on the wire use ms.
Use at(name, id, now_ns) from receipt inclusive to expiry exclusive.
History retains all rows in key order. Listing status reflects the snapshot
only. Refresh metadata before relying on a later listing state.

Limit each reply to 4 MiB and 4,096 rows, with 4,096 contracts per registry.
Count out-of-scope AVAX, HYPE, TRX and XRP USDC option rows separately.
Unknown families and empty registries fail. A valid subset proves neither
complete venue coverage nor quote freshness.

## Reproduction

Run cargo run --locked -p maxwell-coinbase --example options for the offline
fixture. Append -- RECEIVED_NS FILE [FILE [FILE]] for saved JSON replies.
Columns after OPTION are symbol, ID, family, right, expiry ns, strike E8,
strike currency, premium currency, settlement currency, index, multiplier
E8, minimum base amount E8 and initial premium tick E8.

tests/data/options.jsonl projects the required fields from 20 contracts
captured 2026-12-30 around 14:18:42 UTC, with numeric spelling normalized.
The fixed receipt time 1798640323000000000 is synthetic. Each family has
a call and put on 1 and 29 January 2027. To sample new data use kind option,
expired false and currencies USDC, BTC and ETH. Full original response
SHA-256 values in that order follow. The full replies are outside Git.

    5da168f542d93e70f24d56fc5472087959f35df9d8fe1e2c4778207212101f7e
    9e9e18263b597da2bc722565c99a47afeab935c3b3c7ce9bb2842766af9c9f6f
    5800846aab75a900bfa279c84894c69699b2bb58ab56c0964969cee0b3245936

[Instrument fields](https://docs.cdp.coinbase.com/api-reference/market-data/public-get_instruments)
and the [linear](https://support.deribit.com/hc/en-us/articles/31424932728093-Linear-USDC-Options)
and [inverse](https://support.deribit.com/hc/en-us/articles/31424939096093-Inverse-Options) specifications.
