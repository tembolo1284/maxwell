# Deribit option ticker recovery

Use cargo build --locked --release -p maxwell-coinbase-feed. Set bin to
target/release/maxwell-coinbase-feed. Start with offline validation on Linux
using python3 -I -B scripts/option_replay.py "$bin" "$empty_directory".
It wraps the 22 [snapshot rows](coinbase-chain.md) with synthetic times,
silence, a lost connection and two successful reconnections. A paused pipe
must drain identically. A failed write must terminate replay.

## Optional public drill

    "$bin" option-drill sample.tape > live.log
    "$bin" option-replay sample.tape > replay.log
    cmp live.log replay.log

Capture creates a new path, including on some failed attempts. Preserve
partial files for diagnosis. The default selection first expires at
2027-01-01 08:00 UTC. For a current selection use option-drill PATH
RECEIVED_NS CATALOG. Pass the local receipt time and a production
public/get_instruments response with ID 1 and a selected result array
of 1 to 64 supported contracts. Preserve envelope and numeric precision.
See [contract checks](coinbase-options.md). Expired selections fail closed.

The public socket subscribes to ticker.INSTRUMENT.100ms for each member.
Expect a complete production acknowledgement before full ticker replacements.
Use the [snapshot units](coinbase-chain.md). Tickers carry source ms and
local receipt ns. The send field is () because notifications lack usOut.
Call advance with increasing or equal UTC ns before reading the view,
including during silence. At expiry or ten seconds from source, the drill
removes that quote. Check the host clock before collecting observations.

Per connection, equal-time repeats and older updates never refresh age.
A conflicting value clears its contract until a newer valid quote arrives.
A bad routed payload invalidates one member. Bad envelopes, channels or
clock reversal abort the session. Each socket loss clears all members.
Two sessions each need at least 512 accepted updates and a complete view.
Close the first successful socket deliberately. Allow four attempts, with
a 90 s collection budget checked between reads. Socket I/O and blocked
writes can extend elapsed time. A synchronous sink stalls intake and can
delay expiry reporting. Downstream readers must enforce age independently.
The drill verifies reconstruction only. It cannot prove uninterrupted
delivery, simultaneity, option valuation or executable spreads.

## Recording

MOPT1, catalog receipt u64 and length u32, then catalog bytes up to 4 MiB.
Two zero fields select this revision's pinned 22 contracts. Each record
contains receipt ns u64 and length u32 followed by raw JSON. Zero means
advance time and 0xffffffff means connection loss, both without payload.
Integers are big endian. Cap records at 64 KiB payload each, 8192 records
and 32 MiB including record headers. Require DONE and EOF after session two.
Check exit status before consuming results. Hash retained evidence externally.

Stdout is diagnostic text for same-build comparison. Stderr reports ns
histogram upper bounds for accepted Stream::push calls, excluding socket,
tape, the outer expiry sweep and output. This small drill measures local
processing only. Keep recordings and logs outside Git.
