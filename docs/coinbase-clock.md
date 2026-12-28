# Coinbase clock diagnostics

Run `timeout 40s python3 -I -B scripts/clock_probe.py` before and after
a release watch. The probe is separate from feed processing and never
sets time. No account, trading permissions or third-party packages are needed.

Every CLOCK range is **local minus reference** in nanoseconds. A negative
range means local time trails that reference. Divide by 1,000,000 for ms.
The range runs from local send minus reference receipt to local receipt
minus reference send, widened for timestamp precision. A single reference
timestamp serves as both ends for HTTPS and Windows. Repeated samples
intersect under the assumption of a stable offset.

- Coinbase uses three public Advanced Trade server-time requests with
  cache bypass, consistency checks and a 1 ms allowance.
- WSL takes three samples from a warm PowerShell process with a 16 ms
  allowance. Windows is a host comparison, not an independent UTC standard.
- One unauthenticated UDP request to time.google.com uses port 123 and a
  1 ms allowance. DNS or firewall restrictions may prevent this check.
  Use it only for comparison. The ranges exclude reference clock error.

At 50 ms, a range wholly outside tolerance is behind or ahead. A range
wholly inside is near. Overlap is uncertain and disjoint samples conflict.
Unavailable or inconclusive data cannot establish synchronization.

STAMP counts accepted exchange envelope times separately for depth
(snapshot plus updates) and heartbeats. Acknowledgements and individual
row times are excluded. Equal counts adjacent ties. Regressions count
adjacent decreases. Ahead counts exchange times later than receipt.
A regression or a lead of at least 50 ms flags review. Empty means no
samples. Each connection starts fresh. Existing clock_alert measures
changes against monotonic elapsed time, so a fixed offset can escape it.

If WSL trails both Windows and the other references, investigate the guest.
If WSL and Windows agree but both trail independent time, check host sync.
If only the feed differs, compare the REST and WebSocket timestamps again.
Preserve all raw measurements. No estimate corrects a quote or changes
freshness checks. These comparisons cannot isolate one-way transit.
