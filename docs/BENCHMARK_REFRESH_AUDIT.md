# Benchmark Refresh Contract Audit

## Explicit Fetch Latest

Status: closed. Operator-approved implementation gap, 2026-11-05.

`DailySeriesRequest` currently admits only `reuse_only` and `reuse_or_fetch`.
`acquire_daily_series` returns any compatible current cache hit before reaching
the source-permission or acquisition path. A downstream control labeled Fetch
latest therefore cannot truthfully request refresh through this public API.
Provider support is currently discoverable only through acquisition or private
implementation details; configuration inspection needs a pure public contract.

Approved scope:

- Add `fetch_latest`, which skips ordinary pre-request cache reuse but retains
  valid evidence as a fallback. Automatic and reuse-only behavior stay compatible.
- Preserve exact source approval, replay isolation, deadlines, validation,
  minimum-attempt throttling, lease ownership and provider selection. Force does
  not grant permission or override quota safeguards.
- Coalesce simultaneous refreshes only when compatible evidence was fetched no
  earlier than the requesting acquisition start; never call a pre-request cache
  hit a successful forced refresh. Do not change immutable source identities.
- Expose source capability metadata without network, credentials, cache reads
  or writes. SPY/yfinance remains unsupported for the required split-only basis;
  SPY/marketdata and VIX_SPOT/cboe_daily_vix keep their existing exact sources.
- Document the public additions in EXTERNAL_INTERFACE_SPEC.md in the same code
  commit. No strategy imports or strategy policy belong in this package.

Verification must pair current-cache Auto reuse with forced refresh, denied and
historical callers, failed refresh with retained evidence, throttling, invalid
source data and simultaneous callers. All provider operations are stubbed.

## Resolution

Added `fetch_latest`, the public accepted-mode tuple and pure source capability
descriptor, with identical root/module exports. Ordinary cache reuse remains
unchanged; a current pre-request snapshot no longer short-circuits an explicit
refresh. Only compatible evidence received during the requesting acquisition
window can coalesce a concurrent refresh. Permission, replay, shared throttle,
lease, validation, receipt provenance and retained fallback remain enforced.

Focused benchmark/version tests pass (70 cases); the full offline suite passes
1,702 tests. Focused source/test lint scores 10/10. The normal commit gate also
runs the complete offline tests and tracked-source lint before publication.
No live source call,
credential change, provider switch or source-access approval is part of this
verification.

## Cboe Calendar Delivery

Status: closed. AUD-01a1b1d0-a0e6-7bb6-90db-72ab62f9f4d0, 2026-11-06.

An explicitly approved live acquisition delivered Marketdata SPY, but Cboe VIX
returned INVALID_SOURCE. The official CSV passes strict schema/numeric/duplicate
validation (9,310 rows; SHA-256
`89d2c4f6015903fa1c86f0ace7d37393d2eb9fd037183688eb35bdeb25b2f0b7`).
It includes valid Cboe observations on XNYS holidays: eleven within the supplied
600-day window, including 2025-05-26 and 2026-09-07. The normalizer rejects all
history because those dates lack caller-supplied XNYS closes.

Remedy: filter out-of-calendar observations only for VIX_SPOT/cboe_daily_vix.
Do not admit invented sessions, change SPY validation, ignore malformed source
values/conflicting duplicates/future dates, or relax permission, receipt,
deadline and throttle guards. Pair a real holiday fixture and public acquisition
test with rejection and ordinary-source compatibility cases before closure.

Implemented the Cboe-only filter in 0.8.2 and documented the public calendar
contract. Focused benchmark tests pass (76 cases), including the official
Memorial Day sample, public acquisition/cache reuse, unchanged SPY rejection,
and malformed/future/conflicting source rejection. Offline replay of the
captured official CSV now yields 300 valid calendar-aligned observations. With
the independently verified retained SPY source, the downstream aggregate is
READY, HIGH stress, DETERIORATING direction for session 2026-11-05. This is
captured-input verification, not a claim that a historical run was backfilled.
The normal commit gate runs the full offline suite and tracked-source lint.

## Concurrent lease bounds

Status: closed.

The existing cross-process Auto regression returned THROTTLED instead of
coalescing a valid peer fetch. The lease upper bound was anchored at the
waiter's start: if the waiter starts first but another process acquires the
lock first, the latter's valid five-second lease can end after the waiter's
start plus five seconds. Validate the peer lease relative to the current
monotonic clock, while keeping the waiter's own deadline immutable.

The waiter now compares the lease with the current monotonic clock and still
exits at its original deadline. The deterministic test gives the peer a
slightly later expiry, publishes while the waiter sleeps, and requires REUSED
without a second fetch. All 83 focused benchmark cases pass offline.

## Isolated provider worker lifetime

The combined pre-commit gate found duplicated deadline and process cleanup
logic in the OFR and benchmark adapters. Both must stop provider work when
the caller's budget expires. Share the worker lifetime helper within Chain
and keep the provider-specific parsing and receipt rules separate.

The shared worker context owns start, deadline, kill, join and close. Both
normalizers keep their own validated outputs and error mapping. The 120
focused Cboe, benchmark and OFR cases pass after the consolidation.

## Retained-only reads at recent cutoffs

Status: closed.

At a cutoff two seconds before wall time, a retained-only replay could see a
receipt from one second after its cutoff because the producer classified the
request as live by age alone. The Strategy seal then rejected the combined
supplemental result, losing compatible evidence from the other source. A
retained-only read must always use the request cutoff, however recent it is.

The producer now selects only receipts available by that cutoff. A
two-receipt fixture pins selection of the earlier snapshot and forbids any
provider read. All 121 focused benchmark, Cboe and OFR checks passed.
