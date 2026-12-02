# Market Data Bounded Option-Chain Fetch

**Implemented, default off.** Offline scope and acquisition-path parity passed
on December 1, 2026. Provider response parity and rollout still require
separate acceptance.

## Scope

On a cold fetch, OPX Chain requests the Market Data chain with
`expiration=all` once per ticker, before retries. OPX Chain filters expiration
dates locally and retains the exact unexpired held contracts beyond the
ordinary horizon. Move the expiration filter into the Market Data request
while preserving the existing
[public acquisition scope](EXTERNAL_INTERFACE_SPEC.md#32-triggering-a-fresh-fetch-programmatically).
OPX Chain owns the requests, normalization, coverage and publication.
Consumers continue to use the provider-neutral dataset and coverage contracts.

[Market Data’s option-chain specification](https://www.marketdata.app/docs/api/options/chain/#request-parameters)
defines a DTE range as inclusive of both endpoints. A scalar or a list picks
the nearest expiration for each input. Send the literal wire parameter
`dte`. Offline URL assembly with the installed Python SDK 1.2.0 preserved
`dte=0-45`, while passing `0-45` through its `days_to_expiration` field
produced `days_to_expiration=-45`. Send the range in place of
`expiration=all` and omit `from` and `to`. Read the bounded chain as JSON.
For exact quotes, use the provider's existing raw SDK request path so HTTP
status and the original payload reach Chain's validators. In a mocked SDK
1.2.0 round trip, the typed quote output rejected a row missing auxiliary
fields, while the JSON payload exposed the supplied fields and quote sizes.

## Retained-data evidence

The comparison used five completed Market Data acquisitions from November 27
through December 1, 2026. They recorded `live` request mode, a 34-week horizon
and post-download screening disabled. Using Chain `280eaac`, the check
matched the retained Parquet SHA-256 to the acquisition manifest and storage
record, matched the input positions, and reconciled per-expiration log counts
with each manifest. The replay split the retained canonical frame into the
`0-238` DTE window and exact held rows above the upper bound, then compared the
combined frame with the current scope filter, including row order and values.
It checked that every saved per-position candidate contract was present in
the replay.
Run `603aa80a` supplied completed acquisition and Stage 4 artifacts before
its initial Stage 6 failure.

| Strategy run | Chain dataset | Counted rows before | Bounded replay rows | Out-of-window held rows | Known rows avoided | Skipped expiration instances with uncounted rows |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `603aa80a` | `c7a49821` | 21,558 | 20,705 | 5 | 853 | 59 |
| `a55d6cc8` | `74386658` | 21,442 | 20,704 | 4 | 738 | 60 |
| `12bdd2fa` | `0bfc68d5` | 21,634 | 20,898 | 4 | 736 | 60 |
| `1dc4a77f` | `07ab8e0b` | 21,958 | 21,220 | 4 | 738 | 60 |
| `28c63e6b` | `f62ba13a` | 23,462 | 22,724 | 4 | 738 | 60 |
| **Total** | | **110,054** | **106,251** | **21** | **3,803** | **299** |

- All 106,251 retained chain rows and 115,023 saved candidate records were
  preserved. The range alone would have dropped 21 held contracts. A
  `0-45` range with held lookups would still have dropped 42,723 saved candidate
  records. The replay covered 3,484 same-day expiration rows. A separate
  inclusive-bound check against a listed expiration at 46 DTE retained all
  1,640 rows on that boundary. The five runs had no listed expiration exactly
  at 238 DTE. Candidate coverage was a contract-membership check against the
  saved records.
- Known savings are 3.5% of counted rows across the sample and 4.0% on the
  latest acquisition. The numerator counts other strikes at retained held
  expirations. The denominator covers expirations for which the application
  recorded row counts. The full-chain responses also included 299 skipped
  expirations whose row counts were not recorded, so the avoided-row counts
  are lower bounds.
- With one lookup per exact contract, the most recent acquisition would use
  nine bounded chain requests and five exact lookups in place of nine full
  chains, assuming cold caches and no retries or fallback. Stock quote and
  event calls are outside this comparison. Market Data charges per returned
  option symbol for real-time and delayed chains,
  and per request for cached chains. Exact lookup billing and retries also
  affect the total. The replay used retained data exclusively and measured
  scope, without observing live quote parity, request latency or billing.
  [Chain pricing](https://www.marketdata.app/docs/api/options/chain/#pricing)
  · [Exact quote pricing](https://www.marketdata.app/docs/api/options/quotes/#pricing)

## Implementation

The first offline publication test caught a mismatch between raw Market Data
epoch-second timestamps and the canonical datetime parser's numeric default.
Normalize timestamps in the provider adapter before generic coercion so the
canonical quote and retained source receipt represent the same instant.
The quote-quarantine pass also resets provider acquisition state before a
refresh. A crossed quote in a provisional range could therefore cause rows
from a full-chain refresh to be mixed into the range. Route the whole ticker
through the existing full-chain path first when a provisional quote would
require that refresh.

1. **Plan the scope before requesting the chain.** Add a package-internal scoped
   acquisition hook on `DataProvider` with a default that preserves the current
   path. `fetch_ticker_option_chain` passes the resolved expiration dates and
   held keys to the hook. The Market Data adapter owns requests, endpoint
   parsing, and assembly. Keep the public `run_fetch()` signature and the
   canonical schema. Use a default-off boolean
   `[providers.marketdata].bounded_chain_fetch`, report it at startup, and
   include it in the effective run configuration. Restrict the first opt-in
   slice to explicit `live` or `delayed` modes. Cached, default-mode, unbounded,
   and historical backfill requests use the existing path.

   Freeze `config.today` in America/New_York and use the resolved inclusive
   upper expiry. The lower expiry is today for a ticker with stock or option
   holdings and tomorrow otherwise. Use the full chain if the range is
   reversed or exceeds the provider's 36,500-day limit. Preserve the rest of the
   provider filters. For a successful bounded response, verify that each
   returned expiration is within scope and subtracting the provider's whole-day
   `dte` from that expiration recovers the frozen market date. Require the
   acquisition to start and finish on that date. Missing or contradictory clock
   evidence, including an empty bounded response, triggers one full-chain
   fallback. Keep the run's ordinary local expiry checks on the fallback.
   Never move the run date to fit a returned quote.

2. **Resolve the held exceptions before accepting the bounded response.**
   Before fetching, deduplicate unexpired held keys beyond the upper expiry.
   The parsed position holds a ticker, side, expiry and strike, without an OCC
   root or deliverable. Allow exact lookup only for an unambiguous regular
   series with a documented ticker-to-root mapping and a strike that has an
   exact OCC representation. Use the full chain if the mapping requires a
   guess, an adjusted contract is possible, or settlement or deliverable
   equivalence is uncertain. Use the provider's single-contract quote endpoint
   for each eligible key, through the same configured SDK transport. Require
   exactly one current row with matching OCC symbol, underlying, side, strike
   and expiry. Decode identity fields from the validated OCC symbol when the
   response omits them. Reject disagreements with any explicit fields. Preserve
   raw bid/ask sizes, quote time, underlying price, Greeks and other canonical
   inputs. If the endpoint cannot supply equivalent inputs, use the full chain
   for that ticker.

   Qualify the exact endpoint for each pilot mode with provider evidence.
   A requested mode alone cannot establish the delivered feed. Where mode
   equivalence is unverified, use the full chain for held exceptions. For a
   qualified mode, require usable exact-quote timestamps on the same frozen
   market date and compatible delivery age as the latest bounded quote.
   The implementation uses Market Data's 15-minute delivery boundary and
   takes the full path when it cannot verify equivalence. Preserve each
   row's time and apply the existing freshness threshold after acquisition.
   [Market Data delivery categories](https://www.marketdata.app/docs/account/data-freshness/)

3. **Use one acquisition path per ticker.** Keep the existing independent
   stock quote lookup and cached snapshot behavior. If the stock quote needs
   a full chain to supply a snapshot, reuse that same full response for the
   ticker and skip the bounded request. Keep one assembled bounded frame for
   expiration enumeration and per-expiration loads. Bypass the shared
   per-expiration cache for an opted-in eligible ticker, including its
   fallback, so a held-only expiry cannot be stored or reused as a complete
   expiry. Preserve the existing expiry and side order and the source order
   within each bounded slice. Order held-only rows deterministically by
   strike and OCC symbol within each expiry and side. Keep assembled frames
   local to the ticker fetch. Distinguish full,
   dated and bounded requests in provider cache state, clear scoped state at
   ticker boundaries, and discard provisional state on fallback. Complete
   the acquisition checks before exposing rows to the shared fetch loop.

   Use one full-chain fallback for an empty range, an explicit unsupported
   range response, an unrepresented held key inside the window, a missing or
   incompatible exact quote, or unexpected range/identity/clock evidence.
   Use only the fallback response for that ticker. Authentication, exhausted
   quota, and exhausted transient retry errors follow the existing failure
   path without another acquisition attempt. Preserve existing failure and
   empty coverage outcomes if the full-chain path also fails or is empty.

4. **Preserve validation, output and accounting.** Validate raw shapes and
   identity before normalization, keep the canonical pre-filter and serialized
   publication checks, and run the ordinary expiry/held-scope filter before
   shared enrichment and screening. Preserve duplicate detection. Partial
   coverage must retain its existing reason and status. Compare the canonical
   rows, valuation and quote-depth evidence, and durable IV observations on the
   same frozen inputs. Compute row-scope diagnostics from the accepted input
   path. A smaller raw count is expected when the provider omits unused rows.
   Keep that count separate from screening drops and from response rows
   transferred across retries, discarded attempts and fallback.

   Reuse the [provider-credit registry](EXTERNAL_INTERFACE_SPEC.md#provider-credit-observations)
   and its `options_chain` and `options_quotes` endpoint attribution. Count
   each attempt, including disconnects, in request diagnostics. Treat missing
   credit headers as unknown and keep contract-only quote charges unattributed
   by ticker in the existing public registry. Record the scoped/fallback
   outcome, request count, response rows and attributable credits without
   storing credentials or changing the canonical columns.

## Acceptance and rollout

- Exercise the normal fetch entry point with offline full-chain, bounded-chain
  and exact-quote response fixtures. Capture the emitted URL using the
  installed SDK and verify that `dte`, status handling and required response
  fields survive the transport. Freeze quote and assessment clocks for
  exact comparison. Cover both screening settings, stock-only and
  option-only holdings, 0 DTE for held tickers, the non-portfolio lower
  bound, the inclusive upper bound, over-limit and unbounded scopes,
  previous-session/midnight clocks, missing or mismatched exact quotes,
  ambiguous deliverables, empty ranges, invalid and duplicate rows, and
  terminal retry/quota handling. Test stock-quote fallback, bounded and full
  fetches in both orders with warm cache, and equality of the accepted
  fallback output with the current path. Verify that disabled mode, historical
  backfill and other providers use their existing paths, and that dry runs
  make zero requests. Pin normal publication, row-scope facts and durable
  IV ingestion. Load the resulting dataset through the public validated
  reader. On frozen Strategy fixtures, compare downstream candidate inputs,
  held coverage and deterministic selection to catch changes caused by row
  order.
- Keep the path opt-in for a separately authorized paired comparison. Use
  matching tickers, horizon, entitlement, mode and cache conditions in
  isolated workers. Include tickers with and without held exceptions and count
  all retries and fallbacks in both arms. Compare scope, required fields and
  coverage. Compare exact quotes from the same observation when available
  and classify differences caused by quote movement separately from
  endpoint field or coverage differences. Unresolved parity differences
  block acceptance. Measure response bytes, rows, requests, consumed credits
  from observed headers and elapsed acquisition time. Report unknown costs
  explicitly. Include the total for the acquisition and the options-only
  breakdown so stock and event calls are visible.
- Keep default-off until each enabled mode has demonstrated unchanged
  coverage and canonical inputs, lower observed total credits and no
  increase in median paired acquisition time. Evaluate cached mode separately
  before offering it. Disabling the setting restores the original full-chain
  path.

### Offline implementation verification

The implemented ticker-fetch path replayed all five retained acquisitions
through the installed SDK with an in-memory HTTP transport. The replay
reconstructed endpoint fixtures from the hash-verified Parquet and retained
valuation receipts, using the frozen acquisition date to construct the wire
DTE. Both paths produced the same canonical rows. All 115,023 saved
candidate records mapped to their contracts, and all 21 held rows outside
the window were retained with their original quote times and bid/ask.

The opted-in replay issued 45 range requests and 17 exact quote requests.
Four tickers in the after-hours `12bdd2fa` acquisition used the full-chain
fallback because the retained quotes could not verify live delivery on
the run's market date. Retained data does not show how Market Data would
respond to these new requests or establish billed savings.

Focused offline tests also exercised publication and validated reload for
both screening settings, the IV history write, warm-cache isolation, and
terminal provider errors and retries.

### Regular-session performance

Six paired INTC and UBER acquisitions on December 2, 2026 matched candidate
contract identities and retained the out-of-window INTC contract. After
reusing numeric timestamp conversions within each batch, bounded fetch used
5,646 credits compared with 8,421 for full fetch. The paired median
end-to-end slowdown was 0.25 seconds. The bounded chain request itself was
0.18 seconds faster at the paired median. The INTC exact-quote lookup added
a separate request with a median duration of 0.55 seconds.

The paired live responses carried different quote timestamps, so they did
not establish same-observation quote-value parity. The current latency gate
also remains unmet. Keep bounded fetch off by default.
