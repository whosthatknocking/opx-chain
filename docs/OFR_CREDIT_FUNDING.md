# OFR Credit and Funding Acquisition

Public module: `opx_chain.ofr_credit_funding`. This is an opt-in
market-data interface, independent of the option-chain provider and account.
It exposes only the Credit and Funding contributions from the
[OFR Financial Stress Index public chart file](https://www.financialresearch.gov/financial-stress-index/data/fsi.json).
The [publisher's index description](https://www.financialresearch.gov/financial-stress-index/)
documents its daily, two-business-day publication lag. The chart file is
not a versioned API; access, permitted uses and live delivery must be
verified separately before activation.

```python
from opx_chain.ofr_credit_funding import (
    ApprovedNetworkScope,
    OfrCreditFundingRequest,
    acquire_ofr_credit_funding,
    ofr_credit_funding_capability,
)

source = ofr_credit_funding_capability()
result = acquire_ofr_credit_funding(OfrCreditFundingRequest(
    acquisition_started_at=cutoff,  # timezone-aware datetime
    deadline_monotonic=deadline,    # absolute time.monotonic() value
    fetch_mode="reuse_only",        # default; no approval needed to reuse
    target_observation_date=None,   # verified publisher target, if known
))
credit = result.series["Credit"]
funding = result.series["Funding"]
```

The pure capability reports `source_id="ofr_credit_funding"`,
`provider_id="ofr_fsi"`, the exact `source_url`, `unit="INDEX_CONTRIBUTION"`,
`series_ids=("Credit", "Funding")`, and `fetch_modes`. Capability does
not inspect cache or configuration and is not evidence of access.
Provider I/O requires a nonblank recorded approval reference in
`network_scope=ApprovedNetworkScope(source.provider_id, source.source_id,
source.source_url, approval_reference)`. Approval must cover access,
caching, backup, display and run retention; the adapter does not grant it.
Use the same cache directory for all consumers of the installation.

Both result keys are always present. Each component has `observation`
(or None), `refresh_status`, and `error_code` (or None). The result also
has the shared `last_attempt_at` (or None). Observation fields are:

| Field | Meaning |
|---|---|
| `series_id`, `provider_id`, `source_url`, `unit` | Exact component and source identity |
| `observation_date`, `value` | UTC calendar date encoded by the source, finite signed contribution, unrounded |
| `published_at` | Always None in this adapter; the source does not supply a verified release timestamp |
| `first_received_at`, `verified_at` | UTC times of first receipt of the selected revision and last successful verification represented by this record |
| `source_revision`, `content_sha256` | Hex SHA-256 identifiers for this revision occurrence and its normalized component content, respectively |

`observation.to_dict()` emits these fields in JSON-compatible form, with
ISO-8601 date/time strings. A repeated unchanged value preserves its revision
and first receipt but advances verification. A same-date correction creates
a distinct revision, even when reverting to earlier content. An invalid,
missing or regressing leg cannot advance verification or replace retained
evidence. No freshness labels or inferred publication clocks are returned.

| Mode | Reuse and attempt policy |
|---|---|
| `reuse_only` | Read evidence verified by the supplied cutoff. Never wait for a fetch, initiate I/O to the provider or write cache state. |
| `reuse_or_fetch` | Reuse when both legs meet the caller's verified target. Without a target, reuse when both legs were verified less than 24 hours ago. Otherwise, attempt subject to permission, budget and throttle. |
| `fetch_latest` | Prefer an approved refresh, sharing an in-flight refresh when it supplies both legs. |

The shared attempt interval is 15 minutes, extended to 24 hours only for
Auto (`reuse_or_fetch`) without a verified target. Both intervals count
failed attempts and start at the persisted attempt time. The 24-hour rule
governs request pacing and reuse only, not whether the reading is stale.
Fetch modes only initiate a request within ten seconds of
`acquisition_started_at`; older cutoffs can use only evidence known at
that time, never a current download. Use `reuse_only` for replay even for
very recent cutoffs.

Component statuses are `REUSED`, `NOT_REQUESTED`, `SUCCEEDED`, `FAILED`,
`NOT_PERMITTED`, and `THROTTLED`. They describe the refresh, not whether
there is an observation: an unsuccessful refresh can return retained
evidence. Reasons include `MISSING_SOURCE`, `INVALID_SOURCE`,
`SOURCE_TOO_LARGE`, `SOURCE_ERROR`, `DEADLINE_EXCEEDED`, `THROTTLED`,
`SOURCE_NOT_APPROVED`, `HISTORICAL_REPLAY_ONLY`, `INVALID_REQUEST` and
`CACHE_ERROR`. Historical reads do not expose attempts or receipt
verifications later than the cutoff.

The source uses one fixed HTTPS GET, no redirects, retries, credentials or
mirrors, at most 16 MiB decompressed, and a killable worker bounded by the
smaller of five seconds and the remaining caller budget. Only the latest
validated dated point from each exact component is retained per receipt.
The installation-local cache defaults to
`$XDG_CACHE_HOME/opx-chain/ofr-credit-funding/`; `cache_dir` overrides the
directory. It holds bounded receipt/attempt history, not source archives,
and is not a substitute for sealing observations into a run. Once older
receipts have aged out, historical lookups may return no observation.
