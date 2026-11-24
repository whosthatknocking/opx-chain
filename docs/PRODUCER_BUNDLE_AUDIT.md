# Portable producer bundle audit

## Missing portable replay contract

The public storage backend can load a retained dataset only while its original
catalog and artifact are present. It cannot package the exact bytes and
relocatable metadata with selected event/price snapshots and price/IV history.
Copying a directory or SQLite file is not a portable validation contract.

Add a bounded, versioned producer-owned byte envelope with exact inventory and
checksums, explicit absent components, scope verification and an independent
read-only dataset loader. Validate in memory before returning any handle. Pin
round-trip, conflicting identity, corruption and unavailable-history behavior
with offline tests. No strategy imports or provider calls.

## Observed-at cutoff for native history export

Existing daily-bar and IV consumers filter by trading or observation date.
Those APIs omit when the current row was fetched, so using them to build a
historical bundle could include a correction acquired after the declared
cutoff. The history stores keep the current version per key, not a version
ledger. Export only current rows whose acquisition timestamps were already
known at the cutoff; a newer replacement cannot recreate the older row.
Keep source timestamps and test an old-dated, later-fetched replacement.

## Require an original, representable acquisition clock

The native history cutoff does not protect directly supplied logical
records. On the original portable-bundle release, omitting `fetched_at`
could make a later-acquired row verify as available at an earlier cutoff.
Require the clock for every available price and IV row, including optional
components, and preserve explicit absence without reconstructing provenance.

Revalidation of `a1696a6` also found that a valid-looking local clock such
as `0001-01-01T00:00:00+01:00` overflows when converted to UTC. The
public history encoder raised `OverflowError` instead of rejecting it
as an invalid bundle timestamp. Cover both UTC range boundaries without
changing the comparison for representable instants.

The verifier now rejects out-of-range UTC conversions with `ValueError`.
Eight cases failed before the change. Afterward 133 focused and 1,807
full Chain tests passed, along with 16 disposable Strategy replay and
offline web checks against the exact candidate package.

## Native IV capture must not drop valid compact offsets

The IV store preserves acquisition text from durable rows. Its SQLite
prefilter returns null for accepted compact offsets such as `-0500` and
`+00`, so the exact Python comparison never sees those rows. A naive
clock that reaches Python raises `TypeError`. A native store probe with
an exact UTC cutoff reproduced both failures while direct encoding
accepted the dated compact-offset rows.

Keep the SQL candidate read bounded, defer clocks SQLite cannot parse
to the exact verifier, and reuse the producer's read-side clock rule.
Keep original text and do not relabel invalid evidence as missing.

The pre-3.11 standard-library parser also rejects compact offsets and
short fractional seconds unless normalized before parsing. Newer
parsers can silently reinterpret a fractional minute or hour as a
fractional second. Normalize only the comparison input, and reject
fractions that do not follow explicit seconds.

The exact clock parser now governs both bundle validation and native
retained history selection. Compact offsets and fractional seconds
survive unchanged in the artifact; valid future acquisitions remain
unavailable and malformed clocks fail explicitly. The native regression
reproduced four failures before the fix, and four more encoder cases
reproduced the fractional hour/minute ambiguity. The final 143 focused
tests and a legacy standard-library normalization smoke check passed.

## Keep portable calendar clocks readable on Python 3.10

The first normalization pass still sent compact calendar and clock
fields to `fromisoformat`. Python 3.11 and newer accept those fields
directly, but older supported readers require their extended form.
Normalize the whole calendar clock to the common parser input, not the
preserved artifact bytes. Pin the normalized wire input with regressions
that do not depend on the running interpreter's tolerance.

All four normalization cases failed before the fix. Afterward 157
focused checks passed, including real native capture of the compact
calendar form. A separate old standard-library smoke verified compact
calendar dates, clock fields, offsets and fractional seconds. Full
package verification uses the current test environment.

## Bound decoded datasets, not just the container

A bundle byte limit alone does not bound the size of a compressed Parquet
dataset or the number of decoded option rows. Check the row budget for every
dataset and the advertised Parquet row-group size before loading a frame.
Do not interpret oversized input as authority to omit option rows.

## Keep listing and validated reads consistent

Stage 3 preflight may inspect the catalog even when the dataset is explicit.
The portable reader must expose a one-record filtered view without opening the
original catalog. That view must use the same canonical integrity and dataset
facts as the verified read. Reject manifest fields that disagree rather than
letting a forged status affect preflight only.

## Verification

All findings above are addressed by the local 0.8.3 candidate. The complete
producer suite passed 1,780 tests (two existing warnings). Focused cases cover
physical filesystem and SQLite-indexed producer sources, exact-byte reopening,
member/scope/digest/schema rejection, decoded Parquet budgets, retained clocks
and metadata consistency. The wheel built offline; the consuming package's
disposable PostgreSQL suite passed all 1,694 tests against it, including eight
fresh-process success/rejection cases. No live provider or production database
was used. This verifies a local release candidate, not a published release.
