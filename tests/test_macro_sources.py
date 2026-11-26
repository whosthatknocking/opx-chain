"""Offline public-contract regression tests for US macro fixtures."""

# pylint: disable=missing-function-docstring
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import socket
import time

import pytest

from opx_chain import macro_sources
from opx_chain.macro_sources import (
    FixtureEvidence,
    FixtureRevision,
    macro_source_capability,
    read_macro_source_snapshot,
)

_FIXTURES = Path(__file__).parent / "fixtures" / "macro"
_TREASURY = "treasury_par_yields"
_TARGET = "fed_target_range"
_CALENDAR = "fed_fomc_schedule"
_BLS = "bls_release_schedule"


def _instant(day="2026-01-21", clock="20:00:00"):
    return datetime.fromisoformat(f"{day}T{clock}+00:00")


def _fixture(filename, day, *, verified=None, clock="20:00:00"):
    received = _instant(day, clock)
    return FixtureRevision((_FIXTURES / filename).read_bytes(), received, verified or received)


# pylint: disable-next=too-many-arguments
def _read(source, *revisions, cutoff=None, deadline=None, mode="reuse_only",
          fetch_allowed=False, sessions=(), calendar_revision=None, calendar_receipts=(None, None)):
    return read_macro_source_snapshot(
        source,
        fetch_mode=mode,
        acquisition_started_at=cutoff or _instant(),
        deadline=time.monotonic() + 10 if deadline is None else deadline,
        fetch_allowed=fetch_allowed,
        evidence=FixtureEvidence(revisions, sessions, calendar_revision, *calendar_receipts)
        if revisions else None,
    )


def _by_id(snapshot):
    return {row["event_id"]: row for row in snapshot["records"]}


def _ical(*events, method="", received=None):
    raw = f"BEGIN:VCALENDAR\nVERSION:2.0\n{method}"
    raw += "".join(f"BEGIN:VEVENT\n{event}\nEND:VEVENT\n" for event in events)
    received = received or _instant()
    return FixtureRevision((raw + "END:VCALENDAR\n").encode(), received, received)


@pytest.mark.parametrize("source", [_TREASURY, _TARGET, _CALENDAR, _BLS, "unknown"])
@pytest.mark.parametrize("mode", ["reuse_only", "auto", "fetch_latest"])
def test_capability_and_empty_snapshot_cannot_acquire(monkeypatch, source, mode):
    def forbidden(*_args, **_kwargs):
        pytest.fail("fixture-only capability attempted network I/O")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    capability = macro_source_capability(source)
    known = source != "unknown"
    assert capability["schema_version"] == 1
    assert capability["normalized_evidence_supported"] is known
    assert capability["fixture_only"] is known
    assert capability["live_acquisition_supported"] is False
    result = _read(source, mode=mode, fetch_allowed=True)
    assert result["availability"] == "UNSUPPORTED"
    assert not result["available"] and result["records"] == []
    expected = "LIVE_ACQUISITION_UNSUPPORTED" if known else "UNSUPPORTED_SOURCE"
    assert result["error_code"] == expected
    assert result["verified_at"] is None


@pytest.mark.parametrize("fetch_allowed", [False, True])
@pytest.mark.parametrize("source,filename", [
    (_TREASURY, "treasury_2026.html"), (_TARGET, "fed_target.html"),
    (_CALENDAR, "fomc_calendar.html"), (_BLS, "bls_initial.ics"),
])
def test_populated_snapshot_never_refreshes_even_when_fetch_is_requested(
    monkeypatch, source, filename, fetch_allowed,
):
    fixture = _fixture(filename, "2026-01-07")

    def forbidden(*_args, **_kwargs):
        pytest.fail("fixture-only snapshot attempted network I/O")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    result = _read(source, fixture, mode="fetch_latest", fetch_allowed=fetch_allowed)
    assert result["available"]
    assert result["refresh_outcome"] == "NOT_PERMITTED"
    assert result["error_code"] == "LIVE_ACQUISITION_UNSUPPORTED"
    assert result["verified_at"] == fixture.verified_at.isoformat()


def test_treasury_retained_year_boundary_and_explicit_closure():
    last_year = _fixture("treasury_2025.html", "2026-01-01", clock="01:00:00")
    this_year = _fixture("treasury_2026.html", "2026-01-05")
    days = (date(2025, 12, 31), date(2026, 1, 2), date(2026, 1, 5))
    result = _read(_TREASURY, this_year, last_year, sessions=days, calendar_revision="fixture-v1",
                   calendar_receipts=(_instant("2025-12-01"), _instant("2026-01-05")))
    assert result["publication_sessions"] == ["2025-12-31", "2026-01-02", "2026-01-05"]
    assert result["calendar_revision"] == "fixture-v1"
    latest, previous, retained, _ = result["records"]
    assert latest["observed_on"] == "2026-01-05"
    assert latest["yield_2y_pct"] == 3.55
    assert latest["yield_10y_pct"] is None
    assert previous["observed_on"] == "2026-01-02"
    assert previous["yield_10y_pct"] == 4.08
    assert previous["published_at"] is None
    assert retained["observed_on"] == "2025-12-31"
    assert retained["content_sha256"] == hashlib.sha256(last_year.content).hexdigest()
    assert previous["content_sha256"] == result["content_sha256"]
    assert len({row["record_id"] for row in result["records"]}) == 4
    assert _read(_TREASURY, this_year)["publication_sessions"] == []


def test_treasury_admits_only_calendar_receipts_known_at_the_cutoff():
    fixture = _fixture("treasury_2026.html", "2026-01-05")
    cutoff = _instant("2026-01-05", "23:30:00")
    previous_days = (date(2026, 1, 2), date(2026, 1, 6))
    revised_days = (previous_days[0], date(2026, 1, 5), previous_days[1])
    old = _read(_TREASURY, fixture, cutoff=cutoff, sessions=previous_days, calendar_revision="r1",
                calendar_receipts=(_instant("2026-01-02"), cutoff))
    assert old["calendar_revision"] == "r1"
    assert old["publication_sessions"] == ["2026-01-02", "2026-01-06"]
    assert old["calendar_first_received_at"] == "2026-01-02T20:00:00+00:00"
    assert old["calendar_verified_at"] == cutoff.isoformat()
    for receipts in ((None, None), (cutoff, None), (cutoff, _instant("2026-01-06"))):
        untrusted = _read(_TREASURY, fixture, cutoff=cutoff, sessions=revised_days,
                          calendar_revision="r2", calendar_receipts=receipts)
        assert untrusted["records"] == old["records"]
        assert not untrusted["publication_sessions"]
        assert untrusted["calendar_revision"] is None
        assert untrusted["calendar_first_received_at"] is None
        assert untrusted["calendar_verified_at"] is None
        assert untrusted["freshness"] == "UNKNOWN"
    later = _instant("2026-01-06")
    revised = _read(_TREASURY, fixture, cutoff=later, sessions=revised_days, calendar_revision="r2",
                    calendar_receipts=(cutoff, later))
    assert revised["publication_sessions"] == ["2026-01-02", "2026-01-05", "2026-01-06"]
    assert revised["calendar_verified_at"] == later.isoformat()


def test_treasury_duplicate_conflict_does_not_merge_and_rejects_wrong_year():
    fixture = _fixture("treasury_2026.html", "2026-01-05")
    raw = fixture.content.replace(
        b"</tbody>", b"<tr><td>01/05/2026</td><td>3.70</td><td>3.84</td><td>4.1</td></tr></tbody>",
    )
    result = _read(_TREASURY, FixtureRevision(raw, fixture.first_received_at, fixture.verified_at))
    assert result["availability"] == "PARTIAL"
    assert [row["observed_on"] for row in result["records"]] == ["2026-01-02"]
    result = _read(_TREASURY, _fixture("treasury_2025.html", "2026-01-05"))
    assert result["availability"] == "MISSING"
    assert result["error_code"] == "INVALID_SOURCE"


def test_treasury_future_receipt_row_cannot_be_made_applicable_by_later_cutoff():
    fixture = _fixture("treasury_2026.html", "2026-01-02")
    result = _read(_TREASURY, fixture, cutoff=_instant("2026-01-05"))
    assert [row["observed_on"] for row in result["records"]] == ["2026-01-02"]
    assert result["availability"] == "PARTIAL"


def test_treasury_malformed_tenor_does_not_discard_the_other_tenor():
    fixture = _fixture("treasury_2026.html", "2026-01-05")
    raw = fixture.content.replace(b"3.55", b"inf").replace(b"N/A", b"-0.20")
    latest = _read(_TREASURY, FixtureRevision(raw, _instant(), _instant()))
    row = latest["records"][0]
    assert row["observed_on"] == "2026-01-05"
    assert row["yield_2y_pct"] is None and row["yield_10y_pct"] == -0.20
    assert latest["availability"] == "PARTIAL"


def test_treasury_partial_rollback_keeps_newer_observation_but_accepts_same_day_correction():
    initial = _fixture("treasury_2026.html", "2026-01-05")
    malformed = initial.content.replace(b"01/05/2026", b"garbage")
    later = _instant("2026-01-20")
    result = _read(_TREASURY, initial, FixtureRevision(malformed, later, later))
    assert result["availability"] == "PARTIAL"
    assert result["verified_at"] == initial.verified_at.isoformat()
    assert [row["observed_on"] for row in result["records"]] == ["2026-01-05", "2026-01-02"]
    correction = initial.content.replace(b"3.55", b"3.57")
    result = _read(_TREASURY, initial, FixtureRevision(correction, later, later))
    assert result["verified_at"] == later.isoformat()
    assert result["records"][0]["yield_2y_pct"] == 3.57


def test_fed_target_uses_applicable_row_and_not_receipt_or_point_level():
    fixture = _fixture("fed_target.html", "2026-01-02")
    before = _read(_TARGET, fixture, cutoff=_instant("2026-01-05"))["records"]
    after = _read(_TARGET, fixture, cutoff=_instant("2026-01-06"))["records"]
    assert [(r["observed_on"], r["lower_pct"], r["upper_pct"]) for r in before] == [
        ("2025-12-11", 3.5, 3.75),
    ]
    assert after[0]["observed_on"] == "2026-01-06"
    assert after[0]["date_precision"] == "DAY"
    assert after[0]["published_at"] is None
    invalid = fixture.content.replace(b"3.25&ndash;3.50", b"3.5")
    result = _read(_TARGET, fixture, FixtureRevision(invalid, _instant(), _instant()))
    assert result["records"] == []
    assert result["error_code"] == "NO_USABLE_RECORDS"


def test_fed_target_older_table_cannot_replace_newer_applicable_observation():
    fixture = _fixture("fed_target.html", "2026-01-05")
    raw = fixture.content.replace(b"January 6", b"January 4")
    result = _read(_TARGET, fixture, FixtureRevision(raw, _instant(), _instant()))
    assert result["records"][0]["observed_on"] == "2026-01-06"
    assert result["verified_at"] == fixture.verified_at.isoformat()
    assert result["availability"] == "PARTIAL"


@pytest.mark.parametrize("level", [b"0 to 1/4", b"0%-0.25%"])
def test_fed_target_supports_explicit_zero_to_quarter_range(level):
    fixture = _fixture("fed_target.html", "2026-01-05")
    raw = fixture.content.replace(b"3.25&ndash;3.50", level)
    row = _read(_TARGET, FixtureRevision(raw, _instant(), _instant()))["records"][0]
    assert (row["lower_pct"], row["upper_pct"]) == (0, 0.25)


def test_fomc_cross_month_decision_has_no_inferred_time_and_matches_official_id():
    initial = _fixture("fomc_calendar.html", "2026-01-04")
    old = _read(_CALENDAR, initial)["records"]
    assert [(row["date"], row["starts_at"], row["certainty"]) for row in old] == [
        ("2026-01-28", None, "TENTATIVE"), ("2026-05-01", None, "TENTATIVE"),
    ]
    assert old[0]["identity_scope"] == "REVISION"
    assert old[1]["meeting_start_date"] == "2026-04-30"
    assert old[1]["identity_scope"] == "OFFICIAL"
    raw = initial.content.replace(b' data-meeting-id="fixture-regular-slot-02"',
                                  b' data-meeting-id="fixture-regular-slot-02"'
                                  b' data-decision-date="2026-04-30"')
    updated = _read(_CALENDAR, initial, FixtureRevision(raw, _instant(), _instant()))
    record = _by_id(updated)["fixture-regular-slot-02"]
    assert (record["date"], record["starts_at"], record["certainty"]) == (
        "2026-04-30", None, "SCHEDULED",
    )
    assert record["original"]["date"] == "2026-05-01"
    assert record["original"]["content_sha256"] == old[1]["content_sha256"]


def test_unidentified_fomc_edit_retains_both_revisions_but_neither_date_is_eligible():
    initial = _fixture("fomc_calendar.html", "2026-01-04")
    initial = FixtureRevision(initial.content.replace(
        b' data-meeting-id="fixture-regular-slot-02"', b"",
    ), initial.first_received_at, initial.verified_at)
    raw = initial.content.replace(b"27&ndash;28", b"26&ndash;27")
    result = _read(_CALENDAR, initial, FixtureRevision(raw, _instant(), _instant()))
    conflict = [row for row in result["records"] if row["status"] == "CONFLICT"]
    assert {row["date"] for row in conflict} == {"2026-01-27", "2026-01-28"}
    assert len({row["content_sha256"] for row in conflict}) == 2
    assert all("original" not in row for row in conflict)
    assert [row["date"] for row in result["records"] if row["status"] == "SCHEDULED"] == [
        "2026-05-01",
    ]
    assert result["availability"] == "PARTIAL"


def test_unidentified_fomc_edit_across_new_year_cannot_promote_replacement():
    def meeting(year, month, days, attributes=""):
        return (f"<h4>{year} FOMC Meetings</h4><div class='fomc-meeting' {attributes}>"
                f"<div class='fomc-meeting__month'>{month}</div>"
                f"<div class='fomc-meeting__date'>{days}</div></div>")

    first, second = _instant("2026-12-01"), _instant("2026-12-02")
    old = meeting(2026, "December", "30-31").encode()
    new = (meeting(2027, "January", "1-2")
           + meeting(2027, "February", "2-3", "data-meeting-id='official'")).encode()
    result = _read(_CALENDAR, FixtureRevision(old, first, first),
                   FixtureRevision(new, second, second), cutoff=second)
    rows = {row["date"]: row for row in result["records"]}
    previous, replacement = rows["2026-12-31"], rows["2027-01-02"]
    assert previous["status"] == replacement["status"] == "CONFLICT"
    assert previous["content_sha256"] != replacement["content_sha256"]
    assert "original" not in replacement
    assert rows["2027-02-03"]["status"] == "SCHEDULED"


def test_bls_zones_date_only_folding_revisions_and_cancellation():
    before = _fixture("bls_initial.ics", "2026-01-05")
    after = _fixture("bls_updated.ics", "2026-01-20")
    old = _by_id(_read(_BLS, before))
    assert set(old) == {"cpi-feb@fixture.invalid", "jobs-mar@fixture.invalid",
                        "cpi-apr@fixture.invalid"}
    assert old["cpi-feb@fixture.invalid"]["starts_at"] == "2026-02-11T13:30:00+00:00"
    jobs = old["jobs-mar@fixture.invalid"]
    assert (jobs["event_kind"], jobs["date"], jobs["date_precision"], jobs["starts_at"],
            jobs["reference_period"]) == ("EMPLOYMENT", "2026-03-13", "DAY", None, "2026-02")
    assert old["cpi-apr@fixture.invalid"]["starts_at"] == "2026-04-10T12:30:00+00:00"
    assert old["cpi-apr@fixture.invalid"]["certainty"] == "CONFIRMED"
    current = _by_id(_read(_BLS, after, before))
    cpi = current["cpi-feb@fixture.invalid"]
    assert cpi["starts_at"] == "2026-02-12T13:30:00+00:00"
    assert cpi["original"]["starts_at"] == "2026-02-11T13:30:00+00:00"
    assert cpi["original"]["first_received_at"] == before.first_received_at.isoformat()
    assert cpi["published_at"] is None  # DTSTAMP dates the revision, not publication.
    jobs = current["jobs-mar@fixture.invalid"]
    assert jobs["status"] == "CANCELLED" and jobs["original"]["date"] == "2026-03-13"


@pytest.mark.parametrize("value", ["20260308T023000", "20261101T013000"])
def test_bls_rejects_nonexistent_or_ambiguous_eastern_wall_time(value):
    fixture = _ical(
        f"UID:wall\nSUMMARY:Consumer Price Index\nDTSTART;TZID=America/New_York:{value}",
        "UID:offset\nSUMMARY:Employment Situation\nDTSTART:20261101T013000-0500",
    )
    result = _read(_BLS, fixture)
    records = _by_id(result)
    assert records["wall"]["status"] == "CONFLICT" and records["wall"]["date"] is None
    assert records["offset"]["starts_at"] == "2026-11-01T06:30:00+00:00"
    assert result["availability"] == "PARTIAL"


def test_bls_unordered_edit_and_silence_are_not_verified_reschedule_or_cancellation():
    initial = _fixture("bls_initial.ics", "2026-01-05")
    update = _ical("UID:cpi-feb@fixture.invalid\nSEQUENCE:0\nSUMMARY:Consumer Price Index\n"
                   "DTSTART:20260218T133000Z")
    result = _by_id(_read(_BLS, initial, update))
    assert result["cpi-feb@fixture.invalid"]["status"] == "CONFLICT"
    assert "original" not in result["cpi-feb@fixture.invalid"]
    assert result["cpi-feb@fixture.invalid"]["conflicting"]["date"] == "2026-02-18"
    assert result["cpi-feb@fixture.invalid"]["conflicting"]["content_sha256"] == (
        hashlib.sha256(update.content).hexdigest()
    )
    assert result["jobs-mar@fixture.invalid"]["status"] == "CONFLICT"


def test_bls_duplicate_uid_in_one_document_preserves_distinct_record_ids():
    fixture = _ical(
        "UID:same\nSEQUENCE:0\nSUMMARY:Consumer Price Index\nDTSTART:20260208T133000Z",
        "UID:same\nSEQUENCE:1\nSUMMARY:Consumer Price Index\nDTSTART:20260209T133000Z",
    )
    row = _by_id(_read(_BLS, fixture))["same"]
    assert row["date"] == "2026-02-09"
    assert row["original"]["date"] == "2026-02-08"
    assert row["original"]["record_id"] != row["record_id"]


def test_bls_late_receipt_of_lower_sequence_does_not_reverse_a_reschedule():
    initial = _fixture("bls_initial.ics", "2026-01-05")
    revised = _fixture("bls_updated.ics", "2026-01-20")
    older = _ical("UID:cpi-feb@fixture.invalid\nSEQUENCE:0\nSUMMARY:Consumer Price Index\n"
                  "DTSTART:20260218T133000Z")
    row = _by_id(_read(_BLS, initial, revised, older))["cpi-feb@fixture.invalid"]
    assert row["date"] == "2026-02-12"
    assert row["verified_at"] == revised.verified_at.isoformat()


def test_bls_lower_sequence_cannot_clear_newer_dst_conflict():
    def revision(day, sequence, starts):
        return _ical(f"UID:same\nSUMMARY:Consumer Price Index\n"
                     f"SEQUENCE:{sequence}\nDTSTART:{starts}", received=_instant(day))

    initial = revision("2026-01-05", 0, "20260208T133000Z")
    bad = revision("2026-01-10", 2, "20260308T023000")
    older = revision("2026-01-15", 1, "20260209T133000Z")
    row = _by_id(_read(_BLS, initial, bad, older))["same"]
    assert (row["status"], row["sequence"], row["date"]) == ("CONFLICT", 2, None)
    assert row["verified_at"] == bad.verified_at.isoformat()
    assert row["original"]["date"] == "2026-02-08"
    repaired = revision("2026-01-20", 3, "20260210T133000Z")
    row = _by_id(_read(_BLS, initial, bad, older, repaired))["same"]
    assert (row["status"], row["sequence"], row["date"]) == ("SCHEDULED", 3, "2026-02-10")
    assert row["original"]["date"] == "2026-02-08"


def test_bls_ical_method_cancel_can_resolve_by_uid_without_inventing_dates():
    initial = _fixture("bls_initial.ics", "2026-01-05")
    update = _ical("UID:jobs-mar@fixture.invalid\nSEQUENCE:2", method="METHOD:CANCEL\n")
    result = _by_id(_read(_BLS, initial, update))
    row = result["jobs-mar@fixture.invalid"]
    assert row["event_kind"] == "EMPLOYMENT" and row["status"] == "CANCELLED"
    assert row["date"] is None and row["original"]["date"] == "2026-03-13"
    for key in ("cpi-feb@fixture.invalid", "cpi-apr@fixture.invalid"):
        assert result[key]["status"] == "SCHEDULED"
        assert result[key]["verified_at"] == initial.verified_at.isoformat()


def test_bls_truncation_preserves_nearest_eligible_event_per_series():
    fixture = _ical(
        *(f"UID:elapsed-{i}\nSUMMARY:Consumer Price Index\nDTSTART:20260121T133000Z"
          for i in range(16)),
        *(f"UID:future-{i}\nSUMMARY:Consumer Price Index\nDTSTART:20260122T133000Z"
          for i in range(20)),
        "UID:exact-cutoff\nSUMMARY:Consumer Price Index\nDTSTART:20260121T200000Z",
        "UID:jobs-day-90\nSUMMARY:Employment Situation\nDTSTART:20260421T123000Z",
        "UID:jobs-day-91\nSUMMARY:Employment Situation\nDTSTART:20260422T123000Z",
    )
    result = _read(_BLS, fixture)
    assert result["records_truncated"]
    assert [row["event_id"] for row in result["records"][:2]] == ["future-0", "jobs-day-90"]
    assert all(row["event_id"] != "jobs-day-91" for row in result["records"])


def test_bls_date_only_today_outranks_timed_events_through_eastern_midnight():
    fixture = _ical(
        "UID:today\nSUMMARY:Consumer Price Index\nDTSTART;VALUE=DATE:20260121",
        "UID:tomorrow\nSUMMARY:Consumer Price Index\nDTSTART:20260122T133000Z",
    )
    before = _read(_BLS, fixture, cutoff=_instant("2026-01-22", "04:59:59"))
    after = _read(_BLS, fixture, cutoff=_instant("2026-01-22", "05:00:00"))
    assert [row["event_id"] for row in before["records"]] == ["today", "tomorrow"]
    assert [row["event_id"] for row in after["records"]] == ["tomorrow", "today"]


def test_receipt_clock_excludes_later_corrections_and_unchanged_bytes_keep_first_receipt():
    initial = _fixture("bls_initial.ics", "2026-01-05")
    updated = _fixture("bls_updated.ics", "2026-01-20")
    repeat = _fixture("bls_initial.ics", "2026-01-10")
    settled = _read(_BLS, repeat, updated, initial, cutoff=_instant("2026-01-15"))
    assert settled["first_received_at"] == initial.first_received_at.isoformat()
    assert settled["verified_at"] == repeat.verified_at.isoformat()
    assert _by_id(settled)["jobs-mar@fixture.invalid"]["status"] == "SCHEDULED"
    later = _read(_BLS, updated, cutoff=_instant("2026-01-15"))
    assert later["error_code"] == "EVIDENCE_AFTER_CUTOFF"
    forced = _read(_BLS, initial, mode="fetch_latest", fetch_allowed=True)
    assert forced["available"] and forced["refresh_outcome"] == "NOT_PERMITTED"
    assert forced["verified_at"] == initial.verified_at.isoformat()


def test_invalid_receipt_calendar_and_malformed_refresh_are_typed():
    fixture = _fixture("treasury_2026.html", "2026-01-05")
    inverted = FixtureRevision(fixture.content, _instant(), _instant("2026-01-05"))
    assert _read(_TREASURY, inverted)["error_code"] == "INVALID_RECEIPT"
    assert _read(_TREASURY, fixture, sessions=(date(2026, 1, 2),))["error_code"] == (
        "INVALID_PUBLICATION_CALENDAR"
    )
    malformed = FixtureRevision(b"<html>not the table</html>", _instant(), _instant())
    result = _read(_TREASURY, fixture, malformed)
    assert result["availability"] == "PARTIAL"
    assert result["content_sha256"] == hashlib.sha256(fixture.content).hexdigest()


def test_bounds_for_bytes_revision_count_output_and_deadline(monkeypatch):
    fixture = _fixture("treasury_2026.html", "2026-01-05")
    large = FixtureRevision(b"x" * (macro_sources.MAX_SOURCE_BYTES + 1), _instant(), _instant())
    assert _read(_TREASURY, large)["error_code"] == "SOURCE_TOO_LARGE"
    assert _read(_TREASURY, *([fixture] * 5))["error_code"] == "TOO_MANY_REVISIONS"
    assert _read(_TREASURY, fixture, deadline=0)["error_code"] == "DEADLINE_EXCEEDED"
    many = _ical(*(f"UID:test{i}\nSUMMARY:Consumer Price Index\nDTSTART;VALUE=DATE:20260301"
                   for i in range(100)))
    normalized = _read(_BLS, many)
    assert len(normalized["records"]) <= macro_sources.MAX_RECORDS
    assert normalized["records_truncated"]
    assert len(json.dumps(normalized, separators=(",", ":"), allow_nan=False).encode()) <= (
        macro_sources.MAX_SNAPSHOT_BYTES
    )
    # Prove the per-source cap is enforced even when the caller's budget is larger.
    ticks = iter([2.0, 5.0])
    monkeypatch.setattr(macro_sources.time, "monotonic", lambda: next(ticks))
    assert _read(_TREASURY, fixture, deadline=100)["error_code"] == "DEADLINE_EXCEEDED"
