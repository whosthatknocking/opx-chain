"""Offline contract fixtures for the first-party OFR publication adapter."""
# pylint: disable=missing-function-docstring,missing-class-docstring
# pylint: disable=protected-access,redefined-outer-name

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import gzip
import json
from threading import Event
import time

import httpx
import pytest

from opx_chain import ofr_credit_funding as ofr
from opx_chain.providers import benchmark_history

_NOW = datetime(2026, 10, 28, 16, tzinfo=timezone.utc)
_DAY = date(2026, 10, 26)
_EPOCH = date(1970, 1, 1)


def _stamp(day):
    return (day - _EPOCH).days * 86_400_000


def _archive(day=_DAY, credit=-0.12512345, funding=0):
    return {"Credit": {"data": [[_stamp(day), credit]]},
            "Funding": {"data": [[_stamp(day), funding]]},
            "Volatility": {"data": "not acquired"}, "FSI": {"data": "not acquired"}}


def _statuses(result):
    return [result.series[key].refresh_status for key in ofr.OFR_SERIES_IDS]


class _Fixture:
    def __init__(self, path, monkeypatch):
        self.path = path
        self.now = _NOW
        self.payload = _archive()
        self.error = None
        self.calls = []
        monkeypatch.setattr(ofr, "utc_now", lambda: self.now)
        monkeypatch.setattr(ofr, "_fetch", self.fetch)

    def fetch(self, latest_allowed, deadline):
        self.calls.append((latest_allowed, deadline))
        assert time.monotonic() < deadline
        if self.error:
            raise ofr.BenchmarkSeriesError(self.error)
        return ofr._parse(json.dumps(self.payload).encode(), latest_allowed)

    def request(self, mode="fetch_latest", **overrides):
        request = ofr.OfrCreditFundingRequest(
            self.now, time.monotonic() + 4, mode,
            network_scope=ofr.ApprovedNetworkScope(
                ofr.OFR_PROVIDER_ID, ofr.OFR_SOURCE_ID, ofr.OFR_SOURCE_URL, "approval"),
            cache_dir=self.path)
        return replace(request, **overrides)

    def get(self, mode="fetch_latest", **overrides):
        return ofr.acquire_ofr_credit_funding(self.request(mode, **overrides))


@pytest.fixture
def source(tmp_path, monkeypatch):
    return _Fixture(tmp_path / "isolated-ofr", monkeypatch)


def test_pure_capability_and_unapproved_no_write(source):
    capability = ofr.ofr_credit_funding_capability()
    assert (capability.source_id, capability.provider_id, capability.unit) == (
        "ofr_credit_funding", "ofr_fsi", "INDEX_CONTRIBUTION")
    assert capability.series_ids == ("Credit", "Funding")
    assert capability.fetch_modes == ("reuse_only", "reuse_or_fetch", "fetch_latest")
    result = source.get("reuse_only")
    assert _statuses(result) == ["NOT_REQUESTED"] * 2
    assert result.series["Credit"].error_code == "MISSING_SOURCE"
    for approval in (
        None,
        ofr.ApprovedNetworkScope(capability.provider_id, "Credit", capability.source_url, "ref"),
        ofr.ApprovedNetworkScope(capability.provider_id, capability.source_id,
                                 capability.source_url + "?redirect=1", "ref"),
        ofr.ApprovedNetworkScope(capability.provider_id, capability.source_id,
                                 capability.source_url, " "),
    ):
        denied = source.get(network_scope=approval)
        assert _statuses(denied) == ["NOT_PERMITTED"] * 2
        assert denied.series["Funding"].error_code == "SOURCE_NOT_APPROVED"
    assert not source.calls and not source.path.exists()


@pytest.mark.parametrize("overrides", [
    {"acquisition_started_at": _NOW.replace(tzinfo=None)},
    {"deadline_monotonic": False},
    {"deadline_monotonic": float("inf")},
    {"deadline_monotonic": 10 ** 400},
    {"target_observation_date": _NOW},
    {"target_observation_date": _NOW.date() + timedelta(days=1)},
    {"fetch_mode": "auto"},
])
def test_rejects_invalid_request_without_io(source, overrides):
    result = source.get(**overrides)
    assert result.series["Credit"].error_code == "INVALID_REQUEST"
    assert not source.calls and not source.path.exists()


def test_exact_independent_dates_signed_zero_and_clocks(source):
    source.payload["Funding"]["data"].insert(0, [_stamp(_DAY + timedelta(days=1)), 0])
    source.payload["Credit"]["data"].append([_stamp(_DAY), -0.12512345])
    result = source.get()
    assert _statuses(result) == ["SUCCEEDED"] * 2
    credit, funding = [result.series[key].observation for key in ofr.OFR_SERIES_IDS]
    assert (credit.observation_date, credit.value) == (_DAY, -0.12512345)
    assert (funding.observation_date, funding.value) == (_DAY + timedelta(days=1), 0.0)
    assert result.last_attempt_at == credit.first_received_at == credit.verified_at == _NOW
    assert credit.published_at is funding.published_at is None
    assert credit.to_dict()["observation_date"] == _DAY.isoformat()
    assert credit.to_dict()["verified_at"] == _NOW.isoformat()
    assert credit.to_dict()["source_url"] == ofr.OFR_SOURCE_URL
    assert "Volatility" not in (source.path / "state.json").read_text()
    assert source.get("reuse_only").series["Credit"].observation == credit
    assert len(source.calls) == 1


@pytest.mark.parametrize("bad_row", [
    [True, 1],
    [_stamp(_DAY) + 1, 1],
    [str(_stamp(_DAY)), 1],
    [float(_stamp(_DAY)), 1],
    [_stamp(_DAY) // 1000, 1],
    [_stamp(_NOW.date() + timedelta(days=1)), 1],
    [_stamp(_DAY), True],
    [_stamp(_DAY), "1"],
    [_stamp(_DAY), None],
    [_stamp(_DAY), float("inf")],
    [_stamp(_DAY), float("nan")],
    [_stamp(_DAY), 10 ** 400],
    [_stamp(_DAY), 0, 2],
    [_stamp(_DAY)],
])
def test_malformed_component_cannot_replace_retained_other_leg_updates(source, bad_row):
    original = source.get().series["Funding"].observation
    source.now += timedelta(minutes=15)
    source.payload = _archive(credit=-0.75)
    source.payload["Funding"]["data"] = [bad_row]
    result = source.get()
    assert _statuses(result) == ["SUCCEEDED", "FAILED"]
    assert result.series["Credit"].observation.value == -0.75
    assert result.series["Funding"].error_code == "INVALID_SOURCE"
    assert result.series["Funding"].observation == original


def test_rejects_duplicates_compares_exact_numeric_values_and_ignores_aliases(source):
    document = ('{"Credit":{"data":[[%d,0.12345678901234567890],'
                '[%d,0.12345678901234567891]]},"Funding":{"data":[[%d,0]]}}'
                % ((_stamp(_DAY),) * 3)).encode()
    assert ofr._parse(document, _DAY) == {
        "Credit": {"error_code": "INVALID_SOURCE"},
        "Funding": {"point": (_DAY.isoformat(), 0.0)},
    }
    archive = _archive()
    archive["credit"] = archive.pop("Credit")
    archive["Funding"]["data"] = []
    source.payload = archive
    result = source.get()
    assert _statuses(result) == ["FAILED", "FAILED"]
    assert {part.error_code for part in result.series.values()} == {"MISSING_SOURCE"}
    repeated = b'{"Credit":{"data":[]},"Credit":{"data":[]},"Funding":{"data":[]}}'
    assert ofr._parse(repeated, _DAY)["Credit"] == {"error_code": "INVALID_SOURCE"}
    enormous = ('{"Credit":{"data":[[%d,%s]]},"Funding":{"data":[[%d,-1]]}}'
                % (_stamp(_DAY), "9" * 5000, _stamp(_DAY))).encode()
    result = ofr._parse(enormous, _DAY)
    assert result["Credit"] == {"error_code": "INVALID_SOURCE"}
    assert result["Funding"] == {"point": (_DAY.isoformat(), -1.0)}


def test_unchanged_receipt_correction_reversion_and_cutoff(source):
    original = source.get().series["Credit"].observation
    source.now += timedelta(minutes=15)
    unchanged = source.get().series["Credit"].observation
    assert unchanged.source_revision == original.source_revision
    assert unchanged.first_received_at == original.first_received_at
    assert unchanged.verified_at == source.now > original.verified_at
    source.now += timedelta(minutes=15)
    source.payload = _archive(credit=1.75)
    corrected = source.get().series["Credit"].observation
    source.now += timedelta(minutes=15)
    source.payload = _archive()
    reverted = source.get().series["Credit"].observation
    assert len({original.source_revision, corrected.source_revision, reverted.source_revision}) == 3
    assert reverted.content_sha256 == original.content_sha256 != corrected.content_sha256
    assert reverted.first_received_at == source.now
    for obs in (original, unchanged, corrected, reverted):
        replay = source.get("reuse_only", acquisition_started_at=obs.verified_at)
        assert replay.series["Credit"].observation == obs
        assert replay.last_attempt_at == obs.verified_at
    before = original.first_received_at - timedelta(microseconds=1)
    empty = source.get("reuse_only", acquisition_started_at=before)
    assert empty.series["Credit"].observation is empty.last_attempt_at is None
    assert source.get(acquisition_started_at=before).series["Credit"].error_code == (
        "HISTORICAL_REPLAY_ONLY")
    assert len(source.calls) == 4


def test_unknown_auto_clock_counts_failed_attempt_across_instances(source):
    source.error = "SOURCE_ERROR"
    assert _statuses(source.get("reuse_or_fetch")) == ["FAILED"] * 2
    source.now += timedelta(hours=23, minutes=59)
    source.error = None
    result = source.get("reuse_or_fetch")
    assert _statuses(result) == ["THROTTLED"] * 2
    assert result.last_attempt_at == _NOW
    source.now += timedelta(minutes=1)
    assert _statuses(source.get("reuse_or_fetch")) == ["SUCCEEDED"] * 2
    source.now += timedelta(hours=1)
    # The successful verification supports reuse; it creates no freshness field.
    result = source.get("reuse_or_fetch")
    assert _statuses(result) == ["REUSED"] * 2
    assert result.series["Credit"].observation.published_at is None
    assert len(source.calls) == 2


def test_verified_target_and_fetch_latest_use_short_throttle(source):
    assert _statuses(source.get()) == ["SUCCEEDED"] * 2
    source.now += timedelta(minutes=14)
    assert _statuses(source.get("reuse_or_fetch", target_observation_date=_DAY)) == ["REUSED"] * 2
    target = _DAY + timedelta(days=1)
    assert _statuses(source.get("reuse_or_fetch", target_observation_date=target)) == [
        "THROTTLED"] * 2
    source.now += timedelta(minutes=1)
    assert _statuses(source.get("reuse_or_fetch", target_observation_date=target)) == [
        "SUCCEEDED"] * 2
    source.now += timedelta(minutes=15)
    assert _statuses(source.get()) == ["SUCCEEDED"] * 2
    assert len(source.calls) == 3


def test_regressing_or_failed_refresh_never_advances_verification(source):
    original = source.get().series["Credit"].observation
    source.now += timedelta(minutes=15)
    source.payload = _archive(day=_DAY - timedelta(days=1))
    result = source.get()
    assert result.series["Credit"] == ofr.OfrComponentResult(original, "FAILED", "INVALID_SOURCE")
    source.now += timedelta(minutes=15)
    source.error = "THROTTLED"
    result = source.get()
    assert result.series["Credit"] == ofr.OfrComponentResult(original, "THROTTLED", "THROTTLED")
    assert result.last_attempt_at == source.now


def test_expired_budget_returns_retained_without_a_new_attempt(source):
    original = source.get().series["Credit"].observation
    source.now += timedelta(days=1)
    result = source.get(deadline_monotonic=time.monotonic() - 1)
    assert result.series["Credit"] == ofr.OfrComponentResult(
        original, "FAILED", "DEADLINE_EXCEEDED")
    assert result.last_attempt_at == _NOW and len(source.calls) == 1


def test_rechecks_live_window_under_lock(source, monkeypatch):
    acquire_lock = ofr.acquire_nonblocking_file_lock

    def slow_lock(path):
        lock = acquire_lock(path)
        source.now += timedelta(seconds=11)
        return lock

    monkeypatch.setattr(ofr, "acquire_nonblocking_file_lock", slow_lock)
    result = source.get()
    assert result.series["Credit"].error_code == "HISTORICAL_REPLAY_ONLY"
    assert not source.calls and not (source.path / "state.json").exists()


def test_replay_does_not_wait_or_write_during_single_flight(source, monkeypatch):
    in_worker, release = Event(), Event()

    def fetch(latest_allowed, deadline):
        in_worker.set()
        assert release.wait(timeout=2)
        source.now += timedelta(milliseconds=100)
        return source.fetch(latest_allowed, deadline)

    monkeypatch.setattr(ofr, "_fetch", fetch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        owner = pool.submit(source.get)
        assert in_worker.wait(timeout=2)
        reader = source.request("reuse_only")
        follower = pool.submit(source.get)
        try:
            readback = ofr.acquire_ofr_credit_funding(reader)
            assert _statuses(readback) == ["NOT_REQUESTED"] * 2
            assert readback.series["Credit"].observation is None
        finally:
            release.set()
        assert _statuses(owner.result(timeout=3)) == ["SUCCEEDED"] * 2
        assert _statuses(follower.result(timeout=3)) == ["REUSED"] * 2
    assert len(source.calls) == 1


def test_bounded_history_and_corrupt_cache_fail_closed(source):
    for _ in range(18):
        assert _statuses(source.get()) == ["SUCCEEDED"] * 2
        source.now += timedelta(minutes=15)
    state = source.path / "state.json"
    payload = json.loads(state.read_bytes())
    assert len(payload["history"]["Credit"]) == len(payload["attempts"]) == 16
    old = source.get("reuse_only", acquisition_started_at=_NOW)
    assert old.series["Credit"].observation is None
    payload["history"]["Credit"][-1]["value"] = -123.0
    state.write_text(json.dumps(payload))
    assert source.get().series["Credit"].error_code == "CACHE_ERROR"
    assert len(source.calls) == 18


@pytest.mark.parametrize("response_status, encoding, expected", [
    (200, "gzip", None),
    (302, "identity", "SOURCE_ERROR"),
    (429, "identity", "THROTTLED"),
    (200, "gzip", "SOURCE_TOO_LARGE"),
])
def test_real_bounded_transport_with_offline_http_fixture(
        tmp_path, monkeypatch, response_status, encoding, expected):
    calls = []
    original = httpx.Client
    raw = (b"x" * (ofr.MAX_SOURCE_BYTES + 1) if expected == "SOURCE_TOO_LARGE"
           else json.dumps(_archive()).encode())

    class FixtureStream(httpx.SyncByteStream):
        def __iter__(self):
            yield gzip.compress(raw) if encoding == "gzip" else raw

    def handle(request):
        calls.append(request)
        return httpx.Response(
            response_status, stream=FixtureStream(),
            headers={"Content-Encoding": encoding, "Location": "https://example.invalid"})

    def client(**kwargs):
        assert kwargs["trust_env"] is kwargs["follow_redirects"] is False
        return original(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(benchmark_history.httpx, "Client", client)
    output = tmp_path / "worker.json"
    ofr._worker(str(output), _NOW.date(), time.monotonic() + 3)
    assert len(calls) == 1
    assert str(calls[0].url) == ofr.OFR_SOURCE_URL
    assert calls[0].method == "GET" and "Authorization" not in calls[0].headers
    record = json.loads(output.read_bytes())
    if expected:
        assert record == {"error_code": expected}
    else:
        assert record["Credit"]["point"] == [_DAY.isoformat(), -0.12512345]


def test_worker_killed_at_deadline(monkeypatch):
    # Use a spawn-picklable offline worker that would outlive the deadline.
    monkeypatch.setattr(ofr, "_worker", _never_finishes)
    with pytest.raises(ofr.BenchmarkSeriesError, match="DEADLINE_EXCEEDED"):
        ofr._fetch(_DAY, time.monotonic() + 0.2)


def _never_finishes(*_args):
    time.sleep(10)
