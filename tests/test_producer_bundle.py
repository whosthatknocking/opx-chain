"""Producer-owned portable export/import, with no provider or strategy effects."""

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil

import pandas as pd
import pytest

from conftest import make_option_chain_frame
from opx_chain import SCHEMA_VERSION
from opx_chain.export import prepare_export_frame
from opx_chain.integrity import OptionChainDataIntegrityError
from opx_chain.iv_history import IVHistoryStore
from opx_chain.price_history import PriceHistoryStore
from opx_chain.producer_bundle import (
    HistorySnapshotWindow,
    capture_history_component,
    encode_history_component,
    export_producer_bundle,
    import_producer_bundle,
)
from opx_chain.storage.filesystem import FilesystemBackend
from opx_chain.storage.models import DatasetWrite, RunContext, RunSummary, TickerFetchResult
from opx_chain.storage.serializers import get_serializer
from opx_chain.storage.sqlite_indexed import SqliteIndexedBackend

SCOPE = {"provider": "marketdata", "entitlement": "test-credential-scope"}
PREFIX = b"OPX-PRODUCER-1\n"


@pytest.fixture(name="retained", params=["fs", "sqlite"])
def _retained(tmp_path, request):
    root = tmp_path / "runs"
    if request.param == "fs":
        backend = FilesystemBackend(root, tmp_path / "debug")
    else:
        backend = SqliteIndexedBackend(tmp_path / "fixture.db", root, tmp_path / "debug")
    tickers = ("SYNTH",)
    run = backend.create_run(RunContext(SCOPE["provider"], tickers, "test", "fixture"))
    frame = make_option_chain_frame(rows=2, ticker=tickers[0], provider=SCOPE["provider"])
    frame["bid_size"] = pd.array([0, None], dtype="Int64")
    frame["ask_size"] = pd.array([2**53 - 1, 7], dtype="Int64")
    backend.record_ticker_result(run, TickerFetchResult(tickers[0], 2, 2, 2, 0, 1, "ok"))
    dataset = backend.write_dataset(run, DatasetWrite(frame, SCOPE["provider"], SCHEMA_VERSION))
    backend.finalize_run(run, RunSummary(status="complete"))
    return backend, root, dataset, datetime.now(timezone.utc)


def snapshot(retained, **changes):
    """Export fixture bytes with explicit component availability."""
    backend, root, dataset, cutoff = retained
    components = {
        "event_snapshot": "not_configured",
        "price_context": "missing",
        "iv_history": "compacted",
        "price_history": "missing",
        **changes,
    }
    return export_producer_bundle(
        backend,
        dataset.dataset_id,
        runs_root=root,
        as_of=cutoff,
        entitlement=SCOPE["entitlement"],
        components=components,
    )


def history_row(kind, cutoff):
    """A dated price or IV row at the inclusive observation boundary."""
    row = {"provider": SCOPE["provider"], "ticker": "SYNTH", "fetched_at": cutoff.isoformat()}
    day = cutoff.date().isoformat()
    if kind == "price_history":
        return row | {
            "date": day, "open": 100, "high": 102, "low": 98, "close": 101, "volume": 1000,
        }
    return row | {
        "observation_date": day,
        "option_type": "ALL",
        "delta_bucket": "ALL",
        "dte_bucket": "ALL",
        "representative_iv": 0.4,
        "observation_count": 12,
    }


def test_round_trip_retains_original_bytes_and_provenance_without_source_directory(retained):
    """Offline readers can recover verified artifacts after the source is removed."""
    backend, root, dataset, cutoff = retained
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    history = encode_history_component(
        "price_history",
        provider=SCOPE["provider"],
        observed_at=cutoff,
        records=[history_row("price_history", cutoff)],
    )
    content = snapshot(retained, price_history=history)
    assert snapshot(retained, price_history=history) == content
    assert {path: path.read_bytes() for path in before} == before
    original = backend.load_validated_option_chain_dataset(dataset.dataset_id)
    original_hash = sha256(Path(dataset.location).read_bytes()).hexdigest()
    shutil.rmtree(root)
    bundle = import_producer_bundle(
        content,
        dataset_id=dataset.dataset_id,
        **SCOPE,
        required=frozenset({"price_history"}),
        expected_sha256=sha256(content).hexdigest(),
    )
    actual = bundle.load_validated_option_chain_dataset(dataset.dataset_id)
    pd.testing.assert_frame_equal(actual.frame, original.frame)
    assert actual.frame["bid_size"].iloc[0] == 0
    assert pd.isna(actual.frame["bid_size"].iloc[1])
    assert actual.frame["ask_size"].iloc[0] == 2**53 - 1
    assert actual.handle.content_hash == original_hash and actual.handle.location.startswith(
        "bundle://"
    )
    (listed,) = bundle.list_datasets(limit=1, provider=SCOPE["provider"], ticker="SYNTH")
    assert (listed.dataset_id, listed.integrity_status, listed.dataset_facts) == (
        dataset.dataset_id,
        actual.handle.integrity_status,
        actual.dataset_facts,
    )
    assert bundle.list_datasets(ticker="OTHER") == []
    assert bundle.get_run(dataset.run_id).tickers == ("SYNTH",)
    assert bundle.get_ticker_results(dataset.run_id)[0].kept_row_count == 2
    assert bundle.components["price_history"] == history
    assert bundle.capabilities == {
        "price_history": "available",
        "iv_history": "compacted",
        "price_context": "missing",
        "event_snapshot": "not_configured",
    }
    with pytest.raises(KeyError):
        bundle.get_dataset("other")


def change_manifest(content, change):
    """Replace envelope metadata while preserving the original member bytes."""
    offset = len(PREFIX)
    size = int.from_bytes(content[offset : offset + 4], "big")
    manifest = json.loads(content[offset + 4 : offset + 4 + size])
    change(manifest)
    raw = json.dumps(manifest).encode()
    return PREFIX + len(raw).to_bytes(4, "big") + raw + content[offset + 4 + size :]


@pytest.mark.parametrize("version", (1, 4))
def test_bundle_rejects_unknown_chain_schema(retained, version):
    """The bundle envelope version is independent of its chain row version."""
    content = change_manifest(
        snapshot(retained), lambda manifest: manifest["dataset"].update(schema_version=version),
    )
    with pytest.raises(ValueError, match="producer dataset metadata differs"):
        import_producer_bundle(content, dataset_id=retained[2].dataset_id, **SCOPE)


def _seed_v2_artifact(tmp_path, format_name):
    """Seed a completed v2 artifact without offering v2 on the write API."""
    root = tmp_path / "runs"
    backend = FilesystemBackend(root, tmp_path / "debug")
    run = backend.create_run(RunContext(SCOPE["provider"], ("SYNTH",), "test", "fixture"))
    frame = prepare_export_frame([
        make_option_chain_frame(rows=2, ticker="SYNTH", provider=SCOPE["provider"]),
    ])
    data = backend.write_dataset(
        run, DatasetWrite(frame, SCOPE["provider"], SCHEMA_VERSION, format=format_name),
    )
    legacy_frame = frame.drop(columns=["bid_size", "ask_size"])
    serializer = get_serializer(format_name)
    content = serializer.serialize_bytes(legacy_frame)
    path = Path(data.location)
    path.write_bytes(content)
    old = replace(data, schema_version=2, content_hash=sha256(content).hexdigest())
    backend._write_meta(old)  # pylint: disable=protected-access
    backend._append_dataset_index(old)  # pylint: disable=protected-access
    backend.finalize_run(run, RunSummary(status="complete"))
    return backend, root, old, content


@pytest.mark.parametrize("format_name", ("csv", "parquet"))
def test_retained_v2_storage_and_bundle_keep_original_schema_and_bytes(tmp_path, format_name):
    """Exercise both read boundaries on the old artifact without migration."""
    backend, root, old, content = _seed_v2_artifact(tmp_path, format_name)
    checked = backend.load_validated_option_chain_dataset(old.dataset_id)
    expected = get_serializer(format_name).deserialize_bytes(content, schema_version=2)
    pd.testing.assert_frame_equal(checked.frame, expected)
    bundle_bytes = snapshot((backend, root, old, datetime.now(timezone.utc)))
    assert bundle_bytes.endswith(content)
    bundle = import_producer_bundle(bundle_bytes, dataset_id=old.dataset_id, **SCOPE)
    restored = bundle.load_validated_option_chain_dataset(old.dataset_id)
    pd.testing.assert_frame_equal(restored.frame, expected)
    for handle in (checked.handle, restored.handle):
        assert (handle.schema_version, handle.dataset_id, handle.content_hash) == (
            2, old.dataset_id, old.content_hash,
        )
    assert Path(old.location).read_bytes() == content
    mislabeled = change_manifest(
        bundle_bytes, lambda manifest: manifest["dataset"].update(schema_version=SCHEMA_VERSION),
    )
    with pytest.raises(OptionChainDataIntegrityError):
        import_producer_bundle(mislabeled, dataset_id=old.dataset_id, **SCOPE)


@pytest.mark.parametrize("kind", ["price_history", "iv_history"])
@pytest.mark.parametrize(
    "clock",
    [
        "omitted", None, "", "2026-07-20T00:00:00", "2026-07-20T00:00:00.0000001Z",
        "2026-07-20T00:00:00-00:00:00.500000", "future",
        "0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00",
        "2026-07-19T23:59.5Z", "2026-07-19T23.5Z",
    ],
)
def test_history_requires_acquisition_clock(kind, clock):
    """Both history types must prove a representable acquisition instant."""
    observed = datetime(2026, 7, 20, tzinfo=timezone.utc)
    row = history_row(kind, observed)
    if clock == "omitted":
        del row["fetched_at"]
    elif clock == "future":
        row["fetched_at"] = (observed + timedelta(microseconds=1)).isoformat()
    else:
        row["fetched_at"] = clock
    with pytest.raises(ValueError):
        encode_history_component(
            kind, provider=SCOPE["provider"], observed_at=observed, records=[row]
        )


@pytest.mark.parametrize("kind", ["price_history", "iv_history"])
@pytest.mark.parametrize("clock", [None, "0001-01-01T00:00:00+01:00"])
def test_invalid_history_clock_has_no_bundle_replay_authority(retained, kind, clock):
    """Correct digests do not make unproved acquisition clocks replayable."""
    _, _, dataset, cutoff = retained
    history = encode_history_component(
        kind, provider=SCOPE["provider"], observed_at=cutoff, records=[history_row(kind, cutoff)]
    )
    content = snapshot(retained, **{kind: history})
    selection = {**SCOPE, "dataset_id": dataset.dataset_id, "required": frozenset({kind})}
    verified = import_producer_bundle(
        content, expected_sha256=sha256(content).hexdigest(), **selection
    )
    assert verified.components[kind] == history

    payload = json.loads(history)
    if clock is None:
        del payload["records"][0]["fetched_at"]
        message = "acquisition timestamp"
    else:
        payload["records"][0]["fetched_at"] = clock
        message = "outside the supported UTC range"
    invalid = json.dumps(payload).encode()
    with pytest.raises(ValueError, match=message):
        snapshot(retained, **{kind: invalid})

    def update_member(manifest):
        member = manifest["members"][-1]
        assert member["name"] == kind
        member.update(size=len(invalid), sha256=sha256(invalid).hexdigest())

    rejected = change_manifest(content[: -len(history)] + invalid, update_member)
    for required in (frozenset({kind}), frozenset()):
        with pytest.raises(ValueError, match=message):
            import_producer_bundle(
                rejected,
                expected_sha256=sha256(rejected).hexdigest(),
                **(selection | {"required": required}),
            )


@pytest.mark.parametrize(
    "change",
    [
        lambda manifest: manifest.update(schema_version=True),
        lambda manifest: manifest.update(producer_version="0.8.2"),
        lambda manifest: manifest["members"][0].update(name="../chain"),
        lambda manifest: manifest["members"].append(manifest["members"][0]),
        lambda manifest: manifest["members"][0].update(size=True),
        lambda manifest: manifest["dataset"].update(row_count=True),
        lambda manifest: manifest["dataset"].update(row_count=250001),
        lambda manifest: manifest["dataset"]["integrity"].update(integrity_status="unknown"),
        lambda manifest: manifest["fetch_run"].update(status="running"),
        lambda manifest: manifest["capabilities"].update(price_history="available"),
    ],
)
def test_rejects_ambiguous_inventory_and_provenance(retained, change):
    """An inconsistent manifest cannot authorize a bundle read."""
    raw = change_manifest(snapshot(retained), change)
    with pytest.raises(ValueError):
        import_producer_bundle(raw, dataset_id=retained[2].dataset_id, **SCOPE)


def test_scope_corruption_and_absence_are_not_fallback_permissions(retained):
    """Selection mismatches and corrupted bytes reject rather than fall back."""
    content = snapshot(retained)
    selection = {**SCOPE, "dataset_id": retained[2].dataset_id}
    for changed in (
        {"entitlement": "foreign"},
        {"provider": "massive"},
        {"dataset_id": "foreign"},
        {"expected_sha256": "0" * 64},
        {"required": frozenset({"event_snapshot"})},
    ):
        with pytest.raises(ValueError):
            import_producer_bundle(content, **(selection | changed))
    for changed in (content + b"extra", content[:-1], content[:-2] + b"xx"):
        with pytest.raises(ValueError):
            import_producer_bundle(changed, **selection)


@pytest.mark.parametrize(
    "change",
    [
        {"provider": "foreign"},
        {"date": "2099-01-01"},
        {"high": 2},
        {"volume": True},
        {"close": float("inf")},
    ],
)
def test_history_validation_rejects_bad_rows(change):
    """Invalid history rows are rejected before export."""
    observed = datetime(2026, 7, 20, tzinfo=timezone.utc)
    row = history_row("price_history", observed)
    with pytest.raises(ValueError):
        encode_history_component(
            "price_history",
            provider=SCOPE["provider"],
            observed_at=observed,
            records=[row | change],
        )


def test_history_export_bounds_provider_tickers_dates_and_exact_fetch_clock(tmp_path):
    """Capture only scoped observations available at the selected instant."""
    day = date(2026, 7, 20)
    observed = datetime(2026, 7, 21, 20, tzinfo=timezone.utc)
    later = observed + timedelta(microseconds=1)
    window = HistorySnapshotWindow("marketdata", ("SYNTH",), day, day, observed)
    prices = PriceHistoryStore(tmp_path / "prices.db")
    iv = IVHistoryStore(tmp_path / "volatility.db")
    try:
        bars = pd.DataFrame([{"date": day.isoformat(), "high": 110.0, "low": 90.0, "close": 100.0}])
        for provider, ticker, fetched_at in (
            ("marketdata", "SYNTH", observed),
            ("marketdata", "OTHER", observed),
            ("yfinance", "SYNTH", observed),
        ):
            prices.upsert_bars(
                provider=provider, ticker=ticker, history=bars, fetched_at=fetched_at
            )
        captured = json.loads(capture_history_component("price_history", prices, window))
        assert [(row["ticker"], row["date"], row["fetched_at"]) for row in captured["records"]] == [
            ("SYNTH", day.isoformat(), observed.isoformat())
        ]
        assert captured["records"][0]["open"] is None and captured["records"][0]["volume"] is None
        prices.upsert_bars(provider="marketdata", ticker="SYNTH", history=bars, fetched_at=later)
        assert capture_history_component("price_history", prices, window) == "missing"

        row = {
            "provider": "marketdata",
            "ticker": "SYNTH",
            "observation_date": day.isoformat(),
            "option_type": "ALL",
            "delta_bucket": "ALL",
            "dte_bucket": "ALL",
            "representative_iv": 0.4,
            "observation_count": 12,
            "dataset_id": "dataset",
            "run_id": "run",
            "source_created_at": observed.isoformat(),
            "fetched_at": observed.isoformat(),
        }
        iv.upsert_observations(
            pd.DataFrame(
                [
                    row,
                    {**row, "option_type": "CALL", "fetched_at": later.isoformat()},
                    {**row, "provider": "yfinance"},
                    {**row, "ticker": "OTHER"},
                ]
            )
        )
        captured = json.loads(capture_history_component("iv_history", iv, window))
        assert captured["records"] == [row]
    finally:
        iv.close()
        prices.close()


@pytest.mark.parametrize(("clock", "state"), [
    ("2026-07-21T15:00:00-0500", "available"),
    ("2026-07-21T20:00:00+00", "available"),
    ("2026-07-21T19:59:59,5+00", "available"),
    ("20260721T195959,5+00", "available"),
    ("2026-07-21T15:00:00.000001-0500", "missing"),
    ("2026-07-21T20:00:00", "invalid"),
    ("not-a-clock", "invalid"),
])
def test_native_iv_capture_uses_the_exact_producer_clock(tmp_path, clock, state):
    """Do not let SQLite's narrower parser decide the status of a retained row."""
    observed = datetime(2026, 7, 21, 20, tzinfo=timezone.utc)
    window = HistorySnapshotWindow(
        "marketdata", ("SYNTH",), observed.date(), observed.date(), observed
    )
    store = IVHistoryStore(tmp_path / "volatility.db")
    try:
        row = history_row("iv_history", observed) | {"fetched_at": clock}
        store.upsert_observations(pd.DataFrame([row]))
        if state == "invalid":
            with pytest.raises(ValueError, match="timezone offset"):
                capture_history_component("iv_history", store, window)
        else:
            captured = capture_history_component("iv_history", store, window)
            if state == "missing":
                assert captured == "missing"
            else:
                assert isinstance(captured, bytes)
                assert json.loads(captured)["records"][0]["fetched_at"] == clock
    finally:
        store.close()


def test_parquet_inventory_is_checked_before_decode(tmp_path, monkeypatch):
    """Reject oversized Parquet before building an in-memory frame."""
    pytest.importorskip("pyarrow")
    backend = FilesystemBackend(tmp_path / "runs", tmp_path / "debug")
    run = backend.create_run(RunContext(SCOPE["provider"], ("SYNTH",), "test", "fixture"))
    frame = make_option_chain_frame(rows=2, ticker="SYNTH", provider=SCOPE["provider"])
    dataset = backend.write_dataset(
        run, DatasetWrite(frame, SCOPE["provider"], SCHEMA_VERSION, format="parquet")
    )
    backend.finalize_run(run, RunSummary(status="complete"))
    retained = backend, tmp_path / "runs", dataset, datetime.now(timezone.utc)
    content = snapshot(retained)
    opened = import_producer_bundle(content, dataset_id=dataset.dataset_id, **SCOPE)
    assert opened.get_dataset(dataset.dataset_id).format == "parquet"
    monkeypatch.setattr("opx_chain.producer_bundle._MAX_PARQUET_DECODED_BYTES", 1)
    with pytest.raises(ValueError, match="decode budget"):
        import_producer_bundle(content, dataset_id=dataset.dataset_id, **SCOPE)
