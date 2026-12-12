"""Tests for the durable daily price-history store."""

from datetime import date, datetime, timedelta, timezone
import sqlite3

import pandas as pd
import pytest

from conftest import make_runtime_config
import opx_chain.price_history as price_history_mod
from opx_chain.price_history import (
    PRICE_HISTORY_INTEGRITY_ERROR,
    PRICE_HISTORY_INTEGRITY_MISSING,
    PRICE_HISTORY_INTEGRITY_OK,
    PriceHistoryStore,
    check_price_history_integrity,
    reconcile_price_history,
)
from opx_chain.storage.history_snapshot import HistorySnapshotWindow


def _history(end: str = "2026-03-20", periods: int = 20) -> pd.DataFrame:
    # The March windows include Washington's Birthday and the November windows include Thanksgiving.
    days = pd.bdate_range(end=end, periods=periods + 1)
    dates = days[~days.isin(pd.to_datetime(["2026-02-16", "2026-11-26"]))][-periods:]
    closes = [100.0 + index * 0.1 for index in range(periods)]
    return pd.DataFrame(
        {
            "Date": dates,
            "Open": [close - 0.2 for close in closes],
            "High": [close + 0.5 for close in closes],
            "Low": [close - 0.5 for close in closes],
            "Close": closes,
            "Volume": [1000 + index for index in range(periods)],
        }
    )


class HistoryProvider:  # pylint: disable=too-few-public-methods
    """Provider stub that records requested lookback windows."""

    name = "stub"

    def __init__(self, *, end: str = "2026-03-20"):
        self.end = end
        self.lookback_calls: list[int] = []

    def load_price_history(self, ticker, *, lookback_days):  # pylint: disable=unused-argument
        """Return deterministic daily bars and record the requested window."""
        self.lookback_calls.append(lookback_days)
        return _history(end=self.end, periods=lookback_days)


class WrongSymbolHistoryProvider(HistoryProvider):  # pylint: disable=too-few-public-methods
    """Provider stub that returns identity-bearing bars for a different ticker."""

    def load_price_history(self, ticker, *, lookback_days):  # pylint: disable=unused-argument
        """Return deterministic daily bars with a mismatched symbol column."""
        self.lookback_calls.append(lookback_days)
        history = _history(end=self.end, periods=lookback_days)
        history["symbol"] = "MSFT"
        return history


class EmptyHistoryProvider(HistoryProvider):  # pylint: disable=too-few-public-methods
    """Provider stub that records requests but returns no usable rows."""

    def load_price_history(self, ticker, *, lookback_days):  # pylint: disable=unused-argument
        """Return an empty frame and record the requested window."""
        self.lookback_calls.append(lookback_days)
        return pd.DataFrame()


class BlankProviderError(Exception):
    """Provider error whose string representation is blank."""

    def __str__(self) -> str:
        """Return a deliberately blank message."""
        return ""


class BlankFailingHistoryProvider(HistoryProvider):  # pylint: disable=too-few-public-methods
    """Provider stub that raises a blank-message exception."""

    def load_price_history(self, ticker, *, lookback_days):  # pylint: disable=unused-argument
        """Raise a blank-message provider error."""
        self.lookback_calls.append(lookback_days)
        raise BlankProviderError()


class FailingConnection:
    """Connection stub that verifies failed write transactions roll back."""

    def __init__(self) -> None:
        self.rolled_back = False

    def execute(self, *_args, **_kwargs):
        """Fail every write statement so the transaction context handles rollback."""
        raise sqlite3.OperationalError("forced failure")

    def rollback(self) -> None:
        """Record that rollback was requested."""
        self.rolled_back = True


def test_price_history_store_enables_sqlite_foreign_keys(tmp_path):
    """Price-history connections should use the same FK guard as sibling stores."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    enabled = store._connection_for_use().execute("PRAGMA foreign_keys").fetchone()[0]  # pylint: disable=protected-access

    assert enabled == 1


def test_price_history_schema_migration_updates_version_and_applies_sql(tmp_path, monkeypatch):
    """Existing price-history databases should migrate when schema version advances."""
    db_path = tmp_path / "price-history.db"
    PriceHistoryStore(db_path).close()
    next_version = price_history_mod.PRICE_HISTORY_SCHEMA_VERSION + 1
    monkeypatch.setattr(price_history_mod, "PRICE_HISTORY_SCHEMA_VERSION", next_version)
    monkeypatch.setattr(
        price_history_mod,
        "PRICE_HISTORY_SCHEMA_MIGRATIONS",
        {next_version: "ALTER TABLE daily_price_bars ADD COLUMN adjustment REAL;"},
    )

    PriceHistoryStore(db_path).close()

    conn = sqlite3.connect(db_path)
    try:
        version = conn.execute(
            "SELECT value FROM _schema_meta WHERE key = 'schema_version'"
        ).fetchone()[0]
        columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(daily_price_bars)").fetchall()
        }
    finally:
        conn.close()

    assert version == str(next_version)
    assert "adjustment" in columns


def test_price_history_schema_migration_fails_when_required_step_is_missing(
    tmp_path,
    monkeypatch,
):
    """A price-history schema bump without migration SQL must fail explicitly."""
    db_path = tmp_path / "price-history.db"
    PriceHistoryStore(db_path).close()
    next_version = price_history_mod.PRICE_HISTORY_SCHEMA_VERSION + 1
    monkeypatch.setattr(price_history_mod, "PRICE_HISTORY_SCHEMA_VERSION", next_version)
    monkeypatch.setattr(price_history_mod, "PRICE_HISTORY_SCHEMA_MIGRATIONS", {})

    with pytest.raises(RuntimeError, match="schema migration missing"):
        PriceHistoryStore(db_path)


def test_price_history_store_detaches_finalizer_on_close(tmp_path):
    """Price-history pooled connections should mirror sibling SQLite cleanup."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    finalizer = store._connection_finalizer  # pylint: disable=protected-access

    assert finalizer is not None
    assert finalizer.alive

    store.close()

    assert store._connection is None  # pylint: disable=protected-access
    assert store._connection_finalizer is None  # pylint: disable=protected-access
    assert not finalizer.alive


def test_price_history_integrity_accepts_current_schema(tmp_path) -> None:
    """The producer checker should accept its complete current schema."""
    db_path = tmp_path / "price-history.db"
    PriceHistoryStore(db_path).close()

    result = check_price_history_integrity(db_path)

    assert result.status == PRICE_HISTORY_INTEGRITY_OK
    assert result.healthy is True
    assert result.error_summary is None


def test_price_history_integrity_reports_missing_database(tmp_path) -> None:
    """A missing database should be distinct from an invalid database."""
    result = check_price_history_integrity(tmp_path / "missing.db")

    assert result.status == PRICE_HISTORY_INTEGRITY_MISSING
    assert result.healthy is False
    assert result.error_summary == "price history database does not exist"


def test_price_history_integrity_rejects_schema_incomplete_database(tmp_path) -> None:
    """SQLite readability alone must not imply producer-schema compatibility."""
    db_path = tmp_path / "price-history.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE daily_price_bars (ticker TEXT)")

    result = check_price_history_integrity(db_path)

    assert result.status == PRICE_HISTORY_INTEGRITY_ERROR
    assert result.healthy is False
    assert result.error_summary == (
        "missing price history table(s): _schema_meta, price_history_syncs"
    )


def test_price_history_integrity_rejects_wrong_schema_version(tmp_path) -> None:
    """A structurally complete database with another version is incompatible."""
    db_path = tmp_path / "price-history.db"
    PriceHistoryStore(db_path).close()
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE _schema_meta SET value = '999' WHERE key = 'schema_version'"
        )

    result = check_price_history_integrity(db_path)

    assert result.status == PRICE_HISTORY_INTEGRITY_ERROR
    assert result.healthy is False
    assert result.error_summary == "unsupported price history schema version: '999'"

def test_price_history_store_rolls_back_failed_write(tmp_path, monkeypatch):
    """Failed price-history writes must not leave dirty pooled transactions."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    connection = FailingConnection()
    monkeypatch.setattr(store, "_connection_for_use", lambda: connection)

    with pytest.raises(sqlite3.OperationalError):
        store.record_sync(
            provider="stub",
            ticker="AAA",
            lookback_days=30,
            status="error",
            requested_lookback_days=30,
            latest_trading_date=None,
            fetched_rows=0,
            stored_rows=0,
        )

    assert connection.rolled_back


def test_reconcile_price_history_backfills_new_ticker(tmp_path):
    """New tickers should fetch the configured lookback and persist local bars."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    provider = HistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert result.requested_lookback_days == 30
    assert len(result.history) == 30
    assert provider.lookback_calls == [30]
    assert store.stats(provider="stub", ticker="AAA").row_count == 30


def test_reconcile_price_history_snapshot_waits_for_acquisition(tmp_path, monkeypatch):
    """A native bar is visible at provider return, not at request start."""
    day = date(2026, 3, 20)
    started = datetime(2026, 3, 20, 20, tzinfo=timezone.utc)
    acquired = started + timedelta(seconds=2, microseconds=53)
    now = started
    provider = HistoryProvider()
    config = make_runtime_config(
        today=day, price_context_lookback_days=30, provider_price_context_ttl=86400
    )

    def load(_ticker, *, lookback_days):
        nonlocal now
        assert lookback_days == 30
        now = acquired
        return _history(periods=1)

    monkeypatch.setattr(price_history_mod, "utc_now", lambda: now)
    monkeypatch.setattr(provider, "load_price_history", load)
    store = PriceHistoryStore(tmp_path / "prices.db")
    try:
        result = reconcile_price_history(
            ticker="AAA", provider=provider, config=config, store=store
        )
        assert result.fetched and result.stored_rows == 1
        before = HistorySnapshotWindow(
            "stub", ("AAA",), day, day, acquired - timedelta(microseconds=1)
        )
        at = HistorySnapshotWindow("stub", ("AAA",), day, day, acquired)
        assert store.snapshot_bundle_rows(before) == []
        rows = store.snapshot_bundle_rows(at)
        assert [(row["date"], row["fetched_at"]) for row in rows] == [
            (day.isoformat(), acquired.isoformat())
        ]
        sync = store.get_sync(provider="stub", ticker="AAA", lookback_days=30)
        assert sync is not None and sync.checked_at == started
    finally:
        store.close()


def test_reconcile_price_history_uses_store_when_coverage_is_current(tmp_path):
    """Existing current coverage should avoid provider calls."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(periods=30))
    provider = HistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is False
    assert len(result.history) == 30
    assert not provider.lookback_calls


def test_reconcile_price_history_refresh_refetches_complete_coverage(tmp_path):
    """A zero TTL should force provider reconciliation even with complete local bars."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(periods=30))
    provider = HistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=0,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert result.requested_lookback_days == 30
    assert provider.lookback_calls == [30]


def test_reconcile_price_history_rejects_wrong_symbol_provider_rows(tmp_path):
    """Provider-returned identity-bearing rows must match the requested ticker."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    provider = WrongSymbolHistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is False
    assert result.stored_rows == 0
    assert result.error_summary == "provider returned no usable price history rows"
    assert store.stats(provider="stub", ticker="AAA").row_count == 0


def test_reconcile_price_history_fetches_tail_delta(tmp_path):
    """Stale local tails should fetch only the recent delta window."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-18", periods=30))
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert result.requested_lookback_days == 7
    assert provider.lookback_calls == [7]
    assert store.stats(provider="stub", ticker="AAA").latest_date == date(2026, 3, 20)


def test_reconcile_price_history_respects_recent_sync_ttl(tmp_path):
    """A recent sync should prevent repeated provider calls for the same missing tail."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-18", periods=30))
    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=30,
        status="ok",
        requested_lookback_days=7,
        latest_trading_date=date(2026, 3, 18),
        fetched_rows=7,
        stored_rows=7,
        checked_at=datetime.now(tz=timezone.utc) - timedelta(seconds=10),
    )
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is False
    assert not provider.lookback_calls


def test_reconcile_price_history_refetches_recent_partial_ok_sync(tmp_path):
    """A recent ok sync must not suppress backfill when durable bars are short."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-18", periods=3))
    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=5,
        status="ok",
        requested_lookback_days=5,
        latest_trading_date=date(2026, 3, 18),
        fetched_rows=3,
        stored_rows=3,
        checked_at=datetime.now(tz=timezone.utc) - timedelta(seconds=10),
    )
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=5,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [5]
    assert len(result.history) == 5


def test_reconcile_price_history_ignores_recent_ok_sync_without_bars(tmp_path):
    """Metadata-only ok sync rows should not suppress durable bar repair."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=30,
        status="ok",
        requested_lookback_days=30,
        latest_trading_date=None,
        fetched_rows=30,
        stored_rows=30,
        checked_at=datetime.now(tz=timezone.utc) - timedelta(seconds=10),
    )
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [30]
    assert len(result.history) == 30


def test_reconcile_price_history_ignores_malformed_sync_timestamp(tmp_path):
    """Bad retained sync metadata should not prevent provider reconciliation."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    conn = store._connection_for_use()  # pylint: disable=protected-access
    conn.execute(
        """
        INSERT INTO price_history_syncs
            (provider, ticker, lookback_days, checked_at, status,
             requested_lookback_days, latest_trading_date, fetched_rows, stored_rows)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        ("stub", "AAA", 30, "not-a-timestamp", "ok", 30, None, 0, 0),
    )
    conn.commit()
    provider = HistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [30]
    assert len(result.history) == 30


def test_reconcile_price_history_retries_future_sync_timestamp(tmp_path):
    """Future sync checks should not be treated as fresh local coverage."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-18", periods=30))
    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=30,
        status="ok",
        requested_lookback_days=7,
        latest_trading_date=date(2026, 3, 18),
        fetched_rows=7,
        stored_rows=7,
        checked_at=datetime.now(tz=timezone.utc) + timedelta(days=1),
    )
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [7]


def test_reconcile_price_history_retries_recent_error_sync(tmp_path):
    """Recent error sync rows should keep provider retry available."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-18", periods=30))
    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=30,
        status="error",
        requested_lookback_days=7,
        latest_trading_date=date(2026, 3, 18),
        fetched_rows=0,
        stored_rows=0,
        error_summary="provider failure",
        checked_at=datetime.now(tz=timezone.utc) - timedelta(seconds=10),
    )
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [7]


def test_reconcile_price_history_ignores_future_bars_for_current_coverage(tmp_path):
    """Future-dated retained bars should not satisfy coverage through today."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    store.upsert_bars(provider="stub", ticker="AAA", history=_history(end="2026-03-23", periods=30))
    provider = HistoryProvider(end="2026-03-20")
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )

    assert result.fetched is True
    assert provider.lookback_calls == [30]
    assert len(result.history) == 30


def test_reconcile_price_history_empty_provider_response_records_retryable_error(tmp_path):
    """Zero-row provider responses should not create a fresh ok sync."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    provider = EmptyHistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )
    sync = store.get_sync(provider="stub", ticker="AAA", lookback_days=30)

    assert result.fetched is False
    assert result.error_summary == "provider returned no usable price history rows"
    assert sync is not None
    assert sync.status == "error"
    assert provider.lookback_calls == [30]


def test_reconcile_price_history_blank_provider_error_records_summary(tmp_path):
    """Blank provider errors should become retryable error sync metadata."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    provider = BlankFailingHistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=86400,
    )

    result = reconcile_price_history(
        ticker="AAA",
        provider=provider,
        config=config,
        store=store,
    )
    sync = store.get_sync(provider="stub", ticker="AAA", lookback_days=30)

    assert result.fetched is False
    assert result.error_summary == "BlankProviderError"
    assert sync is not None
    assert sync.status == "error"
    assert sync.error_summary == "BlankProviderError"


@pytest.mark.parametrize("bad_ttl", [None, "86400", True, 1.5, -1])
def test_reconcile_price_history_validates_direct_ttl(tmp_path, bad_ttl) -> None:
    """Direct config objects should pass a stable non-negative integer TTL."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    provider = HistoryProvider()
    config = make_runtime_config(
        today=date(2026, 3, 20),
        price_context_lookback_days=30,
        provider_price_context_ttl=bad_ttl,
    )

    with pytest.raises(ValueError, match="provider_price_context_ttl"):
        reconcile_price_history(
            ticker="AAA",
            provider=provider,
            config=config,
            store=store,
        )


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"provider": "", "ticker": "AAA"}, "provider must be a non-empty string"),
        ({"provider": False, "ticker": "AAA"}, "provider must be a non-empty string"),
        ({"provider": "stub", "ticker": "BAD/TICKER"}, "valid stock ticker"),
        ({"provider": "stub", "ticker": "AAA1"}, "valid stock ticker"),
        ({"provider": "stub", "ticker": "A."}, "valid stock ticker"),
    ],
)
def test_price_history_read_helpers_validate_identity(
    tmp_path,
    kwargs,
    message,
) -> None:
    """Direct read helpers should reject malformed provider/ticker keys."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    with pytest.raises(ValueError, match=message):
        store.stats(**kwargs)
    with pytest.raises(ValueError, match=message):
        store.load_recent_bars(
            **kwargs,
            lookback_days=30,
            end_date=date(2026, 3, 20),
        )
    with pytest.raises(ValueError, match=message):
        store.load_bars(
            **kwargs,
            start_date=date(2026, 3, 1),
            end_date=date(2026, 3, 20),
        )


@pytest.mark.parametrize("bad_lookback", [0, -1, True, "30", 1.5])
def test_price_history_read_helpers_validate_lookback(tmp_path, bad_lookback) -> None:
    """Recent-bar reads should require a stable positive-integer lookback."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    with pytest.raises(ValueError, match="lookback_days"):
        store.load_recent_bars(
            provider="stub",
            ticker="AAA",
            lookback_days=bad_lookback,
            end_date=date(2026, 3, 20),
        )


def test_price_history_read_helpers_validate_dates(tmp_path) -> None:
    """Date-window reads should fail cleanly for malformed or inverted windows."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    with pytest.raises(ValueError, match="end_date must be a date"):
        store.load_recent_bars(
            provider="stub",
            ticker="AAA",
            lookback_days=30,
            end_date="2026-03-20",
        )
    with pytest.raises(ValueError, match="start_date must be on or before end_date"):
        store.load_bars(
            provider="stub",
            ticker="AAA",
            start_date=date(2026, 3, 21),
            end_date=date(2026, 3, 20),
        )


def test_price_history_store_rejects_datetime_date_boundaries(tmp_path) -> None:
    """Date-only read/write helper arguments must not truncate datetimes."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    timestamp = datetime(2026, 3, 20, 15, 30, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="end_date must be a date"):
        store.load_recent_bars(
            provider="stub",
            ticker="AAA",
            lookback_days=30,
            end_date=timestamp,
        )
    with pytest.raises(ValueError, match="start_date must be a date"):
        store.load_bars(
            provider="stub",
            ticker="AAA",
            start_date=timestamp,
            end_date=date(2026, 3, 20),
        )
    with pytest.raises(ValueError, match="end_date must be a date"):
        store.load_bars(
            provider="stub",
            ticker="AAA",
            start_date=date(2026, 3, 1),
            end_date=timestamp,
        )
    with pytest.raises(ValueError, match="latest_trading_date must be a date"):
        store.record_sync(
            provider="stub",
            ticker="AAA",
            lookback_days=30,
            status="ok",
            requested_lookback_days=30,
            latest_trading_date=timestamp,
            fetched_rows=3,
            stored_rows=3,
        )


def test_price_history_store_normalizes_provider_case(tmp_path) -> None:
    """Provider-scoped writes should remain visible through normalized provider keys."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    store.upsert_bars(provider="MarketData", ticker="AAA", history=_history(periods=3))
    store.record_sync(
        provider="MarketData",
        ticker="AAA",
        lookback_days=30,
        status="ok",
        requested_lookback_days=30,
        latest_trading_date=date(2026, 3, 20),
        fetched_rows=3,
        stored_rows=3,
    )

    assert store.stats(provider="marketdata", ticker="AAA").row_count == 3
    assert (
        store.load_recent_bars(
            provider="marketdata",
            ticker="AAA",
            lookback_days=30,
            end_date=date(2026, 3, 20),
        ).shape[0]
        == 3
    )
    sync = store.get_sync(
        provider="marketdata",
        ticker="AAA",
        lookback_days=30,
    )
    assert sync is not None
    assert sync.status == "ok"


def test_price_history_upsert_counts_stored_daily_sessions_after_intraday_collapse(
    tmp_path,
) -> None:
    """Stored-row metadata should reflect durable daily bars, not raw intraday rows."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    rows = []
    for day in pd.date_range("2026-03-16", periods=5, freq="D"):
        for hour in range(19):
            close = 100.0 + len(rows) * 0.01
            rows.append(
                {
                    "Date": day + pd.Timedelta(hours=hour),
                    "Open": close - 0.1,
                    "High": close + 0.2,
                    "Low": close - 0.2,
                    "Close": close,
                    "Volume": 1000,
                }
            )
    history = pd.DataFrame(rows)

    stored_rows = store.upsert_bars(provider="stub", ticker="AAA", history=history)
    stats = store.stats(provider="stub", ticker="AAA")

    assert len(history) == 95
    assert stored_rows == 5
    assert stats.row_count == 5


def test_price_history_record_sync_normalizes_naive_checked_at(tmp_path) -> None:
    """Sync writes should not persist new offset-naive checked_at metadata."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    store.record_sync(
        provider="stub",
        ticker="AAA",
        lookback_days=30,
        status="ok",
        requested_lookback_days=30,
        latest_trading_date=date(2026, 3, 20),
        fetched_rows=3,
        stored_rows=3,
        checked_at=datetime(2026, 3, 20, 12, 0),
    )

    sync = store.get_sync(provider="stub", ticker="AAA", lookback_days=30)

    assert sync is not None
    assert sync.checked_at == datetime(2026, 3, 20, 12, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"provider": "", "ticker": "AAA", "fetched_at": None}, "provider"),
        ({"provider": "stub", "ticker": "BAD/TICKER", "fetched_at": None}, "valid stock ticker"),
        ({"provider": "stub", "ticker": "A.", "fetched_at": None}, "valid stock ticker"),
        (
            {"provider": "stub", "ticker": "AAA", "fetched_at": "2026-03-20"},
            "fetched_at must be a datetime",
        ),
    ],
)
def test_price_history_upsert_validates_identity_and_fetch_time(
    tmp_path,
    kwargs,
    message,
) -> None:
    """Daily-bar writes should not persist malformed identity metadata."""
    store = PriceHistoryStore(tmp_path / "price-history.db")

    with pytest.raises(ValueError, match=message):
        store.upsert_bars(history=_history(), **kwargs)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"provider": "", "ticker": "AAA", "status": "ok"}, "provider"),
        (
            {"provider": "stub", "ticker": "BAD/TICKER", "status": "ok"},
            "valid stock ticker",
        ),
        ({"provider": "stub", "ticker": "A.", "status": "ok"}, "valid stock ticker"),
        ({"provider": "stub", "ticker": "AAA", "status": "empty"}, "status"),
        (
            {"provider": "stub", "ticker": "AAA", "status": "ok", "lookback_days": "30"},
            "lookback_days",
        ),
        (
            {"provider": "stub", "ticker": "AAA", "status": "ok", "fetched_rows": True},
            "fetched_rows",
        ),
    ],
)
def test_price_history_record_sync_validates_metadata(
    tmp_path,
    kwargs,
    message,
) -> None:
    """Sync writes should enforce the public price-history metadata boundary."""
    store = PriceHistoryStore(tmp_path / "price-history.db")
    params = {
        "provider": "stub",
        "ticker": "AAA",
        "lookback_days": 30,
        "status": "ok",
        "requested_lookback_days": 30,
        "latest_trading_date": date(2026, 3, 20),
        "fetched_rows": 3,
        "stored_rows": 3,
    }
    params.update(kwargs)

    with pytest.raises(ValueError, match=message):
        store.record_sync(**params)
