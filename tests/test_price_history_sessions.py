"""Regression coverage for original daily-bar receipts and close boundaries."""

from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest

from conftest import make_runtime_config
from test_price_history import HistoryProvider, _history
from opx_chain import price_history as price_history_mod
from opx_chain.price_history import PriceHistoryStore, reconcile_price_history


@pytest.mark.parametrize(
    ("market_day", "previous_day", "close_time"),
    [
        ("2026-12-11", "2026-12-10", "21:00:00"),
        ("2026-12-24", "2026-12-23", "18:00:00"),
        ("2026-11-27", "2026-11-25", "18:00:00"),
    ],
)
def test_preclose_receipt_does_not_survive_close_or_suppress_tail_refresh(
    tmp_path, monkeypatch, market_day, previous_day, close_time,
):
    """An admitted prior close remains useful while provisional rows stay out."""
    closes_at = datetime.fromisoformat(f"{market_day}T{close_time}+00:00")
    observed = closes_at - timedelta(seconds=1)
    monkeypatch.setattr(price_history_mod, "utc_now", lambda: observed)
    store = PriceHistoryStore(tmp_path / "prices.db")
    bars = _history(end=previous_day, periods=2)
    bars = pd.concat([bars, _history(end=market_day, periods=1)], ignore_index=True)
    bars.loc[bars.index[-1], ["Open", "High", "Low", "Close"]] = [160.0] * 4
    assert store.upsert_bars(provider="stub", ticker="AAA", history=bars, fetched_at=observed) == 3
    market_date = date.fromisoformat(market_day)
    args = {"provider": "stub", "ticker": "AAA", "lookback_days": 2, "end_date": market_date}
    cfg = make_runtime_config(
        today=market_date, price_context_lookback_days=2, provider_price_context_ttl=86400,
    )
    provider = HistoryProvider(end=market_day)
    store.record_sync(
        provider="stub", ticker="AAA", lookback_days=2, status="ok",
        requested_lookback_days=2, latest_trading_date=market_date,
        fetched_rows=2, stored_rows=2, checked_at=observed,
    )
    before = reconcile_price_history(ticker="AAA", provider=provider, config=cfg, store=store)
    assert before.history["date"].iloc[-1].date().isoformat() == previous_day
    assert not provider.lookback_calls

    observed = closes_at
    assert store.load_recent_bars(**args)["close"].tolist() == [100.0, 100.1]
    assert store.load_bars(
        provider="stub", ticker="AAA", start_date=market_date, end_date=market_date,
    )["close"].tolist() == [160.0]

    refreshed = reconcile_price_history(ticker="AAA", provider=provider, config=cfg, store=store)
    assert refreshed.fetched is True
    assert provider.lookback_calls == [2]
    assert refreshed.history["date"].iloc[-1].date().isoformat() == market_day
    assert refreshed.history["close"].iloc[-1] == 100.1
    assert not store.load_recent_completed_bars(
        **args, received_by=closes_at - timedelta(seconds=1),
    )["date"].dt.date.eq(market_date).any()

    assert not reconcile_price_history(
        ticker="AAA", provider=provider, config=cfg, store=store,
    ).fetched
    store.close()
    assert provider.lookback_calls == [2]


def test_cross_close_fetch_excludes_forming_day(tmp_path, monkeypatch):
    """Use request start to determine eligible sessions and completion as the receipt."""
    day = date(2026, 12, 11)
    closes_at = datetime(2026, 12, 11, 21, tzinfo=timezone.utc)
    started = closes_at - timedelta(seconds=1)
    acquired = closes_at + timedelta(seconds=1)
    observed = started
    monkeypatch.setattr(price_history_mod, "utc_now", lambda: observed)
    provider = HistoryProvider(end=day.isoformat())
    original_load = provider.load_price_history

    def load(ticker, *, lookback_days):
        nonlocal observed
        observed = acquired
        return original_load(ticker, lookback_days=lookback_days)

    monkeypatch.setattr(provider, "load_price_history", load)
    cfg = make_runtime_config(
        today=day, price_context_lookback_days=2, provider_price_context_ttl=86400,
    )
    store = PriceHistoryStore(tmp_path / "prices.db")
    result = reconcile_price_history(ticker="AAA", provider=provider, config=cfg, store=store)
    assert result.fetched and provider.lookback_calls == [3]
    assert result.fetched_rows == 3 and result.stored_rows == 2
    assert result.history["date"].iloc[-1].date().isoformat() == "2026-12-10"
    assert store.load_bars(provider="stub", ticker="AAA", start_date=day, end_date=day).empty
    store.close()
