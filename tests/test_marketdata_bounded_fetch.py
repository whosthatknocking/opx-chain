"""Exercise the real Market Data SDK wire path with an offline transport."""

from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta

import httpx
import pandas as pd
import pytest

from conftest import make_runtime_config
from opx_chain import fetch
from opx_chain.config import set_runtime_config_override
from opx_chain.fetcher import run_fetch
from opx_chain.iv_history import IVHistoryStore, get_iv_history_db_path
from opx_chain.positions import EMPTY_POSITION_SET, OptionPositionKey, PositionSet
from opx_chain.provider_usage import get_marketdata_credit_totals, response_observer
from opx_chain.providers import marketdata
from opx_chain.providers.base import ProviderAuthenticationError, ProviderQuotaError
from opx_chain.runlog import logger_name
from opx_chain.storage.factory import get_storage_backend


MARKET_DATE = date(2026, 12, 1)
ASSESSMENT = pd.Timestamp("2026-12-01T15:00:00Z")
HELD = OptionPositionKey("TSLA", "2027-12-01", "put", 95.0)
POSITIONS = PositionSet(frozenset(), frozenset((HELD,)))
HELD_SYMBOL = "TSLA271201P00095000"
ORDINARY_SYMBOLS = ["TSLA261201C00100000", "TSLA261208P00100000"]


def _contract(days, side, strike):
    expiry = MARKET_DATE + timedelta(days=days)
    action = side[0].upper()
    return {
        "optionSymbol": f"TSLA{expiry:%y%m%d}{action}{strike * 1000:08d}",
        "underlying": "TSLA",
        "expiration": int(pd.Timestamp(expiry, tz="UTC").timestamp()) + 21 * 3600,
        "side": side,
        "strike": strike,
        "firstTraded": 1710709200,
        "dte": days,
        "updated": int(ASSESSMENT.timestamp()) - 60,
        "bid": 1.2,
        "bidSize": 10,
        "ask": 1.4,
        "askSize": 14,
        "mid": 1.3,
        "last": 1.31,
        "openInterest": 450,
        "volume": 120,
        "inTheMoney": False,
        "intrinsicValue": 0.0,
        "extrinsicValue": 1.3,
        "underlyingPrice": 101.0,
        "iv": 0.31,
        "delta": 0.42 if side == "call" else -0.42,
        "gamma": 0.07,
        "theta": -0.11,
        "vega": 0.18,
    }


def _columns(rows):
    return {"s": "ok", **{key: [row[key] for row in rows] for key in rows[0]}}


class OfflineMarketData:  # pylint: disable=too-many-instance-attributes
    """Respond only through an in-memory transport, including after errors."""

    def __init__(self, config):
        self.config = config
        self.ordinary = [_contract(0, "call", 100), _contract(7, "put", 100)]
        self.exact = _contract(365, "put", 95)
        self.full = self.ordinary + [self.exact.copy(), _contract(365, "call", 125)]
        self.requests = []
        self.bounded_responses = []
        self.exact_response = None
        self.stock_missing = False

    def respond(self, request):
        """Return the response for the requested scope or fail closed."""
        params = dict(request.url.params)
        path = request.url.path
        self.requests.append((path, params))
        if path == "/v1/stocks/quotes/TSLA/":
            quote = {} if self.stock_missing else {
                "s": "ok", "last": [103.0], "updated": [int(ASSESSMENT.timestamp()) - 60],
            }
            status = 200
        elif path == "/v1/options/chain/TSLA/" and "dte" in params:
            if self.bounded_responses:
                status, quote = self.bounded_responses.pop(0)
                if status is None:
                    raise httpx.ReadTimeout("offline disconnect", request=request)
            else:
                lower = int(params["dte"].split("-")[0])
                status, quote = 200, _columns(self.ordinary[lower:])
        elif path == "/v1/options/chain/TSLA/" and params.get("expiration") == "all":
            status, quote = 200, _columns(self.full)
        elif path == f"/v1/options/quotes/{HELD_SYMBOL}/":
            optional_identity = {"underlying", "side", "expiration", "strike", "firstTraded"}
            raw = {key: value for key, value in self.exact.items() if key not in optional_identity}
            status, quote = self.exact_response or (203, _columns([raw]))
        else:
            raise AssertionError(f"Unexpected offline request {path}")
        response = httpx.Response(status, json=quote, headers={
            "X-Api-Ratelimit-Limit": "10000",
            "X-Api-Ratelimit-Remaining": "9400",
            "X-Api-Ratelimit-Reset": str(int(ASSESSMENT.timestamp()) + 3600),
            "X-Api-Ratelimit-Consumed": str(len(quote.get("optionSymbol", []))),
        })
        response.elapsed = timedelta(0)
        return response

    @property
    def chain_queries(self):
        """Report the full and bounded chain requests."""
        return [params for path, params in self.requests if "/options/chain/" in path]

    @property
    def exact_count(self):
        """Count held-contract quote requests."""
        return sum("/options/quotes/" in path for path, _ in self.requests)


@pytest.fixture(name="offline")
def offline_fixture(monkeypatch, tmp_path):
    """Install a fake SDK transport and freeze the operator acquisition clock."""
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    config = make_runtime_config(
        data_provider="marketdata",
        marketdata_api_token="offline-placeholder",
        marketdata_mode="live",
        marketdata_bounded_chain_fetch=True,
        marketdata_max_retries=0,
        today=MARKET_DATE,
        max_expiration="2026-12-08",
        max_expiration_weeks=1,
        enable_filters=False,
        storage_enabled=True,
        storage_dir=tmp_path / "data",
        storage_dataset_format="parquet",
        provider_cache_backend="filesystem",
        provider_cache_dir=tmp_path / "cache",
    )
    fixture = OfflineMarketData(config)
    set_runtime_config_override(config)
    monkeypatch.setattr(marketdata, "market_calendar_today", lambda now=None: MARKET_DATE)
    monkeypatch.setattr(marketdata, "utc_now_timestamp", lambda: ASSESSMENT)
    monkeypatch.setattr(fetch, "utc_now_timestamp", lambda: ASSESSMENT)

    clients = []

    def get_client(sdk):
        client = httpx.Client(
            base_url="https://api.marketdata.app",
            transport=httpx.MockTransport(fixture.respond),
            event_hooks={"response": [response_observer(sdk.token)]},
        )
        clients.append(client)
        return client

    monkeypatch.setattr(marketdata.OpxMarketDataClient, "_get_client", get_client)
    provider = marketdata.MarketDataProvider()
    monkeypatch.setattr(fetch, "get_data_provider", lambda: provider)
    yield fixture
    for client in clients:
        client.close()


def _fetch(positions=POSITIONS):
    return fetch.fetch_ticker_option_chain("TSLA", position_set=positions, skip_events=True)


def _load_iv_history(config):
    with closing(IVHistoryStore(get_iv_history_db_path(config), read_only=True)) as store:
        return store.load_history(
            provider="marketdata", ticker="TSLA", lookback_days=1, end_date=MARKET_DATE,
        )


@pytest.mark.parametrize("screening", [False, True])
def test_bounded_and_full_publish_same_candidate_and_held_rows(
    offline, tmp_path, screening,
):
    """Both paths publish the same candidate rows and exact held quote."""
    config = replace(offline.config, provider_cache_backend="none")
    set_runtime_config_override(config)
    positions_path = tmp_path / "positions.csv"
    positions_path.write_text("Symbol,Description\n-TSLA271201P95,held put\n", encoding="utf-8")
    storage = get_storage_backend(config)
    args = {
        "positions_path": positions_path,
        "tickers": ("TSLA",),
        "max_expiration_weeks": 1,
        "skip_events": True,
        "enable_filters": screening,
    }
    bounded = run_fetch(**args)
    assert offline.chain_queries == [{"dte": "0-7", "mode": "live"}]
    assert offline.exact_count == 1
    bounded_iv = _load_iv_history(config).drop(columns=["dataset_id", "run_id"])
    set_runtime_config_override(replace(config, marketdata_bounded_chain_fetch=False))
    legacy = run_fetch(**args)
    assert offline.chain_queries[1]["expiration"] == "all"
    bounded_frame = storage.load_validated_option_chain_dataset(bounded.dataset_id).frame
    legacy_frame = storage.load_validated_option_chain_dataset(legacy.dataset_id).frame
    pd.testing.assert_frame_equal(bounded_frame, legacy_frame, check_dtype=False)
    assert set(bounded_frame["contract_symbol"]) == {*ORDINARY_SYMBOLS, HELD_SYMBOL}
    assert bounded_frame.set_index("contract_symbol").at[HELD_SYMBOL, "bid_size"] == 10
    assert bounded.row_scope == legacy.row_scope
    legacy_iv = _load_iv_history(config).drop(columns=["dataset_id", "run_id"])
    assert not bounded_iv.empty
    pd.testing.assert_frame_equal(bounded_iv, legacy_iv)


def test_unheld_ticker_starts_at_one_dte(offline):
    """Leave same-day expirations to tickers with portfolio exposure."""
    frame = _fetch(EMPTY_POSITION_SET)
    assert offline.chain_queries == [{"dte": "1-7", "mode": "live"}]
    assert offline.exact_count == 0
    assert frame["contract_symbol"].tolist() == [ORDINARY_SYMBOLS[1]]


def test_stock_only_positions_include_same_day(offline):
    """Stock-only exposure gets the same lower DTE bound as an option position."""
    frame = _fetch(PositionSet(frozenset(("TSLA",)), frozenset()))
    assert offline.chain_queries == [{"dte": "0-7", "mode": "live"}]
    assert offline.exact_count == 0
    assert frame["contract_symbol"].tolist() == ORDINARY_SYMBOLS


@pytest.mark.parametrize(
    "overrides", [
        {"marketdata_bounded_chain_fetch": False},
        {"marketdata_mode": None},
        {"marketdata_mode": "cached"},
        {"max_expiration": None},
        {"max_expiration": "2140-12-01"},
    ],
)
def test_unsupported_modes_and_scopes_keep_legacy_requests(offline, overrides):
    """Apply range optimization only to explicitly supported scopes."""
    set_runtime_config_override(replace(offline.config, **overrides))
    assert not _fetch().empty
    assert [query.get("expiration") for query in offline.chain_queries] == ["all"]
    assert offline.exact_count == 0


@pytest.mark.parametrize("case, expected", [
    ("empty", "empty_range"),
    ("unsupported", "unsupported_dte_range"),
    ("clock", "range_or_dte_reference_mismatch"),
    ("duplicate", "invalid_scoped_rows"),
    ("invalid_shape", "invalid_scoped_response_shape"),
    ("crossed", "scoped_quote_requires_refresh"),
    ("held_inside_missing", "missing_in_range_held_series"),
    ("exact_missing", "missing_exact_quote"),
    ("exact_size_missing", "missing_exact_quote_fields"),
    ("exact_identity", "exact_identity_mismatch"),
    ("exact_delayed", "exact_quote_delivery_unverified"),
    ("exact_crossed", "scoped_quote_requires_refresh"),
    ("exact_no_ask", "unusable_exact_quote"),
    ("exact_adjusted", "exact_identity_mismatch"),
    ("ambiguous", "ambiguous_held_series"),
])
def test_incompatible_acquisition_falls_back_once(  # pylint: disable=too-many-branches
    offline, caplog, case, expected,
):
    """Discard the provisional result and try the complete chain once."""
    config = replace(offline.config, provider_cache_backend="none")
    set_runtime_config_override(config)
    positions = POSITIONS
    if case == "empty":
        offline.bounded_responses.append((404, {"s": "no_data"}))
    elif case == "unsupported":
        offline.bounded_responses.append((400, {"s": "error", "errmsg": "Unknown dte filter"}))
    elif case == "clock":
        offline.ordinary[0] = {**offline.ordinary[0], "dte": 1}
    elif case == "duplicate":
        offline.ordinary.append(offline.ordinary[0])
    elif case == "invalid_shape":
        offline.bounded_responses.append((200, {**_columns(offline.ordinary), "bidSize": [20]}))
    elif case == "crossed":
        offline.ordinary[0] = {**offline.ordinary[0], "bid": 1.5}
    elif case == "held_inside_missing":
        positions = PositionSet(frozenset(), frozenset((
            OptionPositionKey("TSLA", "2026-12-08", "put", 105.0),
        )))
    elif case == "exact_missing":
        offline.exact_response = (404, {"s": "no_data"})
    elif case == "exact_size_missing":
        offline.exact.pop("bidSize")
    elif case == "exact_identity":
        offline.exact["optionSymbol"] = offline.exact["optionSymbol"].replace("95000", "96000")
    elif case == "exact_delayed":
        offline.exact["updated"] -= 1200
    elif case == "exact_crossed":
        offline.exact["bid"] = 1.5
    elif case == "exact_no_ask":
        offline.exact.update(ask=0, bid=0)
    elif case == "exact_adjusted":
        offline.exact["nonstandard"] = True
    elif case == "ambiguous":
        positions = PositionSet(frozenset(), frozenset((replace(HELD, strike=95.0001),)))
    with caplog.at_level("INFO", logger=logger_name("providers.marketdata")):
        candidate = _fetch(positions)
    assert f"reason={expected}" in caplog.text
    assert offline.chain_queries[-1]["expiration"] == "all"
    assert len(offline.chain_queries) == (1 if case == "ambiguous" else 2)
    assert sum("expiration" in query for query in offline.chain_queries) == 1
    set_runtime_config_override(replace(config, marketdata_bounded_chain_fetch=False))
    pd.testing.assert_frame_equal(candidate, _fetch(positions))


def test_scoped_rows_do_not_read_or_replace_warm_full_expiry(offline):
    """Keep held-only expiry rows out of the full expiry cache."""
    legacy = replace(offline.config, marketdata_bounded_chain_fetch=False)
    set_runtime_config_override(legacy)
    assert _fetch().loc[lambda df: df.contract_symbol.eq(HELD_SYMBOL), "bid"].item() == 1.2

    offline.exact["bid"] = 1.25
    set_runtime_config_override(offline.config)
    scoped = _fetch()
    assert scoped.loc[scoped.contract_symbol.eq(HELD_SYMBOL), "bid"].item() == 1.25

    set_runtime_config_override(legacy)
    assert _fetch().loc[lambda df: df.contract_symbol.eq(HELD_SYMBOL), "bid"].item() == 1.2


def test_delayed_scope_preserves_its_own_quote_times(offline):
    """Keep original timestamps after verifying the delayed session."""
    set_runtime_config_override(replace(offline.config, marketdata_mode="delayed"))
    for row in (*offline.ordinary, offline.exact):
        row["updated"] -= 900
    offline.exact["updated"] -= 20
    frame = _fetch()
    assert offline.chain_queries == [{"dte": "0-7", "mode": "delayed"}]
    times = frame.set_index("contract_symbol")["option_quote_time"]
    assert (times[ORDINARY_SYMBOLS[0]] - times[HELD_SYMBOL]).total_seconds() == 20


def test_stock_snapshot_reuses_full_chain(offline):
    """Reuse the full chain already acquired for a missing stock quote."""
    offline.stock_missing = True
    assert set(_fetch()["contract_symbol"]) == {*ORDINARY_SYMBOLS, HELD_SYMBOL}
    assert len(offline.chain_queries) == 1
    assert offline.chain_queries[0]["expiration"] == "all"
    assert offline.exact_count == 0


@pytest.mark.parametrize("status, error", [
    (401, ProviderAuthenticationError),
    (429, ProviderQuotaError),
])
def test_terminal_provider_rejections_do_not_fallback(offline, status, error):
    """Avoid spending another request after an auth or quota failure."""
    offline.bounded_responses.append((status, {"s": "error"}))
    with pytest.raises(error):
        _fetch()
    assert len(offline.chain_queries) == 1
    assert offline.exact_count == 0


def test_retry_and_unknown_cost_include_disconnect(offline, monkeypatch, caplog):
    """Count retry responses and unknown cost for disconnects separately."""
    monkeypatch.setattr(marketdata.time, "sleep", lambda _seconds: None)
    set_runtime_config_override(replace(offline.config, marketdata_max_retries=2))
    offline.bounded_responses.extend([
        (None, None),
        (503, {"s": "error"}),
    ])
    before = sum(row.observed_credits for row in get_marketdata_credit_totals()
                 if row.endpoint == "options_quotes")
    with caplog.at_level("INFO", logger=logger_name("providers.marketdata")):
        assert len(_fetch()) == 3
    assert len(offline.chain_queries) == 3
    assert "attempts=4 returned_rows=3 known_credits=3 unknown_cost_attempts=1" in caplog.text
    rows = {(item.endpoint, item.ticker): item for item in get_marketdata_credit_totals()}
    assert rows[("options_quotes", None)].observed_credits - before == 1


def test_market_date_change_discards_provisional_chain(offline, monkeypatch):
    """An acquisition crossing market midnight must retain the legacy scope."""
    days = iter((MARKET_DATE, MARKET_DATE + timedelta(days=1)))
    monkeypatch.setattr(marketdata, "market_calendar_today", lambda now=None: next(days))
    assert len(_fetch(EMPTY_POSITION_SET)) == 1
    assert ["dte" in query for query in offline.chain_queries] == [True, False]


def test_enabled_dry_run_and_historical_backfill_keep_original_paths(offline):
    """Do not narrow historical or access the provider on dry-run."""
    assert run_fetch(tickers=("TSLA",), dry_run=True) is None
    assert not offline.requests
    provider = marketdata.MarketDataProvider()
    assert not provider.load_historical_option_chain_frame(
        "TSLA", observation_date=MARKET_DATE,
    ).empty
    assert offline.chain_queries == [{
        "format": "json", "mode": "live", "expiration": "all", "date": "2026-12-01",
    }]
