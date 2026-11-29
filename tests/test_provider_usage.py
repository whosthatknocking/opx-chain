"""Offline provider-credit normalization, rotation, transport and ordering tests."""
# pylint: disable=missing-function-docstring,protected-access,redefined-outer-name
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
from marketdata.client import MarketDataClient
import pytest

from opx_chain import provider_usage as usage
from opx_chain.providers.marketdata import MarketDataProvider, OpxMarketDataClient


@pytest.fixture(autouse=True)
def credential(monkeypatch):
    token = {"api_token": "test-credential"}
    monkeypatch.setattr(usage, "get_provider_credentials", lambda _: token)
    usage._activate("")
    monkeypatch.setattr(usage, "_now", lambda: datetime(2026, 11, 6, tzinfo=timezone.utc))
    return token


def headers(remaining="200", reset="1794009600", **kwargs):
    result = {"X-Api-Ratelimit-Limit": "1000", "X-Api-Ratelimit-Remaining": remaining,
              "X-Api-Ratelimit-Reset": reset, "X-Api-Ratelimit-Consumed": "2"}
    result.update(kwargs)
    return result


def capture(values):
    usage.capture_response(usage.get_provider_usage("marketdata").generation, values)
    return usage.get_provider_usage("marketdata").observation


@pytest.mark.parametrize("bad", [True, "1.2", "NaN", "inf", "", "1e3", "999999999999999999999"])
def test_invalid_remaining_does_not_become_zero(bad):
    observation = capture(headers(bad))
    assert observation["credits_remaining"] is None
    assert observation["credit_limit"] == 1000
    assert observation["credits_consumed_by_request"] == 2


def test_ordering_partial_new_window_and_negative_balance():
    assert capture(headers("200"))["credits_remaining"] == 200
    assert capture(headers("300"))["credits_remaining"] == 200
    assert capture(headers("0"))["credits_remaining"] == 0
    assert capture(headers("-1"))["credits_remaining"] == -1
    assert capture(headers("bad"))["credits_remaining"] == -1
    assert capture({})["credits_remaining"] == -1
    assert capture(headers("900", "1794096000"))["credits_remaining"] == 900
    assert capture(headers("-10"))["credits_remaining"] == 900


def test_credential_rotation_drops_old_inflight(credential):
    old = usage.get_provider_usage("marketdata").generation
    capture(headers())
    credential["api_token"] = "new-credential"
    assert usage.get_provider_usage("marketdata").observation is None
    usage.capture_response(old, headers("0"))
    assert usage.get_provider_usage("marketdata").observation is None
    credential.clear()
    assert usage.get_provider_usage("marketdata").capability == "not_configured"


def test_get_is_network_free_and_returns_copies(monkeypatch):
    monkeypatch.setattr(httpx, "AsyncClient", lambda **_: pytest.fail("network"))
    state = usage.get_provider_usage("marketdata")
    assert state.observation is None
    capture(headers())
    state = usage.get_provider_usage("marketdata")
    state.observation["credits_remaining"] = 999
    assert usage.get_provider_usage("marketdata").observation["credits_remaining"] == 200
    assert usage.get_provider_usage("yfinance").capability == "not_supported"
    with pytest.raises(ValueError):
        usage.get_provider_usage("unknown")


@pytest.mark.parametrize("status,payload,error", [
    (200, {"email": "private", "optionsDataPermissions": "delayed"}, None),
    (203, None, None), (200, usage._INVALID_BODY, "INVALID_USAGE_RESPONSE"),
    (401, {"message": "secret"}, "AUTHENTICATION_FAILED"),
    (429, {"errmsg": "API credit limit"}, "CREDIT_EXHAUSTED"),
    (429, {"errmsg": "concurrent requests"}, "CONCURRENCY_LIMIT"),
    (429, {}, "PROVIDER_ERROR"), (500, {}, "PROVIDER_ERROR"),
])
def test_refresh_allowlists_and_keeps_error_headers(monkeypatch, status, payload, error):
    calls = []
    async def request(token, timeout, generation):
        calls.append((token, timeout))
        observation = usage.capture_response(
            generation, headers("199"), source="user_endpoint", target=("user", None),
        )
        return status, observation, payload
    monkeypatch.setattr(usage, "_request_user", request)
    result = usage.refresh_provider_usage("marketdata")
    assert len(calls) == 1
    assert result.error_code == error
    assert result.state.observation["credits_remaining"] == 199
    assert "private" not in repr(result)
    assert "test-credential" not in repr(result)


def test_user_transport_exact_endpoint_and_no_retry(monkeypatch):
    calls = []
    def respond(request):
        calls.append(request)
        return httpx.Response(503, headers=headers(), json={"message": "secret"})
    client = httpx.AsyncClient
    monkeypatch.setattr(usage.httpx, "AsyncClient", lambda **kw: client(
        **kw, transport=httpx.MockTransport(respond)))
    result = usage.refresh_provider_usage("marketdata")
    assert result.error_code == "PROVIDER_ERROR"
    assert len(calls) == 1
    assert str(calls[0].url) == "https://api.marketdata.app/user/"
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("user", None, 1, 2, 0),
    )


def test_timeout_preserves_old_observation(monkeypatch):
    before = capture(headers())
    async def request(*_):
        raise asyncio.TimeoutError
    monkeypatch.setattr(usage, "_request_user", request)
    result = usage.refresh_provider_usage("marketdata")
    assert result.error_code == "TIMEOUT"
    assert result.state.observation == before
    assert not usage.get_marketdata_credit_totals()


def test_response_headers_survive_user_body_timeout(monkeypatch):
    class InterruptedBody(httpx.AsyncByteStream):
        """Deliver headers and part of the JSON body before timing out."""

        async def __aiter__(self):
            yield b'{"optionsDataPermissions":'
            raise httpx.ReadTimeout("body interrupted")

    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(200, headers=headers("199"), stream=InterruptedBody())

    client = httpx.AsyncClient
    monkeypatch.setattr(usage.httpx, "AsyncClient", lambda **kw: client(
        **kw, transport=httpx.MockTransport(respond)))
    result = usage.refresh_provider_usage("marketdata")
    assert len(calls) == 1
    assert result.error_code == "TIMEOUT"
    assert result.state.observation["credits_remaining"] == 199
    assert result.state.entitlement is None
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("user", None, 1, 2, 0),
    )


def test_sdk_response_hook_observes_without_startup_probe(monkeypatch):
    calls = []
    def respond(request):
        calls.append(request)
        return httpx.Response(429, headers=headers("-2"), json={"errmsg": "limit"})
    monkeypatch.setattr(MarketDataClient, "_get_client", lambda _: httpx.Client(
        base_url="https://api.marketdata.app", transport=httpx.MockTransport(respond)))
    client = OpxMarketDataClient(token="test-credential")
    assert not calls
    with client.client:
        client.client.get("/v1/options/chain/TEST/")
    assert len(calls) == 1
    assert usage.get_provider_usage("marketdata").observation["credits_remaining"] == -2
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("options_chain", "TEST", 1, 2, 0),
    )


def test_attribution_counts_responses_not_selected_balance(monkeypatch):
    monkeypatch.setattr(httpx, "Client", lambda **_: pytest.fail("network"))
    observe = usage.response_observer("test-credential")
    cases = [
        ("/v1/options/chain/aapl/?token=do-not-record", "200", "125", 200),
        ("/v1/options/chain/AAPL/", "300", "2", 429),
        ("/v1/options/chain/AAPL/", "199", "0", 204),
        ("/v1/options/chain/MSFT/", "180", "invalid", 200),
        ("/v1/stocks/quotes/MSFT/", "178", None, 200),
        ("/v1/stocks/quotes/MSFT,AAPL/", "176", "2", 200),
        ("/v1/stocks/candles/D/BRK.B/", "175", "1", 203),
        ("/v1/stocks/earnings/MSFT/", "174", "1", 200),
        ("/v1/stocks/dividends/MSFT/", "173", "1", 200),
        ("/unexpected/path/do-not-record", "172", "1", 200),
    ]
    for path, remaining, cost, status in cases:
        request = httpx.Request("GET", "https://api.marketdata.app" + path)
        response_headers = headers(remaining, **{"X-Api-Ratelimit-Consumed": cost}) if (
            cost is not None
        ) else {}
        observe(httpx.Response(status, headers=response_headers, request=request))

    totals = usage.get_marketdata_credit_totals()
    assert totals == (
        usage.MarketDataCreditTotals("options_chain", "AAPL", 3, 127, 0),
        usage.MarketDataCreditTotals("options_chain", "MSFT", 1, 0, 1),
        usage.MarketDataCreditTotals("other", None, 1, 1, 0),
        usage.MarketDataCreditTotals("stocks_candles", "BRK.B", 1, 1, 0),
        usage.MarketDataCreditTotals("stocks_dividends", "MSFT", 1, 1, 0),
        usage.MarketDataCreditTotals("stocks_earnings", "MSFT", 1, 1, 0),
        usage.MarketDataCreditTotals("stocks_quotes", None, 1, 2, 0),
        usage.MarketDataCreditTotals("stocks_quotes", "MSFT", 1, 0, 1),
    )
    assert "do-not-record" not in repr(totals)
    assert usage.get_provider_usage("marketdata").observation["credits_remaining"] == 172


def test_provider_progress_and_retry_count_the_same_http_responses(monkeypatch, capsys):
    attempts = iter([
        httpx.Response(503, headers={"Retry-After": "0"}, json={"s": "error"}),
        httpx.Response(200, headers=headers("199"), json={"s": "ok"}),
    ])

    def respond(_):
        response = next(attempts)
        response.elapsed = timedelta(milliseconds=1)
        return response

    monkeypatch.setattr(MarketDataClient, "_get_client", lambda _: httpx.Client(
        base_url="https://api.marketdata.app",
        transport=httpx.MockTransport(respond),
    ))
    provider = MarketDataProvider()
    monkeypatch.setattr(provider, "_api_token", lambda: "test-credential")
    monkeypatch.setattr(provider, "_request_interval_seconds", lambda: 0)
    monkeypatch.setattr(provider, "_max_retries", lambda: 1)
    response = provider._client()._make_request(
        "GET", "stocks/quotes/SPY/?mode=live&trace=options/chain/", raise_for_status=False,
        retry_status_codes=[], populate_rate_limits=False,
    )

    assert response.status_code == 200
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("stocks_quotes", "SPY", 2, 2, 1),
    )
    progress = capsys.readouterr().out
    assert (
        "stocks_quotes status=503 results_count=0 ticker=SPY credits_consumed=unknown" in progress
    )
    assert "stocks_quotes status=200 results_count=0 ticker=SPY credits_consumed=2" in progress
    assert "options_chain" not in progress


def test_credit_attribution_does_not_leak_between_credentials(credential):
    observe = usage.response_observer("test-credential")
    request = httpx.Request("GET", "https://api.marketdata.app/v1/options/chain/SPY/")
    observe(httpx.Response(200, headers=headers(), request=request))
    assert len(usage.get_marketdata_credit_totals()) == 1
    credential["api_token"] = "new-credential"
    stale = httpx.Response(200, headers=headers(), request=request)
    observe(stale)
    assert not usage.get_marketdata_credit_totals()
    assert stale.extensions["opx_credit_usage"] == ("options_chain", "SPY", None)
    current = usage.response_observer("new-credential")
    other_origin = httpx.Request("GET", "https://example.test/v1/options/chain/SPY/")
    current(httpx.Response(200, headers=headers(), request=other_origin))
    assert not usage.get_marketdata_credit_totals()


def test_observer_uses_one_credential_read_when_binding_generation(monkeypatch, credential):
    reads = iter(({"api_token": "test-credential"}, {"api_token": "rotated"}))
    monkeypatch.setattr(usage, "get_provider_credentials", lambda _: next(reads))
    observe = usage.response_observer("test-credential")
    monkeypatch.setattr(usage, "get_provider_credentials", lambda _: credential)
    request = httpx.Request("GET", "https://api.marketdata.app/v1/options/chain/SPY/")
    observe(httpx.Response(200, headers=headers(), request=request))
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("options_chain", "SPY", 1, 2, 0),
    )


def test_high_cardinality_coalesces_without_losing_credits(monkeypatch):
    monkeypatch.setattr(usage, "_MAX_TICKER_BUCKETS", 1)
    observe = usage.response_observer("test-credential")
    for ticker in ("SPY", "QQQ", "DIA", "SPY"):
        request = httpx.Request("GET", f"https://api.marketdata.app/v1/options/chain/{ticker}/")
        observe(httpx.Response(200, headers=headers(), request=request))
    assert usage.get_marketdata_credit_totals() == (
        usage.MarketDataCreditTotals("options_chain", None, 2, 4, 0),
        usage.MarketDataCreditTotals("options_chain", "SPY", 2, 4, 0),
    )


def test_mismatched_client_token_never_populates_current_credential():
    hook = usage.response_observer("old-credential")
    hook(httpx.Response(200, headers=headers("0")))
    assert usage.get_provider_usage("marketdata").observation is None


@pytest.mark.parametrize("remaining,limit,reset,complete", [
    ("200", "0", "1794009600", True),
    ("200", "bad", "1794009600", True),
    ("2000", "1000", "1794009600", False),
    ("200", "1000", "9999999999999999", False),
    ("200", "1000", "NaN", False),
])
def test_partial_validity(remaining, limit, reset, complete):
    observation = capture(headers(remaining, reset, **{"X-Api-Ratelimit-Limit": limit}))
    assert usage._complete(observation) is complete


def test_total_deadline_includes_pacing(monkeypatch):
    monkeypatch.setattr(usage, "get_runtime_config", lambda: SimpleNamespace(
        marketdata_request_interval_seconds=1))
    monkeypatch.setattr(httpx, "AsyncClient",
                        lambda **_: pytest.fail("deadline exceeded before I/O"))
    assert usage.refresh_provider_usage("marketdata", timeout_seconds=0.01).error_code == "TIMEOUT"


@pytest.mark.parametrize("status,body,error,permission", [
    (200,b'{"optionsDataPermissions":"delayed","email":"private"}',None,"delayed"),
    (203,b'{"optionsDataPermissions":""}',None,""),
    (200,b'null',None,None),
    (200,b'NaN',"INVALID_USAGE_RESPONSE",None),
    (200,b'{"other":Infinity}',"INVALID_USAGE_RESPONSE",None),
    (200,b'{invalid',"INVALID_USAGE_RESPONSE",None),
    (200,b'\xff',"INVALID_USAGE_RESPONSE",None),
    (200,b' ' * 65537,"INVALID_USAGE_RESPONSE",None),
    (401,b'{"message":"secret"}',"AUTHENTICATION_FAILED",None),
    (429,b'{"errmsg":"API credit limit"}',"CREDIT_EXHAUSTED",None),
    (429,b'{"errmsg":"concurrent requests"}',"CONCURRENCY_LIMIT",None),
])
def test_actual_refresh_transport_decodes_bounded_json(
    monkeypatch, status, body, error, permission,
):
    calls = []
    def respond(request):
        calls.append(request)
        return httpx.Response(status, content=body, headers=headers("199"))
    client = httpx.AsyncClient
    monkeypatch.setattr(usage.httpx, "AsyncClient", lambda **kw: client(
        **kw, transport=httpx.MockTransport(respond)))
    result = usage.refresh_provider_usage("marketdata")
    assert len(calls) == 1
    assert result.error_code == error
    assert result.state.observation["credits_remaining"] == 199
    if permission is None:
        assert result.state.entitlement is None
    else:
        assert result.state.entitlement["options_data_permissions"] == permission
    assert "private" not in repr(result)
    assert "secret" not in repr(result)
