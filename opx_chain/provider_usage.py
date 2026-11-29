"""Public, process-local provider-credit evidence; never strategy policy.

Reads are network-free. Credential-generation handles are opaque and must not
be serialized. Explicit refresh makes one bounded request without SDK retries.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac
import math
import re
import secrets
import threading
from typing import Any, Mapping

import httpx

from opx_chain.config import get_provider_credentials, get_runtime_config
from opx_chain.json_utils import loads_strict_json


@dataclass(frozen=True)
class ProviderUsageState:
    """Normalized evidence for the current configured provider credential."""
    capability: str
    observation: dict[str, Any] | None = None
    entitlement: dict[str, Any] | None = None
    generation: object = field(default=None, repr=False)


@dataclass(frozen=True)
class ProviderUsageRefreshResult:
    """Refresh evidence plus an allowlisted, non-secret failure code."""
    state: ProviderUsageState
    error_code: str | None = None


@dataclass(frozen=True)
class MarketDataCreditTotals:
    """Observed response counts and known credits for one request target."""
    endpoint: str
    ticker: str | None
    responses: int
    observed_credits: int
    unknown_cost_responses: int


_LOCK = threading.RLock()
_SECRET = secrets.token_bytes(32)
_MAX_TICKER_BUCKETS = 2048
_CONSUMED = "credits_consumed_by_request"
_USER_TARGET = ("user", None)
_TARGET_PATH = re.compile(
    r"/v1/(options/(?:chain|expirations|strikes|quotes)|"
    r"stocks/(?:quotes|prices|earnings|dividends|candles/[A-Za-z0-9]+))/([^/]+)/?"
)
_TICKER = re.compile(r"[A-Za-z0-9^][A-Za-z0-9.^_-]{0,23}", re.ASCII)


@dataclass
class _Registry:
    identity: bytes | None = None
    generation: object = field(default_factory=object)
    observation: dict[str, Any] | None = None
    entitlement: dict[str, Any] | None = None
    credit_totals: dict[tuple[str, str | None], MarketDataCreditTotals] = field(
        default_factory=dict,
    )
    ticker_bucket_count: int = 0


_STATE = _Registry()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _activate(token: str) -> object:
    identity = hmac.digest(_SECRET, token.encode(), hashlib.sha256)
    with _LOCK:
        if identity != _STATE.identity:
            _STATE.identity, _STATE.generation = identity, object()
            _STATE.observation = _STATE.entitlement = None
            _STATE.credit_totals.clear()
            _STATE.ticker_bucket_count = 0
        return _STATE.generation


def get_provider_usage(provider: str) -> ProviderUsageState:
    """Read without initializing an SDK client or making a provider request."""
    if provider not in {"marketdata", "massive", "yfinance"}:
        raise ValueError("Unknown data provider")
    if provider != "marketdata":
        return ProviderUsageState("not_supported")
    token = get_provider_credentials(provider).get("api_token", "")
    with _LOCK:
        generation = _activate(token)
        return ProviderUsageState(
            "supported" if token else "not_configured",
            deepcopy(_STATE.observation), deepcopy(_STATE.entitlement), generation,
        )


def get_marketdata_credit_totals() -> tuple[MarketDataCreditTotals, ...]:
    """Read current-credential HTTP response totals without provider I/O."""
    with _LOCK:
        get_provider_usage("marketdata")
        return tuple(sorted(_STATE.credit_totals.values(),
                            key=lambda row: (row.endpoint, row.ticker or "")))


def _request_target(url: httpx.URL) -> tuple[str, str | None] | None:
    if url.scheme != "https" or url.host != "api.marketdata.app" or url.port not in (None, 443):
        return None
    if url.path.rstrip("/") == "/user":
        return _USER_TARGET
    match = _TARGET_PATH.fullmatch(url.path)
    if match is None:
        return ("other", None)
    route, symbol = match.groups()
    endpoint = "_".join(route.split("/")[:2])
    # A combined request has one cost. Do not fan it out or guess an OCC root.
    ticker = symbol.upper() if _TICKER.fullmatch(symbol) and endpoint != "options_quotes" else None
    return endpoint, ticker


def _record_credits(target: tuple[str, str | None], consumed: int | None) -> None:
    endpoint, ticker = target
    if ticker is not None and target not in _STATE.credit_totals:
        if _STATE.ticker_bucket_count >= _MAX_TICKER_BUCKETS:
            ticker = None
        else:
            _STATE.ticker_bucket_count += 1
    key = (endpoint, ticker)
    previous = _STATE.credit_totals.get(key) or MarketDataCreditTotals(*key, 0, 0, 0)
    _STATE.credit_totals[key] = MarketDataCreditTotals(
        endpoint, ticker, previous.responses + 1,
        previous.observed_credits + (consumed or 0),
        previous.unknown_cost_responses + (consumed is None),
    )


def response_observer(token: str):
    """Bind passive SDK telemetry to the credential used to create that client."""
    with _LOCK:
        configured = get_provider_credentials("marketdata").get("api_token", "")
        active_generation = _activate(configured)
        generation = active_generation if configured and token == configured else None

    def observe(response):
        try:
            if generation is None:
                return
            target = _request_target(response.request.url)
            if target is None:
                return
            candidate = capture_response(generation, response.headers, target=target)
            # The fetch progress line can show the same observation without
            # recording a second response or parsing the request URL again.
            response.extensions["opx_credit_usage"] = (
                *target, candidate[_CONSUMED] if candidate is not None else None,
            )
        except Exception:  # pylint: disable=broad-exception-caught
            # Optional telemetry cannot alter ordinary provider success or failure.
            pass
    return observe


def _integer(value: object, minimum: int | None = None) -> int | None:
    if not isinstance(value, str) or not re.fullmatch(r"-?[0-9]{1,16}", value.strip()):
        return None
    number = int(value)
    if abs(number) > 2**53 - 1 or (minimum is not None and number < minimum):
        return None
    return number


def _parse_headers(headers: Mapping[str, str], source: str) -> dict[str, Any] | None:
    normalized = {str(k).lower(): v for k, v in headers.items()}
    prefix = "x-api-ratelimit-"
    if not any(prefix + k in normalized for k in ("limit", "remaining", "consumed", "reset")):
        return None
    epoch = _integer(normalized.get(prefix + "reset"), 1)
    try:
        reset = datetime.fromtimestamp(epoch, timezone.utc).isoformat() if epoch else None
    except (ValueError, OverflowError, OSError):
        reset = None
    return {
        "observed_at": _now().isoformat(), "source": source,
        "credit_limit": _integer(normalized.get(prefix + "limit"), 1),
        "credits_remaining": _integer(normalized.get(prefix + "remaining")),
        _CONSUMED: _integer(normalized.get(prefix + "consumed"), 0),
        "reset_at": reset,
    }


def _complete(value: dict[str, Any]) -> bool:
    remaining, limit = value["credits_remaining"], value["credit_limit"]
    return remaining is not None and value["reset_at"] is not None and (
        limit is None or remaining <= limit
    )


# Multiple exits preserve the explicit observation-ordering precedence.
# pylint: disable-next=too-many-return-statements
def _prefer(candidate: dict[str, Any], current: dict[str, Any] | None) -> bool:
    if current is None:
        return True
    new_reset, old_reset = candidate["reset_at"], current["reset_at"]
    if new_reset != old_reset:
        if new_reset is None:
            return False
        return old_reset is None or new_reset > old_reset
    if _complete(candidate) != _complete(current):
        return _complete(candidate)
    if _complete(candidate):
        new_balance, old_balance = candidate["credits_remaining"], current["credits_remaining"]
        if new_balance != old_balance:
            return new_balance < old_balance
    else:
        new_fields = sum(candidate[k] is not None for k in ("reset_at", "credits_remaining"))
        old_fields = sum(current[k] is not None for k in ("reset_at", "credits_remaining"))
        if new_fields != old_fields:
            return new_fields > old_fields
    return candidate["observed_at"] >= current["observed_at"]


def capture_response(generation: object, headers: Mapping[str, str], *,
                     source: str = "response_headers",
                     target: tuple[str, str | None] | None = None) -> dict[str, Any] | None:
    """Capture one response atomically; stale credential generations are ignored.

    Package-internal producer hook. It must never affect ordinary HTTP behavior.
    """
    candidate = _parse_headers(headers, source)
    with _LOCK:
        current = get_provider_usage("marketdata")
        if generation is not current.generation:
            return None
        if target is not None:
            _record_credits(target, candidate[_CONSUMED] if candidate is not None else None)
        if candidate is not None and _prefer(candidate, _STATE.observation):
            _STATE.observation = candidate
    return candidate


async def _request_user(
    token: str, timeout_seconds: float, generation: object,
) -> tuple[int, dict[str, Any] | None, Any]:
    # Async cancellation gives a total deadline, including pacing and body reads.
    async def request() -> tuple[int, dict[str, Any] | None, Any]:
        interval = get_runtime_config().marketdata_request_interval_seconds
        if interval > 0:
            await asyncio.sleep(interval)
        async with httpx.AsyncClient(timeout=timeout_seconds, follow_redirects=False) as client:
            async with client.stream("GET", "https://api.marketdata.app/user/",
                                     headers={"Authorization": f"Bearer {token}"}) as response:
                # A stalled or invalid body does not invalidate the credit receipt.
                observation = capture_response(
                    generation, response.headers, source="user_endpoint", target=_USER_TARGET,
                )
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > 65536:
                        return response.status_code, observation, _INVALID_BODY
                try:
                    payload = loads_strict_json(bytes(body).decode("utf-8"))
                except ValueError:
                    payload = _INVALID_BODY
                return response.status_code, observation, payload
    return await asyncio.wait_for(request(), timeout=timeout_seconds)


_INVALID_BODY = object()


def _error_code(status: int, payload: Any) -> str | None:
    if status in {200, 203}:
        return None
    if status in {401, 403}:
        return "AUTHENTICATION_FAILED"
    if status == 429 and isinstance(payload, dict):
        message = str(payload.get("errmsg", payload.get("message", ""))).lower()
        if "credit limit" in message or "credits exhausted" in message:
            return "CREDIT_EXHAUSTED"
        if "concurren" in message or "simultaneous" in message:
            return "CONCURRENCY_LIMIT"
    return "PROVIDER_ERROR"


def refresh_provider_usage(
    provider: str, *, timeout_seconds: float = 5.0,
) -> ProviderUsageRefreshResult:
    """Explicit one-request refresh. Call off the server event loop."""
    if (isinstance(timeout_seconds, bool) or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0):
        raise ValueError("timeout_seconds must be finite and positive")
    with _LOCK:
        state = get_provider_usage(provider)
        if state.capability != "supported":
            return ProviderUsageRefreshResult(state)
        token = get_provider_credentials(provider).get("api_token", "")
        if _activate(token) is not state.generation:
            return ProviderUsageRefreshResult(get_provider_usage(provider))
    try:
        status, candidate, payload = asyncio.run(
            _request_user(token, min(timeout_seconds, 5.0), state.generation),
        )
    except (TimeoutError, asyncio.TimeoutError, httpx.TimeoutException):
        return ProviderUsageRefreshResult(get_provider_usage(provider), "TIMEOUT")
    except Exception:  # pylint: disable=broad-exception-caught
        # Optional telemetry must not expose transport/config exceptions.
        return ProviderUsageRefreshResult(get_provider_usage(provider), "PROVIDER_ERROR")
    error = _error_code(status, payload)
    if error is None:
        if (payload is _INVALID_BODY or candidate is None or not _complete(candidate)
                or candidate["reset_at"] <= candidate["observed_at"]):
            error = "INVALID_USAGE_RESPONSE"
        if isinstance(payload, dict):
            permission = payload.get("optionsDataPermissions")
            if isinstance(permission, str):
                # Allow only bounded printable text; never retain the raw user body.
                entitlement = {"options_data_permissions": "".join(
                    c for c in permission if c.isprintable())[:256],
                    "observed_at": _now().isoformat()}
                with _LOCK:
                    if get_provider_usage(provider).generation is state.generation:
                        _STATE.entitlement = entitlement
    return ProviderUsageRefreshResult(get_provider_usage(provider), error)
