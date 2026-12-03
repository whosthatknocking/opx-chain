"""Opt-in acquisition of the two OFR FSI credit and funding contributions."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import multiprocessing
from pathlib import Path
import tempfile
import time

from opx_chain.benchmark_series import (
    ApprovedNetworkScope,
    BenchmarkSeriesError,
    DAILY_SERIES_FETCH_MODES,
    MAX_REQUEST_SECONDS,
    MAX_SOURCE_BYTES,
    MIN_ATTEMPT_INTERVAL_SECONDS,
    RefreshStatus,
    _bounded_provider_worker,
)
from opx_chain.locks import acquire_nonblocking_file_lock, release_file_lock
from opx_chain.paths import get_cache_dir
from opx_chain.storage.atomic import atomic_write_bytes
from opx_chain.timestamps import utc_now

OFR_SOURCE_ID = "ofr_credit_funding"
OFR_PROVIDER_ID = "ofr_fsi"
OFR_SOURCE_URL = "https://www.financialresearch.gov/financial-stress-index/data/fsi.json"
OFR_UNIT = "INDEX_CONTRIBUTION"
OFR_SERIES_IDS = ("Credit", "Funding")

_CACHE_SCHEMA = "ofr-credit-funding-v1"
_MAX_CACHE_BYTES = 32 * 1024
_MAX_WORKER_BYTES = 4096
_MAX_HISTORY = 16
_AUTO_INTERVAL = timedelta(hours=24)
_LIVE_WINDOW = timedelta(seconds=10)
_EPOCH = date(1970, 1, 1)
_DAY_MS = 86_400_000
_INVALID = object()

# Exact scalar checks exclude booleans from numbers and datetimes from dates.
# pylint: disable=unidiomatic-typecheck


@dataclass(frozen=True)
class OfrCreditFundingCapability:
    """Source support, not permission or evidence."""

    source_id: str = OFR_SOURCE_ID
    provider_id: str = OFR_PROVIDER_ID
    source_url: str = OFR_SOURCE_URL
    unit: str = OFR_UNIT
    series_ids: tuple[str, ...] = OFR_SERIES_IDS
    fetch_modes: tuple[str, ...] = DAILY_SERIES_FETCH_MODES


def ofr_credit_funding_capability() -> OfrCreditFundingCapability:
    """Return fixed OFR source metadata without inspecting settings or cache."""
    return OfrCreditFundingCapability()


@dataclass(frozen=True)
class OfrCreditFundingRequest:
    """Acquire both components; target must come from verified publisher evidence."""

    acquisition_started_at: datetime
    deadline_monotonic: float
    fetch_mode: str = "reuse_only"
    target_observation_date: date | None = None
    network_scope: ApprovedNetworkScope | None = None
    cache_dir: Path | None = None


@dataclass(frozen=True)
class OfrObservation:  # pylint: disable=too-many-instance-attributes
    """Selected normalized component evidence; the publisher clock is unknown."""

    series_id: str
    observation_date: date
    value: float
    first_received_at: datetime
    verified_at: datetime
    source_revision: str
    content_sha256: str
    provider_id: str = OFR_PROVIDER_ID
    source_url: str = OFR_SOURCE_URL
    unit: str = OFR_UNIT
    published_at: datetime | None = None

    def to_dict(self) -> dict:
        """Serialize dates and receipt clocks as distinct ISO-8601 fields."""
        return json.loads(_encode(asdict(self)))


@dataclass(frozen=True)
class OfrComponentResult:
    """One leg, including retained evidence after an unsuccessful refresh."""

    observation: OfrObservation | None
    refresh_status: RefreshStatus
    error_code: str | None = None


@dataclass(frozen=True)
class OfrCreditFundingResult:
    """Both exact component keys, plus the shared last attempt clock."""

    series: dict[str, OfrComponentResult]
    last_attempt_at: datetime | None = None


@dataclass
class _Cache:
    history: dict[str, list[OfrObservation]] = field(
        default_factory=lambda: {key: [] for key in OFR_SERIES_IDS})
    attempts: list[datetime] = field(default_factory=list)

    def write(self, path: Path) -> None:
        """Publish a coherent journal of receipts and attempts."""
        atomic_write_bytes(path, _encode({"schema": _CACHE_SCHEMA, **asdict(self)}))

    def selected(self, cutoff: datetime) -> dict[str, OfrObservation | None]:
        """Read the newest verified receipt for each component as of cutoff."""
        # Receipts are ordered and observation dates cannot regress.
        return {key: next((obs for obs in reversed(versions)
                           if obs.verified_at <= cutoff), None)
                for key, versions in self.history.items()}

    def last_attempt(self, cutoff: datetime) -> datetime | None:
        """Return the attempt clock as of cutoff, not the current throttle state."""
        return next((stamp for stamp in reversed(self.attempts) if stamp <= cutoff), None)


def _encode(value) -> bytes:
    def scalar(item):
        if isinstance(item, (date, datetime)):
            return item.isoformat()
        raise TypeError("unsupported OFR scalar")

    return json.dumps(value, default=scalar, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def _digest(value) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


def _content(series_id, day, value) -> str:
    return _digest([_CACHE_SCHEMA, OFR_PROVIDER_ID, OFR_SOURCE_URL, OFR_UNIT,
                    series_id, day, value])


def _revision(content, first_received_at) -> str:
    return _digest([content, first_received_at])


def _aware(value) -> bool:
    return isinstance(value, datetime) and value.utcoffset() is not None


def _approved(scope) -> bool:
    return (isinstance(scope, ApprovedNetworkScope)
            and (scope.provider_id, scope.series_id, scope.source_url)
            == (OFR_PROVIDER_ID, OFR_SOURCE_ID, OFR_SOURCE_URL)
            and isinstance(scope.approval_reference, str)
            and bool(scope.approval_reference.strip()))


def _valid_request(request) -> bool:
    if not isinstance(request, OfrCreditFundingRequest):
        return False
    start, deadline, target = (request.acquisition_started_at,
                               request.deadline_monotonic, request.target_observation_date)
    return (_aware(start) and type(deadline) in (int, float) and math.isfinite(deadline)
            and request.fetch_mode in DAILY_SERIES_FETCH_MODES
            and (request.cache_dir is None or isinstance(request.cache_dir, Path))
            and (target is None or (type(target) is date
                                    and target <= start.astimezone(timezone.utc).date())))


def _unique_keys(pairs):
    result = {}
    for key, value in pairs:
        result[key] = _INVALID if key in result else value
    return result


def _read_limited(path: Path, limit: int) -> bytes:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("oversized OFR record")
    return raw


def _decode_observation(record, series_id) -> OfrObservation:
    if (not isinstance(record, dict)
            or set(record) != {item.name for item in fields(OfrObservation)}):
        raise ValueError("incompatible OFR observation")
    values = record.copy()
    values["observation_date"] = date.fromisoformat(values["observation_date"])
    for key in ("first_received_at", "verified_at"):
        stamp = datetime.fromisoformat(values[key])
        if stamp.utcoffset() != timedelta(0):
            raise ValueError("invalid OFR receipt")
        values[key] = stamp
    observation = OfrObservation(**values)
    if (observation.series_id, observation.provider_id, observation.source_url,
            observation.unit) != (series_id, OFR_PROVIDER_ID, OFR_SOURCE_URL, OFR_UNIT):
        raise ValueError("incompatible OFR identity")
    if (observation.published_at is not None or type(observation.value) is not float
            or not math.isfinite(observation.value)
            or not (observation.observation_date <= observation.first_received_at.date()
                    and observation.first_received_at <= observation.verified_at)):
        raise ValueError("invalid OFR evidence")
    if (observation.content_sha256 != _content(
                series_id, observation.observation_date, observation.value)
            or observation.source_revision != _revision(
                observation.content_sha256, observation.first_received_at)):
        raise ValueError("invalid OFR evidence")
    return observation


def _read_cache(path: Path) -> _Cache:
    try:
        raw = _read_limited(path, _MAX_CACHE_BYTES)
    except FileNotFoundError:
        return _Cache()
    payload = json.loads(raw, object_pairs_hook=_unique_keys)
    if (not isinstance(payload, dict) or payload.get("schema") != _CACHE_SCHEMA
            or set(payload["history"]) != set(OFR_SERIES_IDS)):
        raise ValueError("incompatible OFR cache")
    attempts = payload["attempts"]
    if not isinstance(attempts, list) or len(attempts) > _MAX_HISTORY:
        raise ValueError("invalid OFR attempts")
    attempts = [datetime.fromisoformat(stamp) for stamp in attempts]
    if (any(stamp.utcoffset() != timedelta(0) for stamp in attempts)
            or any(a >= b for a, b in zip(attempts, attempts[1:]))):
        raise ValueError("invalid OFR attempt clock")
    history = {}
    for key in OFR_SERIES_IDS:
        rows = payload["history"][key]
        if not isinstance(rows, list) or len(rows) > _MAX_HISTORY:
            raise ValueError("invalid OFR history")
        history[key] = points = [_decode_observation(row, key) for row in rows]
        if any(a.verified_at >= b.verified_at or a.observation_date > b.observation_date
               for a, b in zip(points, points[1:])):
            raise ValueError("unordered OFR history")
    return _Cache(history, attempts)


def _latest_point(component, latest_allowed: date) -> tuple[str, float] | None:
    if not isinstance(component, dict) or not isinstance(component.get("data"), list):
        raise ValueError("invalid OFR component")
    seen = {}
    for row in component["data"]:
        if not isinstance(row, list) or len(row) != 2:
            raise ValueError("invalid OFR row")
        stamp, value = row
        if type(stamp) is not int or stamp % _DAY_MS or type(value) not in (int, Decimal):
            raise ValueError("invalid OFR scalar")
        day = _EPOCH + timedelta(days=stamp // _DAY_MS)
        number = float(value)
        if day > latest_allowed or not math.isfinite(number) or (number == 0 and value != 0):
            raise ValueError("invalid OFR reading")
        if day in seen and value != seen[day]:
            raise ValueError("conflicting OFR reading")
        seen[day] = value
    if not seen:
        return None
    day = max(seen)
    return day.isoformat(), float(seen[day]) or 0.0


def _parse(raw: bytes, latest_allowed: date) -> dict:
    if len(raw) > MAX_SOURCE_BYTES:
        raise BenchmarkSeriesError("SOURCE_TOO_LARGE")
    try:
        # Keep non-standard constants invalid at the affected component, not
        # at the other leg or in publisher metadata that we do not acquire.
        payload = json.loads(raw, object_pairs_hook=_unique_keys, parse_float=_decimal,
                             parse_int=_integer,
                             parse_constant=lambda _: _INVALID)
    except (ValueError, InvalidOperation, RecursionError) as exc:
        raise BenchmarkSeriesError("INVALID_SOURCE") from exc
    if not isinstance(payload, dict):
        raise BenchmarkSeriesError("INVALID_SOURCE")
    selected = {}
    for key in OFR_SERIES_IDS:
        try:
            point = _latest_point(payload[key], latest_allowed) if key in payload else None
            selected[key] = {"point": point} if point else {"error_code": "MISSING_SOURCE"}
        except (ValueError, OverflowError, InvalidOperation):
            selected[key] = {"error_code": "INVALID_SOURCE"}
    return selected


def _integer(token):
    # Neither a finite binary64 contribution nor a calendar label needs this
    # many digits. Reject at the component, even above Python's int parse cap.
    return int(token) if len(token) <= 310 else _INVALID


def _decimal(token):
    try:
        return Decimal(token)
    except InvalidOperation:
        return _INVALID


def _worker(output: str, latest_allowed: date, deadline: float) -> None:
    # Offline and retained-only calls never load the provider transport.
    from opx_chain.providers.benchmark_history import (  # pylint: disable=import-outside-toplevel
        bounded_download,
    )

    try:
        raw = bounded_download(OFR_SOURCE_URL, deadline_monotonic=deadline)
        result = _parse(raw, latest_allowed)
    except BenchmarkSeriesError as exc:
        result = {"error_code": exc.code}
    except Exception:  # pylint: disable=broad-exception-caught
        result = {"error_code": "SOURCE_ERROR"}
    atomic_write_bytes(Path(output), _encode(result))


def _fetch(latest_allowed: date, deadline: float) -> dict:
    context = multiprocessing.get_context("spawn")
    with tempfile.TemporaryDirectory(prefix="opx-ofr-") as directory:
        output = Path(directory) / "result.json"
        process = context.Process(
            target=_worker, args=(str(output), latest_allowed, deadline), daemon=True)
        try:
            with _bounded_provider_worker(process, deadline):
                result = json.loads(_read_limited(output, _MAX_WORKER_BYTES))
            if "error_code" in result:
                raise BenchmarkSeriesError(result["error_code"])
            return result
        except (OSError, ValueError, RuntimeError) as exc:
            if isinstance(exc, BenchmarkSeriesError):
                raise
            raise BenchmarkSeriesError("SOURCE_ERROR") from exc


def _uniform(observations, status, error=None, attempt=None) -> OfrCreditFundingResult:
    return OfrCreditFundingResult({
        key: OfrComponentResult(observations.get(key), status,
                                error if error or observations.get(key) else "MISSING_SOURCE")
        for key in OFR_SERIES_IDS
    }, attempt)


def _reusable(request, selected, now) -> bool:
    if request.fetch_mode == "fetch_latest":
        return all(obs and obs.verified_at >= request.acquisition_started_at
                   for obs in selected.values())
    target = request.target_observation_date
    if target is not None:
        return all(obs and obs.observation_date >= target for obs in selected.values())
    return all(obs and now - obs.verified_at < _AUTO_INTERVAL for obs in selected.values())


def _record(cache, payload, selected, attempt, verified_at) -> OfrCreditFundingResult:
    result = {}
    for key, previous in selected.items():
        leg = payload[key]
        if "point" not in leg:
            result[key] = OfrComponentResult(previous, "FAILED", leg["error_code"])
            continue
        iso_day, value = leg["point"]
        day = date.fromisoformat(iso_day)
        latest = cache.history[key][-1] if cache.history[key] else None
        if (verified_at < attempt or day > verified_at.date()
                or (latest and (day < latest.observation_date
                                or verified_at <= latest.verified_at))):
            result[key] = OfrComponentResult(previous, "FAILED", "INVALID_SOURCE")
            continue
        content = _content(key, day, value)
        if previous and previous.content_sha256 == content:
            observation = replace(previous, verified_at=verified_at)
        else:
            observation = OfrObservation(key, day, value, verified_at, verified_at,
                                         _revision(content, verified_at), content)
        cache.history[key] = (cache.history[key] + [observation])[-_MAX_HISTORY:]
        result[key] = OfrComponentResult(observation, "SUCCEEDED")
    return OfrCreditFundingResult(result, attempt)


def _refresh(request, path, lock, deadline, selected, attempt):
    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
    # pylint: disable=too-many-return-statements
    try:
        cache = _read_cache(path)
        now = utc_now()
        selected = cache.selected(now)
        if _reusable(request, selected, now):
            return _uniform(selected, "REUSED", attempt=cache.last_attempt(now))
        if time.monotonic() >= deadline:
            return _uniform(selected, "FAILED", "DEADLINE_EXCEEDED", cache.last_attempt(now))
        if not timedelta(0) <= now - request.acquisition_started_at <= _LIVE_WINDOW:
            return _uniform(selected, "NOT_PERMITTED", "HISTORICAL_REPLAY_ONLY",
                            cache.last_attempt(now))
        interval = (_AUTO_INTERVAL if request.fetch_mode == "reuse_or_fetch"
                    and request.target_observation_date is None
                    else timedelta(seconds=MIN_ATTEMPT_INTERVAL_SECONDS))
        # The latest attempt still vetoes new network activity if the wall
        # clock has moved backwards. Do not expose that time to an older read.
        if cache.attempts and now - cache.attempts[-1] < interval:
            return _uniform(selected, "THROTTLED", "THROTTLED", cache.last_attempt(now))
        attempt = now
        cache.attempts = (cache.attempts + [attempt])[-_MAX_HISTORY:]
        cache.write(path)
        try:
            payload = _fetch(request.acquisition_started_at.astimezone(timezone.utc).date(),
                             deadline)
        except BenchmarkSeriesError as exc:
            status = "THROTTLED" if exc.code == "THROTTLED" else "FAILED"
            return _uniform(selected, status, exc.code, attempt)
        if time.monotonic() >= deadline:
            return _uniform(selected, "FAILED", "DEADLINE_EXCEEDED", attempt)
        result = _record(cache, payload, selected, attempt, utc_now())
        if any(leg.refresh_status == "SUCCEEDED" for leg in result.series.values()):
            cache.write(path)
        return result
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return _uniform(selected, "FAILED", "CACHE_ERROR", attempt)
    finally:
        release_file_lock(lock)


def acquire_ofr_credit_funding(request: OfrCreditFundingRequest) -> OfrCreditFundingResult:
    """Read bounded local evidence or, with approval, refresh both components."""
    # pylint: disable=too-many-return-statements,too-many-locals
    selected = {}
    attempt = None
    started = time.monotonic()
    try:
        if not _valid_request(request):
            return _uniform(selected, "FAILED", "INVALID_REQUEST")
    except (ValueError, OverflowError):
        return _uniform(selected, "FAILED", "INVALID_REQUEST")
    try:
        deadline = min(request.deadline_monotonic, started + MAX_REQUEST_SECONDS)
        root = request.cache_dir or get_cache_dir() / "ofr-credit-funding"
        path = root / "state.json"
        now = utc_now()
        live = timedelta(0) <= now - request.acquisition_started_at <= _LIVE_WINDOW
        live_fetch_mode = live and request.fetch_mode != "reuse_only"
        cutoff = now if live_fetch_mode else request.acquisition_started_at
        cache = _read_cache(path)
        selected, attempt = cache.selected(cutoff), cache.last_attempt(cutoff)
        if request.fetch_mode == "reuse_only":
            return _uniform(selected, "NOT_REQUESTED", attempt=attempt)
        if request.fetch_mode == "reuse_or_fetch" and _reusable(request, selected, cutoff):
            return _uniform(selected, "REUSED", attempt=attempt)
        if not _approved(request.network_scope):
            return _uniform(selected, "NOT_PERMITTED", "SOURCE_NOT_APPROVED", attempt)
        if not live:
            return _uniform(selected, "NOT_PERMITTED", "HISTORICAL_REPLAY_ONLY", attempt)
        # Hold the source lock through the killable worker; an owner crash
        # releases it, but the atomically persisted attempt still throttles.
        while time.monotonic() < deadline:
            lock = acquire_nonblocking_file_lock(root / "source.lock")
            if lock is not None:
                return _refresh(request, path, lock, deadline, selected, attempt)
            time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
        return _uniform(selected, "FAILED", "DEADLINE_EXCEEDED", attempt)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return _uniform(selected, "FAILED", "CACHE_ERROR", attempt)


__all__ = [
    "ApprovedNetworkScope", "OFR_SOURCE_ID", "OFR_PROVIDER_ID", "OFR_SOURCE_URL",
    "OFR_UNIT", "OFR_SERIES_IDS", "OfrCreditFundingCapability", "OfrCreditFundingRequest",
    "OfrCreditFundingResult", "OfrComponentResult", "OfrObservation",
    "acquire_ofr_credit_funding", "ofr_credit_funding_capability",
]
