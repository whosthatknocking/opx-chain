"""Shared timestamp helpers."""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any

import pandas as pd

UTC_COMPACT_TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"
UTC_Z_SECONDS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
UTC_Z_MICROSECONDS_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def utc_now() -> datetime:
    """Return the current UTC datetime."""
    return datetime.now(tz=timezone.utc)


def utc_now_timestamp() -> pd.Timestamp:
    """Return the current UTC timestamp as a pandas scalar."""
    return pd.Timestamp.now(tz="UTC")


def _is_missing_timestamp(value: Any) -> bool:
    """Return True for null-like timestamp sentinels."""
    if value is None:
        return True
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return isinstance(missing, bool) and missing


def datetime_to_iso(value: Any) -> str | None:
    """Serialize a datetime value to UTC ISO text, preserving None."""
    timestamp = _as_utc_timestamp(value)
    return None if timestamp is None else timestamp.to_pydatetime().isoformat()


def _as_utc_timestamp(value: Any) -> pd.Timestamp | None:
    if _is_missing_timestamp(value):
        return None
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def format_utc_compact(value: Any) -> str | None:
    """Format a timestamp as compact UTC text for filenames/run identifiers."""
    timestamp = _as_utc_timestamp(value)
    return None if timestamp is None else timestamp.strftime(UTC_COMPACT_TIMESTAMP_FORMAT)


def format_utc_z_seconds(value: Any) -> str | None:
    """Format a timestamp as second-precision UTC ISO text with a Z suffix."""
    timestamp = _as_utc_timestamp(value)
    return None if timestamp is None else timestamp.strftime(UTC_Z_SECONDS_FORMAT)


def format_utc_z_microseconds(value: Any) -> str | None:
    """Format a timestamp as microsecond-precision UTC ISO text with a Z suffix."""
    timestamp = _as_utc_timestamp(value)
    return None if timestamp is None else timestamp.strftime(UTC_Z_MICROSECONDS_FORMAT)


def iso_to_datetime(value: str | None) -> datetime | None:
    """Parse ISO datetime text, preserving None."""
    return parse_iso_datetime(value) if value is not None else None


def parse_iso_datetime(value: str) -> datetime:
    """Parse ISO datetimes as UTC-aware values, accepting a trailing UTC ``Z`` suffix."""
    text = value.strip()
    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_exact_iso_instant(value: object) -> datetime:
    """Require an aware ISO instant that can be represented exactly in UTC."""
    if not isinstance(value, str):
        raise ValueError("invalid producer timestamp")
    zone = re.search(r"(?:Z|([+-][0-9]{2})(?::?([0-5][0-9]))?)\Z", value)
    if zone is None:
        raise ValueError("producer timestamp requires a timezone offset without seconds")
    local = value[:zone.start()]
    fraction = re.search(r"[.,]([0-9]+)\Z", local)
    if fraction is not None:
        local = local[:fraction.start()]
        if not re.search(r"[T ](?:[0-9]{6}|[0-9]{2}(?::[0-9]{2}){2})\Z", local):
            raise ValueError("producer timestamp fractions require explicit seconds")
        if len(fraction[1]) > 6:
            raise ValueError("producer timestamp precision cannot exceed microseconds")
        local += "." + fraction[1].ljust(6, "0")
    # Normalize compact offsets and short fractions for pre-3.11 parsers.
    parsed = datetime.fromisoformat(f"{local}{zone[1] or '+00'}:{zone[2] or '00'}")
    if parsed.utcoffset() is None:
        raise ValueError("producer timestamp must include timezone")
    try:
        return parsed.astimezone(timezone.utc)
    except OverflowError as exc:
        raise ValueError("producer timestamp is outside the supported UTC range") from exc
