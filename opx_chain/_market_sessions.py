"""Regular NYSE core-session boundaries for daily market-data bars."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache

from opx_chain.config import US_MARKET_TIMEZONE


def _observed_fixed_holiday(year: int, month: int, day: int) -> date:
    holiday = date(year, month, day)
    if holiday.weekday() == 5:
        return holiday - timedelta(days=1)
    if holiday.weekday() == 6:
        return holiday + timedelta(days=1)
    return holiday


def _nth_weekday(year: int, month: int, weekday: int, nth: int) -> date:
    candidate = date(year, month, 1)
    while candidate.weekday() != weekday:
        candidate += timedelta(days=1)
    return candidate + timedelta(days=7 * (nth - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    candidate = date(year, month + 1, 1) - timedelta(days=1)
    while candidate.weekday() != weekday:
        candidate -= timedelta(days=1)
    return candidate


def _western_easter(year: int) -> date:
    """Return Gregorian Easter Sunday using the Meeus/Jones/Butcher algorithm."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    leaped = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * leaped) // 451
    month = (h + leaped - 7 * m + 114) // 31
    day = ((h + leaped - 7 * m + 114) % 31) + 1
    return date(year, month, day)


@lru_cache(maxsize=32)
def _market_holidays(year: int) -> frozenset[date]:
    """Return regular full-day U.S. equity market holidays for one year."""
    holidays = {
        _nth_weekday(year, 1, 0, 3),   # Martin Luther King Jr. Day
        _nth_weekday(year, 2, 0, 3),   # Washington's Birthday
        _western_easter(year) - timedelta(days=2),  # Good Friday
        _last_weekday(year, 5, 0),     # Memorial Day
        _observed_fixed_holiday(year, 7, 4),
        _nth_weekday(year, 9, 0, 1),   # Labor Day
        _nth_weekday(year, 11, 3, 4),  # Thanksgiving
        _observed_fixed_holiday(year, 12, 25),
    }
    # NYSE does not observe Saturday New Year's Day on the preceding Friday.
    if date(year, 1, 1).weekday() != 5:
        holidays.add(_observed_fixed_holiday(year, 1, 1))
    if year >= 2022:
        holidays.add(_observed_fixed_holiday(year, 6, 19))
    return frozenset(holiday for holiday in holidays if holiday.year == year)


def _is_market_session(day: date) -> bool:
    """Return whether a date is a regular U.S. equity trading session."""
    return day.weekday() < 5 and day not in _market_holidays(day.year)


@lru_cache(maxsize=4096)
def market_session_close(day: date) -> datetime | None:
    """Return the UTC close for a scheduled session. Holidays have no close."""
    if not _is_market_session(day):
        return None
    thanksgiving = _nth_weekday(day.year, 11, 3, 4)
    early = day in {date(day.year, 7, 3), thanksgiving + timedelta(days=1), date(day.year, 12, 24)}
    local_close = datetime.combine(day, time(13 if early else 16), tzinfo=US_MARKET_TIMEZONE)
    return local_close.astimezone(timezone.utc)


def completed_market_session(instant: datetime, *, through: date) -> date:
    """Return the last completed core session no later than the requested date."""
    day = min(instant.astimezone(US_MARKET_TIMEZONE).date(), through)
    while (close := market_session_close(day)) is None or close > instant:
        day -= timedelta(days=1)
    return day
