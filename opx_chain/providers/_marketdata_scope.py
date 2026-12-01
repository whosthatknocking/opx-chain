"""Admission checks for an experimental Market Data scoped acquisition."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import math
from numbers import Real
import re

import numpy as np
import pandas as pd

from opx_chain._integrity_validation import _parse_compact_osi
from opx_chain.config import market_calendar_today
from opx_chain.option_types import OPTION_TYPE_CALL, OPTION_TYPE_PUT
from opx_chain.positions import OptionPositionKey
from opx_chain.providers._dates import parse_event_date
from opx_chain.providers.base import OptionChainFetchScope
from opx_chain.utils import normalize_timestamp


MAX_DTE = 36_500
_OPTION_ROOT = re.compile(r"[A-Z]{1,6}")
_DELAY_SECONDS = 15 * 60
_QUOTE_FIELDS = frozenset({
    "underlyingPrice", "updated", "bid", "ask", "bidSize", "askSize", "mid",
    "last", "volume", "openInterest", "iv", "delta", "gamma", "theta", "vega",
    "inTheMoney", "intrinsicValue", "extrinsicValue",
})


class ScopeUnavailable(ValueError):
    """The ticker must use the original full chain to establish coverage."""


def plan_held_contracts(scope: OptionChainFetchScope) -> tuple[tuple[str, OptionPositionKey], ...]:
    """Encode only standard equity roots and exact millistrikes."""
    planned = []
    for key in scope.held_keys:
        expiry = date.fromisoformat(key.expiration_date)
        if expiry <= scope.upper_expiry:
            continue
        if (_OPTION_ROOT.fullmatch(key.ticker) is None
                or not 2000 <= expiry.year <= 2068
                or key.option_type not in (OPTION_TYPE_CALL, OPTION_TYPE_PUT)):
            raise ScopeUnavailable("ambiguous_held_series")
        strike = Decimal(str(key.strike)) * 1000
        if (
            not strike.is_finite()
            or not 0 < strike <= 99_999_999
            or strike != strike.to_integral_value()
        ):
            raise ScopeUnavailable("ambiguous_held_series")
        side = "C" if key.option_type == OPTION_TYPE_CALL else "P"
        occ = f"{key.ticker}{expiry:%y%m%d}{side}{int(strike):08d}"
        planned.append((occ, key))
    return tuple(sorted(planned))


def _regular_contract(row) -> bool:
    return (
        row.get("contract_size", "REGULAR") in ("REGULAR", 100, "100")
        and row.get("contractSize", 100) in (100, "100", "REGULAR")
        and row.get("nonstandard", False) is False
    )


def _strike_matches(raw, strike: Decimal) -> bool:
    return (
        not isinstance(raw, (bool, np.bool_))
        and isinstance(raw, Real)
        and math.isfinite(raw)
        and Decimal(str(raw)) == strike
    )


def validate_bounded_rows(
    frame: pd.DataFrame, ticker: str, scope: OptionChainFetchScope,
) -> frozenset[str]:
    """Prove the range, provider DTE reference, and all held identities in range."""
    if frame.empty:
        raise ScopeUnavailable("empty_range")
    required = {"optionSymbol", "underlying", "side", "strike", "expiration_date", "dte"}
    if not required.issubset(frame.columns):
        raise ScopeUnavailable("missing_scope_evidence")
    held_in_window = {
        key for key in scope.held_keys
        if scope.lower_expiry.isoformat() <= key.expiration_date <= scope.upper_expiry.isoformat()
    }
    roots = set()
    for row in frame.to_dict("records"):
        try:
            root, side, strike, expiry = _parse_compact_osi(row["optionSymbol"])
        except (ValueError, NotImplementedError) as exc:
            raise ScopeUnavailable("invalid_bounded_identity") from exc
        if (
            row["underlying"] != ticker
            or row["side"] != side
            or row["expiration_date"] != expiry.isoformat()
            or not _strike_matches(row["strike"], strike)
            or not _regular_contract(row)
        ):
            raise ScopeUnavailable("invalid_bounded_identity")
        dte = row["dte"]
        if (
            not scope.lower_expiry <= expiry <= scope.upper_expiry
            or isinstance(dte, (bool, np.bool_))
            or not isinstance(dte, Real)
            or dte != (expiry - scope.market_date).days
        ):
            raise ScopeUnavailable("range_or_dte_reference_mismatch")
        roots.add(root)
        held_in_window.discard(OptionPositionKey(ticker, expiry.isoformat(), side, float(strike)))
    if held_in_window:
        raise ScopeUnavailable("missing_in_range_held_series")
    return frozenset(roots)


def exact_quote_payload(
    payload: dict, symbol: str, key: OptionPositionKey, bounded: pd.DataFrame,
    market_date: date,
) -> dict:  # pylint: disable=too-many-branches
    """Verify a single matching quote before supplying omitted identity fields."""
    if any(not isinstance(values, list) or len(values) != 1 for values in payload.values()):
        raise ScopeUnavailable("invalid_exact_quote_shape")
    row = {field: values[0] for field, values in payload.items()}
    if row.get("optionSymbol") != symbol or not _regular_contract(row):
        raise ScopeUnavailable("exact_identity_mismatch")
    identity = {"underlying": key.ticker, "side": key.option_type}
    if any(field in row and row[field] != value for field, value in identity.items()):
        raise ScopeUnavailable("exact_identity_mismatch")
    expiry = date.fromisoformat(key.expiration_date)
    if "expiration" in row and parse_event_date(row["expiration"]) != expiry:
        raise ScopeUnavailable("exact_identity_mismatch")
    if "strike" in row and not _strike_matches(row["strike"], Decimal(str(key.strike))):
        raise ScopeUnavailable("exact_identity_mismatch")
    if "dte" in row and (
        isinstance(row["dte"], bool)
        or row["dte"] != (expiry - market_date).days
    ):
        raise ScopeUnavailable("exact_dte_reference_mismatch")
    required = (_QUOTE_FIELDS.intersection(bounded.columns)
                | {"underlyingPrice", "updated", "bid", "ask"})
    if not required.issubset(row):
        raise ScopeUnavailable("missing_exact_quote_fields")
    spot = row["underlyingPrice"]
    if isinstance(spot, bool) or not isinstance(spot, Real) or not math.isfinite(spot) or spot <= 0:
        raise ScopeUnavailable("invalid_exact_quote_spot")
    if any(row[field] is None for field in ("bid", "ask", "updated")):
        raise ScopeUnavailable("missing_exact_quote_fields")
    ask = row["ask"]
    if isinstance(ask, bool) or not isinstance(ask, Real) or ask <= 0:
        raise ScopeUnavailable("unusable_exact_quote")
    return {
        **{field: values for field, values in payload.items() if field in _QUOTE_FIELDS},
        **{field: [value] for field, value in identity.items()},
        "strike": [key.strike],
        "expiration": [key.expiration_date],
        "optionSymbol": [symbol],
    }


def quote_matches_session(
    updated, assessment_time: pd.Timestamp, market_date: date, mode: str,
) -> bool:
    """Use documented delivery-age bands as well as the quote's own session."""
    try:
        timestamp = normalize_timestamp(updated)
    except (TypeError, ValueError, OverflowError):
        return False
    if pd.isna(timestamp) or market_calendar_today(timestamp) != market_date:
        return False
    age = (assessment_time - timestamp).total_seconds()
    return 0 <= age < _DELAY_SECONDS if mode == "live" else age >= _DELAY_SECONDS
