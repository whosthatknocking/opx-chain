"""Internal normalization and exact CSV decoding for quote-side sizes."""

import re

import numpy as np
import pandas as pd

from opx_chain.schema import QUOTE_SIZE_FIELDS


_MAX_SIZE = (1 << 53) - 1  # Largest exact interoperable JSON/JavaScript integer.
_CSV_SIZE = re.compile(r"(?:0|[1-9][0-9]{0,15})")
CSV_QUOTE_SIZE_CONVERTERS = dict.fromkeys(QUOTE_SIZE_FIELDS, str)


def _reported_size(value: object) -> int | None:
    if isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, (int, np.integer)):
        size = int(value)
    elif isinstance(value, (float, np.floating)):
        if not 0 <= value <= _MAX_SIZE:
            return None
        size = int(value)
        if size != value:
            return None
    else:
        return None
    return size if 0 <= size <= _MAX_SIZE else None


def normalize_quote_sizes(values) -> pd.arrays.IntegerArray:
    """Keep exact reported whole counts; map unusable input to unavailable."""
    return pd.array([_reported_size(value) for value in values], dtype="Int64")


def append_quote_size_columns(frame: pd.DataFrame) -> pd.DataFrame:
    """Return writer input with typed quote sizes at the end of the frame."""
    result = frame.drop(columns=list(QUOTE_SIZE_FIELDS), errors="ignore")
    for name in QUOTE_SIZE_FIELDS:
        result[name] = (
            normalize_quote_sizes(frame[name])
            if name in frame.columns else pd.Series(pd.NA, index=frame.index, dtype="Int64")
        )
    return result


def _decode_csv_size(token: str) -> int | None:
    if token == "":
        return None
    if _CSV_SIZE.fullmatch(token) and (size := int(token)) <= _MAX_SIZE:
        return size
    raise ValueError("CSV quote size must be blank or a nonnegative safe integer")


def decode_csv_quote_sizes(frame: pd.DataFrame) -> pd.DataFrame:
    """Decode sizes from their uncoerced CSV cells, without float or NA inference."""
    for name in QUOTE_SIZE_FIELDS:
        if name in frame.columns:
            frame[name] = pd.array(
                [_decode_csv_size(token) for token in frame[name]], dtype="Int64"
            )
    return frame


def validate_serialized_quote_sizes(frame: pd.DataFrame) -> None:
    """Reject schema 3 bytes without the appended nullable integer fields."""
    if tuple(frame.columns[-2:]) != QUOTE_SIZE_FIELDS:
        raise ValueError("schema 3 requires trailing bid_size and ask_size columns")
    for name in QUOTE_SIZE_FIELDS:
        column = frame[name]
        if not isinstance(column, pd.Series) or str(column.dtype) not in ("int64", "Int64"):
            raise ValueError(f"{name} must contain nullable signed 64-bit integers")
        if (column.lt(0) | column.gt(_MAX_SIZE)).any():
            raise ValueError(f"{name} must be a nonnegative safe integer")
