"""Shared SQL/parameter hygiene helpers for the data repository layer."""

import re
from collections.abc import Iterable
from typing import Any, List, Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd

# Allow digit-leading vendor columns like yfinance's "52weekchange" (always double-quoted in SQL; #91)
_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")


def normalize_tickers(
    tickers: Union[str, Iterable[str]],
) -> Tuple[bool, List[str]]:
    """Normalize a single ticker string or any iterable of tickers.

    Returns:
        ``(is_multi, ticker_list)`` where ``is_multi`` is ``False`` only when
        ``tickers`` was passed as a ``str``.
    """
    if isinstance(tickers, str):
        return False, [tickers]
    return True, [str(t) for t in tickers]


def validate_and_quote_columns(
    columns: Sequence[str],
    extra: Sequence[str] = (),
) -> Tuple[str, List[str]]:
    """Validate SQL column identifiers and return double-quoted column SQL.

    Prevents SQL injection and keyword collisions while preserving order and
    deduplicating any ``extra`` required columns.
    """
    ordered: List[str] = []
    seen = set()
    for col in list(columns) + list(extra):
        if not isinstance(col, str) or not _SAFE_IDENTIFIER_RE.match(col):
            raise ValueError(f"Invalid SQL column identifier: {col!r}")
        if col not in seen:
            seen.add(col)
            ordered.append(col)
    return ", ".join(f'"{col}"' for col in ordered), ordered


def normalize_date_bounds(
    from_date: Optional[Union[str, pd.Timestamp]] = None,
    to_date: Optional[Union[str, pd.Timestamp]] = None,
) -> Tuple[Optional[str], Optional[Tuple[str, str]]]:
    """Normalize inclusive ``from_date`` / ``to_date`` bounds for SQLite strings.

    SQLite stores ``daily_prices.date`` as 26-char ``YYYY-MM-DD 00:00:00.000000``
    and ``signals.date`` as 10-char ``YYYY-MM-DD``. Comparing a 26-char string
    with ``date <= '2026-12-24'`` evaluates ``FALSE`` lexicographically and
    silently drops the final trading day.

    To remain 100% index-friendly (preserving B-tree range scans on ``date``):
    - Midnight / date-only ``from_date`` normalizes to ``YYYY-MM-DD`` (``>=``).
    - Midnight / date-only ``to_date`` converts to an exclusive upper bound on
      the next calendar day: ``("<", "YYYY-MM-DD")``, which matches 10-char,
      19-char, and 26-char timestamps on ``to_date`` inclusive.
    - Explicit intra-day timestamps preserve exact ``<=`` / ``>=`` bounds.
    """
    norm_from: Optional[str] = None
    if from_date is not None:
        ts = pd.Timestamp(from_date)
        if ts.hour == 0 and ts.minute == 0 and ts.second == 0 and ts.microsecond == 0:
            norm_from = ts.strftime("%Y-%m-%d")
        else:
            norm_from = ts.isoformat(sep=" ")

    norm_to: Optional[Tuple[str, str]] = None
    if to_date is not None:
        ts = pd.Timestamp(to_date)
        if ts.hour == 0 and ts.minute == 0 and ts.second == 0 and ts.microsecond == 0:
            next_day = (ts + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
            norm_to = ("<", next_day)
        else:
            norm_to = ("<=", ts.isoformat(sep=" "))

    return norm_from, norm_to


def to_jsonable(obj: Any) -> Any:
    """Recursively convert numpy scalars/arrays into JSON-serializable Python types."""
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, np.ndarray):
        return obj.tolist()
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        val = float(obj)
        return None if (np.isnan(val) or np.isinf(val)) else val
    return obj
