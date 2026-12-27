"""Shared fundamental statement column coalescing & currency hygiene helpers.

Yahoo Finance's ``.NS`` financial statements exhibit significant column-name
schema drift across reporting periods (e.g. ``total_revenue`` is ~95% NULL
while ``operating_revenue`` is ~89% populated; ``ebitda`` is ~96% NULL while
``normalized_ebitda`` is ~79% populated; ``short_term_debt`` is absent while
``current_debt`` is ~64% populated).

Centralizing coalescing logic here ensures both ``CrossSectionalFactorEngine``
and all ``src/strategies/value/`` strategies read consistent, non-NULL figures
without duplicating schema workarounds.
"""

import logging
from typing import Dict, Iterable, Optional, Sequence, Set, TypeVar, Union, cast

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


# Canonical column -> ordered fallback aliases in yfinance SQLite tables
FUNDAMENTAL_COLUMN_ALIASES: Dict[str, Sequence[str]] = {
    "total_revenue": (
        "total_revenue",
        "operating_revenue",
        "revenue",
        "net_sales",
    ),
    "ebitda": (
        "ebitda",
        "normalized_ebitda",
    ),
    "operating_income": (
        "operating_income",
        "ebit",
        "total_operating_income_as_reported",
    ),
    "gross_profit": (
        "gross_profit",
    ),
    "net_income": (
        "net_income",
        "net_income_common_stockholders",
        "net_income_continuous_operations",
    ),
    "diluted_eps": (
        "diluted_eps",
        "basic_eps",
    ),
    "short_term_debt": (
        "short_term_debt",
        "current_debt",
        "current_debt_and_capital_lease_obligation",
    ),
    "long_term_debt": (
        "long_term_debt",
        "long_term_debt_and_capital_lease_obligation",
    ),
    "total_debt": (
        "total_debt",
    ),
    "ordinary_shares_number": (
        "ordinary_shares_number",
        "share_issued",
        "diluted_average_shares",
        "basic_average_shares",
    ),
    "cash_and_cash_equivalents": (
        "cash_and_cash_equivalents",
        "cash_cash_equivalents_and_short_term_investments",
        "cash_financial",
    ),
    "free_cash_flow": (
        "free_cash_flow",
    ),
    "operating_cash_flow": (
        "operating_cash_flow",
        "cash_flow_from_continuing_operating_activities",
    ),
}

FINANCIAL_SECTOR_KEYWORDS = (
    "financial",
    "bank",
    "insurance",
    "nbfc",
    "capital market",
    "credit",
)


def is_financial_sector(sector: Optional[str]) -> bool:
    """Return True if ``sector`` represents a bank/NBFC/insurer where debt is operating funding."""
    if not sector or not isinstance(sector, str):
        return False
    low = sector.strip().lower()
    return any(kw in low for kw in FINANCIAL_SECTOR_KEYWORDS)


def coalesce_columns(
    df: pd.DataFrame,
    canonical_name: str,
    aliases: Optional[Sequence[str]] = None,
) -> pd.Series:
    """Return a numeric Series coalescing ``canonical_name`` with yfinance fallback aliases."""
    candidates = aliases if aliases is not None else FUNDAMENTAL_COLUMN_ALIASES.get(
        canonical_name, (canonical_name,)
    )
    out = pd.Series(np.nan, index=df.index, dtype=float)
    for col in candidates:
        if col in df.columns:
            vals = pd.to_numeric(df[col], errors="coerce").astype(float)
            out = out.where(out.notna(), vals)
    return out


def enrich_statement_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Populate canonical financial statement columns via yfinance alias coalescing.

    Also derives:
      - ``gross_profit`` from ``total_revenue - cost_of_revenue`` when absent
      - ``total_debt`` from ``long_term_debt + short_term_debt`` when absent
      - ``ebitda`` from ``operating_income + reconciled_depreciation`` when absent
      - ``diluted_eps`` from ``net_income / ordinary_shares_number`` when absent
      - ``free_cash_flow`` from ``operating_cash_flow + capital_expenditure`` when absent
    """
    if df is None or df.empty:
        return df

    out = df.copy()
    for canonical in FUNDAMENTAL_COLUMN_ALIASES:
        if any(c in out.columns for c in FUNDAMENTAL_COLUMN_ALIASES[canonical]):
            out[canonical] = coalesce_columns(out, canonical)

    if (
        "gross_profit" not in out.columns or out["gross_profit"].isna().any()
    ) and "total_revenue" in out.columns and "cost_of_revenue" in out.columns:
        derived_gp = pd.to_numeric(out["total_revenue"], errors="coerce") - pd.to_numeric(
            out["cost_of_revenue"], errors="coerce"
        )
        if "gross_profit" in out.columns:
            out["gross_profit"] = out["gross_profit"].combine_first(derived_gp)
        else:
            out["gross_profit"] = derived_gp

    if "total_debt" not in out.columns or out["total_debt"].isna().any():
        lt = (
            pd.to_numeric(out["long_term_debt"], errors="coerce")
            if "long_term_debt" in out.columns
            else pd.Series(np.nan, index=out.index)
        )
        st = (
            pd.to_numeric(out["short_term_debt"], errors="coerce")
            if "short_term_debt" in out.columns
            else pd.Series(np.nan, index=out.index)
        )
        has_any = lt.notna() | st.notna()
        derived_debt = (lt.fillna(0.0) + st.fillna(0.0)).where(has_any)
        if "total_debt" in out.columns:
            out["total_debt"] = out["total_debt"].combine_first(derived_debt)
        elif has_any.any():
            out["total_debt"] = derived_debt

    if (
        "ebitda" not in out.columns or out["ebitda"].isna().any()
    ) and "operating_income" in out.columns:
        dep_col = next(
            (
                c
                for c in (
                    "reconciled_depreciation",
                    "depreciation_and_amortization_in_income_statement",
                    "depreciation_and_amortization",
                )
                if c in out.columns
            ),
            None,
        )
        if dep_col is not None:
            derived_ebitda = pd.to_numeric(
                out["operating_income"], errors="coerce"
            ) + pd.to_numeric(out[dep_col], errors="coerce").abs()
            if "ebitda" in out.columns:
                out["ebitda"] = out["ebitda"].combine_first(derived_ebitda)
            else:
                out["ebitda"] = derived_ebitda

    if (
        "diluted_eps" not in out.columns or out["diluted_eps"].isna().any()
    ) and "net_income" in out.columns and "ordinary_shares_number" in out.columns:
        shares = pd.to_numeric(out["ordinary_shares_number"], errors="coerce")
        shares = shares.where(shares > 0)
        derived_eps = pd.to_numeric(out["net_income"], errors="coerce") / shares
        if "diluted_eps" in out.columns:
            out["diluted_eps"] = out["diluted_eps"].combine_first(derived_eps)
        else:
            out["diluted_eps"] = derived_eps

    if (
        "free_cash_flow" not in out.columns or out["free_cash_flow"].isna().any()
    ) and "operating_cash_flow" in out.columns and "capital_expenditure" in out.columns:
        ocf = pd.to_numeric(out["operating_cash_flow"], errors="coerce")
        capex = pd.to_numeric(out["capital_expenditure"], errors="coerce")
        # yfinance reports capital_expenditure as negative outflow; handle both signs safely
        derived_fcf = ocf - capex.abs()
        if "free_cash_flow" in out.columns:
            out["free_cash_flow"] = out["free_cash_flow"].combine_first(derived_fcf)
        else:
            out["free_cash_flow"] = derived_fcf

    return out


def detect_currency_mismatches(company_info_df: pd.DataFrame) -> Set[str]:
    """Return tickers whose reporting ``financialcurrency`` differs from trading ``currency``.

    Example: ``INFY.NS`` and ``HCLTECH.NS`` trade in ``INR`` but report statements in ``USD``
    (~85x distortion when dividing USD FCF by INR market cap).
    """
    mismatched: Set[str] = set()
    if company_info_df is None or company_info_df.empty:
        return mismatched

    df = company_info_df.reset_index() if "ticker" not in company_info_df.columns else company_info_df
    if "ticker" not in df.columns:
        return mismatched
    if "currency" not in df.columns or "financialcurrency" not in df.columns:
        return mismatched

    for _, row in df[["ticker", "currency", "financialcurrency"]].iterrows():
        c_trade = row["currency"]
        c_fin = row["financialcurrency"]
        if pd.notna(c_trade) and pd.notna(c_fin):
            t_str = str(c_trade).strip().upper()
            f_str = str(c_fin).strip().upper()
            if t_str and f_str and t_str != f_str:
                mismatched.add(str(row["ticker"]))
    return mismatched


def filter_currency_mismatches(
    df: pd.DataFrame,
    fundamentals_repo,
    tickers,
) -> pd.DataFrame:
    """Drop rows whose trading currency differs from financial reporting currency.

    Safely no-ops when ``company_info`` is unavailable or lacks currency metadata.
    """
    if df is None or df.empty or fundamentals_repo is None:
        return df
    try:
        comp_info = fundamentals_repo.get_company_info(tickers)
    except Exception:
        return df

    if comp_info is None or (isinstance(comp_info, (pd.DataFrame, pd.Series)) and comp_info.empty):
        return df

    if isinstance(comp_info, pd.Series):
        comp_df = comp_info.to_frame().T
        if "ticker" not in comp_df.columns:
            comp_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
    else:
        comp_df = comp_info

    mismatched = detect_currency_mismatches(comp_df)
    if not mismatched:
        return df

    if "ticker" in df.columns:
        return df[~df["ticker"].isin(mismatched)].copy()
    if isinstance(df.index, pd.MultiIndex) and "ticker" in df.index.names:
        return df[~df.index.get_level_values("ticker").isin(mismatched)].copy()
    if isinstance(tickers, str) and tickers in mismatched:
        return df.iloc[0:0].copy()
    return df


def expand_wanted_columns(canonical_names: Iterable[str]) -> Set[str]:
    """Expand a set of canonical column names to include all yfinance fallback aliases."""
    expanded: Set[str] = set()
    for name in canonical_names:
        expanded.add(name)
        expanded.update(FUNDAMENTAL_COLUMN_ALIASES.get(name, ()))
    return expanded


SPLIT_SHARE_COLUMNS: Sequence[str] = (
    "ordinary_shares_number",
    "share_issued",
    "diluted_average_shares",
    "basic_average_shares",
)

SPLIT_PER_SHARE_COLUMNS: Sequence[str] = ("diluted_eps", "basic_eps")

SPLIT_BASIS_FLAG_COLUMN = "split_basis_quarantined"


def _normalize_utc_naive_dates(values: Union[pd.Series, pd.Index]) -> pd.Series:
    """Parse dates and normalize them to timezone-naive midnight."""
    parsed = pd.to_datetime(values, errors="coerce")
    if isinstance(parsed, pd.Series):
        if getattr(parsed.dt, "tz", None) is not None:
            parsed = parsed.dt.tz_localize(None)
        return parsed.dt.normalize()
    idx = pd.DatetimeIndex(parsed)
    if idx.tz is not None:
        idx = idx.tz_localize(None)
    return pd.Series(idx.normalize(), index=getattr(values, "index", None))


def _normalize_split_events(splits_df: Optional[pd.DataFrame]) -> pd.DataFrame:
    """Return split events with normalized ``ticker``, ``ex_date``, and ``value``."""
    if splits_df is None or splits_df.empty:
        return pd.DataFrame(columns=["ticker", "ex_date", "value"])

    df = splits_df.copy()
    if "action_type" in df.columns:
        df = df[
            df["action_type"].astype(str).str.lower().str.contains("split", na=False)
        ]
    value_col = next(
        (c for c in ("value", "split_factor", "factor") if c in df.columns), None
    )
    date_col = next(
        (c for c in ("ex_date", "date", "split_date") if c in df.columns), None
    )
    if df.empty or value_col is None or date_col is None:
        return pd.DataFrame(columns=["ticker", "ex_date", "value"])

    raw_values = df[value_col]
    values = pd.to_numeric(raw_values, errors="coerce")
    if values.isna().any():
        for idx in raw_values.index[values.isna()]:
            raw = str(raw_values.at[idx]).strip()
            if ":" in raw:
                left, right = raw.split(":", 1)
                try:
                    values.at[idx] = float(left) / float(right)
                except (TypeError, ValueError, ZeroDivisionError):
                    continue
    dates = _normalize_utc_naive_dates(df[date_col])
    valid = values.notna() & np.isfinite(values) & (values > 0) & dates.notna()
    if not valid.any():
        return pd.DataFrame(columns=["ticker", "ex_date", "value"])

    out = pd.DataFrame(
        {
            "ex_date": dates[valid].to_numpy(),
            "value": values[valid].astype(float).to_numpy(),
        }
    )
    if "ticker" in df.columns:
        out["ticker"] = df.loc[valid, "ticker"].astype(str).to_numpy()
    else:
        out["ticker"] = None
    return out


def _split_factor_series(
    events: pd.DataFrame,
    dates: pd.Series,
    ticker: Optional[str] = None,
) -> pd.Series:
    """Vectorized per-row cumulative split factor after each date."""
    factors = pd.Series(1.0, index=dates.index, dtype=float)
    if events.empty:
        return factors
    relevant = events
    if ticker is not None:
        ticker_col = events["ticker"]
        relevant = events[ticker_col.isna() | (ticker_col.astype(str) == str(ticker))]
    if relevant.empty:
        return factors
    for ex_date, factor in relevant.groupby("ex_date")["value"].prod().items():
        mask = dates.notna() & (dates < pd.Timestamp(ex_date))
        if mask.any():
            factors.loc[mask] = factors.loc[mask] * float(factor)
    return factors


_PriceFrame = TypeVar("_PriceFrame", pd.Series, pd.DataFrame)


def compute_split_only_close(
    raw_close: _PriceFrame,
    splits_df: Optional[pd.DataFrame],
) -> _PriceFrame:
    """Divide raw close by cumulative split factors strictly after each date.

    ``K(t) = product(split_factor for ex_date > t)`` and
    ``P_split_only(t) = raw_close(t) / K(t)``. Dividends are intentionally
    excluded so fiscal valuation multiples pair a split-only price with
    split-basis statement shares/EPS.
    """
    events = _normalize_split_events(splits_df)
    if isinstance(raw_close, pd.Series):
        out_series = pd.to_numeric(raw_close, errors="coerce").astype(float).copy()
        if events.empty or out_series.empty:
            return cast(_PriceFrame, out_series)
        dates = _normalize_utc_naive_dates(raw_close.index)
        dates.index = raw_close.index
        ticker_names = events["ticker"].dropna().astype(str).unique().tolist()
        ticker: Optional[str] = None
        if raw_close.name is not None and str(raw_close.name) in ticker_names:
            ticker = str(raw_close.name)
        elif len(ticker_names) == 1:
            ticker = str(ticker_names[0])
        k = _split_factor_series(events, dates, ticker=ticker)
        return cast(_PriceFrame, out_series.div(k))

    out = raw_close.apply(pd.to_numeric, errors="coerce").astype(float).copy()
    if events.empty or out.empty:
        return cast(_PriceFrame, out)
    dates = _normalize_utc_naive_dates(raw_close.index)
    dates.index = raw_close.index

    no_ticker_events = events["ticker"].isna().all()
    grouped = events.groupby("ticker", dropna=False)
    if no_ticker_events:
        k = _split_factor_series(events, dates, ticker=None)
        return cast(_PriceFrame, out.div(k, axis=0))

    for ticker, grp in grouped:
        if ticker is None or bool(pd.isna(ticker)):
            continue
        ticker_str = str(ticker)
        if ticker_str not in out.columns:
            continue
        k = _split_factor_series(grp, dates, ticker=ticker_str)
        out.loc[:, ticker_str] = out.loc[:, ticker_str] / k
    return cast(_PriceFrame, out)


def reconcile_split_adjusted_shares(
    stmt_df: pd.DataFrame,
    splits_df: Optional[pd.DataFrame],
    *,
    reference_shares: Optional[Dict[str, float]] = None,
    share_columns: Optional[Sequence[str]] = None,
    per_share_columns: Optional[Sequence[str]] = None,
) -> pd.DataFrame:
    """Align as-filed statement shares/EPS onto the split-adjusted basis.

    For each row, the cumulative post-date split factor ``K`` is computed
    strictly after its statement date. Rows with ``K == 1`` (including capital
    raises/mergers without a subsequent split) are left untouched. For
    ``K != 1``, each row is classified against a post-split reference share
    count:

    - ``shares / ref`` in ``[0.65, 1.50]``: already restated (keep as-is).
    - ``(shares * K) / ref`` in ``[0.75, 1.35]``: as-filed pre-split
      (scale share columns by ``K`` and per-share columns by ``1/K``).
    - Otherwise (or if reference is missing/non-positive): quarantine share
      and per-share fields to ``NaN`` and flag ``split_basis_quarantined``.

    The input frame is never mutated.
    """
    out = stmt_df.copy()
    flag_col = SPLIT_BASIS_FLAG_COLUMN
    out[flag_col] = False
    if stmt_df.empty:
        return out

    share_cols = [
        c for c in (share_columns or SPLIT_SHARE_COLUMNS) if c in out.columns
    ]
    per_cols = [
        c for c in (per_share_columns or SPLIT_PER_SHARE_COLUMNS) if c in out.columns
    ]
    if not share_cols and not per_cols:
        return out

    events = _normalize_split_events(splits_df)
    if events.empty:
        return out

    if "ticker" in stmt_df.columns:
        tickers = stmt_df["ticker"].astype(str)
    elif isinstance(stmt_df.index, pd.MultiIndex) and "ticker" in stmt_df.index.names:
        tickers = pd.Series(
            stmt_df.index.get_level_values("ticker").astype(str),
            index=stmt_df.index,
        )
    else:
        tickers = pd.Series("__ALL__", index=stmt_df.index, dtype=object)

    if "date" in stmt_df.columns:
        raw_dates = stmt_df["date"]
    elif isinstance(stmt_df.index, pd.MultiIndex) and "date" in stmt_df.index.names:
        raw_dates = pd.Series(
            stmt_df.index.get_level_values("date"), index=stmt_df.index
        )
    elif isinstance(stmt_df.index, pd.DatetimeIndex):
        raw_dates = pd.Series(stmt_df.index, index=stmt_df.index)
    else:
        raw_dates = pd.Series(pd.NaT, index=stmt_df.index)
    dates = pd.Series(
        _normalize_utc_naive_dates(raw_dates).to_numpy(),
        index=stmt_df.index,
    )

    k_series = pd.Series(1.0, index=stmt_df.index, dtype=float)
    for ticker_value in tickers.unique():
        row_mask = tickers == ticker_value
        ticker_arg = None if str(ticker_value) == "__ALL__" else str(ticker_value)
        k_series.loc[row_mask] = _split_factor_series(
            events, dates.loc[row_mask], ticker=ticker_arg
        )

    for col in share_cols + per_cols:
        out[col] = pd.to_numeric(out[col], errors="coerce").astype(float)

    def _first_valid_share(index: object) -> float:
        for col in share_cols:
            try:
                val = out.at[index, col]
            except (KeyError, TypeError):
                continue
            if pd.notna(val) and np.isfinite(val) and float(val) > 0:
                return float(val)
        return float("nan")

    reference_map: Dict[str, float] = {}
    if reference_shares:
        for key, val in reference_shares.items():
            num = pd.to_numeric(val, errors="coerce")
            if pd.notna(num) and np.isfinite(num) and float(num) > 0:
                reference_map[str(key)] = float(num)

    # Fallback references: latest statement row with K == 1 and valid shares.
    for ticker_value in tickers.unique():
        ticker_key = str(ticker_value)
        if ticker_key in reference_map:
            continue
        mask = (tickers == ticker_value) & (
            np.abs(k_series.to_numpy(dtype=float) - 1.0) <= 1e-6
        )
        if not mask.any():
            continue
        candidates = out.loc[mask].assign(_reconcile_date=dates.loc[mask])
        candidates = candidates.sort_values("_reconcile_date", kind="mergesort")
        for idx in reversed(candidates.index.tolist()):
            share_val = _first_valid_share(idx)
            if np.isfinite(share_val) and share_val > 0:
                reference_map[ticker_key] = share_val
                break

    for idx in out.index:
        k_val = float(k_series.at[idx])
        if not np.isfinite(k_val) or abs(k_val - 1.0) <= 1e-6:
            continue
        ticker_key = str(tickers.at[idx])
        ref = reference_map.get(ticker_key)
        if ref is None or not np.isfinite(ref) or ref <= 0:
            out.loc[idx, share_cols + per_cols] = np.nan
            out.at[idx, flag_col] = True
            logger.warning(
                f"Quarantining split basis for {ticker_key} on {dates.at[idx]}: "
                "no valid post-split reference shares"
            )
            continue
        shares = _first_valid_share(idx)
        if np.isfinite(shares) and shares > 0:
            restated_ratio = shares / ref
            presplit_ratio = (shares * k_val) / ref
        else:
            restated_ratio = float("nan")
            presplit_ratio = float("nan")

        if np.isfinite(restated_ratio) and 0.65 <= restated_ratio <= 1.50:
            continue
        if np.isfinite(presplit_ratio) and 0.75 <= presplit_ratio <= 1.35:
            for col in share_cols:
                out.loc[idx, col] = out.at[idx, col] * k_val
            for col in per_cols:
                out.loc[idx, col] = out.at[idx, col] / k_val
            continue

        out.loc[idx, share_cols + per_cols] = np.nan
        out.at[idx, flag_col] = True
        logger.warning(
            f"Quarantining unprovable split basis for {ticker_key} on "
            f"{dates.at[idx]} (K={k_val:g}, shares={shares:g}, ref={ref:g})"
        )
    return out


def prepare_valuation_prices(
    prices_df: pd.DataFrame,
    splits_df: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Return a price copy whose ``close`` is split-only (not dividend-adjusted).

    Requires a ``raw_close`` column for split-only reconstruction; when absent,
    the input is returned unchanged rather than double-adjusting the existing
    total-return-adjusted ``close``. Handles both long-form ``(ticker, date)``
    frames and single-ticker ``date``-indexed frames.
    """
    out = prices_df.copy()
    if out.empty or "raw_close" not in out.columns:
        return out
    if isinstance(out.index, pd.MultiIndex) and "ticker" in out.index.names and "date" in out.index.names:
        tickers = out.index.get_level_values("ticker").astype(str)
        dates = out.index.get_level_values("date")
        raw_wide = pd.DataFrame(
            {"raw_close": pd.to_numeric(out["raw_close"], errors="coerce")},
            index=out.index,
        ).reset_index()
        raw_wide = raw_wide.pivot_table(
            index="date", columns="ticker", values="raw_close", aggfunc="last"
        )
        adjusted = compute_split_only_close(raw_wide, splits_df)
        lookup = adjusted.reindex(
            index=pd.DatetimeIndex(dates), columns=tickers.unique()
        )
        vals = []
        for d, t in zip(pd.DatetimeIndex(dates), tickers):
            try:
                vals.append(float(lookup.at[d, t]))
            except (KeyError, TypeError, ValueError):
                vals.append(float("nan"))
        out["close"] = vals
        return out
    if "date" in out.columns and "ticker" in out.columns:
        raw_wide = out.pivot_table(
            index="date", columns="ticker", values="raw_close", aggfunc="last"
        )
        adjusted = compute_split_only_close(raw_wide, splits_df)
        out["close"] = [
            adjusted.at[d, t] if d in adjusted.index and t in adjusted.columns else np.nan
            for d, t in zip(pd.to_datetime(out["date"]), out["ticker"].astype(str))
        ]
        return out
    # Single-ticker date-indexed frame.
    ticker = (
        str(out["ticker"].iloc[0])
        if "ticker" in out.columns and not out["ticker"].isna().all()
        else None
    )
    effective_splits = splits_df
    if (
        ticker is not None
        and splits_df is not None
        and "ticker" in splits_df.columns
        and not splits_df.empty
    ):
        effective_splits = splits_df[splits_df["ticker"].astype(str) == ticker]
    adjusted_series = compute_split_only_close(
        out["raw_close"].set_axis(pd.to_datetime(out.index)),
        effective_splits,
    )
    out["close"] = adjusted_series.to_numpy()
    return out
