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

from typing import Dict, Iterable, Optional, Sequence, Set

import numpy as np
import pandas as pd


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
