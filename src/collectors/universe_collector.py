# trading_system/src/collectors/universe_collector.py

"""Official NSE Index constituent collector for point-in-time universe tracking.

Fetches Nifty 100 (large_cap), Nifty Midcap 150 (mid_cap), and Nifty Smallcap 250
(small_cap) CSV lists from niftyindices.com and stores dated snapshots in the
``universe_membership`` SQLite table. Dated snapshots preserve historical membership
going forward so future backtests avoid survivorship bias.
"""

from datetime import date, datetime, timezone
import io
import logging
from typing import Dict, List, Optional

import pandas as pd
import requests
from sqlalchemy import text
from sqlalchemy.engine import Engine
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}

NSE_TIER_INDEX_URLS: Dict[str, tuple[str, str]] = {
    "large_cap": (
        "NIFTY 100",
        "https://www.niftyindices.com/IndexConstituent/ind_nifty100list.csv",
    ),
    "mid_cap": (
        "NIFTY MIDCAP 150",
        "https://www.niftyindices.com/IndexConstituent/ind_niftymidcap150list.csv",
    ),
    "small_cap": (
        "NIFTY SMALLCAP 250",
        "https://www.niftyindices.com/IndexConstituent/ind_niftysmallcap250list.csv",
    ),
}

EXPECTED_TIER_COUNTS: Dict[str, int] = {
    "large_cap": 100,
    "mid_cap": 150,
    "small_cap": 250,
}

UNIVERSE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS universe_membership (
    as_of_date DATE NOT NULL,
    index_name VARCHAR(50) NOT NULL,
    ticker VARCHAR(30) NOT NULL,
    symbol VARCHAR(30) NOT NULL,
    company_name VARCHAR(255),
    industry VARCHAR(150),
    market_cap_tier VARCHAR(30) NOT NULL,
    isin VARCHAR(30),
    series VARCHAR(10),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(as_of_date, index_name, ticker)
)
"""

UNIVERSE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_universe_membership_date_tier
ON universe_membership(as_of_date, market_cap_tier, ticker)
"""


def _clean_optional_str(series: pd.Series) -> pd.Series:
    """Strip string values while preserving missing/stringified-NaN values as None."""

    def _clean(v):
        if pd.isna(v):
            return None
        s = str(v).strip()
        if s == "" or s.lower() in {"nan", "none"}:
            return None
        return s

    return series.map(_clean)


class UniverseCollector:
    """Fetches and persists dated NSE Nifty 500 constituent snapshots."""

    def __init__(self, db_engine: Engine, timeout: int = 20):
        self.engine = db_engine
        self.timeout = timeout
        self._ensure_table()

    def _ensure_table(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(text(UNIVERSE_TABLE_SQL))
            conn.execute(text(UNIVERSE_INDEX_SQL))

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=8),
        retry=retry_if_exception_type(requests.RequestException),
        reraise=True,
    )
    def fetch_index_csv(self, url: str) -> pd.DataFrame:
        """Download and parse an NSE index constituent CSV with HTML-bot detection."""
        response = requests.get(url, headers=DEFAULT_HEADERS, timeout=self.timeout)
        response.raise_for_status()
        body = (response.text or "").lstrip()
        lowered = body[:256].lower()
        if not body or lowered.startswith("<!doctype html") or lowered.startswith("<html"):
            raise ValueError(
                f"Expected CSV from {url}, but received an HTML/empty response"
            )
        df = pd.read_csv(io.StringIO(body))
        df.columns = [c.strip() for c in df.columns]
        return df

    @staticmethod
    def _clean_constituents(
        raw_df: pd.DataFrame,
        index_name: str,
        market_cap_tier: str,
        as_of_date: date,
    ) -> pd.DataFrame:
        """Normalize NSE CSV columns, drop non-equity/dummy/missing symbols, add .NS suffix."""
        if raw_df.empty or "Symbol" not in raw_df.columns:
            return pd.DataFrame()

        df = raw_df.copy()
        df["Symbol"] = _clean_optional_str(df["Symbol"])
        df = df[df["Symbol"].notna()]

        if "Series" in df.columns:
            df["Series"] = _clean_optional_str(df["Series"])
            df = df[df["Series"].fillna("").str.upper() == "EQ"]

        df = df[~df["Symbol"].str.upper().str.startswith("DUMMY")]
        df = df.drop_duplicates(subset=["Symbol"])

        if df.empty:
            return pd.DataFrame()

        return pd.DataFrame(
            {
                "as_of_date": as_of_date.isoformat(),
                "index_name": index_name,
                "ticker": df["Symbol"] + ".NS",
                "symbol": df["Symbol"],
                "company_name": _clean_optional_str(df["Company Name"])
                if "Company Name" in df.columns
                else None,
                "industry": _clean_optional_str(df["Industry"])
                if "Industry" in df.columns
                else None,
                "market_cap_tier": market_cap_tier,
                "isin": _clean_optional_str(df["ISIN Code"])
                if "ISIN Code" in df.columns
                else None,
                "series": df["Series"] if "Series" in df.columns else "EQ",
            }
        )

    def sync_nifty500(
        self,
        as_of_date: Optional[date] = None,
        min_completeness: float = 0.90,
        expected_counts: Optional[Dict[str, int]] = None,
    ) -> pd.DataFrame:
        """Fetch Nifty 100 + Midcap 150 + Smallcap 250 and upsert into universe_membership."""
        snap_date = as_of_date or date.today()
        expected = dict(EXPECTED_TIER_COUNTS)
        if expected_counts:
            expected.update(expected_counts)
        frames: List[pd.DataFrame] = []

        for tier, (index_name, url) in NSE_TIER_INDEX_URLS.items():
            raw = self.fetch_index_csv(url)
            cleaned = self._clean_constituents(raw, index_name, tier, snap_date)
            logger.info(f"Fetched {len(cleaned)} tickers for {index_name} ({tier})")
            tier_expected = int(expected.get(tier, 0))
            min_required = int(tier_expected * float(min_completeness))
            if len(cleaned) < min_required:
                raise ValueError(
                    f"Incomplete universe snapshot for {index_name} ({tier}): "
                    f"got {len(cleaned)} tickers, expected at least {min_required} "
                    f"({min_completeness:.0%} of {tier_expected})"
                )
            frames.append(cleaned)

        combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if combined.empty:
            return combined

        now_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        upsert_sql = text("""
            INSERT OR REPLACE INTO universe_membership
            (as_of_date, index_name, ticker, symbol, company_name, industry,
             market_cap_tier, isin, series, created_at)
            VALUES
            (:as_of_date, :index_name, :ticker, :symbol, :company_name, :industry,
             :market_cap_tier, :isin, :series, :created_at)
        """)

        records = combined.to_dict(orient="records")
        for rec in records:
            rec["created_at"] = now_ts

        # Atomically replace each synced (as_of_date, index_name) snapshot so removed
        # members never linger on same-date resyncs (#86).
        synced_indices = sorted(combined["index_name"].dropna().unique().tolist())
        delete_sql = text(
            "DELETE FROM universe_membership WHERE as_of_date = :as_of_date AND index_name = :index_name"
        )
        with self.engine.begin() as conn:
            for idx_name in synced_indices:
                conn.execute(
                    delete_sql,
                    {"as_of_date": snap_date.isoformat(), "index_name": idx_name},
                )
            conn.execute(upsert_sql, records)

        logger.info(
            f"Saved {len(records)} universe_membership rows for as_of_date={snap_date.isoformat()}"
        )
        return combined

    def get_latest_universe(
        self,
        market_cap_tier: Optional[str] = None,
        industry: Optional[str] = None,
    ) -> pd.DataFrame:
        """Return each index's latest dated snapshot (so partial-tier syncs never zero other tiers; #86)."""
        with self.engine.connect() as conn:
            clauses = [
                "(u.index_name, u.as_of_date) IN ("
                "SELECT index_name, MAX(as_of_date) FROM universe_membership GROUP BY index_name"
                ")"
            ]
            params: Dict[str, object] = {}
            if market_cap_tier:
                clauses.append("u.market_cap_tier = :tier")
                params["tier"] = market_cap_tier
            if industry:
                clauses.append("u.industry = :industry")
                params["industry"] = industry

            query = text(
                "SELECT u.as_of_date, u.index_name, u.ticker, u.symbol, u.company_name, "
                "u.industry, u.market_cap_tier, u.isin, u.series "
                f"FROM universe_membership u WHERE {' AND '.join(clauses)} "
                "ORDER BY u.market_cap_tier, u.ticker"
            )
            result = conn.execute(query, params)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))

    def get_latest_tickers(
        self,
        market_cap_tier: Optional[str] = None,
        industry: Optional[str] = None,
    ) -> List[str]:
        """Return deduplicated list of tickers from the latest universe snapshot."""
        df = self.get_latest_universe(
            market_cap_tier=market_cap_tier, industry=industry
        )
        if df.empty:
            return []
        return df["ticker"].drop_duplicates().tolist()
