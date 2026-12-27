# Trading System

A modular algorithmic trading, backtesting, walk-forward hyperparameter optimization, and daily signal/fund-allocation platform built for Indian equities (NSE/BSE).

## Architecture Overview

The system follows a clean layered architecture with explicit dependency injection:

1. **Database Layer (`src/database/`)**
   - `config.py`: SQLite configuration dataclass (`DatabaseConfig.default()` points to `data/trading_system.db`).
   - `engine.py`: SQLAlchemy engine factory with WAL/cache pragmas, explicit transaction handling (`BEGIN` listener + `NullPool` for file-backed SQLite), and connection helpers.
   - `utils.py`, `remove_duplicates.py`: Query helpers and deduplication utilities.

2. **Data Access Layer (`src/data/`)**
   - `executor.py`: Parameterized `QueryExecutor` with slow-query logging and error wrapping (`exceptions.py`).
   - `cache.py`: Bounded `TTLCache` for read-heavy repositories.
   - `price_repository.py`: Historical OHLCV retrieval (`PriceRepository`).
   - `fundamentals_repository.py`: Company info and financial statements retrieval with numeric coercion (`FundamentalsRepository`).
   - `signal_repository.py`: Idempotent `INSERT OR REPLACE` persistence for daily signals (`SignalRepository`).
   - `params_repository.py`: Hierarchical optimal parameter store (`StrategyParamsRepository` with `ticker -> market_cap_sector -> sector -> market_cap -> global` fallback).

3. **Data Collectors (`src/collectors/`)**
   - `price_collector.py`: Batched `yfinance` OHLCV downloader (`fetch_and_save_batch`, `refresh_data_batch`) with automatic corporate-action / split healing on incremental updates.
   - `info_collector.py`, `statements_collector.py`: Company metadata and balance sheet / income statement / cash flow ingestion.
   - `universe_collector.py`: Fetches official NSE Nifty 100, Midcap 150, and Smallcap 250 constituent lists into dated `universe_membership` snapshots.
   - `data_collector.py`: Orchestrates incremental or full refreshes with throttling and deterministic refresh buckets.

4. **Trading Strategies (`src/strategies/`)**
   - `base_strat.py`: Lightweight `BaseStrategy` abstract base class receiving injected repositories (no god-object DB coupling).
   - `risk_management.py`: Vectorized `RiskManager` applying stop-loss, take-profit, per-trade trailing stop-loss, slippage, and transaction costs.
   - `buy_and_hold_baseline.py`: Buy-and-hold benchmark strategy.
   - **49 strategies across 7 families** (`28` fast Tier-1 vectorized strategies including `tsmom`, `16` PIT fundamental `value/` strategies, `4` `advanced/` models, and `garch`): `momentum/`, `mean_reversion/`, `trend_following/`, `volatility/`, `breakout/`, `value/`, and `advanced/` (`garchx`, `prophet_momentum`, `pairs_trading`, `enhanced_market_pressure`). See [docs/SIGNAL_EVALUATION_REPORT.md](docs/SIGNAL_EVALUATION_REPORT.md) for full Train/Val/Locked-OOS tiers and pruning recommendations.

5. **Optimization & Sensitivity (`src/optimizer/`)**
   - `strategy_factory.py`: Dependency-injecting factory for instantiating strategies cleanly across optimizers and pipelines.
   - `performance_evaluator.py`: Portfolio and single-asset metrics using India's 6.5% 91-day T-bill risk-free benchmark (`INDIA_RISK_FREE_RATE_ANNUAL = 0.065`) across Sharpe, Sortino (MAR=Rf), excess-over-Rf Calmar (`(annualized_return - rf_annual) / |max_drawdown|`), Max Drawdown, trade count, and `composite_risk_adjusted` (`0.5 * clip(Sortino, -5, 5) + 0.5 * clip(Calmar, -5, 5)`).
   - `strategy_optimizer.py`: Walk-forward cross-validation using Hyperopt TPE and MLflow tracking, saving CSV/JSON reports into `optimization_artifacts/`.
   - `search_space.py`, `sensitivity_analyzer.py`: Hyperparameter search spaces and parameter perturbation analysis.

6. **Cross-Sectional Factors & Market Regime (`src/factors/`)**
   - `cross_sectional.py`: 12 zero-lookahead, cap-tier-neutral cross-sectional factors (`residual_momentum`, `momentum_12_1`, `overnight_drift`, `upside_downside_vol`, `amihud_liquidity_trend`, `pca_idiosyncratic_momentum`, `high_52w_proximity`, `peer_industry_momentum`, `low_downside_beta`, `low_volatility_bab`, `reversal_5d_sector_neutral`, and `+60`-day SEBI-lagged split-only `fundamental_quality_value`). Frozen production suite (`PRODUCTION_FACTORS`): `("residual_momentum", "overnight_drift", "upside_downside_vol", "amihud_liquidity_trend")`.
   - `market_regime.py`: Breadth (50/200-DMA), volatility ratio (`vol_20d / vol_120d`), and cross-sectional dispersion classifier (`BULL_CALM` 100%, `CHOPPY_CAUTION` 60%, `CRISIS_DEFENSIVE` 25% exposure throttle) plus vol-managed exposure scaling.

7. **Pipelines, Hypothesis Testing & Fund Allocator (`src/pipelines/`, `src/allocator/`)**
   - `src/pipelines/optimize.py`: Strict `Train (2016-2023 CV) -> Validation (2024-2025-06) -> Locked OOS (2025-07+)` optimization pipeline with equal-weight Buy-and-Hold benchmark comparison and `strategy_params` persistence.
   - `src/optimizer/hypothesis_testing.py` & `src/pipelines/validate_significance.py`: Newey-West HAC Jensen's alpha, Deflated Sharpe Ratio (DSR), exact all-shifts circular timing permutation, circular block bootstrap, $N_{\text{eff}}$, and BH-FDR / Holm-Bonferroni corrections.
   - `src/pipelines/validate_ensemble.py`: Long-horizon net-of-cost factor, regime-throttle, and multi-strategy ensemble validation (`--evaluate-oos` for final locked holdout).
   - `src/pipelines/daily_signals.py`: Production end-of-day signal & allocation runner (`--factors-only`, `--all-active`, optional `--update-prices`, 60-day turnover liquidity filter, market-regime exposure throttle, SQLite upsert).
   - `src/allocator/fund_allocator.py`: `SignalStrengthAllocator` combining scope-aware validation-weighted conviction, inverse-volatility sizing, sector & single-position caps, and regime-adjusted cash preservation into `BUY`/`ADD`/`HOLD`/`TRIM`/`SELL` orders.

---

## Setup (`uv`)

This project uses Python 3.11+ and [`uv`](https://docs.astral.sh/uv/) for dependency management (`pyproject.toml` + `uv.lock`).

```bash
# Install dependencies into .venv
uv sync

# Run tests
uv run pytest -q
```

> **VS Code:** Select `.venv/bin/python` as the Python interpreter.

---

## Common CLI Workflows

### 1. Sync Universe & Update Market Data
```bash
# Daily incremental update (auto split-healing) using legacy Excel ticker list
uv run python main.py

# Sync official NSE Nifty 500 constituents and run incremental update
uv run python main.py --sync-universe --universe-source nifty500

# Full historical price rebuild (batched)
uv run python main.py --full-refresh
```

### 2. Walk-Forward Optimization & Validation
```bash
# Optimize specific Tier-1 strategies globally (Train: 2016-2023, Val: 2024-2025-06)
uv run python -m src.pipelines.optimize --strategies sma_crossover rsi --scope global --max-evals 25

# Optimize per market-cap tier (large_cap / mid_cap / small_cap)
uv run python -m src.pipelines.optimize --strategies macd supertrend --scope market_cap --max-evals 25

# Optimize all 28 Tier-1 fast vectorized strategies (including tsmom)
uv run python -m src.pipelines.optimize --all-fast --scope market_cap --max-evals 30
```

### 3. Daily EOD Signals & Fund Allocation
```bash
# Fast production run (~35s): validated cross-sectional factors + market regime throttle + allocator
uv run python -m src.pipelines.daily_signals --factors-only --min-median-turnover 50000000 --allocate --capital 1000000

# Hybrid production run: all active technical strategies + cross-sectional factors + regime throttle
uv run python -m src.pipelines.daily_signals --all-active --min-median-turnover 50000000 --allocate --capital 1000000

# Refresh prices first and export daily orders to CSV
uv run python -m src.pipelines.daily_signals --update-prices --factors-only --min-median-turnover 50000000 --allocate --output-csv daily_orders.csv
```

### 4. Statistical Hypothesis Testing & Factor Audit
```bash
# Audit statistical significance across all validated strategy_params rows (HAC alpha, DSR, timing, BH-FDR)
uv run python -m src.pipelines.validate_significance --scope-type market_cap --n-trials 12

# Long-horizon net-of-cost factor, regime-throttle, and technical N_eff validation
uv run python -m src.pipelines.validate_ensemble
```

### 5. Testing
```bash
# Run full unit & integration test suite with CI branch-coverage gate (>= 70%)
uv run pytest -q --cov=src --cov=main --cov-branch --cov-fail-under=70

# Opt-in live network collector E2E test
RUN_LIVE_E2E=1 uv run pytest tests/collectors/e2e_test.py
```

---

## Directory Structure

```text
trading_system/
├── main.py                         # CLI entrypoint for universe sync & market data ingestion
├── pyproject.toml                  # Project metadata and dependencies (PEP 621 / uv)
├── uv.lock                         # Locked dependency graph
├── data/                           # Local SQLite database (gitignored)
├── docs/                           # Empirical signal evaluation & architecture reports
├── models/                         # Cached statistical/ML model artifacts (gitignored)
├── optimization_artifacts/         # Optimizer CSV/JSON reports (new runs gitignored)
├── src/
│   ├── allocator/
│   │   └── fund_allocator.py       # SignalStrengthAllocator & AllocationConfig
│   ├── collectors/
│   │   ├── base_collector.py       # Abstract collector interface
│   │   ├── data_collector.py       # Multi-phase throttled ingestion orchestrator
│   │   ├── info_collector.py       # Company metadata collector
│   │   ├── price_collector.py      # Batched OHLCV collector with auto split-healing
│   │   ├── statements_collector.py # Financial statement collector
│   │   └── universe_collector.py   # NSE Nifty 500 constituent snapshot collector
│   ├── config/
│   │   ├── logging_config.py       # Logging setup
│   │   └── settings.py             # Application settings placeholder
│   ├── data/
│   │   ├── cache.py                # Bounded TTLCache
│   │   ├── exceptions.py           # Data access exception hierarchy
│   │   ├── executor.py             # Parameterized SQL QueryExecutor
│   │   ├── fundamentals_repository.py
│   │   ├── params_repository.py    # Hierarchical strategy_params store
│   │   ├── price_repository.py
│   │   └── signal_repository.py    # Idempotent signals upsert store
│   ├── database/
│   │   ├── config.py               # DatabaseConfig
│   │   ├── engine.py               # SQLAlchemy engine & SQLite transaction hooks
│   │   ├── remove_duplicates.py    # Deduplication utilities
│   │   └── utils.py                # DataFrame SQL query helper
│   ├── factors/
│   │   ├── cross_sectional.py      # Orthogonal cross-sectional & lag-safe fundamental factors
│   │   └── market_regime.py        # Breadth, volatility ratio, dispersion & exposure throttle
│   ├── optimizer/
│   │   ├── hypothesis_testing.py   # HAC alpha, DSR, circular-shift timing, N_eff, BH-FDR
│   │   ├── performance_evaluator.py
│   │   ├── search_space.py
│   │   ├── sensitivity_analyzer.py
│   │   ├── strategy_factory.py
│   │   └── strategy_optimizer.py
│   ├── pipelines/
│   │   ├── daily_signals.py        # Daily EOD signal, regime throttle & allocation CLI
│   │   ├── optimize.py             # Train/Val/OOS optimization + benchmark CLI
│   │   ├── validate_ensemble.py    # Factor, regime & ensemble statistical audit CLI
│   │   └── validate_significance.py # Strategy-level hypothesis testing CLI
│   └── strategies/
│       ├── base_strat.py           # BaseStrategy interface & ticker normalization
│       ├── buy_and_hold_baseline.py
│       ├── risk_management.py      # Vectorized RiskManager (SL/TP/TSL/costs)
│       ├── advanced/               # EnhancedMarketPressure, GarchX, PairsTrading, ProphetMomentum
│       ├── breakout/               # CupAndHandle, TriangleBreakout, VolumeBreakout
│       ├── mean_reversion/         # CCI, DisparityIndex, RSI, Stochastic, Williams%R
│       ├── momentum/               # AwesomeOscillator, Coppock, KST, MACD, RVI, SMA, TSI
│       ├── trend_following/        # ADX, Aroon, Choppiness, Donchian, Ichimoku, ParabolicSAR
│       ├── value/                  # 16 fundamental value strategies (Graham, Piotroski, Magic Formula, etc.)
│       └── volatility/             # ATRTrailingStops, Bollinger, GARCH, Keltner, Supertrend, Squeeze, Breakout
└── tests/                          # Pytest suite mirroring src/ (allocator, collectors, data, database, optimizer, pipelines, strategies)
```
