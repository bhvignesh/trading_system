# Signal Evaluation Report & Fund Architecture Blueprint

**Provenance & Reproducibility Metadata**
- **Data Snapshot (`data_as_of`):** `2026-12-24` (496 Nifty 500 `.NS` tickers; 2,020,554/2,020,554 rows populated with `raw_close`, 9,676 dividends, 524 splits; SQLite WAL backup preserved at `data/trading_system.db.pre_regen_20261227.bak`)
- **84-Scope Tier-1 Sweep Code SHA:** `14f1314` (`cv_folds=4`, `max_evals=30`, `seed=42`, Train `2016-01-01..2023-12-31`, Val `2024-01-01..2025-06-30`)
- **Ensemble & Factor Validation Run IDs (`pipeline_runs`):**
  - Train+Val (`2016-01-01..2025-06-30`): `6be6f05388d94e5f928747167aa3b610` (`optimization_artifacts/factor_validation_2016_2025.csv`)
  - Single-Shot Locked OOS (`2025-07-01..2026-12-24`): `a4926f7dcba64e459044aa8a2196f529` (`optimization_artifacts/oos_factor_validation.csv`)
  - Live EOD `daily_signals` Verification (`2026-12-24`): `26461d5537f140beb72913652b4bf947` (1,955 signals, 20 holdings persisted)
- **Peer Review:** Independently audited and challenged by DeepSeek V4.1 Flash 1214 (read-only code + SQLite verification) prior to freezing `PRODUCTION_FACTORS` and unlocking OOS.

---

## 0. Mandatory Quantitative Disclosures & Known Biases

Before interpreting any return table below, account for four structural realities of this dataset and engine:

1. **Universe Survivorship Bias (`#18`):** `universe_membership` currently holds a single NSE Nifty 500 snapshot dated `2026-12-25` (496 names). Only 314 of those 496 names have 2016 price history, and almost no delisted/removed stocks exist in SQLite. To test look-ahead IPO contamination during Locked OOS, we also ran an explicit **Pre-OOS Universe** check restricted strictly to tickers active on or before `2025-06-30` (469 tickers, dropping 27 post-OOS IPOs) — results strengthened rather than weakened (`+9.77%/yr` excess at 15 bps; `+8.29%/yr` excess at 25 bps, `t_HAC = +1.71`, `p = 0.044`). Even so, **all long-horizon backtest Sharpes should be haircut by 25–35%** when underwriting live expectations until historical PIT constituent membership is backfilled.
2. **India Delivery Transaction Costs (`#48`):** Default simulation uses `15 bps` one-way cost, which understates realistic NSE delivery costs (10 bps STT per side + brokerage + exchange/SEBI/stamp/GST + market impact ≈ **25–35 bps** one-way). Section 1.3 explicitly stress-tests frozen `PRODUCTION_FACTORS` at **15, 25, 35, and 50 bps** one-way.
3. **Close-to-Close Factor Simulation vs. T+1 Execution:** Cross-sectional factor simulations apply close-$t$ ranks with a 1-bar lag to close-to-close returns; live EOD execution incurs T+1 open/VWAP slippage (`#48`, `#49`).
4. **Calmar Cash-Rf Goodhart's Law Bug (Discovered & Fixed):** During the 84-scope Tier-1 sweep at `14f1314`, `calmar_ratio = annualized_return / |max_drawdown|` used **raw** return rather than excess return over India's 6.5% 91-day T-bill rate (`rf_annual=0.065`). With `credit_cash_rf=True`, technical strategies that sat 85–99% in cash earned ~5.5–8.5% T-bill interest on tiny drawdowns (`~0.5%`), inflating raw Calmar to `5–16` and passing activation even with negative Sharpe and 1–5 trades. **Both `PerformanceEvaluator` and `evaluate_ensemble_significance` are now patched to use excess-over-Rf Calmar `(annualized_return - rf_annual) / |max_drawdown|`, `optimize.py` now enforces `val_sharpe > 0`, `val_ann > rf`, `active_days >= 60`, and `num_trades >= 20`, and all 15 legacy technical rows have been deactivated (`is_active = 0`).**

---

## 1. Pillar A — 12 Cross-Sectional Factors (Nifty 500)

All factors are strictly causal (`t` scores applied with 1-bar lag), cap-tier rank-normalized to `[-1, +1]`, evaluated with drifting weights between weekly rebalances (5-day rebalance, top-10% entry / top-25% hold hysteresis; 21-day for `fundamental_quality_value`; 1-day for `reversal_5d_sector_neutral`), `require_raw_close=True` split-only valuation (`#60`), and 6.5% India T-bill cash Rf.

### 1.1 Train+Val (`2016-01-01 .. 2025-06-30`, 2,343 days) & Locked OOS (`2025-07-01 .. 2026-12-24`, 367 days)

- **Equal-Weight Drifting B&H Benchmark:** Train+Val = **`+26.85%/yr`** (`max_dd -45.8%`); Locked OOS = **`+8.40%/yr`** (`max_dd -13.0%`).
- **Diversification (`N_eff`, 11 full-history price factors, 2016–2025-06):** Raw-return `N_eff = 1.21 / 11` (avg corr `0.899`, dominated by common equity beta); **Beta-stripped ACTIVE-return `N_eff = 5.08 / 11` (avg pairwise active corr `0.250`)** — proving ~5 genuinely independent alpha streams beneath market beta.

| Factor | Train+Val Ann | Train+Val Excess | Train+Val Sharpe | Train+Val Excess Calmar | Train+Val Alpha | Train+Val `t_HAC` | Train+Val `q_FDR` | Ann TO | **Locked OOS Ann** | **Locked OOS Excess** | **Locked OOS Alpha** | **Locked OOS `t_HAC`** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`residual_momentum`** *(Prod)* | +35.29% | +8.44% | 1.31 | 0.76 | +7.08% | +3.07 | 0.0065 | 4.6x | **+16.63%** | **+8.23%** | **+7.44%** | **+1.75** |
| **`overnight_drift`** *(Prod)* | +38.64% | +11.79% | 1.36 | 0.70 | +9.05% | +2.79 | 0.0079 | 13.1x | **+10.45%** | **+2.05%** | **+1.97%** | +0.51 |
| **`upside_downside_vol`** *(Prod)* | +35.36% | +8.51% | 1.30 | 0.72 | +7.12% | +2.92 | 0.0071 | 5.7x | **+10.55%** | **+2.15%** | **+2.10%** | +0.59 |
| **`amihud_liquidity_trend`** *(Prod)* | +33.69% | +6.84% | 1.23 | 0.62 | +5.65% | +2.38 | 0.0183 | 10.5x | +2.36% | -6.04% | -5.66% | -1.76 |
| `momentum_12_1` | +39.63% | +12.77% | 1.34 | 0.82 | +8.56% | +3.32 | 0.0054 | 4.6x | +16.42% | +8.02% | +7.23% | +1.77 |
| `pca_idiosyncratic_momentum` | +34.22% | +7.36% | 1.22 | 0.74 | +5.58% | +2.36 | 0.0183 | 6.4x | +16.22% | +7.82% | +7.13% | +1.52 |
| `high_52w_proximity` | +26.42% | -0.44% | 1.09 | 0.59 | +2.68% | +1.15 | 0.1673 | 11.5x | +16.77% | +8.37% | +7.66% | +1.72 |
| `peer_industry_momentum` | +27.54% | +0.69% | 1.15 | 0.50 | +4.08% | +1.59 | 0.0966 | 6.1x | +4.00% | -4.40% | -3.95% | -0.79 |
| `low_downside_beta` | +23.95% | -2.90% | 1.15 | 0.52 | +3.25% | +1.44 | 0.1130 | 5.1x | -0.17% | -8.56% | -7.99% | -2.77 |
| `fundamental_quality_value` *(2021-05+)* | +27.23% | -3.14% | 1.17 | 0.90 | +5.12% | +0.93 | 0.2117 | 2.5x | +1.83% | -6.57% | -6.11% | -1.76 |
| `low_volatility_bab` *(Dropped)* | +18.61% | -8.24% | 0.91 | 0.37 | -0.06% | -0.03 | 0.5571 | 4.6x | -0.09% | -8.49% | -7.84% | -2.08 |
| `reversal_5d_sector_neutral` *(Prune)* | +10.45% | -16.40% | 0.27 | 0.06 | -15.34% | -4.80 | 1.0000 | 109.0x | -20.06% | -28.46% | -30.31% | -6.03 |
| **`ENSEMBLE_MULTIFACTOR_RAW` (Frozen 4F)** | **+42.70%** | **+15.84%** | **1.53** | **0.96** | **+12.00%** | **+4.99** | — | **7.9x** | **+17.11%** | **+8.71%** | **+7.90%** | **+1.75 (`p=0.040`)** |
| **`ENSEMBLE_MULTIFACTOR_REGIME` (Frozen 4F)** | **+35.70%** | **+8.85%** | **1.59** | **1.67** | **+12.11%** | **+3.45** | — | **8.8x** | **+7.16%** | **-1.24%** | **-0.57%** | -0.12 *(DD -7.9%)* |
| **`ENSEMBLE_MULTIFACTOR_VOLMANAGED`** | +31.47% | +4.61% | 1.60 | 1.54 | +10.41% | +3.59 | — | — | +6.68% | -1.71% | -1.01% | -0.21 *(DD -7.8%)* |

### 1.2 Frozen `PRODUCTION_FACTORS` Rationale (A Priori — Zero OOS Refitting)
`PRODUCTION_FACTORS = ("residual_momentum", "overnight_drift", "upside_downside_vol", "amihud_liquidity_trend")` was frozen **prior to unlocking OOS** on three a priori grounds:
1. All 4 individually passed strict Train-window (`2016–2023`) FDR (`q_FDR <= 0.020`), DSR (`>= 0.957`), and block-bootstrap (`p <= 0.007`).
2. They span 4 distinct economic channels with the **lowest mean pairwise active-return correlation (`0.221`)**: `residual_momentum` vs `overnight_drift` (`0.066`), vs `amihud_liquidity_trend` (`0.248`), vs `upside_downside_vol` (`0.350`). By contrast, `momentum_12_1` had higher active correlation (`0.278`) and higher market beta (`1.08` vs `0.97`). (Transparency note: the Train+Val return spread between `ORTHO_4F_RESID` and `ORTHO_4F_MOM` is `+0.73%/yr`, `t_HAC = +0.94`, `p = 0.175` — statistically indistinguishable, confirming selection rests on beta-neutrality/orthogonality rather than Val cherry-picking.)
3. Dropping `low_volatility_bab` (`t_HAC = -0.03` in Train+Val; `-7.84%` alpha in Locked OOS!) eliminated zero-alpha beta drag; risk control is handled explicitly by `RegimeConfig` / vol targeting.

**Key Locked-OOS Takeaways:**
- **`ENSEMBLE_MULTIFACTOR_RAW` (`+17.11%/yr`, `+8.71%` excess, `+7.90%` alpha, `t_HAC = +1.75`, `p = 0.040`) beat every single individual factor in the 12-factor library** in a flat/choppy Indian market (`B&H +8.40%`).
- **`amihud_liquidity_trend` is on watch** (`-5.66%` alpha in Locked OOS, `t = -1.76`, high `10.5x` turnover) — keep under monitoring with a pre-registered review after 12 months live/paper tracking.
- **`RegimeConfig` is crash insurance, not choppy-market alpha:** in the `2025-07..2026-12` sideways chop (`218` BULL_CALM, `117` CHOPPY_CAUTION, `33` CRISIS_DEFENSIVE days), regime throttling cut MaxDD by 36% (`-12.2% -> -7.9%`) at the cost of whipsaw return drag (`+7.16%` vs `+17.11%`).

### 1.3 India Delivery Cost Stress & Pre-OOS Universe Sensitivity (Frozen 4F)

| Universe | Window | Mode | One-Way Cost | Ann Return | B&H Ann | Excess Ann | Sharpe | Excess Calmar | MaxDD | Alpha | `t_HAC` | `p_HAC` | Ann TO |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Nifty 500 (496) | Train+Val | RAW | 15 bps | +42.70% | +26.85% | +15.84% | 1.53 | 0.96 | -37.7% | +12.00% | +4.99 | 0.0000 | 7.9x |
| Nifty 500 (496) | Train+Val | RAW | **25 bps** | **+40.93%** | +26.85% | **+14.07%** | **1.47** | **0.91** | -37.8% | **+10.75%** | **+4.47** | **0.0000** | 7.9x |
| Nifty 500 (496) | Train+Val | RAW | 35 bps | +39.18% | +26.85% | +12.32% | 1.41 | 0.84 | -38.9% | +9.51% | +3.95 | 0.0000 | 7.9x |
| Nifty 500 (496) | Train+Val | RAW | 50 bps | +36.59% | +26.85% | +9.74% | 1.32 | 0.73 | -41.4% | +7.64% | +3.17 | 0.0008 | 7.9x |
| Nifty 500 (496) | Train+Val | REGIME | **25 bps** | **+33.67%** | +26.85% | **+6.81%** | **1.50** | **1.45** | **-18.8%** | **+10.59%** | **+3.00** | **0.0013** | 8.8x |
| Nifty 500 (496) | Locked OOS | RAW | 15 bps | +17.32% | +8.40% | +8.92% | 0.68 | 0.89 | -12.2% | +8.07% | +1.79 | 0.0368 | 7.8x |
| Nifty 500 (496) | Locked OOS | RAW | **25 bps** | **+15.76%** | +8.40% | **+7.37%** | **0.60** | **0.75** | **-12.3%** | **+6.74%** | +1.49 | 0.0680 | 7.8x |
| Nifty 500 (496) | Locked OOS | RAW | 35 bps | +14.23% | +8.40% | +5.84% | 0.52 | 0.62 | -12.4% | +5.41% | +1.20 | 0.1164 | 7.8x |
| Nifty 500 (496) | Locked OOS | RAW | 50 bps | +11.97% | +8.40% | +3.58% | 0.39 | 0.44 | -12.5% | +3.41% | +0.75 | 0.2270 | 7.8x |
| **Pre-OOS DB (469, zero post-OOS IPOs)** | **Locked OOS** | **RAW** | **15 bps** | **+17.57%** | **+7.80%** | **+9.77%** | **0.70** | **0.87** | **-12.7%** | **+8.84%** | **+2.00** | **0.0230** | **7.5x** |
| **Pre-OOS DB (469, zero post-OOS IPOs)** | **Locked OOS** | **RAW** | **25 bps** | **+16.09%** | **+7.80%** | **+8.29%** | **0.62** | **0.75** | **-12.8%** | **+7.57%** | **+1.71** | **0.0442** | **7.5x** |

---

## 2. Pillar B — 28 Tier-1 Technical Strategies × 3 Cap Tiers (84 Scopes)

All 84 scopes (`28` `FAST_STRATEGY_REGISTRY` strategies including `tsmom` × `large_cap`, `mid_cap`, `small_cap`) were freshly regenerated on `code_sha=14f1314` (`data_as_of=2026-12-24`).

- **0 / 84 scopes** beat equal-weight drifting B&H (`+25.3%..+29.4%/yr`) on annualized return or Information Ratio (`IR` ranged from `-0.68` to `-6.95`).
- **15 / 84 scopes** initially marked `is_active=1` under the pre-fix raw-return Calmar formula, and **0 / 15 passed statistical significance** (`q_alpha_fdr` ranged from `0.653` to `0.968`; `DSR <= 0.652`; `p_boot_excess >= 0.846`).
- **9 / 15 active rows had negative Sharpe and negative Sortino** (earning `< 6.5%` T-bill Rf while hiding `85–99%` in cash — e.g., `volume_breakout:mid_cap` took 1 trade, 6 active days, `0%` win rate, `Sharpe = -1.65`, `val_ann = 5.26%`, yet passed due to raw `Calmar = 9.82`).
- **Only 6 / 15 beat the 6.5% T-bill Rf**, and 5 of those 6 had only `3–9` validation trades (`beta <= 0.017`); the sole actively traded row (`adx:large_cap`, 60 trades, 226 active days, `beta = 0.182`) produced **negative Jensen's alpha (`-0.70%/yr`, `t_HAC = -0.15`)**.
- **`tsmom` (`#79`):** Persisted cleanly across all 3 tiers (`large_cap` Train `1.264`, Val `0.564`, `Sharpe = 0.44`, `val_ann = 13.2%`, `is_active = 0`).
- **Action Taken:** All 15 raw-Calmar-contaminated technical rows were deactivated (`is_active = 0`, preserving full `metrics_json` in SQLite), excess-over-Rf Calmar and minimum activity/Sharpe gates were patched into `performance_evaluator.py`, `hypothesis_testing.py`, and `optimize.py`, and `daily_signals` runs strictly on the frozen 4F cross-sectional suite.

---

## 3. Pillar C — 16 PIT Fundamental Value Strategies

Evaluated strictly point-in-time with **+60-day SEBI filing lag**, **split-only `raw_close`** (`#60`, no dividend distortion), `company_info.sharesoutstanding` post-FY split reconciliation, 15/25 bps one-way costs, weight drift, and 6.5% India T-bill cash Rf.

- **Important Caveat:** `yfinance` provides only ~4–5 annual fiscal periods (FY2022–FY2026), yielding a **3.08-year active In-Sample window (`2022-06-01..2025-06-30`, B&H `+45.37%/yr`)** coinciding with an extraordinary India PSU/cyclical deep-value rally, plus a **1.5-year Locked OOS window (`2025-07-01..2026-12-24`, B&H `+8.40%/yr`, tested at realistic 25 bps cost)**.

| Strategy | Active 2022–2025 Ann (15bps) | 2022–2025 Excess | 2022–2025 Sharpe | 2022–2025 `t_HAC` | 2022–2025 Avg Held | **Locked OOS Ann (25bps)** | **Locked OOS Excess** | **Locked OOS Sharpe** | **Locked OOS MaxDD** | **Locked OOS `t_HAC`** | **OOS Avg Held** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`ev_ebitda_pe`** | +54.92% | +9.55% | 1.94 | +1.46 | 22.4 | **+20.38%** | **+11.98%** | **0.89** | **-8.4%** | +1.27 | 9.1 |
| **`acquirer_multiple`** | +55.48% | +10.11% | 2.01 | +1.63 | 26.7 | **+18.67%** | **+10.27%** | **0.82** | **-8.6%** | +1.17 | 10.4 |
| **`buffets_qarp`** *(top 10%)* | +52.49% | +7.12% | 1.99 | +1.52 | 30.0 | **+13.37%** | **+4.97%** | **0.51** | -12.0% | +0.76 | 29.2 |
| **`schloss_low_pb`** | +70.28% | +24.91% | 2.22 | +2.46 | 30.1 | **+13.03%** | **+4.63%** | **0.47** | -11.3% | +0.63 | 15.6 |
| `deep_value` | +65.11% | +19.74% | 2.50 | +2.66 | 9.4 | +9.14% | +0.74% | 0.50 | -3.2% | +0.66 | 1.3 *(too sparse)* |
| `piotroski_f_score` | +49.52% | +4.15% | 1.83 | +1.07 | 121.2 | +8.48% | +0.08% | 0.21 | -13.0% | +0.09 | 197.4 |
| `oshaugnessy_trending_value` | +55.17% | +9.80% | 2.00 | +1.61 | 27.8 | +8.19% | -0.21% | 0.18 | -13.1% | +0.05 | 27.3 |
| `low_price_sales` | +54.61% | +9.24% | 2.00 | +1.81 | 44.8 | +7.93% | -0.46% | 0.17 | -14.3% | +0.03 | 18.8 |
| `dividend_yield` | +54.14% | +8.76% | 2.09 | +2.44 | 105.8 | +7.60% | -0.80% | 0.14 | -12.9% | -0.05 | 156.5 |
| `magic_formula` | +36.71% | -8.66% | 1.40 | -0.66 | 242.3 | — | — | — | — | — | — |
| `montiers_c_score` *(c<=1)* | +36.85% | -8.52% | 1.64 | -0.66 | 330.8 | — | — | — | — | — | — |
| `grahams_defensive` *(68.9s)* | +28.91% | -16.46% | 1.37 | +0.52 | 6.0 | — | — | — | — | — | — |
| `greenblatts_ey_roc` | +26.86% | -18.51% | 1.12 | -1.27 | 26.1 | — | — | — | — | — | — |
| `net_net` | +26.17% | -19.20% | 1.59 | +1.65 | 0.6 | — | — | — | — | — | — |
| `small_cap_value` *(USD bug)* | +9.62% | -35.75% | 0.64 | +0.24 | 0.3 | — | — | — | — | — | — |
| `insider_activist` *(non-PIT)* | 0 signals | — | — | — | 0.0 | — | — | — | — | — | — |

**Key Value Takeaway:** Enterprise-value & quality-value screens (`ev_ebitda_pe`, `acquirer_multiple`, `buffets_qarp`, `schloss_low_pb`) **all stayed positive excess & positive alpha in Locked OOS at 25 bps with ultra-low `0.69x/yr` turnover** (11× lower turnover than price factors), while `dividend_yield`, `low_price_sales`, and `oshaugnessy_trending_value` faded. Consolidate the 4 winners + `piotroski_f_score` / `montiers_c_score` red-flag filters into **one clean sector-neutral PIT Quality-Value composite** rather than maintaining 16 standalone screens.

---

## 4. Tiered Signal Classification (All 56 Signals)

- **Tier 1 (Core Keep / Production or Composite Ingredient):**
  - **Cross-Sectional Factors (4 — Frozen Production):** `residual_momentum`, `overnight_drift`, `upside_downside_vol`, `amihud_liquidity_trend` *(monitor `amihud` over next 12m)*
  - **Tier-1 Technicals (0):** None merit standalone capital.
  - **PIT Value Composite Ingredients (4 — Incubation Sleeve, 0 live capital until 10yr PIT history / paper track):** `ev_ebitda_pe`, `acquirer_multiple`, `buffets_qarp`, `schloss_low_pb`
- **Tier 2 (Watchlist / ML Features / Filters — Zero Standalone Capital):**
  - **Cross-Sectional Factors (4):** `momentum_12_1` *(stronger standalone, 0.715 active corr w/ residual; reserve/ML feature)*, `pca_idiosyncratic_momentum` *(research variant)*, `fundamental_quality_value` *(43% cov; rebuild with consolidated PIT engine)*, `low_downside_beta` *(explicit defensive beta sleeve research only)*
  - **Technicals (6 — Fixed Theoretical Params for Phase 5 ML Meta-Labeling / Overlay Only):** `tsmom`, `adx`, `rsi`, `bollinger_bands`, `keltner_channel`, `volume_breakout`
  - **PIT Value Components / Exclusion Filters (5):** `piotroski_f_score` *(quality score)*, `montiers_c_score` *(accounting red-flag exclusion filter only)*, `dividend_yield`, `deep_value` *(too concentrated standalone)*, `oshaugnessy_trending_value`
- **Tier 3 (Prune — Remove from Active Registries & Trim Repo):**
  - **Cross-Sectional Factors (4):** `low_volatility_bab` *(zero alpha, `-7.8%` OOS alpha)*, `reversal_5d_sector_neutral` *(109x TO, `-30.3%` OOS alpha)*, `peer_industry_momentum`, `high_52w_proximity` *(keep archived or drop)*
  - **Technicals (22):** `awesome_oscillator`, `coppock_curve`, `kst`, `macd`, `rvi`, `sma_crossover`, `tsi`, `cci`, `disparity_index`, `stochastic`, `williams_r`, `aroon`, `choppiness_index`, `donchian_channel`, `ichimoku_cloud`, `parabolic_sar`, `cup_and_handle`, `triangle_breakout`, `atr_trailing_stops`, `supertrend`, `volatility_breakout`, `volatility_squeeze`
  - **PIT Value (7):** `insider_activist` *(non-PIT snapshot, 0 signals)*, `small_cap_value` *(USD threshold mismatch)*, `net_net` *(0.6 avg stocks)*, `grahams_defensive` *(slow 68.9s, weak)*, `greenblatts_ey_roc` *(negative alpha)*, `magic_formula` *(holds 242 stocks, negative excess)*, `low_price_sales` *(faded in OOS, redundant w/ EV multiples)*

---

## 5. Realistic 3-Fund Architecture Blueprint (India NSE Long-Only)

Only **one alpha engine (`ORTHO_4F_RESID`)** currently meets institutional evidence standards. Build **two funded risk share classes on that engine + one paper-traded Value-Quality incubation sleeve** (do **not** launch a standalone technical or low-vol/BAB fund):

| Sleeve | Mandate & Status | Constituent Signals | Rebalance & Execution | Risk & Regime Overlay | Realistic Net Target *(Haircut for Survivorship, 25bps+ Cost, Tax)* |
|---|---|---|---|---|---|
| **Fund A — Core 4F India Alpha** | **Funded** — Long-only Nifty 500; maximize active alpha vs Nifty 500 TRI | Frozen `PRODUCTION_FACTORS`: `residual_momentum`, `overnight_drift`, `upside_downside_vol`, `amihud_liquidity_trend` (equal-weight cap-tier rank; top 10% entry / top 25% hold; 20–50 names) | Weekly (5d) w/ hysteresis; T+1 open/VWAP; `>= INR 5 Cr` median daily turnover | `SignalStrengthAllocator` inverse-vol sizing, 25% sector cap, 5–10% single-name cap, optional `RegimeConfig` crash throttle | Net Sharpe **0.8–1.1**, Active Alpha **4–7%/yr**, MaxDD **-15% to -22%**, Turnover **7–10x/yr** |
| **Fund B — Risk-Targeted 4F Defensive** | **Funded Share Class** — Lower-vol mandate using same alpha engine (zero low-vol BAB dilution) | Same 4F alpha engine scaled to explicit **10–12% annualized vol target** (~50–65% equity + 35–50% India T-bills/liquid funds) | Weekly (5d) + smooth vol-target scaling | `RegimeConfig` (`1.0 / 0.6 / 0.25`) + `compute_vol_managed_multiplier` + drawdown de-risking | Net Sharpe **0.7–1.0**, MaxDD **-8% to -12%**, Corr to Fund A `0.85–0.95` |
| **Fund C — PIT Quality-Value** | **Incubation / Paper-Trade Only** *(0 live capital until 10yr PIT data + 12–18m live track)* | One consolidated sector-neutral composite combining **EV/EBITDA**, **EV/EBIT (Acquirer's Multiple)**, **QARP (ROE + FCF yield + low leverage)**, **Low P/B**, gated by **Piotroski F-Score** & **Montier C-Score** red-flag exclusions; 20–30 names | Quarterly / Semi-Annual (`< 1x/yr` turnover) | Split-only `raw_close`, +60d SEBI lag (upgrade to actual announcement dates), 25% sector cap, value-trap/red-flag filter | Expected if 10yr PIT holds: Active Alpha **4–7%/yr**, Sharpe **0.7–1.0**, **Low corr (`0.2–0.4`) with Fund A** |

### Highest-ROI Literature Signals to Build Next (Priority Order)
1. **Frog-in-the-Pan Information Discreteness (`ID`, Da–Gurun–Warachka 2014)** *(P1, pure daily OHLCV, cheap)* — distinguishes continuous gradual drift from single-day news jumps; directly complements `residual_momentum` & `overnight_drift`.
2. **NSE Delivery-Volume / Institutional Accumulation** *(P1, free NSE bhavcopy)* — delivery-percentage trend & bulk/block institutional sponsorship; uniquely India-specific and orthogonal to Amihud level.
3. **IVOL / MAX Lottery Exclusion Filter** *(P1, cheap)* — excludes extreme right-tail lottery / high idiosyncratic-vol retail blowups rather than going long zero-alpha low-vol stocks.
4. **Consolidated PIT Quality-Value Engine + 10–15yr Historical PIT Fundamentals / PEAD** *(P0 long-term, data-effort heavy)* — upgrade from 4-year `yfinance` annual statements to quarterly announcement-date PIT filings (enabling both true 10-year Value-Quality validation and Post-Earnings Announcement Drift / SUE).
5. **Macro Regime Overlay (`#56`)** — India VIX, USD/INR, 10Y G-Sec slope, Nifty 500 TRI benchmark, and FII/DII flows (overlay only, not standalone alpha).
