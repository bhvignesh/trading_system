# trading_system/src/factors/__init__.py

"""Cross-sectional equity alpha factors and market regime conditioning."""

from src.factors.cross_sectional import (
    CROSS_SECTIONAL_FACTORS,
    PRODUCTION_FACTORS,
    CrossSectionalFactorEngine,
)
from src.factors.market_regime import (
    RegimeConfig,
    compute_market_regime,
    compute_vol_managed_multiplier,
)

__all__ = [
    "CROSS_SECTIONAL_FACTORS",
    "PRODUCTION_FACTORS",
    "CrossSectionalFactorEngine",
    "RegimeConfig",
    "compute_market_regime",
    "compute_vol_managed_multiplier",
]
