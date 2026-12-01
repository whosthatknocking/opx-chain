"""Options chain data pipeline."""

from opx_chain.analyst_forecast import (
    ANALYST_FORECAST_SCHEMA_VERSION,
    fetch_analyst_forecasts,
)
from opx_chain.version import __version__
from opx_chain.benchmark_series import (
    DAILY_SERIES_FETCH_MODES,
    BENCHMARK_SERIES_SCHEMA_VERSION,
    CBOE_VIX_URL,
    MARKETDATA_SPY_URL,
    ApprovedNetworkScope,
    BenchmarkSeriesError,
    DailyObservation,
    DailySeriesRequest,
    DailySeriesCapability,
    DailySeriesResult,
    DailySeriesSnapshot,
    RetainedFrom,
    SessionClose,
    acquire_daily_series,
    daily_series_capability,
)

SCHEMA_VERSION: int = 3
SUPPORTED_OPTION_CHAIN_SCHEMA_VERSIONS: tuple[int, ...] = (2, 3)

from opx_chain.integrity import (  # noqa: E402  # pylint: disable=wrong-import-position
    OPTION_CHAIN_ROW_SCOPE_SCHEMA_VERSION,
    OptionChainRowScope,
    OptionChainRowScopeIntegrityError,
    OptionChainRowScopeStatus,
)

__all__ = [
    "__version__",
    "SCHEMA_VERSION",
    "SUPPORTED_OPTION_CHAIN_SCHEMA_VERSIONS",
    "ANALYST_FORECAST_SCHEMA_VERSION",
    "fetch_analyst_forecasts",
    "BENCHMARK_SERIES_SCHEMA_VERSION",
    "CBOE_VIX_URL",
    "MARKETDATA_SPY_URL",
    "ApprovedNetworkScope",
    "BenchmarkSeriesError",
    "DailyObservation",
    "DailySeriesRequest",
    "DailySeriesCapability",
    "DAILY_SERIES_FETCH_MODES",
    "DailySeriesResult",
    "DailySeriesSnapshot",
    "RetainedFrom",
    "SessionClose",
    "acquire_daily_series",
    "daily_series_capability",
    "OPTION_CHAIN_ROW_SCOPE_SCHEMA_VERSION",
    "OptionChainRowScope",
    "OptionChainRowScopeIntegrityError",
    "OptionChainRowScopeStatus",
]
