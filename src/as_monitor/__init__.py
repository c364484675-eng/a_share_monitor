"""A-share sector monitoring toolkit."""

from .data_source import AKShareDataSource, LiveSnapshotService, TencentFinanceDataSource
from .dashboard import DashboardHTTPServer, DashboardService
from .models import BoardSnapshot, LeadingStockSnapshot, MarketContext, ScoreResult
from .scoring import BoardScoringEngine

__all__ = [
    "AKShareDataSource",
    "BoardSnapshot",
    "DashboardHTTPServer",
    "DashboardService",
    "LeadingStockSnapshot",
    "LiveSnapshotService",
    "MarketContext",
    "ScoreResult",
    "BoardScoringEngine",
    "TencentFinanceDataSource",
]
