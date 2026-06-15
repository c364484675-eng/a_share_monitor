from __future__ import annotations

from dataclasses import dataclass, field
from typing import List


@dataclass(slots=True)
class LeadingStockSnapshot:
    name: str
    symbol: str
    pct_change: float
    turnover_rate: float
    turnover_amount: float
    is_limit_up: bool = False
    is_near_limit_up: bool = False


@dataclass(slots=True)
class BoardSnapshot:
    name: str
    category: str
    net_inflow_amount: float
    net_inflow_ratio: float
    turnover_amount: float
    board_change_pct: float
    current_rank: int
    previous_rank: int
    consecutive_inflow_periods: int
    inflow_acceleration: float
    advancing_count: int
    declining_count: int
    flat_count: int = 0
    strong_up_count: int = 0
    limit_up_count: int = 0
    leading_stocks: List[LeadingStockSnapshot] = field(default_factory=list)
    is_tail_session: bool = False
    intraday_high_fade_ratio: float = 0.0
    data_source: str = "sample"
    metrics_are_proxies: bool = False

    @property
    def constituent_count(self) -> int:
        return self.advancing_count + self.declining_count + self.flat_count

    @property
    def advance_ratio(self) -> float:
        total = self.constituent_count
        if total <= 0:
            return 0.0
        return self.advancing_count / total

    @property
    def rank_improvement(self) -> int:
        return max(0, self.previous_rank - self.current_rank)

    @property
    def is_single_core_rally(self) -> bool:
        return self.advance_ratio < 0.4 and bool(self.leading_stocks)


@dataclass(slots=True)
class MarketContext:
    sh_index_level: float = 0.0
    index_pct_change: float = 0.0
    index_turnover_delta: float = 0.0
    limit_up_count: int = 0
    limit_down_count: int = 0
    advancing_ratio: float = 0.5
    risk_off: bool = False


@dataclass(slots=True)
class ScoreBreakdown:
    capital_strength: float
    persistence: float
    breadth: float
    leader_quality: float
    risk_penalty: float


@dataclass(slots=True)
class ScoreResult:
    board_name: str
    total_score: float
    opportunity_level: str
    breakdown: ScoreBreakdown
    tags: List[str]
    summary: str


@dataclass(slots=True)
class StockSnapshot:
    name: str
    symbol: str
    price: float
    change: float
    pct_change: float
    open_price: float
    prev_close: float
    high_price: float
    low_price: float
    volume: float
    amount: float
    turnover_rate: float
    amplitude: float
    pe_ratio: float
    pb_ratio: float
    float_market_cap: float
    total_market_cap: float
    main_net_inflow_amount: float = 0.0
    main_net_inflow_ratio: float = 0.0
    data_source: str = "sample"
    recent_5d_change: float = 0.0
    recent_10d_change: float = 0.0
    up_days_5d: int = 0
    up_days_10d: int = 0
    volume_ratio_5d: float = 0.0
    volume_ratio_10d: float = 0.0
    price_above_ma5: bool = False
    price_above_ma10: bool = False
    breakout_5d_high: bool = False
    breakout_10d_high: bool = False
    capital_continuity_score: float = 0.0
    capital_continuity_label: str = "待确认"
    related_board_names: List[str] = field(default_factory=list)
    related_board_score: float = 0.0
    history_source: str = ""
    history_ready: bool = False
    net_profit_yoy: float = 0.0
    revenue_yoy: float = 0.0
    roe: float = 0.0
    report_period: str = ""
    fundamental_ready: bool = False
    fundamental_label: str = "待确认"
    # 技术指标信号(由日线 K 线计算)
    tech_ready: bool = False
    kdj_k: float = 0.0
    kdj_d: float = 0.0
    kdj_j: float = 0.0
    kdj_golden_cross: bool = False
    macd_dif: float = 0.0
    macd_dea: float = 0.0
    macd_golden_cross: bool = False
    macd_above_zero: bool = False
    low_position_volume: bool = False
    trend_reversal: bool = False
    tech_signals: List[str] = field(default_factory=list)

    @property
    def price_position(self) -> float:
        span = self.high_price - self.low_price
        if span <= 0:
            return 0.5
        return (self.price - self.low_price) / span

    @property
    def close_to_high(self) -> bool:
        return self.price_position >= 0.72

    @property
    def intraday_drawdown_ratio(self) -> float:
        if self.high_price <= 0:
            return 0.0
        return max(0.0, (self.high_price - self.price) / self.high_price)


@dataclass(slots=True)
class StockScoreBreakdown:
    momentum: float
    capital_strength: float
    activity: float
    quality: float
    risk_penalty: float


@dataclass(slots=True)
class StockScoreResult:
    stock_name: str
    total_score: float
    opportunity_level: str
    breakdown: StockScoreBreakdown
    tags: List[str]
    summary: str


@dataclass(slots=True)
class PolicyOpportunityStock:
    name: str
    symbol: str
    reason: str


@dataclass(slots=True)
class PolicyOpportunityBoard:
    board_name: str
    theme: str
    confidence: float
    catalyst: str
    thesis: str
    keywords: List[str] = field(default_factory=list)
    stocks: List[PolicyOpportunityStock] = field(default_factory=list)


@dataclass(slots=True)
class PolicyAnalysisResult:
    input_text: str
    sentiment_label: str
    risk_label: str
    summary: str
    opportunities: List[PolicyOpportunityBoard] = field(default_factory=list)
