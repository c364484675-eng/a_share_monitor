from __future__ import annotations

from dataclasses import asdict
from typing import List

from .models import (
    BoardSnapshot,
    LeadingStockSnapshot,
    MarketContext,
    ScoreBreakdown,
    ScoreResult,
    StockScoreBreakdown,
    StockScoreResult,
    StockSnapshot,
)


def _clamp(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))


class BoardScoringEngine:
    """Score A-share sector snapshots with a fund-manager style framework."""

    def score(self, snapshot: BoardSnapshot, market: MarketContext | None = None) -> ScoreResult:
        market = market or MarketContext()

        capital_strength = round(self._score_capital_strength(snapshot), 2)
        persistence = round(self._score_persistence(snapshot), 2)
        breadth = round(self._score_breadth(snapshot, market), 2)
        leader_quality = round(self._score_leader_quality(snapshot), 2)
        risk_penalty = round(self._score_risk_penalty(snapshot, market), 2)

        total_score = round(
            _clamp(capital_strength + persistence + breadth + leader_quality - risk_penalty, 0.0, 100.0),
            2,
        )
        level = self._classify(total_score)
        tags = self._build_tags(snapshot, market, total_score)
        summary = self._build_summary(snapshot, total_score, tags)
        return ScoreResult(
            board_name=snapshot.name,
            total_score=total_score,
            opportunity_level=level,
            breakdown=ScoreBreakdown(
                capital_strength=capital_strength,
                persistence=persistence,
                breadth=breadth,
                leader_quality=leader_quality,
                risk_penalty=risk_penalty,
            ),
            tags=tags,
            summary=summary,
        )

    def explain(self, snapshot: BoardSnapshot, market: MarketContext | None = None) -> dict:
        result = self.score(snapshot, market)
        payload = asdict(result)
        payload["board"] = asdict(snapshot)
        if market:
            payload["market"] = asdict(market)
        return payload

    def _score_capital_strength(self, snapshot: BoardSnapshot) -> float:
        inflow_amount_score = _clamp(snapshot.net_inflow_amount / 8_0000_0000 * 15, 0, 15)
        ratio_score = _clamp(snapshot.net_inflow_ratio / 8 * 10, 0, 10)
        heat_proxy_score = 0.0
        if inflow_amount_score == 0 and ratio_score == 0 and snapshot.board_change_pct > 0:
            heat_proxy_score = _clamp(snapshot.board_change_pct / 6 * 12, 0, 12)
        rank_score = _clamp((21 - min(snapshot.current_rank, 21)) / 20 * 5, 0, 5)
        if snapshot.net_inflow_amount < 0:
            inflow_amount_score *= 0.2
            ratio_score = 0
        return min(30, inflow_amount_score + ratio_score + heat_proxy_score + rank_score)

    def _score_persistence(self, snapshot: BoardSnapshot) -> float:
        period_score = _clamp(snapshot.consecutive_inflow_periods / 5 * 12, 0, 12)
        acceleration_score = _clamp(snapshot.inflow_acceleration * 8, 0, 8)
        rank_improve_score = _clamp(snapshot.rank_improvement / 10 * 4, 0, 4)
        if period_score == 0 and snapshot.metrics_are_proxies and snapshot.board_change_pct > 0 and snapshot.current_rank <= 10:
            period_score = _clamp(snapshot.board_change_pct / 5 * 6, 0, 6)
        return min(20, period_score + acceleration_score + rank_improve_score)

    def _score_breadth(self, snapshot: BoardSnapshot, market: MarketContext) -> float:
        if snapshot.constituent_count <= 0:
            return 0.0
        advance_ratio_score = _clamp(snapshot.advance_ratio / 0.8 * 12, 0, 12)
        strong_stock_score = _clamp(snapshot.strong_up_count / 8 * 5, 0, 5)
        limit_up_score = _clamp(snapshot.limit_up_count / 4 * 3, 0, 3)
        market_adjustment = 0.0
        if market.advancing_ratio < 0.35 and snapshot.advance_ratio > market.advancing_ratio:
            market_adjustment = 1.5
        if snapshot.metrics_are_proxies and snapshot.board_change_pct > 0:
            market_adjustment += _clamp(snapshot.board_change_pct / 8 * 2, 0, 2)
        return min(20, advance_ratio_score + strong_stock_score + limit_up_score + market_adjustment)

    def _score_leader_quality(self, snapshot: BoardSnapshot) -> float:
        leader = self._pick_leader(snapshot.leading_stocks)
        if not leader:
            return 0.0
        pct_score = _clamp(leader.pct_change / 10 * 7, 0, 7)
        turnover_score = _clamp(leader.turnover_rate / 20 * 5, 0, 5)
        amount_score = _clamp(leader.turnover_amount / 30_0000_0000 * 3, 0, 3)
        bonus = 0.0
        if leader.is_limit_up:
            bonus += 2.0
        elif leader.is_near_limit_up:
            bonus += 1.0
        return min(15, pct_score + turnover_score + amount_score + bonus)

    def _score_risk_penalty(self, snapshot: BoardSnapshot, market: MarketContext) -> float:
        penalty = 0.0
        if snapshot.net_inflow_amount < 0:
            penalty += 6.0
        if snapshot.metrics_are_proxies and snapshot.board_change_pct < 0:
            penalty += _clamp(abs(snapshot.board_change_pct) / 5 * 4, 0, 4)
        if snapshot.intraday_high_fade_ratio > 0.03:
            penalty += _clamp(snapshot.intraday_high_fade_ratio / 0.08 * 4, 0, 4)
        if snapshot.is_single_core_rally:
            penalty += 3.0
        if snapshot.is_tail_session and snapshot.net_inflow_ratio < 0:
            penalty += 2.5
        if market.risk_off:
            penalty += 1.5
        if market.limit_down_count > max(10, market.limit_up_count):
            penalty += 1.5
        return min(15, penalty)

    def _classify(self, total_score: float) -> str:
        if total_score >= 80:
            return "主线候选"
        if total_score >= 60:
            return "重点跟踪"
        if total_score >= 40:
            return "观察名单"
        return "噪音偏多"

    def _build_tags(self, snapshot: BoardSnapshot, market: MarketContext, total_score: float) -> List[str]:
        tags: List[str] = []
        if snapshot.net_inflow_amount > 0 and snapshot.current_rank <= 10:
            tags.append("资金居前")
        elif snapshot.metrics_are_proxies and snapshot.board_change_pct > 0 and snapshot.current_rank <= 10:
            tags.append("热度居前")
        if snapshot.consecutive_inflow_periods >= 3:
            tags.append("持续流入")
        elif snapshot.metrics_are_proxies and snapshot.board_change_pct >= 2.5:
            tags.append("热度延续")
        if snapshot.rank_improvement >= 5:
            tags.append("排名跃升")
        if snapshot.advance_ratio >= 0.65:
            tags.append("板块扩散良好")
        elif snapshot.advance_ratio < 0.4 and snapshot.constituent_count > 0:
            tags.append("单核带动明显")
        if snapshot.board_change_pct >= 3:
            tags.append("板块涨幅领先")
        leader = self._pick_leader(snapshot.leading_stocks)
        if leader and leader.is_limit_up:
            tags.append("龙头封板")
        elif leader and leader.pct_change >= 7:
            tags.append("龙头强势")
        if snapshot.intraday_high_fade_ratio >= 0.04:
            tags.append("冲高回落")
        if market.risk_off:
            tags.append("市场风偏偏弱")
        if snapshot.metrics_are_proxies:
            tags.append("腾讯热度代理")
        if total_score >= 80 and "主线试图形成" not in tags:
            tags.append("主线试图形成")
        return tags

    def _build_summary(self, snapshot: BoardSnapshot, total_score: float, tags: List[str]) -> str:
        if total_score >= 80:
            head = f"{snapshot.name} 具备主线候选特征"
        elif total_score >= 60:
            head = f"{snapshot.name} 进入重点跟踪区间"
        elif total_score >= 40:
            head = f"{snapshot.name} 有异动但一致性一般"
        else:
            head = f"{snapshot.name} 当前更多是噪音波动"
        detail = "、".join(tags[:3]) if tags else "暂无明显标签"
        if snapshot.metrics_are_proxies:
            return f"{head}，当前特征：{detail}。该结论基于腾讯财经热度和龙头代理信号。"
        return f"{head}，当前特征：{detail}。"

    def _pick_leader(self, leaders: List[LeadingStockSnapshot]) -> LeadingStockSnapshot | None:
        if not leaders:
            return None
        return sorted(
            leaders,
            key=lambda item: (item.is_limit_up, item.pct_change, item.turnover_amount, item.turnover_rate),
            reverse=True,
        )[0]


class StockScoringEngine:
    """Score single-stock snapshots with a trader + fund-manager hybrid framework."""

    def score(self, snapshot: StockSnapshot, market: MarketContext | None = None) -> StockScoreResult:
        market = market or MarketContext()
        momentum = round(self._score_momentum(snapshot), 2)
        capital_strength = round(self._score_capital_strength(snapshot), 2)
        activity = round(self._score_activity(snapshot), 2)
        quality = round(self._score_quality(snapshot), 2)
        risk_penalty = round(self._score_risk_penalty(snapshot, market), 2)

        total_score = round(
            _clamp(momentum + capital_strength + activity + quality - risk_penalty, 0.0, 100.0),
            2,
        )
        level = self._classify(total_score)
        tags = self._build_tags(snapshot, market)
        summary = self._build_summary(snapshot, total_score, tags)
        return StockScoreResult(
            stock_name=snapshot.name,
            total_score=total_score,
            opportunity_level=level,
            breakdown=StockScoreBreakdown(
                momentum=momentum,
                capital_strength=capital_strength,
                activity=activity,
                quality=quality,
                risk_penalty=risk_penalty,
            ),
            tags=tags,
            summary=summary,
        )

    def _score_momentum(self, snapshot: StockSnapshot) -> float:
        pct_score = _clamp(snapshot.pct_change / 8 * 18, 0, 18)
        high_close_bonus = 5.0 if snapshot.close_to_high else _clamp(snapshot.price_position * 5, 0, 5)
        open_bonus = 2.0 if snapshot.price >= snapshot.open_price > 0 else 0.0
        return min(25, pct_score + high_close_bonus + open_bonus)

    def _score_capital_strength(self, snapshot: StockSnapshot) -> float:
        inflow_amount_score = _clamp(snapshot.main_net_inflow_amount / 8_0000_0000 * 18, 0, 18)
        inflow_ratio_score = _clamp(snapshot.main_net_inflow_ratio / 10 * 12, 0, 12)
        if snapshot.main_net_inflow_amount < 0:
            inflow_amount_score *= 0.15
            inflow_ratio_score = 0
        return min(30, inflow_amount_score + inflow_ratio_score)

    def _score_activity(self, snapshot: StockSnapshot) -> float:
        turnover_score = _clamp(snapshot.turnover_rate / 15 * 10, 0, 10)
        amount_score = _clamp(snapshot.amount / 30_0000_0000 * 6, 0, 6)
        amplitude_score = _clamp(snapshot.amplitude / 12 * 4, 0, 4)
        return min(20, turnover_score + amount_score + amplitude_score)

    def _score_quality(self, snapshot: StockSnapshot) -> float:
        cap_score = 0.0
        if 80_0000_0000 <= snapshot.float_market_cap <= 2500_0000_0000:
            cap_score += 5.0
        elif snapshot.float_market_cap > 0:
            cap_score += 3.0
        valuation_score = 0.0
        if 0 < snapshot.pe_ratio <= 80:
            valuation_score += 4.0
        if 0 < snapshot.pb_ratio <= 8:
            valuation_score += 2.0
        structure_score = 4.0 if snapshot.close_to_high and snapshot.pct_change > 0 else 0.0
        return min(15, cap_score + valuation_score + structure_score)

    def _score_risk_penalty(self, snapshot: StockSnapshot, market: MarketContext) -> float:
        penalty = 0.0
        if snapshot.pct_change < 0:
            penalty += _clamp(abs(snapshot.pct_change) / 5 * 5, 0, 5)
        if snapshot.main_net_inflow_amount < 0:
            penalty += 4.0
        if snapshot.intraday_drawdown_ratio > 0.03:
            penalty += _clamp(snapshot.intraday_drawdown_ratio / 0.08 * 4, 0, 4)
        if snapshot.turnover_rate > 20 and snapshot.close_to_high is False:
            penalty += 2.0
        if market.risk_off:
            penalty += 1.5
        return min(15, penalty)

    def _classify(self, total_score: float) -> str:
        if total_score >= 75:
            return "可关注"
        if total_score >= 55:
            return "重点观察"
        if total_score >= 35:
            return "仅跟踪"
        return "不追高"

    def _build_tags(self, snapshot: StockSnapshot, market: MarketContext) -> List[str]:
        tags: List[str] = []
        if snapshot.main_net_inflow_amount > 0:
            tags.append("主力净流入")
        elif snapshot.main_net_inflow_amount < 0:
            tags.append("主力流出")
        else:
            tags.append("资金信号待确认")
        if snapshot.pct_change >= 5:
            tags.append("日内强势")
        elif snapshot.pct_change > 0:
            tags.append("相对偏强")
        if snapshot.close_to_high:
            tags.append("收在高位附近")
        if snapshot.turnover_rate >= 5:
            tags.append("换手活跃")
        if snapshot.intraday_drawdown_ratio >= 0.03:
            tags.append("冲高回落")
        if snapshot.amplitude >= 8:
            tags.append("波动较大")
        if market.risk_off:
            tags.append("市场风偏偏弱")
        return tags[:5]

    def _build_summary(self, snapshot: StockSnapshot, total_score: float, tags: List[str]) -> str:
        if total_score >= 75:
            head = f"{snapshot.name} 当前具备较强跟踪价值"
        elif total_score >= 55:
            head = f"{snapshot.name} 可以列入重点观察"
        elif total_score >= 35:
            head = f"{snapshot.name} 有异动但确认度一般"
        else:
            head = f"{snapshot.name} 当前更偏情绪波动"
        detail = "、".join(tags[:3]) if tags else "暂无明显亮点"
        return f"{head}，当前特征：{detail}。"
