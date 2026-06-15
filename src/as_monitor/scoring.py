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
        attack = self.describe_attack_structure(snapshot)

        capital_strength = round(self._score_capital_strength(snapshot), 2)
        persistence = round(self._score_persistence(snapshot), 2)
        breadth = round(self._score_breadth(snapshot, market, attack), 2)
        leader_quality = round(self._score_leader_quality(snapshot), 2)
        risk_penalty = round(self._score_risk_penalty(snapshot, market), 2)

        total_score = round(
            _clamp(capital_strength + persistence + breadth + leader_quality - risk_penalty, 0.0, 100.0),
            2,
        )
        level = self._classify(total_score)
        tags = self._build_tags(snapshot, market, total_score, attack)
        summary = self._build_summary(snapshot, total_score, tags, attack)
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

    def describe_attack_structure(self, snapshot: BoardSnapshot) -> dict:
        leader = self._pick_leader(snapshot.leading_stocks)
        limit_up_leader_count = sum(1 for item in snapshot.leading_stocks if item.is_limit_up)
        strong_leader_count = sum(
            1 for item in snapshot.leading_stocks if item.is_limit_up or item.is_near_limit_up or item.pct_change >= 7
        )
        constituent_count = max(snapshot.constituent_count, 1)
        limit_up_density = snapshot.limit_up_count / constituent_count
        strong_density = snapshot.strong_up_count / constituent_count

        strength_score = 0.0
        strength_score += _clamp(snapshot.limit_up_count / 3 * 38, 0, 38)
        strength_score += _clamp(strong_leader_count / 3 * 20, 0, 20)
        strength_score += _clamp(snapshot.strong_up_count / 8 * 16, 0, 16)
        strength_score += _clamp(snapshot.advance_ratio / 0.75 * 16, 0, 16)
        strength_score += _clamp(snapshot.board_change_pct / 6 * 10, 0, 10)
        if snapshot.is_single_core_rally:
            strength_score -= 16
        if snapshot.intraday_high_fade_ratio >= 0.04:
            strength_score -= 8
        strength_score = round(_clamp(strength_score, 0, 100), 2)

        profile = "跟踪观察"
        note = "当前更适合作为观察方向，等待涨停和中位股进一步共振。"
        if snapshot.limit_up_count >= 2 and snapshot.advance_ratio >= 0.45 and snapshot.strong_up_count >= 4:
            profile = "涨停扩散"
            note = "涨停股已开始向板块内部扩散，是当前最像主线的强势结构。"
        elif snapshot.limit_up_count >= 1 and strong_leader_count >= 2 and snapshot.advance_ratio >= 0.38:
            profile = "强势梯队"
            note = "龙头与跟风梯队已形成，若继续扩散，容易升级成更强主线。"
        elif leader and (leader.is_limit_up or leader.is_near_limit_up) and snapshot.advance_ratio < 0.4:
            profile = "单核冲板"
            note = "更多是龙头硬拉带动，板块跟风不足，追高要更谨慎。"
        elif snapshot.strong_up_count >= 4 and snapshot.board_change_pct >= 2:
            profile = "趋势走强"
            note = "虽然涨停不算密集，但中位股开始跟涨，适合找低位补涨。"

        return {
            "profile": profile,
            "note": note,
            "strength_score": strength_score,
            "limit_up_leader_count": limit_up_leader_count,
            "strong_leader_count": strong_leader_count,
            "limit_up_density": round(limit_up_density, 4),
            "strong_density": round(strong_density, 4),
        }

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

    def _score_breadth(self, snapshot: BoardSnapshot, market: MarketContext, attack: dict) -> float:
        if snapshot.constituent_count <= 0:
            return 0.0
        advance_ratio_score = _clamp(snapshot.advance_ratio / 0.8 * 12, 0, 12)
        strong_stock_score = _clamp(snapshot.strong_up_count / 8 * 5, 0, 5)
        limit_up_score = _clamp(snapshot.limit_up_count / 4 * 3, 0, 3)
        attack_structure_score = _clamp(float(attack.get("strength_score", 0.0)) / 100 * 4, 0, 4)
        market_adjustment = 0.0
        if market.advancing_ratio < 0.35 and snapshot.advance_ratio > market.advancing_ratio:
            market_adjustment = 1.5
        if snapshot.metrics_are_proxies and snapshot.board_change_pct > 0:
            market_adjustment += _clamp(snapshot.board_change_pct / 8 * 2, 0, 2)
        return min(20, advance_ratio_score + strong_stock_score + limit_up_score + attack_structure_score + market_adjustment)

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

    def _build_tags(self, snapshot: BoardSnapshot, market: MarketContext, total_score: float, attack: dict) -> List[str]:
        tags: List[str] = []
        profile = str(attack.get("profile", "") or "")
        if profile and profile != "跟踪观察":
            tags.append(profile)
        if snapshot.net_inflow_amount > 0 and snapshot.current_rank <= 10:
            tags.append("资金居前")
        elif snapshot.metrics_are_proxies and snapshot.board_change_pct > 0 and snapshot.current_rank <= 10:
            tags.append("热度居前")
        if snapshot.consecutive_inflow_periods >= 3:
            tags.append("持续流入")
        elif snapshot.metrics_are_proxies and snapshot.board_change_pct >= 2.5:
            tags.append("热度延续")
        if snapshot.limit_up_count >= 2:
            tags.append("涨停家数集中")
        if int(attack.get("strong_leader_count", 0) or 0) >= 2:
            tags.append("强势股梯队")
        if snapshot.advance_ratio >= 0.65:
            tags.append("板块扩散良好")
        elif snapshot.advance_ratio < 0.4 and snapshot.constituent_count > 0:
            tags.append("单核带动明显")
        if snapshot.rank_improvement >= 5:
            tags.append("排名跃升")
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
        return tags[:6]

    def _build_summary(self, snapshot: BoardSnapshot, total_score: float, tags: List[str], attack: dict) -> str:
        profile = str(attack.get("profile", "") or "跟踪观察")
        attack_note = str(attack.get("note", "") or "")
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
            return f"{head}，当前属于“{profile}”结构，特征：{detail}。{attack_note} 该结论基于腾讯财经热度、涨停分布和龙头代理信号。"
        return f"{head}，当前属于“{profile}”结构，特征：{detail}。{attack_note}"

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
        pct_score = _clamp(snapshot.pct_change / 8 * 9, 0, 9)
        intraday_position = 4.0 if snapshot.close_to_high else _clamp(snapshot.price_position * 4, 0, 4)
        history_trend = _clamp(snapshot.recent_5d_change / 12 * 6, -2, 6) + _clamp(snapshot.recent_10d_change / 18 * 4, -2, 4)
        structure_bonus = 0.0
        if snapshot.breakout_5d_high:
            structure_bonus += 1.5
        if snapshot.breakout_10d_high:
            structure_bonus += 1.5
        if snapshot.price_above_ma5:
            structure_bonus += 1.2
        if snapshot.price_above_ma10:
            structure_bonus += 1.3
        open_bonus = 1.5 if snapshot.price >= snapshot.open_price > 0 else 0.0
        # 技术指标加分(仅在算到日线指标时生效,不影响纯实时快照)
        tech_bonus = 0.0
        if snapshot.tech_ready:
            if snapshot.kdj_golden_cross:
                tech_bonus += 1.0
            if snapshot.macd_golden_cross:
                tech_bonus += 1.0
            if snapshot.macd_above_zero:
                tech_bonus += 0.5
            if snapshot.low_position_volume:
                tech_bonus += 1.5
            if snapshot.trend_reversal:
                tech_bonus += 1.5
        return min(25, pct_score + intraday_position + history_trend + structure_bonus + open_bonus + tech_bonus)

    def _score_capital_strength(self, snapshot: StockSnapshot) -> float:
        inflow_amount_score = _clamp(snapshot.main_net_inflow_amount / 8_0000_0000 * 13, 0, 13)
        inflow_ratio_score = _clamp(snapshot.main_net_inflow_ratio / 10 * 8, 0, 8)
        continuity_score = _clamp(snapshot.capital_continuity_score / 100 * 9, 0, 9)
        if snapshot.main_net_inflow_amount < 0:
            inflow_amount_score *= 0.15
            inflow_ratio_score = max(0.0, inflow_ratio_score - 4.0)
        return min(30, inflow_amount_score + inflow_ratio_score + continuity_score)

    def _score_activity(self, snapshot: StockSnapshot) -> float:
        turnover_score = _clamp(snapshot.turnover_rate / 15 * 7, 0, 7)
        amount_score = _clamp(snapshot.amount / 30_0000_0000 * 5, 0, 5)
        amplitude_score = _clamp(snapshot.amplitude / 12 * 3, 0, 3)
        volume_score = _clamp(snapshot.volume_ratio_5d / 1.8 * 3, 0, 3) + _clamp(snapshot.volume_ratio_10d / 2.0 * 2, 0, 2)
        return min(20, turnover_score + amount_score + amplitude_score + volume_score)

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
        structure_score = 0.0
        if snapshot.close_to_high and snapshot.pct_change > 0:
            structure_score += 2.0
        if snapshot.price_above_ma5 and snapshot.price_above_ma10:
            structure_score += 2.0
        if snapshot.related_board_score > 0:
            structure_score += _clamp(snapshot.related_board_score / 100 * 2, 0, 2)
        # 季报基本面加分(仅当拉到真实财务数据时生效，否则不影响纯实时快照评分)
        fundamental_score = 0.0
        if snapshot.fundamental_ready:
            if snapshot.net_profit_yoy >= 30:
                fundamental_score += 3.0
            elif snapshot.net_profit_yoy >= 10:
                fundamental_score += 2.0
            elif snapshot.net_profit_yoy >= 0:
                fundamental_score += 1.0
            elif snapshot.net_profit_yoy <= -20:
                fundamental_score -= 2.0
            if snapshot.roe >= 15:
                fundamental_score += 1.0
        return min(15, cap_score + valuation_score + structure_score + fundamental_score)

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
        if snapshot.history_ready and snapshot.recent_10d_change < -5:
            penalty += _clamp(abs(snapshot.recent_10d_change) / 10 * 3, 0, 3)
        if snapshot.history_ready and not snapshot.price_above_ma5 and not snapshot.price_above_ma10:
            penalty += 2.0
        if snapshot.capital_continuity_score <= 30:
            penalty += 2.5
        if market.risk_off:
            penalty += 1.5
        return min(15, penalty)

    def _classify(self, total_score: float) -> str:
        if total_score >= 78:
            return "优先跟踪"
        if total_score >= 60:
            return "重点观察"
        if total_score >= 42:
            return "候补观察"
        return "暂不追高"

    def _build_tags(self, snapshot: StockSnapshot, market: MarketContext) -> List[str]:
        tags: List[str] = []
        if snapshot.main_net_inflow_amount > 0:
            tags.append("主力净流入")
        elif snapshot.main_net_inflow_amount < 0:
            tags.append("主力流出")
        else:
            tags.append("资金待确认")
        if snapshot.capital_continuity_label and snapshot.capital_continuity_label != "待确认":
            tags.append(snapshot.capital_continuity_label)
        if snapshot.fundamental_ready and snapshot.fundamental_label not in {"待确认", ""}:
            tags.append(snapshot.fundamental_label)
        for signal in (snapshot.tech_signals or [])[:2]:
            tags.append(signal)
        if snapshot.pct_change >= 5:
            tags.append("日内走强")
        elif snapshot.pct_change > 0:
            tags.append("相对偏强")
        if snapshot.recent_5d_change >= 6:
            tags.append("5日趋势抬升")
        elif snapshot.recent_10d_change <= -5:
            tags.append("10日趋势承压")
        if snapshot.close_to_high:
            tags.append("收在高位附近")
        if snapshot.turnover_rate >= 5:
            tags.append("换手活跃")
        if snapshot.breakout_10d_high:
            tags.append("突破10日高点")
        elif snapshot.breakout_5d_high:
            tags.append("突破5日高点")
        if snapshot.intraday_drawdown_ratio >= 0.03:
            tags.append("冲高回落")
        if snapshot.amplitude >= 8:
            tags.append("波动较大")
        if snapshot.related_board_names:
            tags.append(f"联动{snapshot.related_board_names[0]}")
        if market.risk_off:
            tags.append("市场偏弱")
        return list(dict.fromkeys(tags))[:6]

    def _build_summary(self, snapshot: StockSnapshot, total_score: float, tags: List[str]) -> str:
        if total_score >= 78:
            head = f"{snapshot.name} 具备“实时强度 + 多日背景”共振特征。"
        elif total_score >= 60:
            head = f"{snapshot.name} 已进入重点观察区，但还需要继续看强度延续。"
        elif total_score >= 42:
            head = f"{snapshot.name} 有一定异动，适合放入候补观察。"
        else:
            head = f"{snapshot.name} 当前更偏情绪波动，确定性还不够。"
        if snapshot.history_ready:
            history = (
                f"近5日 {snapshot.recent_5d_change:.2f}%，近10日 {snapshot.recent_10d_change:.2f}%，"
                f"资金连续性 {snapshot.capital_continuity_label}。"
            )
        else:
            history = "多日历史背景暂不完整，本次结论更偏实时快照。"
        detail = "、".join(tags[:3]) if tags else "暂无明显亮点"
        board_note = f" 相关板块：{'、'.join(snapshot.related_board_names[:2])}。" if snapshot.related_board_names else ""
        return f"{head}{history} 当前特征：{detail}。{board_note}".strip()
