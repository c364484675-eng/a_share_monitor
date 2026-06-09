from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .data_source import DataSourceError, LiveSnapshotService, TencentFinanceDataSource
from .models import BoardSnapshot, MarketContext, ScoreResult, StockScoreResult, StockSnapshot
from .sample_data import demo_board_snapshots, demo_market_context, demo_stock_snapshots
from .scoring import BoardScoringEngine, StockScoringEngine


@dataclass(slots=True)
class AlertRecord:
    created_at: str
    board_name: str
    category: str
    score: float
    level: str
    tags: list[str]
    summary: str


class DashboardService:
    def __init__(self, engine: BoardScoringEngine | None = None, alert_limit: int = 50) -> None:
        self.engine = engine or BoardScoringEngine()
        self.stock_engine = StockScoringEngine()
        self.alert_limit = alert_limit
        self.alert_history: list[AlertRecord] = []
        self._alert_fingerprints: set[str] = set()

    def get_dashboard_data(
        self,
        sector_type: str = "industry",
        top_n: int = 8,
        fallback_sample: bool = True,
    ) -> dict[str, Any]:
        snapshots, market, source_label = self.fetch_snapshots(
            sector_type=sector_type,
            top_n=top_n,
            fallback_sample=fallback_sample,
        )
        generated_at = datetime.now().isoformat(timespec="seconds")
        boards: list[dict[str, Any]] = []
        new_alerts: list[dict[str, Any]] = []

        for snapshot in snapshots:
            result = self.engine.score(snapshot, market)
            board_payload = self._build_board_payload(snapshot, result)
            boards.append(board_payload)
            alert = self._record_alert(snapshot, result, generated_at)
            if alert:
                new_alerts.append(asdict(alert))

        boards.sort(key=lambda item: item["score"]["total_score"], reverse=True)
        strong_count = sum(1 for board in boards if board["score"]["total_score"] >= 80)
        focus_count = sum(1 for board in boards if board["score"]["total_score"] >= 60)

        return {
            "generated_at": generated_at,
            "source": source_label,
            "sector_type": sector_type,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
            "stats": {
                "board_count": len(boards),
                "strong_count": strong_count,
                "focus_count": focus_count,
                "latest_alerts": len(self.alert_history[:5]),
            },
            "boards": boards,
            "alerts": [asdict(alert) for alert in self.alert_history[:12]],
            "new_alerts": new_alerts,
        }

    def get_single_board_data(
        self,
        board_name: str,
        sector_type: str | None = None,
        fallback_sample: bool = True,
    ) -> dict[str, Any]:
        snapshot, market, source_label, resolved_sector_type = self.fetch_named_snapshot(
            board_name=board_name,
            sector_type=sector_type,
            fallback_sample=fallback_sample,
        )
        generated_at = datetime.now().isoformat(timespec="seconds")
        result = self.engine.score(snapshot, market)
        board_payload = self._build_board_payload(snapshot, result)
        return {
            "generated_at": generated_at,
            "source": source_label,
            "sector_type": resolved_sector_type,
            "board": board_payload,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
        }

    def get_stock_data(self, query: str, fallback_sample: bool = True) -> dict[str, Any]:
        snapshot, market, source_label = self.fetch_stock_snapshot(query=query, fallback_sample=fallback_sample)
        generated_at = datetime.now().isoformat(timespec="seconds")
        result = self.stock_engine.score(snapshot, market)
        return {
            "generated_at": generated_at,
            "source": source_label,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
            "stock": self._build_stock_payload(snapshot, result),
        }

    def fetch_snapshots(
        self,
        sector_type: str,
        top_n: int,
        fallback_sample: bool,
    ) -> tuple[list[BoardSnapshot], MarketContext, str]:
        live_sector_type = "行业板块" if sector_type == "industry" else "概念板块"
        try:
            service = LiveSnapshotService(TencentFinanceDataSource())
            snapshots, market = service.fetch_top_board_snapshots(
                sector_type=live_sector_type,
                top_n=max(1, min(top_n, 20)),
            )
            return snapshots, market, "Tencent Finance live data"
        except DataSourceError as exc:
            if not fallback_sample:
                raise
            fallback = demo_board_snapshots()[: max(1, min(top_n, len(demo_board_snapshots())))]
            category = "concept" if sector_type == "concept" else "industry"
            snapshots = [item for item in fallback if item.category == category] or fallback
            return snapshots, demo_market_context(), f"sample fallback ({exc})"

    def fetch_named_snapshot(
        self,
        board_name: str,
        sector_type: str | None,
        fallback_sample: bool,
    ) -> tuple[BoardSnapshot, MarketContext, str, str]:
        normalized_sector = sector_type if sector_type in {"industry", "concept"} else None
        live_service = LiveSnapshotService(TencentFinanceDataSource())
        live_queries = [normalized_sector] if normalized_sector else []
        for candidate in ("industry", "concept"):
            if candidate not in live_queries:
                live_queries.append(candidate)

        for candidate in live_queries:
            live_sector_type = "行业板块" if candidate == "industry" else "概念板块"
            try:
                snapshot, market = live_service.fetch_named_board_snapshot(
                    board_name=board_name,
                    sector_type=live_sector_type,
                )
                return snapshot, market, "Tencent Finance live data", candidate
            except DataSourceError:
                continue

        if not fallback_sample:
            raise DataSourceError(f"Board not found: {board_name}")

        normalized_name = "".join(str(board_name).strip().lower().split())
        fallback_queries = [normalized_sector] if normalized_sector else []
        for candidate in ("industry", "concept"):
            if candidate not in fallback_queries:
                fallback_queries.append(candidate)

        for candidate in fallback_queries:
            snapshots = [item for item in demo_board_snapshots() if item.category == candidate]
            exact_match = next(
                (item for item in snapshots if "".join(item.name.strip().lower().split()) == normalized_name),
                None,
            )
            if exact_match is not None:
                return exact_match, demo_market_context(), "sample fallback", candidate
            fuzzy_match = next(
                (item for item in snapshots if normalized_name and normalized_name in "".join(item.name.strip().lower().split())),
                None,
            )
            if fuzzy_match is not None:
                return fuzzy_match, demo_market_context(), "sample fallback", candidate

        raise DataSourceError(f"Board not found: {board_name}")

    def fetch_stock_snapshot(
        self,
        query: str,
        fallback_sample: bool,
    ) -> tuple[StockSnapshot, MarketContext, str]:
        try:
            source = TencentFinanceDataSource()
            snapshot = source.fetch_stock_snapshot(query)
            market = source.fetch_market_context()
            return snapshot, market, "Tencent Finance live data"
        except DataSourceError as exc:
            if not fallback_sample:
                raise
            normalized = "".join(str(query).strip().lower().split())
            exact = next(
                (
                    item
                    for item in demo_stock_snapshots()
                    if normalized in {item.symbol.lower(), item.symbol.lower().replace("sh", "").replace("sz", ""), item.name.lower()}
                ),
                None,
            )
            if exact is not None:
                return exact, demo_market_context(), f"sample fallback ({exc})"
            fuzzy = next((item for item in demo_stock_snapshots() if normalized and normalized in item.name.lower()), None)
            if fuzzy is not None:
                return fuzzy, demo_market_context(), f"sample fallback ({exc})"
            raise

    def _build_board_payload(self, snapshot: BoardSnapshot, result: ScoreResult) -> dict[str, Any]:
        recommended_leaders = self._select_recommended_leaders(snapshot)
        return {
            "name": snapshot.name,
            "category": snapshot.category,
            "metrics": {
                "net_inflow_amount": snapshot.net_inflow_amount,
                "net_inflow_ratio": snapshot.net_inflow_ratio,
                "turnover_amount": snapshot.turnover_amount,
                "board_change_pct": snapshot.board_change_pct,
                "advance_ratio": round(snapshot.advance_ratio, 4),
                "advancing_count": snapshot.advancing_count,
                "declining_count": snapshot.declining_count,
                "strong_up_count": snapshot.strong_up_count,
                "limit_up_count": snapshot.limit_up_count,
                "current_rank": snapshot.current_rank,
                "previous_rank": snapshot.previous_rank,
                "metrics_are_proxies": snapshot.metrics_are_proxies,
                "data_source": snapshot.data_source,
            },
            "leaders": [asdict(leader) for leader in recommended_leaders],
            "score": {
                "total_score": result.total_score,
                "opportunity_level": result.opportunity_level,
                "breakdown": asdict(result.breakdown),
                "tags": result.tags,
                "summary": result.summary,
            },
        }

    def _select_recommended_leaders(self, snapshot: BoardSnapshot) -> list[Any]:
        leaders = list(snapshot.leading_stocks)
        worthy = [
            leader
            for leader in leaders
            if leader.is_limit_up
            or leader.is_near_limit_up
            or leader.pct_change >= 4
            or leader.turnover_amount >= 5_0000_0000
        ]
        if worthy:
            return worthy[:3]
        return leaders[:1]

    def _build_market_summary(self, market: MarketContext) -> str:
        brief = self._build_market_brief(market)
        return f"上证当前环境：{brief['trend']} {brief['sentiment']} {brief['action']}"

    def _build_market_brief(self, market: MarketContext) -> dict[str, str]:
        if market.index_pct_change >= 0.8:
            trend = "指数偏强，权重和题材都更容易共振。"
        elif market.index_pct_change >= 0:
            trend = "指数偏稳，适合做主线内部的强弱筛选。"
        else:
            trend = "指数承压，追高要更谨慎。"

        if market.risk_off:
            sentiment = "情绪温度偏冷，先看防守和辨识度。"
        elif market.advancing_ratio >= 0.58 and market.index_pct_change > 0:
            sentiment = "情绪温度偏暖，赚钱效应相对集中。"
        elif market.index_pct_change >= 0:
            sentiment = "情绪温度中性，强弱分化会更明显。"
        else:
            sentiment = "情绪温度转弱，盘中波动可能放大。"

        if market.risk_off:
            action = "操作上更适合控仓观察，优先看低位承接和抗跌方向。"
        elif market.advancing_ratio >= 0.6 and market.index_pct_change > 0:
            action = "操作上可以优先跟踪强势主线，快进快出并盯住分歧转一致。"
        elif market.index_pct_change >= 0:
            action = "操作上以精选个股和板块核心为主，不建议无差别追涨。"
        else:
            action = "操作上先控制节奏，等指数企稳后再提高进攻强度。"

        return {
            "trend": trend,
            "sentiment": f"{sentiment} 上涨占比约 {market.advancing_ratio * 100:.1f}%。",
            "action": action,
        }

    def _build_stock_payload(self, snapshot: StockSnapshot, result: StockScoreResult) -> dict[str, Any]:
        return {
            "name": snapshot.name,
            "symbol": snapshot.symbol,
            "metrics": {
                "price": snapshot.price,
                "change": snapshot.change,
                "pct_change": snapshot.pct_change,
                "open_price": snapshot.open_price,
                "prev_close": snapshot.prev_close,
                "high_price": snapshot.high_price,
                "low_price": snapshot.low_price,
                "volume": snapshot.volume,
                "amount": snapshot.amount,
                "turnover_rate": snapshot.turnover_rate,
                "amplitude": snapshot.amplitude,
                "pe_ratio": snapshot.pe_ratio,
                "pb_ratio": snapshot.pb_ratio,
                "float_market_cap": snapshot.float_market_cap,
                "total_market_cap": snapshot.total_market_cap,
                "main_net_inflow_amount": snapshot.main_net_inflow_amount,
                "main_net_inflow_ratio": snapshot.main_net_inflow_ratio,
                "data_source": snapshot.data_source,
            },
            "score": {
                "total_score": result.total_score,
                "opportunity_level": result.opportunity_level,
                "breakdown": asdict(result.breakdown),
                "tags": result.tags,
                "summary": result.summary,
            },
        }

    def _record_alert(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        generated_at: str,
    ) -> AlertRecord | None:
        if result.total_score < 60:
            return None
        primary_tags = ",".join(result.tags[:2]) if result.tags else "none"
        fingerprint = f"{snapshot.category}:{snapshot.name}:{result.opportunity_level}:{primary_tags}"
        if fingerprint in self._alert_fingerprints:
            return None

        alert = AlertRecord(
            created_at=generated_at,
            board_name=snapshot.name,
            category=snapshot.category,
            score=result.total_score,
            level=result.opportunity_level,
            tags=result.tags[:4],
            summary=result.summary,
        )
        self._alert_fingerprints.add(fingerprint)
        self.alert_history.insert(0, alert)
        del self.alert_history[self.alert_limit :]
        return alert


def build_dashboard_html(default_sector_type: str = "industry", default_top_n: int = 8) -> str:
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>A股板块监控台</title>
  <style>
    :root {{
      --line: rgba(123, 182, 188, 0.18);
      --text: #edf6f3;
      --muted: #9fb9b8;
      --accent: #66d9c1;
      --accent-2: #ffb266;
      --danger: #ff7878;
      --good: #7ee081;
      --shadow: 0 24px 80px rgba(0, 0, 0, 0.28);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Segoe UI Variable Text", "Microsoft YaHei UI", "PingFang SC", sans-serif;
      color: var(--text);
      background:
        radial-gradient(circle at top left, rgba(36, 92, 108, 0.45), transparent 28%),
        radial-gradient(circle at top right, rgba(255, 178, 102, 0.18), transparent 24%),
        linear-gradient(160deg, #071018 0%, #0c1e2b 48%, #102838 100%);
      min-height: 100vh;
    }}
    .shell {{
      width: min(1460px, calc(100% - 32px));
      margin: 24px auto 40px;
    }}
    .hero, .panel {{
      border: 1px solid var(--line);
      border-radius: 24px;
      background: linear-gradient(135deg, rgba(10, 32, 46, 0.92), rgba(9, 23, 34, 0.76));
      box-shadow: var(--shadow);
      backdrop-filter: blur(10px);
    }}
    .hero {{
      padding: 28px;
      display: grid;
      gap: 18px;
    }}
    .hero-top {{
      display: flex;
      justify-content: space-between;
      gap: 20px;
      align-items: flex-start;
      flex-wrap: wrap;
    }}
    .title {{
      font-size: clamp(28px, 4vw, 42px);
      font-weight: 750;
      letter-spacing: 0.03em;
      margin: 0;
    }}
    .subtitle {{
      margin: 10px 0 0;
      color: var(--muted);
      max-width: 920px;
      line-height: 1.7;
    }}
    .source-pill {{
      padding: 10px 14px;
      border-radius: 999px;
      border: 1px solid rgba(102, 217, 193, 0.22);
      color: var(--accent);
      background: rgba(102, 217, 193, 0.08);
      font-size: 13px;
      white-space: nowrap;
    }}
    .controls, .watch-controls, .stock-controls {{
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      align-items: end;
    }}
    .control {{
      display: grid;
      gap: 6px;
      min-width: 150px;
    }}
    .control.grow {{
      min-width: 260px;
      flex: 1 1 320px;
    }}
    .control label {{
      color: var(--muted);
      font-size: 13px;
    }}
    .control select, .control input {{
      appearance: none;
      border: 1px solid var(--line);
      border-radius: 12px;
      background: rgba(4, 16, 24, 0.64);
      color: var(--text);
      padding: 12px 14px;
      font-size: 14px;
    }}
    .button {{
      border: 0;
      border-radius: 12px;
      background: linear-gradient(135deg, #66d9c1, #2db2c9);
      color: #06212d;
      padding: 12px 18px;
      font-size: 14px;
      font-weight: 700;
      cursor: pointer;
    }}
    .button.secondary {{
      background: linear-gradient(135deg, #ffd166, #ffb266);
    }}
    .feedback {{
      min-height: 20px;
      color: var(--muted);
      font-size: 13px;
    }}
    .feedback.error {{
      color: var(--danger);
    }}
    .stats {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
      gap: 14px;
    }}
    .market-strip {{
      border: 1px solid var(--line);
      border-radius: 18px;
      background: rgba(255, 255, 255, 0.03);
      padding: 14px 16px;
      display: grid;
      gap: 6px;
    }}
    .market-title {{
      color: var(--muted);
      font-size: 12px;
      letter-spacing: 0.08em;
    }}
    .market-main {{
      display: flex;
      gap: 14px;
      align-items: baseline;
      flex-wrap: wrap;
    }}
    .market-points {{
      font-size: 28px;
      font-weight: 720;
    }}
    .market-summary {{
      color: var(--text);
      line-height: 1.6;
      font-size: 14px;
    }}
    .market-brief {{
      display: grid;
      gap: 10px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .market-brief-item {{
      border: 1px solid rgba(123, 182, 188, 0.14);
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.03);
      padding: 10px 12px;
    }}
    .market-brief-label {{
      color: var(--muted);
      font-size: 12px;
      margin-bottom: 6px;
    }}
    .market-brief-text {{
      line-height: 1.6;
      font-size: 13px;
    }}
    .stat-card {{
      border: 1px solid var(--line);
      border-radius: 20px;
      background: rgba(255, 255, 255, 0.03);
      padding: 18px 20px;
    }}
    .stat-label {{
      color: var(--muted);
      font-size: 13px;
    }}
    .stat-value {{
      margin-top: 8px;
      font-size: 28px;
      font-weight: 720;
    }}
    .sections {{
      margin-top: 18px;
      display: grid;
      gap: 18px;
    }}
    .panel {{
      padding: 18px;
    }}
    .panel-head {{
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: center;
      margin-bottom: 14px;
      flex-wrap: wrap;
    }}
    .panel h2 {{
      margin: 0;
      font-size: 18px;
      letter-spacing: 0.02em;
    }}
    .panel-tip {{
      color: var(--muted);
      font-size: 13px;
    }}
    .legend-grid {{
      display: grid;
      gap: 8px;
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }}
    .legend-item {{
      border: 1px solid rgba(123, 182, 188, 0.14);
      border-radius: 16px;
      background: rgba(255, 255, 255, 0.03);
      padding: 9px 11px;
      font-size: 12px;
    }}
    .legend-item strong {{
      display: inline-block;
      margin-bottom: 3px;
      font-size: 12px;
    }}
    .analysis-row {{
      display: grid;
      gap: 18px;
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }}
    .board-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .board-card, .stock-card {{
      padding: 18px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: linear-gradient(135deg, rgba(14, 36, 48, 0.96), rgba(11, 27, 37, 0.82));
      min-width: 0;
    }}
    .board-head {{
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: flex-start;
    }}
    .board-name-row {{
      display: flex;
      gap: 10px;
      align-items: center;
      flex-wrap: wrap;
    }}
    .board-name {{
      font-size: 22px;
      font-weight: 730;
      margin: 0;
    }}
    .star-btn {{
      border: 1px solid rgba(102, 217, 193, 0.18);
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      border-radius: 999px;
      padding: 6px 10px;
      font-size: 12px;
      cursor: pointer;
    }}
    .star-btn.active {{
      color: #06212d;
      background: linear-gradient(135deg, #ffd166, #ffb266);
      border-color: transparent;
    }}
    .level-badge {{
      padding: 8px 12px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      white-space: nowrap;
    }}
    .level-main {{ background: rgba(126, 224, 129, 0.16); color: var(--good); }}
    .level-focus {{ background: rgba(255, 178, 102, 0.16); color: var(--accent-2); }}
    .level-watch {{ background: rgba(102, 217, 193, 0.14); color: var(--accent); }}
    .level-noise {{ background: rgba(255, 120, 120, 0.12); color: var(--danger); }}
    .score-row {{
      margin-top: 14px;
      display: grid;
      grid-template-columns: 130px 1fr;
      gap: 14px;
      align-items: center;
    }}
    .score-big {{
      font-size: 42px;
      font-weight: 760;
      line-height: 1;
    }}
    .score-meta {{
      color: var(--muted);
      font-size: 13px;
      line-height: 1.6;
    }}
    .metrics {{
      margin-top: 14px;
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 10px;
    }}
    .metric {{
      padding: 12px;
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.03);
      min-width: 0;
    }}
    .metric-label {{
      color: var(--muted);
      font-size: 12px;
    }}
    .metric-value {{
      margin-top: 6px;
      font-size: 18px;
      font-weight: 700;
    }}
    .up {{ color: #ff6b6b; }}
    .down {{ color: #6fdc8c; }}
    .flat {{ color: var(--text); }}
    .tags {{
      margin-top: 14px;
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }}
    .tag {{
      padding: 6px 10px;
      border-radius: 999px;
      border: 1px solid rgba(102, 217, 193, 0.18);
      background: rgba(102, 217, 193, 0.08);
      color: var(--accent);
      font-size: 12px;
    }}
    .summary {{
      margin-top: 14px;
      padding: 14px;
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.04);
      color: #dfeceb;
      line-height: 1.6;
    }}
    .leaders {{
      margin-top: 14px;
      display: grid;
      gap: 8px;
    }}
    .leaders-title {{
      color: var(--muted);
      font-size: 12px;
      letter-spacing: 0.08em;
    }}
    .leader {{
      display: flex;
      justify-content: space-between;
      gap: 10px;
      padding: 10px 12px;
      border-radius: 12px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      font-size: 13px;
    }}
    .leader strong {{ color: var(--text); font-size: 14px; }}
    .stock-result {{
      display: grid;
      gap: 14px;
    }}
    .alert-list {{
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .alert-item {{
      padding: 14px;
      border-radius: 16px;
      border: 1px solid rgba(255, 178, 102, 0.16);
      background: linear-gradient(135deg, rgba(42, 28, 15, 0.44), rgba(23, 19, 17, 0.55));
    }}
    .alert-time {{
      color: var(--muted);
      font-size: 12px;
    }}
    .alert-title {{
      margin: 8px 0 6px;
      font-size: 16px;
      font-weight: 720;
    }}
    .muted {{
      color: var(--muted);
      line-height: 1.6;
    }}
    @media (max-width: 1180px) {{
      .board-grid, .alert-list, .legend-grid, .analysis-row, .market-brief {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
    }}
    @media (max-width: 760px) {{
      .board-grid, .alert-list, .legend-grid, .analysis-row, .market-brief {{ grid-template-columns: 1fr; }}
      .score-row {{ grid-template-columns: 1fr; }}
      .metrics {{ grid-template-columns: 1fr 1fr; }}
      .control.grow {{ min-width: 100%; }}
    }}
  </style>
</head>
<body>
  <div class="shell">
    <section class="hero">
      <div class="hero-top">
        <div>
          <h1 class="title">A股板块监控台</h1>
          <p class="subtitle">现在支持两类主动分析：一是手动输入板块名做自选板块分析，二是输入股票代码或名称做个股分析。板块里的推荐个股不再固定显示 3 只，而是只展示当前更值得关注的标的，尽量减少误差。</p>
        </div>
        <div class="source-pill" id="source-pill">数据加载中</div>
      </div>
      <div class="controls">
        <div class="control">
          <label for="sector-type">监控范围</label>
          <select id="sector-type">
            <option value="industry">行业板块</option>
            <option value="concept">概念板块</option>
          </select>
        </div>
        <div class="control">
          <label for="top-n">榜单数量</label>
          <input id="top-n" type="number" min="1" max="20" value="{default_top_n}">
        </div>
        <button class="button" id="refresh-btn" type="button">立即刷新</button>
      </div>
      <div class="market-strip">
        <div class="market-title">上证指数与市场分析</div>
        <div class="market-main">
          <div class="market-points" id="sh-index-points">--</div>
          <div class="metric-value flat" id="sh-index-change">--</div>
        </div>
        <div class="market-summary" id="market-summary">市场分析加载中</div>
        <div class="market-brief">
          <div class="market-brief-item">
            <div class="market-brief-label">指数强弱</div>
            <div class="market-brief-text" id="market-trend">加载中</div>
          </div>
          <div class="market-brief-item">
            <div class="market-brief-label">情绪温度</div>
            <div class="market-brief-text" id="market-sentiment">加载中</div>
          </div>
          <div class="market-brief-item">
            <div class="market-brief-label">操作建议</div>
            <div class="market-brief-text" id="market-action">加载中</div>
          </div>
        </div>
      </div>
      <div class="stats" id="stats"></div>
    </section>

    <div class="sections">
      <section class="panel">
        <div class="panel-head">
          <h2>标签说明</h2>
          <div class="panel-tip">“噪音偏多”表示当前更像波动噪音，不是高确定性的主攻方向</div>
        </div>
        <div class="legend-grid">
          <article class="legend-item"><strong class="up">主线候选</strong><div class="muted">资金和扩散都强。</div></article>
          <article class="legend-item"><strong style="color: var(--accent-2);">重点跟踪</strong><div class="muted">有强度，等确认。</div></article>
          <article class="legend-item"><strong style="color: var(--accent);">观察名单</strong><div class="muted">有异动，先观察。</div></article>
          <article class="legend-item"><strong class="down">噪音偏多</strong><div class="muted">波动多，确定性低。</div></article>
        </div>
      </section>

      <div class="analysis-row">
        <section class="panel">
          <div class="panel-head">
            <h2>个股分析</h2>
            <div class="panel-tip">支持输入股票代码或股票名称，例如 002371、北方华创、寒武纪</div>
          </div>
          <div class="stock-controls">
            <div class="control grow">
              <label for="stock-input">输入股票</label>
              <input id="stock-input" type="text" placeholder="例如：002371、北方华创、寒武纪">
            </div>
            <button class="button secondary" id="analyze-stock-btn" type="button">分析个股</button>
          </div>
          <div class="feedback" id="stock-feedback"></div>
          <div class="stock-result" id="stock-result">
            <div class="muted">输入股票代码或名称后，这里会显示个股分析结果。</div>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head">
            <h2>自选板块</h2>
            <div class="panel-tip">支持手动输入板块名，拉取后会和榜单板块一样做完整分析</div>
          </div>
          <div class="watch-controls">
            <div class="control grow">
              <label for="watch-input">输入板块名</label>
              <input id="watch-input" type="text" placeholder="例如：半导体、机器人、创新药">
            </div>
            <button class="button secondary" id="add-watch-btn" type="button">拉取并加入自选</button>
          </div>
          <div class="feedback" id="watch-feedback"></div>
          <div class="board-grid" id="watch-grid"></div>
        </section>
      </div>

      <section class="panel">
        <div class="panel-head">
          <h2>板块机会榜</h2>
          <div class="panel-tip">桌面端每排展示 3 个板块</div>
        </div>
        <div class="board-grid" id="board-grid"></div>
      </section>

      <section class="panel">
        <div class="panel-head">
          <h2>监控告警</h2>
          <div class="panel-tip">评分高于 60 分的板块会进入告警记录</div>
        </div>
        <div class="alert-list" id="alert-list"></div>
      </section>
    </div>
  </div>
  <script>
    const state = {{
      sectorType: "{default_sector_type}",
      topN: {default_top_n},
      watchlist: [],
      watchBoards: [],
      stockResult: null,
    }};

    const storageKey = "a_share_monitor_watchlist";
    const elements = {{
      sourcePill: document.getElementById("source-pill"),
      shIndexPoints: document.getElementById("sh-index-points"),
      shIndexChange: document.getElementById("sh-index-change"),
      marketSummary: document.getElementById("market-summary"),
      marketTrend: document.getElementById("market-trend"),
      marketSentiment: document.getElementById("market-sentiment"),
      marketAction: document.getElementById("market-action"),
      stats: document.getElementById("stats"),
      boardGrid: document.getElementById("board-grid"),
      watchGrid: document.getElementById("watch-grid"),
      alertList: document.getElementById("alert-list"),
      sectorType: document.getElementById("sector-type"),
      topN: document.getElementById("top-n"),
      refreshBtn: document.getElementById("refresh-btn"),
      watchInput: document.getElementById("watch-input"),
      addWatchBtn: document.getElementById("add-watch-btn"),
      watchFeedback: document.getElementById("watch-feedback"),
      stockInput: document.getElementById("stock-input"),
      analyzeStockBtn: document.getElementById("analyze-stock-btn"),
      stockFeedback: document.getElementById("stock-feedback"),
      stockResult: document.getElementById("stock-result"),
    }};

    elements.sectorType.value = state.sectorType;
    elements.topN.value = state.topN;

    function normalizeName(name) {{
      return String(name || "").trim().replace(/\\s+/g, "").toLowerCase();
    }}

    function normalizeWatchItem(item) {{
      const name = String(item?.name || "").trim();
      const sectorType = item?.sectorType === "concept" ? "concept" : "industry";
      return name ? {{ name, sectorType }} : null;
    }}

    function watchKey(item) {{
      return `${{item.sectorType}}:${{normalizeName(item.name)}}`;
    }}

    function loadWatchlist() {{
      try {{
        const raw = localStorage.getItem(storageKey);
        const parsed = raw ? JSON.parse(raw) : [];
        state.watchlist = (Array.isArray(parsed) ? parsed : [])
          .map((item) => typeof item === "string" ? {{ name: item, sectorType: state.sectorType }} : item)
          .map(normalizeWatchItem)
          .filter(Boolean);
      }} catch {{
        state.watchlist = [];
      }}
    }}

    function saveWatchlist() {{
      localStorage.setItem(storageKey, JSON.stringify(state.watchlist));
    }}

    function isWatched(name, sectorType) {{
      const target = normalizeWatchItem({{ name, sectorType }});
      if (!target) return false;
      return state.watchlist.some((item) => watchKey(item) === watchKey(target));
    }}

    function toggleWatch(name, sectorType) {{
      const target = normalizeWatchItem({{ name, sectorType }});
      if (!target) return;
      if (isWatched(target.name, target.sectorType)) {{
        state.watchlist = state.watchlist.filter((item) => watchKey(item) !== watchKey(target));
      }} else {{
        state.watchlist = [...state.watchlist, target];
      }}
      saveWatchlist();
      refresh();
    }}

    async function fetchSingleBoard(item) {{
      const response = await fetch(`/api/board?name=${{encodeURIComponent(item.name)}}&sector_type=${{encodeURIComponent(item.sectorType)}}`);
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "拉取板块失败");
      }}
      return payload;
    }}

    async function fetchStock(query) {{
      const response = await fetch(`/api/stock?query=${{encodeURIComponent(query)}}`);
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "个股分析失败");
      }}
      return payload;
    }}

    async function addCustomWatch() {{
      const boardName = elements.watchInput.value.trim();
      if (!boardName) {{
        elements.watchFeedback.textContent = "请输入板块名称。";
        elements.watchFeedback.className = "feedback error";
        return;
      }}
      try {{
        const payload = await fetchSingleBoard({{ name: boardName, sectorType: state.sectorType }});
        const resolved = normalizeWatchItem({{
          name: payload.board?.name || boardName,
          sectorType: payload.sector_type || state.sectorType,
        }});
        if (!resolved) {{
          throw new Error("未识别到有效板块名称");
        }}
        if (!isWatched(resolved.name, resolved.sectorType)) {{
          state.watchlist = [...state.watchlist, resolved];
          saveWatchlist();
        }}
        elements.watchInput.value = "";
        elements.watchFeedback.textContent = `已加入自选：${{resolved.name}}`;
        elements.watchFeedback.className = "feedback";
        await refresh();
      }} catch (error) {{
        elements.watchFeedback.textContent = error.message || "板块拉取失败";
        elements.watchFeedback.className = "feedback error";
      }}
    }}

    async function analyzeStock() {{
      const query = elements.stockInput.value.trim();
      if (!query) {{
        elements.stockFeedback.textContent = "请输入股票代码或股票名称。";
        elements.stockFeedback.className = "feedback error";
        return;
      }}
      try {{
        const payload = await fetchStock(query);
        state.stockResult = payload.stock || null;
        elements.stockFeedback.textContent = `已完成个股分析：${{payload.stock?.name || query}}`;
        elements.stockFeedback.className = "feedback";
        renderStockResult();
      }} catch (error) {{
        elements.stockFeedback.textContent = error.message || "个股分析失败";
        elements.stockFeedback.className = "feedback error";
      }}
    }}

    async function refreshWatchBoards() {{
      if (!state.watchlist.length) {{
        state.watchBoards = [];
        return;
      }}
      const results = await Promise.all(
        state.watchlist.map(async (item) => {{
          try {{
            const payload = await fetchSingleBoard(item);
            return {{
              ok: true,
              item: normalizeWatchItem({{ name: payload.board?.name || item.name, sectorType: payload.sector_type || item.sectorType }}),
              board: payload.board,
            }};
          }} catch (error) {{
            return {{ ok: false, item, error: error.message || "拉取失败" }};
          }}
        }})
      );
      const nextWatchlist = [];
      const watchBoards = [];
      const failed = [];
      for (const result of results) {{
        if (result.ok && result.item && result.board) {{
          nextWatchlist.push(result.item);
          watchBoards.push(result.board);
        }} else if (result.item) {{
          failed.push(`${{result.item.name}}：${{result.error}}`);
          nextWatchlist.push(result.item);
        }}
      }}
      state.watchlist = nextWatchlist;
      state.watchBoards = watchBoards;
      saveWatchlist();
      elements.watchFeedback.textContent = failed.join("；");
      elements.watchFeedback.className = failed.length ? "feedback error" : "feedback";
    }}

    function formatMoney(value) {{
      const numeric = Number(value || 0);
      const absValue = Math.abs(numeric);
      if (absValue >= 100000000) return `${{(numeric / 100000000).toFixed(2)}}亿`;
      if (absValue >= 10000) return `${{(numeric / 10000).toFixed(2)}}万`;
      return `${{numeric.toFixed(0)}}`;
    }}

    function formatSignedMoney(value) {{
      const numeric = Number(value || 0);
      const prefix = numeric > 0 ? "+" : "";
      return `${{prefix}}${{formatMoney(numeric)}}`;
    }}

    function levelClass(level) {{
      if (level === "主线候选") return "level-main";
      if (level === "重点跟踪") return "level-focus";
      if (level === "观察名单") return "level-watch";
      return "level-noise";
    }}

    function stockLevelClass(level) {{
      if (level === "可关注") return "level-main";
      if (level === "重点观察") return "level-focus";
      if (level === "仅跟踪") return "level-watch";
      return "level-noise";
    }}

    function valueClass(value) {{
      const numeric = Number(value || 0);
      if (numeric > 0) return "up";
      if (numeric < 0) return "down";
      return "flat";
    }}

    function formatPct(value) {{
      const numeric = Number(value || 0);
      const prefix = numeric > 0 ? "+" : "";
      return `${{prefix}}${{numeric.toFixed(2)}}%`;
    }}

    function renderStats(data) {{
      const market = data.market || {{}};
      const stats = data.stats || {{}};
      const items = [
        ["监控板块", `${{stats.board_count ?? 0}}`],
        ["主线候选", `${{stats.strong_count ?? 0}}`],
        ["重点跟踪", `${{stats.focus_count ?? 0}}`],
        ["市场上涨占比", `${{((market.advancing_ratio ?? 0) * 100).toFixed(1)}}%`],
      ];
      elements.stats.innerHTML = items.map(([label, value]) => `
        <article class="stat-card">
          <div class="stat-label">${{label}}</div>
          <div class="stat-value">${{value}}</div>
        </article>
      `).join("");
    }}

    function renderMarketStrip(data) {{
      const market = data.market || {{}};
      const summary = data.market_summary || "市场分析加载中";
      const brief = data.market_brief || {{}};
      const shPoints = Number(market.sh_index_level || 0);
      const shChange = Number(market.index_pct_change || 0);
      elements.shIndexPoints.textContent = shPoints > 0 ? shPoints.toFixed(2) : "--";
      elements.shIndexChange.textContent = formatPct(shChange);
      elements.shIndexChange.className = `metric-value ${{valueClass(shChange)}}`;
      elements.marketSummary.textContent = summary;
      elements.marketTrend.textContent = brief.trend || "加载中";
      elements.marketSentiment.textContent = brief.sentiment || "加载中";
      elements.marketAction.textContent = brief.action || "加载中";
    }}

    function renderBoardCards(container, boards, emptyText) {{
      if (!boards.length) {{
        container.innerHTML = `<div class="muted">${{emptyText}}</div>`;
        return;
      }}
      container.innerHTML = boards.map((board) => {{
        const score = board.score;
        const metrics = board.metrics;
        const leaders = (board.leaders || []).slice(0, 3);
        const watched = isWatched(board.name, board.category);
        const flowLabel = metrics.metrics_are_proxies ? "热度代理" : "主力净流入";
        const flowClass = metrics.metrics_are_proxies ? valueClass(metrics.board_change_pct) : valueClass(metrics.net_inflow_amount);
        const flowValue = metrics.metrics_are_proxies ? formatPct(metrics.board_change_pct) : formatSignedMoney(metrics.net_inflow_amount);
        return `
          <article class="board-card">
            <div class="board-head">
              <div>
                <div class="board-name-row">
                  <p class="board-name">${{board.name}}</p>
                  <button class="star-btn ${{watched ? "active" : ""}}" type="button" data-watch="${{board.name}}" data-sector="${{board.category}}">
                    ${{watched ? "取消自选" : "加入自选"}}
                  </button>
                </div>
                <div class="score-meta">排名 ${{metrics.current_rank}} / 前值 ${{metrics.previous_rank}} | 数据源：${{metrics.data_source}}</div>
              </div>
              <span class="level-badge ${{levelClass(score.opportunity_level)}}">${{score.opportunity_level}}</span>
            </div>
            <div class="score-row">
              <div>
                <div class="score-big">${{score.total_score.toFixed(1)}}</div>
                <div class="score-meta">基金经理视角机会分</div>
              </div>
              <div class="metrics">
                <div class="metric"><div class="metric-label">${{flowLabel}}</div><div class="metric-value ${{flowClass}}">${{flowValue}}</div></div>
                <div class="metric"><div class="metric-label">板块涨跌</div><div class="metric-value ${{valueClass(metrics.board_change_pct)}}">${{formatPct(metrics.board_change_pct)}}</div></div>
                <div class="metric"><div class="metric-label">上涨家数</div><div class="metric-value">${{metrics.advancing_count}}</div></div>
                <div class="metric"><div class="metric-label">涨停数</div><div class="metric-value">${{metrics.limit_up_count}}</div></div>
              </div>
            </div>
            <div class="tags">${{(score.tags || []).map((tag) => `<span class="tag">${{tag}}</span>`).join("")}}</div>
            <div class="summary">${{score.summary}}</div>
            <div class="leaders">
              <div class="leaders-title">值得关注个股</div>
              ${{leaders.map((leader, index) => `
                <div class="leader">
                  <div><strong>${{index + 1}}. ${{leader.name}}</strong> (${{leader.symbol || "--"}})</div>
                  <div>涨幅 <span class="${{valueClass(leader.pct_change)}}">${{formatPct(leader.pct_change)}}</span> | 成交额 ${{formatMoney(leader.turnover_amount)}}</div>
                </div>
              `).join("") || `<div class="muted">当前暂无足够强的推荐个股</div>`}}
            </div>
          </article>
        `;
      }}).join("");
    }}

    function renderStockResult() {{
      const stock = state.stockResult;
      if (!stock) {{
        elements.stockResult.innerHTML = `<div class="muted">输入股票代码或名称后，这里会显示个股分析结果。</div>`;
        return;
      }}
      const metrics = stock.metrics || {{}};
      const score = stock.score || {{}};
      elements.stockResult.innerHTML = `
        <article class="stock-card">
          <div class="board-head">
            <div>
              <div class="board-name-row">
                <p class="board-name">${{stock.name}}</p>
                <span class="score-meta">${{stock.symbol || "--"}}</span>
              </div>
              <div class="score-meta">数据源：${{metrics.data_source || "--"}}</div>
            </div>
            <span class="level-badge ${{stockLevelClass(score.opportunity_level)}}">${{score.opportunity_level || "--"}}</span>
          </div>
          <div class="score-row">
            <div>
              <div class="score-big">${{(score.total_score || 0).toFixed(1)}}</div>
              <div class="score-meta">个股机会分</div>
            </div>
            <div class="metrics">
              <div class="metric"><div class="metric-label">最新价</div><div class="metric-value">${{Number(metrics.price || 0).toFixed(2)}}</div></div>
              <div class="metric"><div class="metric-label">涨跌幅</div><div class="metric-value ${{valueClass(metrics.pct_change)}}">${{formatPct(metrics.pct_change)}}</div></div>
              <div class="metric"><div class="metric-label">主力净流入</div><div class="metric-value ${{valueClass(metrics.main_net_inflow_amount)}}">${{formatSignedMoney(metrics.main_net_inflow_amount)}}</div></div>
              <div class="metric"><div class="metric-label">净流入占比</div><div class="metric-value ${{valueClass(metrics.main_net_inflow_ratio)}}">${{formatPct(metrics.main_net_inflow_ratio)}}</div></div>
              <div class="metric"><div class="metric-label">换手率</div><div class="metric-value">${{formatPct(metrics.turnover_rate)}}</div></div>
              <div class="metric"><div class="metric-label">振幅</div><div class="metric-value">${{formatPct(metrics.amplitude)}}</div></div>
              <div class="metric"><div class="metric-label">日内高点</div><div class="metric-value">${{Number(metrics.high_price || 0).toFixed(2)}}</div></div>
              <div class="metric"><div class="metric-label">日内低点</div><div class="metric-value">${{Number(metrics.low_price || 0).toFixed(2)}}</div></div>
            </div>
          </div>
          <div class="tags">${{(score.tags || []).map((tag) => `<span class="tag">${{tag}}</span>`).join("")}}</div>
          <div class="summary">${{score.summary || ""}}</div>
        </article>
      `;
    }}

    function attachWatchEvents() {{
      document.querySelectorAll("[data-watch]").forEach((button) => {{
        button.addEventListener("click", () => toggleWatch(button.getAttribute("data-watch"), button.getAttribute("data-sector")));
      }});
    }}

    function renderBoards(boards) {{
      const regularBoards = boards.filter((board) => !isWatched(board.name, board.category));
      renderBoardCards(elements.watchGrid, state.watchBoards, "还没有自选板块。你可以输入板块名，或在机会榜里点击“加入自选”。");
      renderBoardCards(elements.boardGrid, regularBoards, "当前没有可展示的板块数据。");
      attachWatchEvents();
    }}

    function renderAlerts(alerts) {{
      if (!alerts.length) {{
        elements.alertList.innerHTML = `<div class="muted">当前还没有高分告警。评分达到 60 分以上的板块会出现在这里。</div>`;
        return;
      }}
      elements.alertList.innerHTML = alerts.map((alert) => `
        <article class="alert-item">
          <div class="alert-time">${{alert.created_at}}</div>
          <div class="alert-title">${{alert.board_name}} | ${{alert.level}} | ${{alert.score.toFixed(1)}}分</div>
          <div class="muted">${{(alert.tags || []).join(" / ")}}</div>
          <p class="muted">${{alert.summary}}</p>
        </article>
      `).join("");
    }}

    async function refresh() {{
      state.sectorType = elements.sectorType.value;
      state.topN = Number(elements.topN.value || 8);
      const response = await fetch(`/api/dashboard?sector_type=${{encodeURIComponent(state.sectorType)}}&top=${{encodeURIComponent(state.topN)}}`);
      const data = await response.json();
      elements.sourcePill.textContent = `数据源：${{data.source}} | 更新时间：${{data.generated_at}}`;
      renderMarketStrip(data);
      renderStats(data);
      await refreshWatchBoards();
      renderBoards(data.boards || []);
      renderAlerts(data.alerts || []);
      renderStockResult();
    }}

    loadWatchlist();
    elements.refreshBtn.addEventListener("click", refresh);
    elements.sectorType.addEventListener("change", refresh);
    elements.topN.addEventListener("change", refresh);
    elements.addWatchBtn.addEventListener("click", addCustomWatch);
    elements.analyzeStockBtn.addEventListener("click", analyzeStock);
    elements.watchInput.addEventListener("keydown", (event) => {{
      if (event.key === "Enter") {{
        event.preventDefault();
        addCustomWatch();
      }}
    }});
    elements.stockInput.addEventListener("keydown", (event) => {{
      if (event.key === "Enter") {{
        event.preventDefault();
        analyzeStock();
      }}
    }});
    refresh();
    setInterval(refresh, 20000);
  </script>
</body>
</html>"""


class DashboardHTTPServer(ThreadingHTTPServer):
    def __init__(
        self,
        server_address: tuple[str, int],
        service: DashboardService,
        default_sector_type: str = "industry",
        default_top_n: int = 8,
    ) -> None:
        self.service = service
        self.default_sector_type = default_sector_type
        self.default_top_n = default_top_n
        super().__init__(server_address, DashboardRequestHandler)


class DashboardRequestHandler(BaseHTTPRequestHandler):
    server: DashboardHTTPServer

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path in ("", "/"):
            self._write_html(
                build_dashboard_html(
                    default_sector_type=self.server.default_sector_type,
                    default_top_n=self.server.default_top_n,
                )
            )
            return
        if parsed.path == "/api/dashboard":
            params = parse_qs(parsed.query)
            sector_type = params.get("sector_type", [self.server.default_sector_type])[0]
            top_n = self._safe_int(params.get("top", [str(self.server.default_top_n)])[0], self.server.default_top_n)
            try:
                payload = self.server.service.get_dashboard_data(
                    sector_type=sector_type,
                    top_n=top_n,
                    fallback_sample=True,
                )
            except DataSourceError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
                return
            self._write_json(payload)
            return
        if parsed.path == "/api/board":
            params = parse_qs(parsed.query)
            board_name = params.get("name", [""])[0]
            sector_type = params.get("sector_type", [self.server.default_sector_type])[0]
            try:
                payload = self.server.service.get_single_board_data(
                    board_name=board_name,
                    sector_type=sector_type,
                    fallback_sample=True,
                )
            except DataSourceError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
                return
            self._write_json(payload)
            return
        if parsed.path == "/api/stock":
            params = parse_qs(parsed.query)
            query = params.get("query", [""])[0]
            try:
                payload = self.server.service.get_stock_data(query=query, fallback_sample=True)
            except DataSourceError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
                return
            self._write_json(payload)
            return
        if parsed.path == "/api/alerts":
            self._write_json({"alerts": [asdict(item) for item in self.server.service.alert_history]})
            return
        self._write_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _write_html(self, html_text: str, status: HTTPStatus = HTTPStatus.OK) -> None:
        body = html_text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _write_json(self, payload: dict[str, Any], status: HTTPStatus = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _safe_int(self, raw_value: str, default: int) -> int:
        try:
            return int(raw_value)
        except (TypeError, ValueError):
            return default
