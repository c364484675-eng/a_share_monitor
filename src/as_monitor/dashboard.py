from __future__ import annotations

import hashlib
import json
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .ai import (
    OpenAICompatibleClient,
    build_board_manager_prompt,
    build_intraday_manager_prompt,
    build_policy_manager_prompt,
    build_review_manager_prompt,
    build_stock_manager_prompt,
)
from .data_source import (
    BaiduFinanceDataSource,
    DataSourceError,
    LiveSnapshotService,
    TencentFinanceDataSource,
)
from .futures_signal import build_futures_snapshot, match_board_futures
from .intraday_hotnews import IntradayHotNewsCollector
from .models import BoardSnapshot, MarketContext, ScoreResult, StockScoreResult, StockSnapshot
from .policy_signal import PolicySignalAnalyzer
from .post_close_fetch import PostCloseReviewCollector, build_sample_review_digest
from .review_sources import build_review_workflow, build_tdx_preview_payload, default_review_sources
from .sample_data import demo_board_snapshots, demo_market_context, demo_stock_snapshots
from .scoring import BoardScoringEngine, StockScoringEngine
from .strategy_brief import build_battle_zones, build_trade_pools, build_weekly_rhythm
from .tracking_store import TrackingJournalStore

LIVE_SOURCE_TIMEOUT = 3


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
    def __init__(
        self,
        engine: BoardScoringEngine | None = None,
        alert_limit: int = 50,
        ai_client: OpenAICompatibleClient | None = None,
        review_collector: PostCloseReviewCollector | None = None,
        intraday_collector: IntradayHotNewsCollector | None = None,
        journal_store: TrackingJournalStore | None = None,
    ) -> None:
        self.engine = engine or BoardScoringEngine()
        self.stock_engine = StockScoringEngine()
        self.policy_analyzer = PolicySignalAnalyzer()
        self.ai_client = ai_client or OpenAICompatibleClient()
        self.ai_enabled = self.ai_client.is_configured()
        self.review_collector = review_collector
        self.intraday_collector = intraday_collector
        self.journal_store = journal_store or TrackingJournalStore()
        self.alert_limit = alert_limit
        self.alert_history: list[AlertRecord] = []
        self._alert_fingerprints: set[str] = set()
        self._ai_cache: dict[str, dict[str, Any]] = {}
        self._session_samples: list[dict[str, Any]] = []
        self._last_session_record_ts = 0.0
        self._last_session_record_fingerprint = ""
        # Lazily-built, reused constituent source for related-board enrichment.
        # Built at most once (AKShare import is slow); failures leave it disabled.
        self._constituent_source: Any | None = None
        self._constituent_source_ready = False
        # Cached futures snapshot (期货->板块催化), refreshed at most every ~90s.
        self._futures_cache: tuple[float, dict[str, Any]] | None = None

    def set_ai_mode(
        self,
        enabled: bool,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
    ) -> dict[str, Any]:
        if api_key is not None:
            self.ai_client.update_config(api_key=api_key, base_url=base_url, model=model)
        elif model is not None or base_url is not None:
            self.ai_client.update_config(base_url=base_url, model=model)

        if enabled and not self.ai_client.is_configured():
            raise ValueError("AI 视角需要先输入有效的 API Key。")

        self.ai_enabled = enabled and self.ai_client.is_configured()
        return self._build_ai_meta()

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
            board_payload = self._build_board_payload(snapshot, result, market, include_ai=False)
            boards.append(board_payload)
            alert = self._record_alert(snapshot, result, generated_at)
            if alert:
                new_alerts.append(asdict(alert))

        boards.sort(
            key=lambda item: (
                item["strength"]["strength_score"],
                item["metrics"]["limit_up_count"],
                item["score"]["total_score"],
                item["metrics"]["board_change_pct"],
            ),
            reverse=True,
        )
        intraday_boards = sorted(
            boards,
            key=lambda item: (
                item["intraday"]["priority"],
                item["strength"]["strength_score"],
                item["score"]["total_score"],
                item["metrics"]["board_change_pct"],
            ),
            reverse=True,
        )
        futures_snapshot = self._get_futures_snapshot()
        for board in boards:
            catalyst = match_board_futures(board.get("name", ""), futures_snapshot)
            if catalyst:
                board["futures_catalyst"] = catalyst

        strong_count = sum(1 for board in boards if board["score"]["total_score"] >= 80)
        focus_count = sum(1 for board in boards if board["score"]["total_score"] >= 60)
        weekly_rhythm = build_weekly_rhythm(
            now=datetime.now(),
            market=asdict(market),
            intraday_boards=intraday_boards,
        )
        trade_pools = build_trade_pools(intraday_boards)
        battle_zones = build_battle_zones(intraday_boards)
        strong_boards_digest = self._build_strong_boards_digest(boards)
        intraday_hot_news = (
            self.intraday_collector.collect(fallback_sample=True)
            if self.intraday_collector is not None
            else {
                "generated_at": generated_at,
                "summary": "当前还没有接入盘中热点快讯源。",
                "items": [],
                "statuses": [],
            }
        )
        self._record_session_sample(generated_at, market, intraday_boards, sector_type)
        self._persist_board_tracking(generated_at, intraday_boards=intraday_boards, review_boards=boards)

        return {
            "generated_at": generated_at,
            "source": source_label,
            "sector_type": sector_type,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
            "ai": self._build_ai_meta(),
            "stats": {
                "board_count": len(boards),
                "strong_count": strong_count,
                "focus_count": focus_count,
                "latest_alerts": len(self.alert_history[:5]),
            },
            "boards": boards,
            "intraday_boards": intraday_boards[:6],
            "strong_boards_digest": strong_boards_digest,
            "weekly_rhythm": weekly_rhythm,
            "battle_zones": battle_zones,
            "trade_pools": trade_pools,
            "futures": futures_snapshot,
            "alerts": [asdict(alert) for alert in self.alert_history[:12]],
            "new_alerts": new_alerts,
            "intraday_hot_news": intraday_hot_news,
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
        board_payload = self._build_board_payload(snapshot, result, market, include_ai=False)
        return {
            "generated_at": generated_at,
            "source": source_label,
            "sector_type": resolved_sector_type,
            "board": board_payload,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
            "ai": self._build_ai_meta(),
        }

    def get_stock_data(self, query: str, fallback_sample: bool = True) -> dict[str, Any]:
        snapshot, market, source_label = self.fetch_stock_snapshot(query=query, fallback_sample=fallback_sample)
        generated_at = datetime.now().isoformat(timespec="seconds")
        result = self.stock_engine.score(snapshot, market)
        stock_payload = self._build_stock_payload(snapshot, result)
        stock_payload["ai_view"] = self._summarize_with_ai(
            build_stock_manager_prompt(snapshot, result, market),
            purpose="stock",
            cache_namespace=f"stock:{snapshot.symbol}",
        )
        self._persist_stock_tracking(generated_at, stock_payload)
        return {
            "generated_at": generated_at,
            "source": source_label,
            "market": asdict(market),
            "market_summary": self._build_market_summary(market),
            "market_brief": self._build_market_brief(market),
            "ai": self._build_ai_meta(),
            "stock": stock_payload,
        }

    def get_policy_analysis(self, text: str) -> dict[str, Any]:
        generated_at = datetime.now().isoformat(timespec="seconds")
        result = self.policy_analyzer.analyze(text)
        opportunities = [self._serialize_policy_opportunity(item) for item in result.opportunities]
        payload = {
            "generated_at": generated_at,
            "input_text": result.input_text,
            "sentiment_label": result.sentiment_label,
            "risk_label": result.risk_label,
            "summary": result.summary,
            "ai": self._build_ai_meta(),
            "opportunity_count": len(opportunities),
            "opportunities": opportunities,
            "base_view": self._build_policy_base_view(result, opportunities),
        }
        payload["ai_view"] = self._summarize_with_ai(
            build_policy_manager_prompt(result),
            purpose="policy",
            cache_namespace="policy",
        )
        return payload

    def get_review_sources(self) -> dict[str, Any]:
        sources = default_review_sources()
        auto_digest = (
            self.review_collector.collect(sources, fallback_sample=True)
            if self.review_collector is not None
            else build_sample_review_digest(sources)
        )
        digest_titles = "\n".join(
            f"{item['source_name']} {item['title']}"
            for item in auto_digest.get("items", [])[:12]
            if item.get("title")
        )
        auto_policy = self.policy_analyzer.analyze(digest_titles) if digest_titles else None
        review_payload = {
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "sources": [
                {
                    "name": item.name,
                    "category": item.category,
                    "url": item.url,
                    "integration_mode": item.integration_mode,
                    "update_window": item.update_window,
                    "use_case": item.use_case,
                    "priority": item.priority,
                }
                for item in sources
            ],
            "workflow": build_review_workflow(),
            "auto_digest": auto_digest,
            "auto_policy": (
                {
                    "summary": auto_policy.summary,
                    "sentiment_label": auto_policy.sentiment_label,
                    "risk_label": auto_policy.risk_label,
                    "opportunities": [self._serialize_policy_opportunity(item) for item in auto_policy.opportunities[:3]],
                }
                if auto_policy is not None
                else None
            ),
            "session_digest": self._build_session_digest(),
            "summary": "适合盘后一次性抓取官方政策、公告披露和通达信自选池，做次日机会复盘。",
        }
        review_payload["tracking_review"] = self._build_tracking_review()
        review_payload["base_view"] = self._build_review_base_view(
            auto_digest=auto_digest,
            auto_policy=review_payload["auto_policy"],
            tracking_review=review_payload["tracking_review"],
        )
        review_prompt = build_review_manager_prompt(review_payload)
        if review_payload["session_digest"].get("summary"):
            review_prompt += f"\n盘中跟踪摘要: {review_payload['session_digest']['summary']}\n"
        review_payload["ai_view"] = self._summarize_with_ai(
            review_prompt,
            purpose="review",
            cache_namespace="review",
            cache_ttl_seconds=1800,
        )
        return review_payload

    def preview_tdx_import(self, text: str) -> dict[str, Any]:
        payload = build_tdx_preview_payload(text)
        payload["generated_at"] = datetime.now().isoformat(timespec="seconds")
        return payload

    def fetch_snapshots(
        self,
        sector_type: str,
        top_n: int,
        fallback_sample: bool,
    ) -> tuple[list[BoardSnapshot], MarketContext, str]:
        live_sector_type = "行业板块" if sector_type == "industry" else "概念板块"
        try:
            service = LiveSnapshotService(
                TencentFinanceDataSource(
                    timeout=LIVE_SOURCE_TIMEOUT,
                    constituent_source=self._get_constituent_source(),
                    auto_constituents_from_history=False,
                )
            )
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
        live_service = LiveSnapshotService(
            TencentFinanceDataSource(
                timeout=LIVE_SOURCE_TIMEOUT,
                constituent_source=self._get_constituent_source(),
            )
        )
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

    def _get_futures_snapshot(self, ttl: float = 90.0) -> dict[str, Any]:
        """Cached commodity-futures snapshot for board catalyst tagging.

        best-effort: a failed fetch (empty snapshot) keeps the last good result
        rather than overwriting it, so a transient网络 hiccup doesn't blank the
        catalyst tags. Never raises.
        """
        now = time.monotonic()
        if self._futures_cache is not None and (now - self._futures_cache[0]) <= ttl:
            return self._futures_cache[1]
        try:
            snapshot = build_futures_snapshot(timeout=4)
        except Exception:
            snapshot = {"available": False, "items": [], "strong": [], "weak": [], "summary": ""}
        if snapshot.get("available") or self._futures_cache is None:
            self._futures_cache = (now, snapshot)
        return self._futures_cache[1]

    def _get_constituent_source(self) -> Any | None:
        """Build the board-constituent source once and reuse it.

        Uses Baidu Finance (gushitong): its 申万 board names match Tencent's
        exactly, it carries per-stock 涨跌幅/换手率/成交额, is reachable where
        Eastmoney is blocked, and needs no API token. Shared by both the board
        scan (to surface buyable mid-position constituents into the trade pool)
        and the single-stock related-board lookup. Built lazily and reused so
        its name→code and constituent caches survive across the 20s refreshes;
        any failure degrades silently to empty so the page never breaks.
        """
        if not self._constituent_source_ready:
            self._constituent_source_ready = True
            try:
                self._constituent_source = BaiduFinanceDataSource()
            except Exception:
                self._constituent_source = None
        return self._constituent_source

    def fetch_stock_snapshot(
        self,
        query: str,
        fallback_sample: bool,
    ) -> tuple[StockSnapshot, MarketContext, str]:
        try:
            source = TencentFinanceDataSource(
                timeout=LIVE_SOURCE_TIMEOUT,
                constituent_source=self._get_constituent_source(),
            )
            snapshot = source.fetch_stock_snapshot(query)
            try:
                market = source.fetch_market_context()
            except DataSourceError:
                market = MarketContext()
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

    def _build_board_payload(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        market: MarketContext,
        include_ai: bool = False,
    ) -> dict[str, Any]:
        recommended_leaders = self._build_recommended_leaders(snapshot)
        strength = self.engine.describe_attack_structure(snapshot)
        intraday = self._build_intraday_signal(snapshot, result, recommended_leaders, market, include_ai=include_ai)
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
            "leaders": recommended_leaders,
            "strength": strength,
            "score": {
                "total_score": result.total_score,
                "opportunity_level": result.opportunity_level,
                "breakdown": asdict(result.breakdown),
                "tags": result.tags,
                "summary": result.summary,
            },
            "base_view": self._build_board_base_view(snapshot, result, strength, intraday, recommended_leaders),
            "ai_view": (
                self._summarize_with_ai(
                    build_board_manager_prompt(snapshot, result, market),
                    purpose="board",
                    cache_namespace=f"board:{snapshot.category}:{snapshot.name}",
                )
                if include_ai
                else None
            ),
            "intraday": intraday,
        }

    def _build_strong_boards_digest(self, boards: list[dict[str, Any]]) -> list[dict[str, Any]]:
        candidates = [
            item
            for item in boards
            if item["strength"]["strength_score"] >= 45
            or item["metrics"]["limit_up_count"] >= 1
            or item["metrics"]["strong_up_count"] >= 3
        ]
        candidates.sort(
            key=lambda item: (
                item["strength"]["strength_score"],
                item["metrics"]["limit_up_count"],
                item["metrics"]["strong_up_count"],
                item["score"]["total_score"],
            ),
            reverse=True,
        )

        digest: list[dict[str, Any]] = []
        for item in candidates[:6]:
            digest.append(
                {
                    "name": item["name"],
                    "profile": item["strength"]["profile"],
                    "strength_score": item["strength"]["strength_score"],
                    "note": item["strength"]["note"],
                    "limit_up_count": item["metrics"]["limit_up_count"],
                    "strong_up_count": item["metrics"]["strong_up_count"],
                    "board_change_pct": item["metrics"]["board_change_pct"],
                    "opportunity_level": item["score"]["opportunity_level"],
                    "leaders": [
                        {
                            "name": leader.get("name", ""),
                            "symbol": leader.get("symbol", ""),
                            "style": leader.get("style", ""),
                        }
                        for leader in item["leaders"][:2]
                    ],
                }
            )
        return digest

    def _build_intraday_signal_legacy(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        leaders: list[dict[str, Any]],
        market: MarketContext,
    ) -> dict[str, Any]:
        board_change = snapshot.board_change_pct
        inflow_amount = snapshot.net_inflow_amount
        advance_ratio = snapshot.advance_ratio
        rank_improvement = snapshot.rank_improvement
        is_proxy = snapshot.metrics_are_proxies
        has_flow_support = board_change > 0 if is_proxy else inflow_amount > 0
        leading_styles = [item.get("style", "") for item in leaders]
        has_strong_leader = any(style == "瀵搫濞嶇涵顔款吇" for style in leading_styles)

        stage = "娴犲懓顫囩€?"
        action = "閸忓牏鐡戦弶鍨健鐠у嫰鍣鹃崪灞惧⒖閺侊絿鎴风紒顓犫€樼拋銈忕礉閺嗗倷绗夐幀銉ф絻閸戠粯澧﹂妴?"
        reason = "閺夊灝娼″鍝勫鏉╂ü绗夌搾鍐差檮閿涘苯鍘涢幎濠傜暊閺€鎹愮箻閻╂垶甯堕崚妤勩€冮妴?"
        rank = 1

        if result.total_score >= 78 and board_change >= 3 and advance_ratio >= 0.55 and has_flow_support and has_strong_leader:
            stage = "瀵搫濞嶇涵顔款吇"
            action = "閸欘垯浜掕ぐ鎾舵磸娑擃厺瀵岀痪鑳闊亷绱濇担鍡曠瑝瀵ら缚顔呴崷銊ュ闁喐顔岄惄鑼窗鏉╀粙鐝妴?"
            reason = "鐠у嫰鍣鹃妴浣瑰畾楠炲懌鈧焦澧块弫锝呮嫲姒瑥銇斿鍝勫閸氬本顒為敍灞界潣娴滃海娴夌€电懓鐣弫瀵告畱閻╂ü鑵戞稉鑽ゅ殠娣団€冲娇閵?"
            rank = 4
        elif (result.total_score >= 62 and board_change >= 1.2 and advance_ratio >= 0.42 and rank_improvement >= 2) or (
            result.total_score >= 66 and has_flow_support and board_change >= 1.5
        ):
            stage = "濞兼粌婀崥顖氬З"
            action = "闁插秶鍋ｉ惇瀣礀閽€鑺ュ閹恒儱鎷伴崥搴ｇ敾閺勵垰鎯佺紒褏鐢婚弨鎯с亣閿涘矂鈧倸鎮庨幍鍙ョ秵娴ｅ秷藟濞戙劌鈧瑩鈧鈧?"
            reason = "閺夊灝娼￠幒鎺戞倳閸滃本妞跨捄鍐ㄥ濮濓絽婀稉濠傚磳閿涘苯鐫樻禍搴ょカ闁叉垵鍨板鈧慨瀣槕閸掝偆娈戦梼鑸殿唽閵?"
            rank = 3
        elif board_change >= 3 and (advance_ratio < 0.4 or snapshot.is_single_core_rally or snapshot.intraday_high_fade_ratio >= 0.18):
            stage = "閸愭煡鐝崚鍡橆劆"
            action = "鐠嬨劍鍘ф潻浠嬬彯閿涘本娲块柅鍌氭値缁涘鍨庡褎绉烽崠鏍ф倵閸愬秶婀呴弰顖氭儊閸ョ偞绁﹂妴?"
            reason = "濞戙劌绠欓惇瀣崳閺夈儱绶㈠鐚寸礉娴ｅ棙澧块弫锝呮嫲閹垫寧甯存稉宥咁檮閿涘本娲块崓蹇撶湰闁劌鍟挎妯糕偓?"
            rank = 2

        preferred_stocks: list[dict[str, Any]] = []
        for item in leaders[:3]:
            item_copy = dict(item)
            leader_change = float(item_copy.get("pct_change") or 0)
            if stage == "瀵搫濞嶇涵顔款吇":
                item_copy["intraday_hint"] = "閸欘垵绐￠煪顏勫繁鎼达讣绱濇担鍡曠瑝鐟曚礁婀幀銉ュ闁喐妞傞惄鑼窗鏉╁鈧?"
            elif stage == "濞兼粌婀崥顖氬З":
                item_copy["intraday_hint"] = "閺囨挳鈧倸鎮庨崗铏暈閸掓碍鏂侀柌蹇斿灗娴ｅ簼缍呴幑銏″閻ㄥ嫬鈧瑩鈧鈧?"
            elif stage == "閸愭煡鐝崚鍡橆劆":
                item_copy["intraday_hint"] = "閸欘垯浜掗悾娆愬壈閸ョ偠鎯ら崥搴㈡Ц閸氾附婀侀幍鎸庡复閿涘奔绗夌€规粎娲块幒銉ㄦ嫹妤傛ǜ鈧?"
            else:
                item_copy["intraday_hint"] = "閺嗗倹妞傛禒銉潎鐎电喍璐熸稉浼欑礉缁涘婢橀崸妤佹纯閺勫海鈥橀崥搴″晙閸斻劋缍旈妴?"
            item_copy["avoid_chasing"] = leader_change >= 7.5
            preferred_stocks.append(item_copy)

        mainline = self._build_intraday_mainline(snapshot, result, leaders, has_flow_support, rank)
        intraday = {
            "stage": stage,
            "action": action,
            "reason": reason,
            "priority": rank,
            "preferred_stocks": preferred_stocks,
            "mainline": mainline,
        }
        intraday["base_view"] = self._build_intraday_base_view(snapshot, result, intraday)
        intraday["ai_view"] = None
        return intraday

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

    def _build_intraday_signal(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        leaders: list[dict[str, Any]],
        market: MarketContext,
        include_ai: bool = False,
    ) -> dict[str, Any]:
        board_change = snapshot.board_change_pct
        inflow_amount = snapshot.net_inflow_amount
        advance_ratio = snapshot.advance_ratio
        rank_improvement = snapshot.rank_improvement
        is_proxy = snapshot.metrics_are_proxies
        has_flow_support = board_change > 0 if is_proxy else inflow_amount > 0
        leading_styles = [item.get("style", "") for item in leaders]
        has_strong_leader = any(style == "强势确认" for style in leading_styles)

        stage = "仅观察"
        action = "先等板块资金和扩散继续确认，暂时不急着出手。"
        reason = "板块强度还不够，先放进监控列表持续观察。"
        rank = 1

        # 腾讯热度代理数据的板块评分整体偏低(普遍卡在 60 上下)，沿用实时盘口的高门槛
        # 会让代理模式永远进不了"潜在启动/强势确认"，今日开仓池因此一直为空。这里按是否
        # 代理数据分别设阈值。
        if is_proxy:
            strong_score, strong_chg, strong_adv = 66.0, 2.5, 0.52
            potential_score, potential_chg, potential_adv = 50.0, 1.2, 0.42
            potential_alt_score, potential_alt_chg = 54.0, 1.5
        else:
            strong_score, strong_chg, strong_adv = 78.0, 3.0, 0.55
            potential_score, potential_chg, potential_adv = 62.0, 1.2, 0.42
            potential_alt_score, potential_alt_chg = 66.0, 1.5

        if (
            result.total_score >= strong_score
            and board_change >= strong_chg
            and advance_ratio >= strong_adv
            and has_flow_support
            and has_strong_leader
        ):
            stage = "强势确认"
            action = "可以作为盘中主线跟踪，但不建议在加速段盲目追高。"
            reason = "资金、涨幅、扩散和龙头强度同步，属于相对完整的盘中主线信号。"
            rank = 4
        elif (
            result.total_score >= potential_score
            and board_change >= potential_chg
            and advance_ratio >= potential_adv
            and rank_improvement >= 2
        ) or (
            result.total_score >= potential_alt_score and has_flow_support and board_change >= potential_alt_chg
        ):
            stage = "潜在启动"
            action = "重点看回落承接和后续是否继续放大，适合找低位补涨候选。"
            reason = "板块排名和活跃度正在上升，属于资金刚开始识别的阶段。"
            rank = 3
        elif board_change >= 3 and (advance_ratio < 0.4 or snapshot.is_single_core_rally or snapshot.intraday_high_fade_ratio >= 0.18):
            stage = "冲高分歧"
            action = "谨慎追高，更适合等分歧消化后再看是否回流。"
            reason = "涨幅看起来很强，但扩散和承接不够，更像局部冲高。"
            rank = 2

        preferred_stocks: list[dict[str, Any]] = []
        for item in leaders[:3]:
            item_copy = dict(item)
            leader_change = float(item_copy.get("pct_change") or 0)
            if stage == "强势确认":
                item_copy["intraday_hint"] = "可以跟踪强度，但不要在急加速时盲目追。"
            elif stage == "潜在启动":
                item_copy["intraday_hint"] = "更适合关注刚放量或低位换手的候选。"
            elif stage == "冲高分歧":
                item_copy["intraday_hint"] = "可以留意回落后是否有承接，不宜直接追高。"
            else:
                item_copy["intraday_hint"] = "暂时以观察为主，等板块更明确后再动作。"
            item_copy["avoid_chasing"] = leader_change >= 7.5
            preferred_stocks.append(item_copy)

        mainline = self._build_intraday_mainline(snapshot, result, leaders, has_flow_support, rank)
        intraday = {
            "stage": stage,
            "action": action,
            "reason": reason,
            "priority": rank,
            "preferred_stocks": preferred_stocks,
            "mainline": mainline,
        }
        intraday["base_view"] = self._build_intraday_base_view(snapshot, result, intraday)
        intraday["ai_view"] = (
            self._summarize_with_ai(
                build_intraday_manager_prompt(snapshot, result, intraday, market),
                purpose="intraday",
                cache_namespace=f"intraday:{snapshot.category}:{snapshot.name}",
                cache_ttl_seconds=900,
            )
            if include_ai
            else None
        )
        return intraday

    def _build_recommended_leaders(self, snapshot: BoardSnapshot) -> list[dict[str, Any]]:
        leaders = list(snapshot.leading_stocks)
        if not leaders:
            return []

        strong_confirmed = [
            leader
            for leader in leaders
            if leader.is_limit_up or leader.is_near_limit_up or leader.pct_change >= 6
        ]
        potential_candidates = [
            leader
            for leader in leaders
            if leader not in strong_confirmed
            and (
                (1.5 <= leader.pct_change <= 5.8)
                or leader.turnover_rate >= 3
                or leader.turnover_amount >= 2_0000_0000
            )
        ]

        ranked: list[dict[str, Any]] = []
        core_leader = strong_confirmed[0] if strong_confirmed else leaders[0]
        for index, leader in enumerate(strong_confirmed[:2]):
            bucket = "core" if leader == core_leader or index == 0 else "watch"
            role = self._leader_role(leader, core_leader, snapshot, bucket=bucket)
            ranked.append(
                {
                    **asdict(leader),
                    "style": "强势确认",
                    "bucket": bucket,
                    "role": role,
                    "tags": self._leader_tags(leader, snapshot, role, style="strong"),
                    "reason": self._leader_reason(leader, style="strong", role=role),
                }
            )
        for leader in potential_candidates:
            if len(ranked) >= 3:
                break
            role = self._leader_role(leader, core_leader, snapshot, bucket="watch")
            ranked.append(
                {
                    **asdict(leader),
                    "style": "潜在机会",
                    "bucket": "watch",
                    "role": role,
                    "tags": self._leader_tags(leader, snapshot, role, style="potential"),
                    "reason": self._leader_reason(leader, style="potential", role=role),
                }
            )

        if ranked:
            return ranked[:3]

        leader = leaders[0]
        role = self._leader_role(leader, leader, snapshot, bucket="watch")
        return [
            {
                **asdict(leader),
                "style": "跟踪观察",
                "bucket": "watch",
                "role": role,
                "tags": self._leader_tags(leader, snapshot, role, style="watch"),
                "reason": "当前板块可见个股不多，先做跟踪观察。",
            }
        ]

    def _leader_role(self, leader: Any, core_leader: Any, snapshot: BoardSnapshot, bucket: str) -> str:
        if bucket == "core":
            return "龙头确认"
        if leader.turnover_amount >= max((core_leader.turnover_amount or 0) * 0.6, 20_0000_0000):
            return "中军承接"
        if 2 <= leader.pct_change <= 6 and leader.turnover_rate >= 3:
            return "低位补涨"
        if leader.turnover_rate >= 8:
            return "换手助攻"
        if snapshot.board_change_pct > 0 and leader.pct_change > 0:
            return "同题材跟涨"
        return "跟踪观察"

    def _leader_tags(self, leader: Any, snapshot: BoardSnapshot, role: str, style: str) -> list[str]:
        tags: list[str] = []
        if leader.is_limit_up:
            tags.append("涨停确认")
        elif leader.is_near_limit_up:
            tags.append("接近涨停")
        elif leader.pct_change >= 6:
            tags.append("强势辨识度")
        elif leader.pct_change >= 2:
            tags.append("低位补涨")
        if leader.turnover_rate >= 8:
            tags.append("换手活跃")
        elif leader.turnover_rate >= 3:
            tags.append("承接转强")
        if leader.turnover_amount >= 20_0000_0000:
            tags.append("成交放量")
        if snapshot.limit_up_count >= 2 and style != "strong":
            tags.append("板块梯队")
        return tags[:3]

    def _leader_reason(self, leader: Any, style: str, role: str) -> str:
        if style == "strong":
            if leader.is_limit_up:
                return f"已走出强势封板，当前更适合作为{role}来观察整个板块强度。"
            if leader.is_near_limit_up:
                return f"接近涨停，说明资金攻击意愿很强，适合放在{role}位置持续跟踪。"
            return f"涨幅领先且辨识度高，适合作为{role}来观察板块是否继续强化。"

        if 2 <= leader.pct_change <= 5.8 and leader.turnover_rate >= 3:
            return f"涨幅还没完全打满，但换手开始活跃，更像{role}型的潜在转强候选。"
        if leader.turnover_amount >= 2_0000_0000:
            return f"成交额开始放大，若板块继续升温，这类{role}票更容易获得资金回流。"
        return f"还未完全加速，但已有跟随迹象，适合先按{role}放入观察池。"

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
            "history": {
                "ready": snapshot.history_ready,
                "source": snapshot.history_source,
                "trend": {
                    "recent_5d_change": snapshot.recent_5d_change,
                    "recent_10d_change": snapshot.recent_10d_change,
                    "up_days_5d": snapshot.up_days_5d,
                    "up_days_10d": snapshot.up_days_10d,
                },
                "capital": {
                    "score": snapshot.capital_continuity_score,
                    "label": snapshot.capital_continuity_label,
                    "today_inflow_amount": snapshot.main_net_inflow_amount,
                    "today_inflow_ratio": snapshot.main_net_inflow_ratio,
                },
                "structure": {
                    "volume_ratio_5d": snapshot.volume_ratio_5d,
                    "volume_ratio_10d": snapshot.volume_ratio_10d,
                    "price_above_ma5": snapshot.price_above_ma5,
                    "price_above_ma10": snapshot.price_above_ma10,
                    "breakout_5d_high": snapshot.breakout_5d_high,
                    "breakout_10d_high": snapshot.breakout_10d_high,
                },
                "boards": {
                    "names": list(snapshot.related_board_names),
                    "score": snapshot.related_board_score,
                },
            },
            "score": {
                "total_score": result.total_score,
                "opportunity_level": result.opportunity_level,
                "breakdown": asdict(result.breakdown),
                "tags": result.tags,
                "summary": result.summary,
            },
            "base_view": self._build_stock_base_view(snapshot, result),
        }

    def _serialize_policy_opportunity(self, item: Any) -> dict[str, Any]:
        return {
            "board_name": item.board_name,
            "theme": item.theme,
            "confidence": item.confidence,
            "catalyst": item.catalyst,
            "thesis": item.thesis,
            "keywords": list(item.keywords),
            "watch_sector_type": "concept",
            "stocks": [
                {
                    "name": stock.name,
                    "symbol": stock.symbol,
                    "reason": stock.reason,
                }
                for stock in item.stocks
            ],
        }

    def _build_board_base_view(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        strength: dict[str, Any],
        intraday: dict[str, Any],
        leaders: list[dict[str, Any]],
    ) -> dict[str, Any]:
        leader_names = "、".join(item["name"] for item in leaders[:3]) if leaders else "暂无明确核心股"
        return {
            "title": "底层分析",
            "conclusion": result.summary,
            "bullets": [
                f"强度拆解：结构强度 {strength.get('strength_score', 0):.1f}，机会分 {result.total_score:.1f}。",
                f"扩散与资金：板块涨跌 {snapshot.board_change_pct:.2f}%，上涨占比 {snapshot.advance_ratio * 100:.1f}%，涨停数 {snapshot.limit_up_count}。",
                f"盘中定位：{intraday.get('stage', '仅观察')}，{intraday.get('action', '')}",
                f"观察梯队：{leader_names}。",
            ],
            "tags": result.tags[:4],
        }

    def _build_stock_base_view(self, snapshot: StockSnapshot, result: StockScoreResult) -> dict[str, Any]:
        history_note = (
            f"多日背景：近5日 {snapshot.recent_5d_change:.2f}%，近10日 {snapshot.recent_10d_change:.2f}%，"
            f"资金连续性 {snapshot.capital_continuity_label}。"
            if snapshot.history_ready
            else "多日背景：历史数据暂不完整，本次更偏实时快照判断。"
        )
        structure_note = (
            f"量价结构：5日量比 {snapshot.volume_ratio_5d:.2f}，10日量比 {snapshot.volume_ratio_10d:.2f}，"
            f"{'站上' if snapshot.price_above_ma5 else '跌回'} MA5 / {'站上' if snapshot.price_above_ma10 else '跌回'} MA10。"
        )
        board_note = (
            f"板块联动：{'、'.join(snapshot.related_board_names[:3])}，联动强度 {snapshot.related_board_score:.1f}。"
            if snapshot.related_board_names
            else "板块联动：暂未识别到明确的强势关联板块。"
        )
        return {
            "title": "底层分析",
            "conclusion": result.summary,
            "bullets": [
                f"趋势位置：涨跌幅 {snapshot.pct_change:.2f}%，振幅 {snapshot.amplitude:.2f}%，日内位置 {snapshot.price_position * 100:.1f}%。",
                f"资金强弱：主力净流入 {snapshot.main_net_inflow_amount / 100000000:.2f} 亿，净流入占比 {snapshot.main_net_inflow_ratio:.2f}%。",
                history_note,
                structure_note,
                board_note,
                f"综合评分：{result.total_score:.1f} 分，当前判定 {result.opportunity_level}。",
            ],
            "tags": result.tags[:4],
        }

    def _build_intraday_base_view(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        intraday: dict[str, Any],
    ) -> dict[str, Any]:
        preferred_stocks = intraday.get("preferred_stocks", []) if isinstance(intraday, dict) else []
        mainline = intraday.get("mainline", {}) if isinstance(intraday, dict) else {}
        stock_names = "、".join(item.get("name", "--") for item in preferred_stocks[:3]) if preferred_stocks else "暂无明确候选"
        mainline_label = mainline.get("label", "局部异动观察")
        mainline_drivers = "、".join(mainline.get("drivers", [])[:3]) if isinstance(mainline.get("drivers"), list) else ""
        return {
            "title": "底层分析",
            "conclusion": intraday.get("action") or result.summary,
            "bullets": [
                f"盘中阶段：{intraday.get('stage', '仅观察')}，优先级 {intraday.get('priority', 1)}。",
                f"主线归因：{mainline_label}{'，核心依据 ' + mainline_drivers if mainline_drivers else ''}。",
                f"强弱结构：板块涨跌 {snapshot.board_change_pct:.2f}%，上涨占比 {snapshot.advance_ratio * 100:.1f}%，涨停数 {snapshot.limit_up_count}。",
                f"跟踪理由：{intraday.get('reason', result.summary)}",
                f"梯队候选：{stock_names}。",
            ],
            "tags": list(
                dict.fromkeys(
                    [result.opportunity_level, mainline_label] + result.tags[:3] + [intraday.get("stage", "")]
                )
            )[:5],
        }

    def _build_policy_base_view(
        self,
        result: Any,
        opportunities: list[dict[str, Any]],
    ) -> dict[str, Any]:
        top_boards = "、".join(item["board_name"] for item in opportunities[:3]) if opportunities else "暂无明确方向"
        top_stocks = []
        for item in opportunities[:2]:
            for stock in item.get("stocks", [])[:2]:
                top_stocks.append(f"{stock['name']}({stock['symbol']})")
        return {
            "title": "底层分析",
            "conclusion": result.summary,
            "bullets": [
                f"情绪判定：{result.sentiment_label}，风险提示：{result.risk_label}。",
                f"涉及板块：{top_boards}。",
                f"潜在受益股：{'、'.join(top_stocks) if top_stocks else '暂无明确受益股'}。",
                f"识别结果：共提炼 {len(opportunities)} 个方向，优先看催化逻辑和置信度更高的主线。",
            ],
            "tags": list(dict.fromkeys([keyword for item in opportunities[:3] for keyword in item.get('keywords', [])]))[:5],
        }

    def _build_intraday_mainline(
        self,
        snapshot: BoardSnapshot,
        result: ScoreResult,
        leaders: list[dict[str, Any]],
        has_flow_support: bool,
        priority: int,
    ) -> dict[str, Any]:
        limit_up_leaders = sum(1 for item in leaders if item.get("is_limit_up"))
        near_limit_leaders = sum(1 for item in leaders if item.get("is_near_limit_up"))
        strong_leaders = sum(
            1 for item in leaders if item.get("is_limit_up") or item.get("is_near_limit_up") or float(item.get("pct_change") or 0) >= 7
        )
        drivers: list[str] = []
        risk_flags: list[str] = []
        label = "局部异动观察"
        note = "当前更像局部脉冲，先观察是否能从龙头扩散到板块中位股。"
        signal_score = min(95.0, round(result.total_score * 0.45 + snapshot.limit_up_count * 8 + snapshot.strong_up_count * 1.4, 1))

        if snapshot.limit_up_count >= 2:
            drivers.append("涨停扩散")
        if strong_leaders >= 2 or snapshot.strong_up_count >= 4:
            drivers.append("梯队跟随")
        if has_flow_support and snapshot.current_rank <= 10:
            drivers.append("资金共振")
        if limit_up_leaders >= 1 and (near_limit_leaders >= 1 or strong_leaders >= 2):
            drivers.append("龙头封板带动")
        if snapshot.rank_improvement >= 3:
            drivers.append("排名跃升")
        if snapshot.advance_ratio < 0.4:
            risk_flags.append("扩散不足")
        if snapshot.intraday_high_fade_ratio >= 0.18:
            risk_flags.append("冲高回落")
        if snapshot.is_single_core_rally:
            risk_flags.append("单核带动")

        if "涨停扩散" in drivers and "资金共振" in drivers:
            label = "涨停扩散主线"
            note = "涨停家数、板块扩散和资金排名同步强化，是当前最完整的盘中主线结构。"
        elif "龙头封板带动" in drivers and "梯队跟随" in drivers:
            label = "连板带动主线"
            note = "龙头封板后已有跟风梯队响应，主线由龙头向中位股传导。"
        elif "资金共振" in drivers and snapshot.board_change_pct >= 2:
            label = "资金共振主线"
            note = "板块涨幅、资金排名和强势股数量同步改善，更适合盘中滚动跟踪。"
        elif "梯队跟随" in drivers:
            label = "趋势跟随主线"
            note = "虽然未必密集涨停，但中位股开始跟随，适合从梯队里找候补。"
        elif priority <= 2:
            label = "冲高分歧观察"
            note = "更像情绪脉冲，若没有新的涨停扩散和资金承接，容易回落分歧。"

        return {
            "label": label,
            "signal_score": signal_score,
            "drivers": drivers[:4],
            "risk_flags": risk_flags[:3],
            "note": note,
        }

    def _build_review_base_view(
        self,
        auto_digest: dict[str, Any],
        auto_policy: dict[str, Any] | None,
        tracking_review: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        digest_items = auto_digest.get("items", []) if isinstance(auto_digest, dict) else []
        opportunities = auto_policy.get("opportunities", []) if isinstance(auto_policy, dict) else []
        session_digest = self._build_session_digest()
        tracking_review = tracking_review if isinstance(tracking_review, dict) else {}
        top_sources = "、".join(item.get("source_name", "官方来源") for item in digest_items[:3]) if digest_items else "暂无"
        top_boards = "、".join(item.get("board_name", "") for item in opportunities[:3] if item.get("board_name")) or "暂无明确主线"
        stock_names = []
        for item in opportunities[:2]:
            for stock in item.get("stocks", [])[:2]:
                stock_names.append(f"{stock.get('name', '--')}({stock.get('symbol', '--')})")
        bullets = [
            f"抓取线索：本次汇总 {len(digest_items)} 条盘后信息，重点来源 {top_sources}。",
            f"规则归因：重点映射板块 {top_boards}。",
            f"潜在受益股：{'、'.join(stock_names) if stock_names else '规则层暂未给出明确候选'}。",
            f"复盘用途：适合先定主线，再把相关板块和候选股放入次日观察池。",
        ]
        if session_digest.get("summary"):
            bullets.insert(1, f"盘中沉淀：{session_digest['summary']}")
        if tracking_review.get("summary"):
            bullets.append(f"次日验证：{tracking_review['summary']}")
        return {
            "title": "底层分析",
            "conclusion": (auto_policy or {}).get("summary") or auto_digest.get("summary") or "当前还没有足够清晰的盘后主线。",
            "bullets": bullets,
            "tags": list(
                dict.fromkeys(
                    keyword
                    for item in digest_items[:6]
                    for keyword in item.get("matched_keywords", [])
                )
            )[:6],
        }

    def _build_ai_meta(self) -> dict[str, Any]:
        configured = self.ai_client.is_configured()
        enabled_for = ["stock", "policy", "review"] if self.ai_enabled and configured else []
        return {
            "configured": configured,
            "enabled": self.ai_enabled and configured,
            "provider": self.ai_client.provider_label(),
            "model": self.ai_client.model,
            "enabled_for": enabled_for,
            "status_text": (
                f"{self.ai_client.provider_label()} 已开启总结模式：盘中只记录信号，AI主要用于盘后复盘和手动分析"
                if self.ai_enabled and configured
                else (
                    f"{self.ai_client.provider_label()} 已配置，默认采用节省 token 的总结模式"
                    if configured
                    else "AI 未接通，可输入 DeepSeek Key 后启用 AI 视角"
                )
            ),
        }

    def _summarize_with_ai(
        self,
        prompt: str,
        *,
        purpose: str,
        cache_namespace: str = "default",
        cache_ttl_seconds: int = 900,
    ) -> dict[str, Any] | None:
        meta = self._build_ai_meta()
        if not meta["configured"] or not meta["enabled"]:
            return None
        cache_key = hashlib.sha1(f"{purpose}:{cache_namespace}:{prompt}".encode("utf-8")).hexdigest()
        now = time.time()
        cached = self._ai_cache.get(cache_key)
        if cached and now - float(cached.get("created_at", 0.0)) < cache_ttl_seconds:
            return dict(cached["payload"])
        try:
            content = self.ai_client.summarize(prompt)
            payload = {
                "provider": meta["provider"],
                "model": meta["model"],
                "content": content,
                "status": "ok",
            }
        except RuntimeError as exc:
            payload = {
                "provider": meta["provider"],
                "model": meta["model"],
                "content": "",
                "status": "error",
                "error": str(exc),
            }
        self._ai_cache[cache_key] = {"created_at": now, "payload": dict(payload)}
        return payload

    def _persist_board_tracking(
        self,
        generated_at: str,
        *,
        intraday_boards: list[dict[str, Any]],
        review_boards: list[dict[str, Any]],
    ) -> None:
        date = generated_at[:10]
        intraday_candidates = [
            item
            for item in intraday_boards[:6]
            if float(item.get("score", {}).get("total_score", 0.0) or 0.0) >= 55
            or int(item.get("intraday", {}).get("priority", 0) or 0) >= 2
        ]
        review_candidates = [
            item for item in review_boards[:6] if float(item.get("score", {}).get("total_score", 0.0) or 0.0) >= 60
        ]

        pending: list[dict[str, Any]] = []

        for board in intraday_candidates:
            pending.append(
                {
                    "date": date,
                    "created_at": generated_at,
                    "item_type": "board",
                    "source": "intraday_board",
                    "stage": board.get("intraday", {}).get("stage", "盘中跟踪"),
                    "name": board.get("name", ""),
                    "change_pct": board.get("metrics", {}).get("board_change_pct", 0.0),
                    "score": board.get("score", {}).get("total_score", 0.0),
                    "opportunity_level": board.get("score", {}).get("opportunity_level", ""),
                    "summary": board.get("score", {}).get("summary", ""),
                    "notes": board.get("intraday", {}).get("action", ""),
                    "tags": list(board.get("score", {}).get("tags", [])),
                }
            )
            for leader in list(board.get("intraday", {}).get("preferred_stocks", []))[:2]:
                pending.append(
                    {
                        "date": date,
                        "created_at": generated_at,
                        "item_type": "stock",
                        "source": "intraday_candidate",
                        "stage": "盘中候选",
                        "name": leader.get("name", ""),
                        "symbol": leader.get("symbol", ""),
                        "change_pct": leader.get("pct_change", 0.0),
                        "score": board.get("score", {}).get("total_score", 0.0),
                        "opportunity_level": board.get("score", {}).get("opportunity_level", ""),
                        "summary": leader.get("reason", "") or board.get("score", {}).get("summary", ""),
                        "notes": leader.get("role", ""),
                        "parent_board": board.get("name", ""),
                        "tags": list(leader.get("tags", [])) or list(board.get("score", {}).get("tags", [])),
                    }
                )

        for board in review_candidates:
            pending.append(
                {
                    "date": date,
                    "created_at": generated_at,
                    "item_type": "board",
                    "source": "review_board",
                    "stage": "盘后复盘",
                    "name": board.get("name", ""),
                    "change_pct": board.get("metrics", {}).get("board_change_pct", 0.0),
                    "score": board.get("score", {}).get("total_score", 0.0),
                    "opportunity_level": board.get("score", {}).get("opportunity_level", ""),
                    "summary": board.get("score", {}).get("summary", ""),
                    "notes": board.get("base_view", {}).get("conclusion", ""),
                    "tags": list(board.get("score", {}).get("tags", [])),
                }
            )
            for leader in list(board.get("leaders", []))[:2]:
                pending.append(
                    {
                        "date": date,
                        "created_at": generated_at,
                        "item_type": "stock",
                        "source": "review_candidate",
                        "stage": "盘后候选",
                        "name": leader.get("name", ""),
                        "symbol": leader.get("symbol", ""),
                        "change_pct": leader.get("pct_change", 0.0),
                        "score": board.get("score", {}).get("total_score", 0.0),
                        "opportunity_level": board.get("score", {}).get("opportunity_level", ""),
                        "summary": leader.get("reason", "") or board.get("score", {}).get("summary", ""),
                        "notes": leader.get("role", ""),
                        "parent_board": board.get("name", ""),
                        "tags": list(leader.get("tags", [])) or list(board.get("score", {}).get("tags", [])),
                    }
                )

        self.journal_store.bulk_upsert(pending)

    def _persist_stock_tracking(self, generated_at: str, stock_payload: dict[str, Any]) -> None:
        self.journal_store.upsert(
            {
                "date": generated_at[:10],
                "created_at": generated_at,
                "item_type": "stock",
                "source": "manual_stock",
                "stage": "个股复盘",
                "name": stock_payload.get("name", ""),
                "symbol": stock_payload.get("symbol", ""),
                "change_pct": stock_payload.get("metrics", {}).get("pct_change", 0.0),
                "score": stock_payload.get("score", {}).get("total_score", 0.0),
                "opportunity_level": stock_payload.get("score", {}).get("opportunity_level", ""),
                "summary": stock_payload.get("score", {}).get("summary", ""),
                "notes": stock_payload.get("base_view", {}).get("conclusion", ""),
                "tags": list(stock_payload.get("score", {}).get("tags", [])),
            }
        )

    def _build_tracking_review(self) -> dict[str, Any]:
        dates = self.journal_store.latest_dates(limit=3)
        if len(dates) < 2:
            return {
                "summary": "当前还没有足够的跨日样本，先继续积累盘中/盘后确认记录。",
                "current_date": dates[0] if dates else "",
                "previous_date": "",
                "entries": [],
                "stats": {"continued": 0, "reversed": 0, "missing": 0},
            }

        current_date, previous_date = dates[0], dates[1]
        board_entries = self._build_tracking_entries(
            previous_records=self.journal_store.best_records_by_name(previous_date, item_type="board"),
            current_records=self.journal_store.best_records_by_name(current_date, item_type="board"),
            item_type="board",
            limit=4,
        )
        stock_entries = self._build_tracking_entries(
            previous_records=self.journal_store.best_records_by_name(previous_date, item_type="stock"),
            current_records=self.journal_store.best_records_by_name(current_date, item_type="stock"),
            item_type="stock",
            limit=6,
        )
        entries = (board_entries + stock_entries)[:8]
        continued = sum(1 for item in entries if item.get("status") in {"延续增强", "延续但降温"})
        reversed_count = sum(1 for item in entries if item.get("status") in {"次日转弱", "冲高失效"})
        missing = sum(1 for item in entries if item.get("status") == "今日未再确认")
        summary = (
            f"对比 {previous_date} 与 {current_date}，共追踪 {len(entries)} 个板块/个股，"
            f"其中延续 {continued} 个，转弱 {reversed_count} 个，今日未再确认 {missing} 个。"
        )
        return {
            "summary": summary,
            "current_date": current_date,
            "previous_date": previous_date,
            "entries": entries,
            "stats": {"continued": continued, "reversed": reversed_count, "missing": missing},
        }

    def _build_tracking_entries(
        self,
        *,
        previous_records: dict[str, dict[str, Any]],
        current_records: dict[str, dict[str, Any]],
        item_type: str,
        limit: int,
    ) -> list[dict[str, Any]]:
        ordered_previous = sorted(
            previous_records.values(),
            key=lambda item: (float(item.get("score", 0.0) or 0.0), float(item.get("change_pct", 0.0) or 0.0)),
            reverse=True,
        )
        entries: list[dict[str, Any]] = []
        for previous in ordered_previous[:limit]:
            current = current_records.get(str(previous.get("name", "")))
            previous_change = float(previous.get("change_pct", 0.0) or 0.0)
            current_change = float(current.get("change_pct", 0.0) or 0.0) if current else None
            status, verdict = self._build_tracking_verdict(previous_change, current_change, item_type=item_type)
            entries.append(
                {
                    "item_type": item_type,
                    "name": previous.get("name", ""),
                    "symbol": previous.get("symbol", "") or ((current or {}).get("symbol", "")),
                    "previous_source": previous.get("source", ""),
                    "current_source": current.get("source", "") if current else "",
                    "previous_stage": previous.get("stage", ""),
                    "current_stage": current.get("stage", "") if current else "",
                    "previous_change_pct": previous_change,
                    "current_change_pct": current_change,
                    "delta_pct": round(current_change - previous_change, 2) if current_change is not None else None,
                    "previous_score": float(previous.get("score", 0.0) or 0.0),
                    "current_score": float(current.get("score", 0.0) or 0.0) if current else None,
                    "status": status,
                    "summary": verdict,
                    "previous_summary": previous.get("summary", ""),
                    "current_summary": current.get("summary", "") if current else "",
                    "parent_board": previous.get("parent_board", "") or (current.get("parent_board", "") if current else ""),
                    "tags": list(dict.fromkeys(list(previous.get("tags", []))[:2] + list((current or {}).get("tags", []))[:2])),
                }
            )
        return entries

    def _build_tracking_verdict(
        self,
        previous_change: float,
        current_change: float | None,
        *,
        item_type: str,
    ) -> tuple[str, str]:
        label = "板块" if item_type == "board" else "个股"
        if current_change is None:
            return "今日未再确认", f"昨日确认的{label}今日没有再次进入重点跟踪，持续性需要打折。"
        if previous_change >= 0 and current_change >= previous_change and current_change > 0:
            return "延续增强", f"昨日涨幅 {previous_change:.2f}% ，今日涨幅 {current_change:.2f}% ，属于延续增强。"
        if previous_change >= 0 and current_change > 0:
            return "延续但降温", f"昨日涨幅 {previous_change:.2f}% ，今日涨幅 {current_change:.2f}% ，强度仍在但有降温。"
        if previous_change > 0 and current_change <= 0:
            return "次日转弱", f"昨日上涨 {previous_change:.2f}% ，今日转为 {current_change:.2f}% ，说明次日承接偏弱。"
        if previous_change < 0 and current_change > 0:
            return "分歧修复", f"昨日 {previous_change:.2f}% ，今日修复到 {current_change:.2f}% ，说明情绪有所回暖。"
        return "冲高失效", f"昨日 {previous_change:.2f}% ，今日 {current_change:.2f}% ，说明验证力度仍然不足。"

    def _record_session_sample(
        self,
        generated_at: str,
        market: MarketContext,
        intraday_boards: list[dict[str, Any]],
        sector_type: str,
    ) -> None:
        top_names = [item.get("name", "") for item in intraday_boards[:3] if item.get("name")]
        fingerprint = "|".join(top_names)
        now = time.time()
        market_changed = (
            not self._session_samples
            or abs(float(self._session_samples[-1].get("index_pct_change", 0.0)) - float(market.index_pct_change)) >= 0.3
        )
        if (
            self._session_samples
            and now - self._last_session_record_ts < 600
            and fingerprint == self._last_session_record_fingerprint
            and not market_changed
        ):
            return

        sample = {
            "generated_at": generated_at,
            "sector_type": sector_type,
            "index_pct_change": round(market.index_pct_change, 2),
            "advancing_ratio": round(market.advancing_ratio, 4),
            "leaders": top_names,
            "stages": [item.get("intraday", {}).get("stage", "") for item in intraday_boards[:3]],
        }
        self._session_samples.append(sample)
        self._session_samples = self._session_samples[-36:]
        self._last_session_record_ts = now
        self._last_session_record_fingerprint = fingerprint

    def _build_session_digest(self) -> dict[str, Any]:
        if not self._session_samples:
            return {"summary": "", "top_boards": [], "sample_count": 0}

        board_counter: Counter[str] = Counter()
        stage_counter: Counter[str] = Counter()
        for sample in self._session_samples:
            board_counter.update(sample.get("leaders", []))
            stage_counter.update(stage for stage in sample.get("stages", []) if stage)

        first = self._session_samples[0]
        last = self._session_samples[-1]
        top_boards = [name for name, _ in board_counter.most_common(3)]
        top_stage = stage_counter.most_common(1)[0][0] if stage_counter else "仅观察"
        summary = (
            f"盘中共沉淀 {len(self._session_samples)} 次关键截面，"
            f"高频强势方向主要是 {'、'.join(top_boards) if top_boards else '暂无'}，"
            f"最新市场强弱由 {first.get('index_pct_change', 0):.2f}% 变化到 {last.get('index_pct_change', 0):.2f}%，"
            f"主导阶段以 {top_stage} 为主。"
        )
        return {
            "summary": summary,
            "top_boards": top_boards,
            "sample_count": len(self._session_samples),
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
    .ai-bar {{
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      align-items: end;
    }}
    .ai-status-pill {{
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 10px 14px;
      min-height: 44px;
      display: inline-flex;
      align-items: center;
      background: rgba(6, 18, 28, 0.72);
      color: var(--muted);
      font-size: 13px;
      white-space: nowrap;
    }}
    .ai-status-pill.is-ready {{
      color: var(--accent-2);
      border-color: rgba(123, 201, 255, 0.35);
    }}
    .ai-status-pill.is-live {{
      color: var(--up);
      border-color: rgba(255, 120, 102, 0.35);
      background: rgba(80, 16, 12, 0.22);
    }}
    .ai-bar.is-normal .ai-config-only {{
      display: none;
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
    .module-tabs {{
      margin-top: 20px;
      display: inline-flex;
      gap: 10px;
      padding: 8px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: rgba(5, 18, 28, 0.76);
      position: sticky;
      top: 18px;
      z-index: 5;
      backdrop-filter: blur(16px);
    }}
    .module-tab {{
      border: 0;
      border-radius: 14px;
      padding: 10px 18px;
      background: transparent;
      color: var(--muted);
      font-size: 14px;
      font-weight: 700;
      cursor: pointer;
      transition: 0.18s ease;
    }}
    .module-tab:hover {{
      color: var(--text);
      background: rgba(255, 255, 255, 0.05);
    }}
    .module-tab.active {{
      color: #06212d;
      background: linear-gradient(135deg, #66d9c1, #8fe3cf);
      box-shadow: 0 10px 26px rgba(102, 217, 193, 0.2);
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
    .strategy-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }}
    .strategy-card {{
      padding: 16px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: rgba(255, 255, 255, 0.03);
      display: grid;
      gap: 10px;
    }}
    .strategy-card.red {{ border-color: rgba(255, 107, 107, 0.45); background: rgba(62, 8, 18, 0.4); }}
    .strategy-card.pink {{ border-color: rgba(255, 98, 148, 0.45); background: rgba(60, 10, 35, 0.35); }}
    .strategy-card.amber {{ border-color: rgba(255, 191, 87, 0.42); background: rgba(62, 39, 7, 0.32); }}
    .strategy-card.green {{ border-color: rgba(66, 210, 144, 0.42); background: rgba(7, 51, 39, 0.3); }}
    .strategy-phase {{
      font-size: 12px;
      color: var(--muted);
      letter-spacing: 0.08em;
    }}
    .position-grid {{
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .position-card {{
      padding: 14px;
      border-radius: 16px;
      background: rgba(255, 255, 255, 0.03);
      border: 1px solid rgba(123, 182, 188, 0.12);
    }}
    .position-card strong {{
      display: block;
      margin-top: 8px;
      font-size: 20px;
    }}
    .zone-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }}
    .zone-card {{
      padding: 14px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: rgba(255, 255, 255, 0.03);
      display: grid;
      gap: 10px;
    }}
    .zone-card.green {{ border-color: rgba(66, 210, 144, 0.42); }}
    .zone-card.red {{ border-color: rgba(255, 107, 107, 0.45); }}
    .zone-card.blue {{ border-color: rgba(88, 162, 255, 0.42); }}
    .zone-card.amber {{ border-color: rgba(255, 191, 87, 0.42); }}
    .zone-list, .pool-list {{
      display: grid;
      gap: 8px;
    }}
    .zone-item, .pool-item {{
      padding: 10px 12px;
      border-radius: 12px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      font-size: 13px;
    }}
    .pool-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }}
    .pool-panel {{
      padding: 16px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      display: grid;
      gap: 10px;
    }}
    .pool-panel.open {{ background: rgba(9, 43, 64, 0.35); border-color: rgba(88, 162, 255, 0.35); }}
    .pool-panel.reduce {{ background: rgba(53, 20, 18, 0.28); border-color: rgba(255, 107, 107, 0.35); }}
    .source-grid {{
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }}
    #review-source-grid {{
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
    }}
    #review-digest-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: 1fr;
      align-items: start;
    }}
    .source-card {{
      border: 1px solid rgba(123, 182, 188, 0.14);
      border-radius: 16px;
      background: rgba(255, 255, 255, 0.03);
      padding: 12px;
      display: grid;
      gap: 8px;
    }}
    .source-card.compact {{
      padding: 10px 12px;
      gap: 6px;
    }}
    .source-card.slim {{
      padding: 8px 10px;
      gap: 4px;
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.025);
    }}
    .source-card.compact .source-name {{
      font-size: 14px;
    }}
    .source-card.slim .source-name {{
      font-size: 13px;
      font-weight: 680;
    }}
    .source-title {{
      display: flex;
      justify-content: space-between;
      gap: 10px;
      align-items: center;
    }}
    .source-name {{
      margin: 0;
      font-size: 16px;
      font-weight: 700;
    }}
    .source-kv {{
      color: var(--muted);
      font-size: 12px;
      line-height: 1.6;
    }}
    .source-meta-row {{
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      align-items: center;
    }}
    .source-chip {{
      display: inline-flex;
      align-items: center;
      padding: 2px 8px;
      border-radius: 999px;
      background: rgba(255, 255, 255, 0.04);
      color: var(--muted);
      font-size: 11px;
      line-height: 1.4;
    }}
    .workflow-list {{
      margin: 0;
      padding-left: 18px;
      color: var(--muted);
      line-height: 1.7;
      font-size: 13px;
    }}
    .clamp-2 {{
      display: -webkit-box;
      -webkit-line-clamp: 2;
      -webkit-box-orient: vertical;
      overflow: hidden;
    }}
    .clamp-3 {{
      display: -webkit-box;
      -webkit-line-clamp: 3;
      -webkit-box-orient: vertical;
      overflow: hidden;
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
      grid-template-columns: minmax(0, 1.28fr) minmax(360px, 0.92fr);
      grid-template-areas:
        "policy stock"
        "policy watch";
      align-items: start;
    }}
    .analysis-row > .analysis-panel:nth-of-type(1) {{
      grid-area: policy;
    }}
    .analysis-row > .analysis-panel:nth-of-type(2) {{
      grid-area: stock;
    }}
    .analysis-row > .analysis-panel:nth-of-type(3) {{
      grid-area: watch;
    }}
    .analysis-panel {{
      display: grid;
      gap: 14px;
      align-content: start;
      grid-template-rows: auto auto auto auto minmax(0, 1fr);
      min-width: 0;
      min-height: 0;
    }}
    .analysis-panel .panel-head,
    .analysis-panel .control,
    .analysis-panel .stock-controls,
    .analysis-panel .watch-controls,
    .analysis-panel .controls,
    .analysis-panel .feedback {{
      margin: 0;
    }}
    .mode-bar {{
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      align-items: center;
      flex-wrap: wrap;
    }}
    .mode-btn {{
      border: 1px solid rgba(123, 182, 188, 0.16);
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      border-radius: 999px;
      padding: 6px 12px;
      font-size: 12px;
      cursor: pointer;
    }}
    .mode-btn.active {{
      color: #06212d;
      background: linear-gradient(135deg, #66d9c1, #8fe3d3);
      border-color: transparent;
      font-weight: 700;
    }}
    .analysis-result-frame {{
      min-height: 0;
      max-height: min(74vh, 920px);
      overflow: auto;
      padding-right: 4px;
      scrollbar-gutter: stable;
    }}
    .analysis-result-frame::-webkit-scrollbar {{
      width: 8px;
    }}
    .analysis-result-frame::-webkit-scrollbar-thumb {{
      border-radius: 999px;
      background: rgba(123, 182, 188, 0.18);
    }}
    [data-tab-group].is-hidden {{
      display: none;
    }}
    .board-grid {{
      display: grid;
      gap: 14px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .intraday-grid {{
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
    .review-analysis-card {{
      display: grid;
      gap: 14px;
    }}
    .review-clue-strip {{
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .review-analysis-shell {{
      display: grid;
      gap: 14px;
      grid-template-columns: minmax(0, 1.45fr) minmax(220px, 0.62fr);
      align-items: start;
    }}
    .review-analysis-shell.compact {{
      grid-template-columns: 1fr;
    }}
    .review-analysis-main,
    .review-analysis-side,
    .review-clue-list,
    .review-opportunity-list {{
      display: grid;
      gap: 12px;
      min-width: 0;
    }}
    .review-analysis-main .summary,
    .review-analysis-side .summary,
    .review-analysis-side .policy-card,
    .review-analysis-side .policy-stock {{
      margin-top: 0;
    }}
    .review-stat-grid {{
      display: grid;
      gap: 10px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .review-stat-card {{
      padding: 12px;
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.04);
      border: 1px solid rgba(123, 182, 188, 0.12);
      min-width: 0;
    }}
    .review-stat-label {{
      color: var(--muted);
      font-size: 12px;
    }}
    .review-stat-value {{
      margin-top: 6px;
      font-size: 22px;
      font-weight: 720;
      line-height: 1;
    }}
    .review-mini-card {{
      padding: 12px;
      border-radius: 14px;
      background: rgba(255, 255, 255, 0.03);
      border: 1px solid rgba(123, 182, 188, 0.12);
      min-width: 0;
    }}
    .review-clue-card {{
      min-height: 100%;
    }}
    .review-mini-card .board-name {{
      font-size: 17px;
    }}
    .review-mini-header {{
      display: flex;
      justify-content: space-between;
      gap: 10px;
      align-items: flex-start;
    }}
    .review-section-label {{
      color: var(--muted);
      font-size: 12px;
      letter-spacing: 0.06em;
      text-transform: uppercase;
    }}
    .intraday-card {{
      padding: 16px;
      border-radius: 18px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: linear-gradient(135deg, rgba(12, 35, 47, 0.92), rgba(9, 24, 34, 0.82));
      display: grid;
      gap: 12px;
    }}
    .intraday-note {{
      font-size: 13px;
      line-height: 1.6;
      color: #dfeceb;
    }}
    .intraday-stock-list {{
      display: grid;
      gap: 8px;
    }}
    .intraday-stock {{
      padding: 10px 12px;
      border-radius: 12px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      font-size: 13px;
    }}
    .intraday-hint {{
      margin-top: 4px;
      font-size: 12px;
      line-height: 1.5;
      color: var(--muted);
    }}
    .mini-badge {{
      display: inline-flex;
      align-items: center;
      padding: 3px 8px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 700;
      width: fit-content;
    }}
    .mini-badge.warn {{
      background: rgba(255, 120, 120, 0.12);
      color: var(--danger);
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
    .stock-context-grid {{
      margin-top: 14px;
      display: grid;
      gap: 12px;
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }}
    .stock-context-card {{
      padding: 14px;
      border-radius: 16px;
      background: rgba(255, 255, 255, 0.03);
      border: 1px solid rgba(123, 182, 188, 0.12);
      display: grid;
      gap: 10px;
      min-width: 0;
    }}
    .stock-context-head {{
      display: flex;
      justify-content: space-between;
      gap: 10px;
      align-items: center;
      flex-wrap: wrap;
    }}
    .stock-context-title {{
      font-size: 14px;
      font-weight: 700;
      color: var(--text);
    }}
    .stock-context-pill {{
      display: inline-flex;
      align-items: center;
      padding: 4px 10px;
      border-radius: 999px;
      background: rgba(102, 217, 193, 0.1);
      color: var(--accent);
      font-size: 11px;
      font-weight: 700;
    }}
    .stock-context-kv {{
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 8px 12px;
    }}
    .stock-context-k {{
      color: var(--muted);
      font-size: 12px;
    }}
    .stock-context-v {{
      margin-top: 3px;
      font-size: 14px;
      font-weight: 700;
      color: var(--text);
      word-break: break-word;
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
    .leader-copy {{
      display: grid;
      gap: 4px;
    }}
    .leader-style {{
      display: inline-flex;
      align-items: center;
      width: fit-content;
      padding: 3px 8px;
      border-radius: 999px;
      font-size: 11px;
      color: #06212d;
      background: linear-gradient(135deg, #ffd166, #ffb266);
    }}
    .leader-reason {{
      color: var(--muted);
      line-height: 1.5;
      font-size: 12px;
    }}
    .leader-section-title {{
      color: var(--muted);
      font-size: 12px;
      letter-spacing: 0.06em;
      margin-top: 4px;
    }}
    .leader.primary {{
      border: 1px solid rgba(255, 209, 102, 0.2);
      background: rgba(255, 209, 102, 0.07);
    }}
    .leader-tags {{
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
    }}
    .leader-tag {{
      display: inline-flex;
      align-items: center;
      padding: 3px 8px;
      border-radius: 999px;
      background: rgba(102, 217, 193, 0.12);
      color: var(--accent);
      font-size: 11px;
    }}
    .policy-input {{
      width: 100%;
      min-height: 142px;
      resize: vertical;
      border: 1px solid rgba(123, 182, 188, 0.16);
      border-radius: 16px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--text);
      padding: 14px 16px;
      font: inherit;
      line-height: 1.6;
    }}
    .policy-input::placeholder {{
      color: #7e9998;
    }}
    .policy-result {{
      display: grid;
      gap: 14px;
    }}
    .policy-review-card,
    .stock-review-card {{
      display: grid;
      gap: 14px;
    }}
    .policy-review-shell {{
      display: grid;
      gap: 14px;
      grid-template-columns: minmax(0, 1.05fr) minmax(0, 0.95fr);
      align-items: start;
    }}
    .policy-review-main,
    .policy-review-side,
    .stock-review-main {{
      display: grid;
      gap: 12px;
      min-width: 0;
    }}
    .policy-meta {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }}
    .policy-grid {{
      display: grid;
      gap: 12px;
    }}
    .policy-grid.compact {{
      grid-template-columns: repeat(2, minmax(0, 1fr));
      align-items: start;
    }}
    .policy-review-main .summary,
    .stock-review-main .summary {{
      max-width: 100%;
    }}
    .policy-card {{
      padding: 14px;
      border-radius: 16px;
      border: 1px solid rgba(123, 182, 188, 0.14);
      background: rgba(255, 255, 255, 0.03);
      display: grid;
      gap: 12px;
    }}
    .policy-head {{
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: flex-start;
    }}
    .policy-confidence {{
      min-width: 84px;
      text-align: right;
    }}
    .policy-confidence strong {{
      display: block;
      font-size: 24px;
      line-height: 1;
      color: var(--accent-2);
    }}
    .policy-confidence span {{
      color: var(--muted);
      font-size: 12px;
    }}
    .policy-stocks {{
      display: grid;
      gap: 8px;
    }}
    .policy-stock {{
      padding: 10px 12px;
      border-radius: 12px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--muted);
      font-size: 13px;
    }}
    .policy-stock strong {{
      color: var(--text);
    }}
    .tdx-result {{
      margin-top: 12px;
      display: grid;
      gap: 10px;
    }}
    .inline-actions {{
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      flex-wrap: wrap;
    }}
    .stock-result {{
      display: grid;
      gap: 14px;
    }}
    .stock-review-shell {{
      display: grid;
      gap: 14px;
      grid-template-columns: minmax(0, 0.96fr) minmax(0, 1.04fr);
      align-items: start;
    }}
    .stock-review-main {{
      position: sticky;
      top: 0;
      align-self: start;
    }}
    .stock-context-grid.compact {{
      margin-top: 0;
    }}
    #watch-grid {{
      grid-template-columns: 1fr;
      align-items: start;
    }}
    .watch-chips {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-bottom: 12px;
    }}
    .watch-chip {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 5px 8px 5px 12px;
      border: 1px solid var(--line);
      border-radius: 999px;
      background: rgba(102, 217, 193, 0.08);
      font-size: 13px;
      color: var(--text);
    }}
    .watch-chip .chip-x {{
      cursor: pointer;
      border: none;
      background: transparent;
      color: var(--muted);
      font-size: 15px;
      line-height: 1;
      padding: 0 2px;
    }}
    .watch-chip .chip-x:hover {{ color: var(--danger); }}
    #watch-grid .board-card {{
      padding: 14px;
      gap: 10px;
    }}
    #watch-grid .board-name {{
      font-size: 18px;
    }}
    #watch-grid .score-row {{
      grid-template-columns: 100px 1fr;
      gap: 10px;
      margin-top: 10px;
    }}
    #watch-grid .score-big {{
      font-size: 34px;
    }}
    #watch-grid .leaders-title,
    #watch-grid .leader-section-title {{
      font-size: 12px;
    }}
    #watch-grid .leader-reason {{
      font-size: 12px;
      line-height: 1.55;
    }}
    #watch-grid.summary-view .tags,
    #watch-grid.summary-view .leaders,
    #watch-grid.summary-view .star-btn {{
      display: none;
    }}
    #watch-grid.summary-view .board-card {{
      padding: 12px;
      gap: 8px;
    }}
    #watch-grid.summary-view .summary {{
      display: -webkit-box;
      -webkit-line-clamp: 3;
      -webkit-box-orient: vertical;
      overflow: hidden;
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
      .board-grid, .intraday-grid, .alert-list, .legend-grid, .market-brief, .source-grid, .strategy-grid, .zone-grid, .pool-grid, .position-grid, .stock-context-grid {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
      .analysis-row {{
        grid-template-columns: minmax(0, 1fr);
        grid-template-areas:
          "policy"
          "stock"
          "watch";
      }}
      #review-digest-grid, .review-analysis-shell, .review-clue-strip, .policy-review-shell, .stock-review-shell {{ grid-template-columns: 1fr; }}
      .policy-grid.compact {{ grid-template-columns: 1fr; }}
      .review-stat-grid {{ grid-template-columns: repeat(3, minmax(0, 1fr)); }}
      .module-tabs {{ display: flex; width: 100%; }}
      .module-tab {{ flex: 1; }}
      .stock-review-main {{
        position: static;
      }}
    }}
    @media (max-width: 760px) {{
      .board-grid, .intraday-grid, .alert-list, .legend-grid, .analysis-row, .market-brief, .source-grid, .strategy-grid, .zone-grid, .pool-grid, .position-grid, .review-clue-strip, .stock-context-grid, .stock-context-kv {{ grid-template-columns: 1fr; }}
      #review-source-grid, #review-digest-grid, .review-stat-grid {{ grid-template-columns: 1fr; }}
      .score-row {{ grid-template-columns: 1fr; }}
      .metrics {{ grid-template-columns: 1fr 1fr; }}
      .control.grow {{ min-width: 100%; }}
      .module-tabs {{
        position: static;
        display: grid;
        grid-template-columns: 1fr 1fr;
      }}
    }}
  </style>
</head>
<body>
  <div class="shell">
    <section class="hero">
      <div class="hero-top">
        <div>
          <h1 class="title">A股板块监控台</h1>
          <p class="subtitle">现在支持两类主动分析：一是手动输入板块名称做自选板块分析，二是输入股票代码或名称做个股分析。板块里的推荐个股不再固定显示 3 只，而是只展示当前更值得关注的标的，尽量减少误差。</p>
        </div>
        <div class="source-pill" id="source-pill">数据加载中...</div>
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
      <div class="ai-bar" id="ai-bar">
        <div class="control">
          <label for="view-mode">分析视角</label>
          <select id="view-mode">
            <option value="normal">正常视角</option>
            <option value="ai">AI视角</option>
          </select>
        </div>
        <div class="control grow ai-config-only">
          <label for="ai-key-input">DeepSeek Key</label>
          <input id="ai-key-input" type="password" placeholder="输入后仅保存在当前运行进程，不落盘">
        </div>
        <div class="control ai-config-only">
          <label for="ai-model-input">AI模型</label>
          <input id="ai-model-input" type="text" value="deepseek-v4-flash">
        </div>
        <button class="button secondary" id="save-ai-btn" type="button">应用AI视角</button>
        <div class="ai-status-pill" id="ai-status-pill">AI未接通</div>
      </div>
      <div class="feedback" id="ai-feedback"></div>
      <div class="market-strip">
        <div class="market-title">上证指数与市场分析</div>
        <div class="market-main">
          <div class="market-points" id="sh-index-points">--</div>
          <div class="metric-value flat" id="sh-index-change">--</div>
        </div>
        <div class="market-summary" id="market-summary">市场分析加载中...</div>
        <div class="market-brief">
          <div class="market-brief-item">
            <div class="market-brief-label">指数强弱</div>
            <div class="market-brief-text" id="market-trend">加载中...</div>
          </div>
          <div class="market-brief-item">
            <div class="market-brief-label">情绪温度</div>
            <div class="market-brief-text" id="market-sentiment">加载中...</div>
          </div>
          <div class="market-brief-item">
            <div class="market-brief-label">操作建议</div>
            <div class="market-brief-text" id="market-action">加载中...</div>
          </div>
        </div>
      </div>
      <div class="stats" id="stats"></div>
    </section>

    <div class="module-tabs" id="module-tabs">
      <button class="module-tab active" type="button" data-tab-target="intraday">盘中监控</button>
      <button class="module-tab" type="button" data-tab-target="review">盘后复盘</button>
    </div>

    <div class="sections">
      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>盘中热点快讯</h2>
          <div class="panel-tip">先接财联社电报，再补腾讯财经热点，只做盘中提示，不直接替代盘后确认</div>
        </div>
        <div class="summary" id="intraday-news-summary">盘中热点加载中...</div>
        <div class="source-grid" id="intraday-news-grid"></div>
      </section>

      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>涨停驱动强势板块</h2>
          <div class="panel-tip">优先按涨停扩散、强势梯队、单核心冲板来归纳当前最强方向</div>
        </div>
        <div class="zone-grid" id="strong-board-grid"></div>
      </section>

      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>一周节奏与仓位管控</h2>
          <div class="panel-tip">先定节奏，再定仓位，再决定今天该开仓还是减仓</div>
        </div>
        <div class="summary" id="weekly-rhythm-summary">策略节奏加载中...</div>
        <div class="position-grid" id="position-plan-grid"></div>
        <div class="strategy-grid" id="weekly-rhythm-grid"></div>
      </section>

      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>今日开仓池与减仓池</h2>
          <div class="panel-tip">把盘中候选池和应当降频的标的分开看，减少无计划交易</div>
        </div>
        <div class="pool-grid">
          <div class="pool-panel open">
            <div class="board-name-row">
              <p class="board-name">今日开仓池</p>
              <span class="score-meta">优先看潜在启动和强势回流</span>
            </div>
            <div class="pool-list" id="open-pool-list"></div>
          </div>
          <div class="pool-panel reduce">
            <div class="board-name-row">
              <p class="board-name">减仓池</p>
              <span class="score-meta">冲高分歧或不宜追高的标的先降频</span>
            </div>
            <div class="pool-list" id="reduce-pool-list"></div>
          </div>
        </div>
      </section>

      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>板块作战分区</h2>
          <div class="panel-tip">把最强主线、试错区、观察区和减仓区明确拆开</div>
        </div>
        <div class="zone-grid" id="battle-zone-grid"></div>
      </section>
      <section class="panel" data-tab-group="intraday">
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

      <section class="panel" data-tab-group="intraday">
        <div class="panel-head">
          <h2>盘中机会</h2>
          <div class="panel-tip">更偏实盘跟踪，重点区分强势确认、潜在启动、冲高分歧和仅观察</div>
        </div>
        <div class="intraday-grid" id="intraday-grid"></div>
      </section>

      <section class="panel" data-tab-group="review">
        <div class="panel-head">
          <h2>盘后总览摘要</h2>
          <div class="panel-tip">先看系统自动抓取后的总览结论，再决定次日重点盯哪些板块和个股</div>
        </div>
        <div class="summary" id="review-digest-summary">盘后自动抓取加载中...</div>
        <div class="source-grid" id="review-digest-grid"></div>
        <div class="panel-head" style="margin-top: 18px;">
          <h2>次日验证追踪</h2>
          <div class="panel-tip">把昨日确认过的板块与个股留下来，次日直接对比昨日涨幅、今日涨幅和验证结果</div>
        </div>
        <div class="summary" id="tracking-summary">跨日追踪加载中...</div>
        <div class="source-grid" id="tracking-grid"></div>
        <div class="panel-head" style="margin-top: 18px;">
          <h2>复盘源列表</h2>
          <div class="panel-tip">这里展示当前接入的盘后复盘来源，方便确认抓取范围和更新节奏</div>
        </div>
        <div class="source-grid" id="review-source-grid"></div>
        <div class="panel-head" style="margin-top: 18px;">
          <h2>复盘流程</h2>
          <div class="panel-tip">先看政策，再看公告，最后和板块强度、通达信候选池交叉验证</div>
        </div>
        <ol class="workflow-list" id="review-workflow"></ol>
        <div class="panel-head" style="margin-top: 18px;">
          <h2>通达信导入预览</h2>
          <div class="panel-tip">先支持复制通达信自选股、自定义板块或条件选股结果做预览</div>
        </div>
        <div class="control">
          <label for="tdx-input">粘贴通达信导出文本</label>
          <textarea id="tdx-input" class="policy-input" placeholder="例如：&#10;[机器人]&#10;002747 埃斯顿&#10;300607 拓斯达&#10;688256 寒武纪"></textarea>
        </div>
        <div class="controls">
          <button class="button secondary" id="preview-tdx-btn" type="button">预览通达信导入</button>
        </div>
        <div class="feedback" id="tdx-feedback"></div>
        <div class="tdx-result" id="tdx-result">
          <div class="muted">后续可以把这里继续升级成自动读取通达信自选股或板块文件。</div>
        </div>
      </section>

      <div class="analysis-row">
        <section class="panel analysis-panel" data-tab-group="review">
          <div class="panel-head">
            <h2>政策 / 舆情机会分析</h2>
            <div class="panel-tip">粘贴政策、新闻摘要或市场舆情，挖掘潜在受益板块和个股</div>
          </div>
          <div class="mode-bar">
            <button class="mode-btn active" type="button" data-analysis-mode="policy" data-mode-value="summary">摘要</button>
            <button class="mode-btn" type="button" data-analysis-mode="policy" data-mode-value="detail">详细</button>
          </div>
          <div class="control">
            <label for="policy-input">输入政策或舆情内容</label>
            <textarea id="policy-input" class="policy-input" placeholder="例如：工信部提出加快算力基础设施建设，支持国产芯片、数据中心和工业智能化升级。"></textarea>
          </div>
          <div class="controls">
            <button class="button secondary" id="analyze-policy-btn" type="button">分析政策机会</button>
          </div>
          <div class="feedback" id="policy-feedback"></div>
          <div class="policy-result analysis-result-frame" id="policy-result">
            <div class="muted">输入政策、新闻或舆情摘要后，这里会给出潜在机会板块、逻辑和受益股。</div>
          </div>
        </section>
        <section class="panel analysis-panel" data-tab-group="review">
          <div class="panel-head">
            <h2>盘后个股复盘</h2>
            <div class="panel-tip">更建议收盘后分析个股，减少盘中波动带来的误差，支持输入股票代码或名称，例如 002371、北方华创、寒武纪</div>
          </div>
          <div class="mode-bar">
            <button class="mode-btn active" type="button" data-analysis-mode="stock" data-mode-value="summary">摘要</button>
            <button class="mode-btn" type="button" data-analysis-mode="stock" data-mode-value="detail">详细</button>
          </div>
          <div class="stock-controls">
            <div class="control grow">
              <label for="stock-input">输入股票</label>
              <input id="stock-input" type="text" placeholder="例如：002371、北方华创、寒武纪">
            </div>
            <button class="button secondary" id="analyze-stock-btn" type="button">分析个股</button>
          </div>
          <div class="feedback" id="stock-feedback"></div>
          <div class="stock-result analysis-result-frame" id="stock-result">
            <div class="muted">建议在收盘后输入股票代码或名称，这里会给出更稳一些的个股复盘结果。</div>
          </div>
        </section>

        <section class="panel analysis-panel" data-tab-group="review">
          <div class="panel-head">
            <h2>盘后自选板块复盘</h2>
            <div class="panel-tip">支持手动输入板块名称，建议收盘后拉取，更适合做完整复盘、候补梯队和次日观察判断</div>
          </div>
          <div class="mode-bar">
            <button class="mode-btn active" type="button" data-analysis-mode="watch" data-mode-value="summary">摘要</button>
            <button class="mode-btn" type="button" data-analysis-mode="watch" data-mode-value="detail">详细</button>
          </div>
          <div class="watch-controls">
            <div class="control grow">
              <label for="watch-input">输入板块名</label>
              <input id="watch-input" type="text" placeholder="例如：半导体、机器人、创新药">
            </div>
            <button class="button secondary" id="add-watch-btn" type="button">拉取并加入自选</button>
          </div>
          <div class="feedback" id="watch-feedback"></div>
          <div class="watch-chips" id="watch-chips"></div>
          <div class="board-grid analysis-result-frame" id="watch-grid"></div>
        </section>
      </div>

      <section class="panel" data-tab-group="review">
        <div class="panel-head">
          <h2>盘后板块优选</h2>
          <div class="panel-tip">收盘后优先看板块强弱、扩散、梯队和候补票，桌面端每排展示 3 个板块</div>
        </div>
        <div class="board-grid" id="board-grid"></div>
      </section>

      <section class="panel" data-tab-group="intraday">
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
      activeTab: "intraday",
      aiMeta: null,
      reviewSources: null,
      tdxPreview: null,
      watchlist: [],
      watchBoards: [],
      analysisModes: {{
        policy: "summary",
        stock: "summary",
        watch: "summary",
      }},
      dashboardData: null,
      policyResult: null,
      stockResult: null,
    }};

    const storageKey = "a_share_monitor_watchlist";
    const elements = {{
      moduleTabs: Array.from(document.querySelectorAll("[data-tab-target]")),
      tabGroups: Array.from(document.querySelectorAll("[data-tab-group]")),
      aiBar: document.getElementById("ai-bar"),
      viewMode: document.getElementById("view-mode"),
      aiKeyInput: document.getElementById("ai-key-input"),
      aiModelInput: document.getElementById("ai-model-input"),
      saveAiBtn: document.getElementById("save-ai-btn"),
      aiStatusPill: document.getElementById("ai-status-pill"),
      aiFeedback: document.getElementById("ai-feedback"),
      sourcePill: document.getElementById("source-pill"),
      shIndexPoints: document.getElementById("sh-index-points"),
      shIndexChange: document.getElementById("sh-index-change"),
      marketSummary: document.getElementById("market-summary"),
      marketTrend: document.getElementById("market-trend"),
      marketSentiment: document.getElementById("market-sentiment"),
      marketAction: document.getElementById("market-action"),
      stats: document.getElementById("stats"),
      strongBoardGrid: document.getElementById("strong-board-grid"),
      weeklyRhythmSummary: document.getElementById("weekly-rhythm-summary"),
      positionPlanGrid: document.getElementById("position-plan-grid"),
      weeklyRhythmGrid: document.getElementById("weekly-rhythm-grid"),
      openPoolList: document.getElementById("open-pool-list"),
      reducePoolList: document.getElementById("reduce-pool-list"),
      battleZoneGrid: document.getElementById("battle-zone-grid"),
      intradayGrid: document.getElementById("intraday-grid"),
      intradayNewsSummary: document.getElementById("intraday-news-summary"),
      intradayNewsGrid: document.getElementById("intraday-news-grid"),
      reviewSourceGrid: document.getElementById("review-source-grid"),
      reviewDigestSummary: document.getElementById("review-digest-summary"),
      reviewDigestGrid: document.getElementById("review-digest-grid"),
      trackingSummary: document.getElementById("tracking-summary"),
      trackingGrid: document.getElementById("tracking-grid"),
      reviewWorkflow: document.getElementById("review-workflow"),
      tdxInput: document.getElementById("tdx-input"),
      previewTdxBtn: document.getElementById("preview-tdx-btn"),
      tdxFeedback: document.getElementById("tdx-feedback"),
      tdxResult: document.getElementById("tdx-result"),
      boardGrid: document.getElementById("board-grid"),
      watchGrid: document.getElementById("watch-grid"),
      watchChips: document.getElementById("watch-chips"),
      alertList: document.getElementById("alert-list"),
      sectorType: document.getElementById("sector-type"),
      topN: document.getElementById("top-n"),
      refreshBtn: document.getElementById("refresh-btn"),
      policyInput: document.getElementById("policy-input"),
      analyzePolicyBtn: document.getElementById("analyze-policy-btn"),
      policyFeedback: document.getElementById("policy-feedback"),
      policyResult: document.getElementById("policy-result"),
      watchInput: document.getElementById("watch-input"),
      addWatchBtn: document.getElementById("add-watch-btn"),
      watchFeedback: document.getElementById("watch-feedback"),
      stockInput: document.getElementById("stock-input"),
      analyzeStockBtn: document.getElementById("analyze-stock-btn"),
      stockFeedback: document.getElementById("stock-feedback"),
      stockResult: document.getElementById("stock-result"),
      analysisModeButtons: Array.from(document.querySelectorAll("[data-analysis-mode]")),
    }};

    elements.sectorType.value = state.sectorType;
    elements.topN.value = state.topN;

    function normalizeName(name) {{
      return String(name || "").trim().replace(/\\s+/g, "").toLowerCase();
    }}

    function getAnalysisMode(moduleName) {{
      return state.analysisModes?.[moduleName] === "detail" ? "detail" : "summary";
    }}

    function renderAnalysisModeButtons() {{
      elements.analysisModeButtons.forEach((button) => {{
        const moduleName = button.getAttribute("data-analysis-mode") || "";
        const value = button.getAttribute("data-mode-value") || "summary";
        button.classList.toggle("active", getAnalysisMode(moduleName) === value);
      }});
    }}

    function setAnalysisMode(moduleName, value) {{
      if (!["policy", "stock", "watch"].includes(moduleName)) return;
      state.analysisModes[moduleName] = value === "detail" ? "detail" : "summary";
      renderAnalysisModeButtons();
      if (moduleName === "policy") {{
        renderPolicyResult();
      }} else if (moduleName === "stock") {{
        renderStockResult();
      }} else if (moduleName === "watch" && state.dashboardData) {{
        renderBoards(state.dashboardData.boards || []);
      }}
    }}

    function setActiveTab(tabName) {{
      state.activeTab = tabName;
      elements.moduleTabs.forEach((button) => {{
        button.classList.toggle("active", button.getAttribute("data-tab-target") === tabName);
      }});
      elements.tabGroups.forEach((item) => {{
        item.classList.toggle("is-hidden", item.getAttribute("data-tab-group") !== tabName);
      }});
    }}

    function cleanStockCode(symbol) {{
      const raw = String(symbol || "").trim();
      if (!raw) {{
        return "--";
      }}
      const match = raw.match(/^(sh|sz|bj)?(\\d{{6}})$/i);
      if (match) {{
        return match[2];
      }}
      return raw.toUpperCase();
    }}

    function stockMarketLabel(symbol) {{
      const raw = String(symbol || "").trim().toLowerCase();
      if (raw.startsWith("sh")) {{
        return "娌狝";
      }}
      if (raw.startsWith("sz")) {{
        return "娣盇";
      }}
      if (raw.startsWith("bj")) {{
        return "鍖椾氦鎵€";
      }}
      return "";
    }}

    function renderAiMeta(meta) {{
      state.aiMeta = meta || null;
      const enabled = Boolean(meta?.enabled);
      const configured = Boolean(meta?.configured);
      elements.viewMode.value = enabled ? "ai" : "normal";
      elements.aiBar.classList.toggle("is-normal", !enabled && elements.viewMode.value === "normal");
      if (elements.aiStatusPill) {{
        elements.aiStatusPill.classList.remove("is-ready", "is-live");
        if (enabled) {{
          elements.aiStatusPill.textContent = "AI已启用 | 正在使用" + (meta?.provider ? ` ${{meta.provider}}` : "");
          elements.aiStatusPill.classList.add("is-live");
        }} else if (configured) {{
          elements.aiStatusPill.textContent = "AI已配置 | 当前未启用" + (meta?.provider ? ` ${{meta.provider}}` : "");
          elements.aiStatusPill.classList.add("is-ready");
        }} else {{
          elements.aiStatusPill.textContent = "AI未接通";
        }}
      }}
      if (meta?.status_text) {{
        elements.aiFeedback.textContent = meta.status_text;
        elements.aiFeedback.className = "feedback";
      }}
    }}

    async function updateAiMode({{ enabled, apiKey = null, model = null }}) {{
      const response = await fetch("/api/ai-mode", {{
        method: "POST",
        headers: {{ "Content-Type": "application/json" }},
        body: JSON.stringify({{
          enabled,
          api_key: apiKey,
          model,
          base_url: "https://api.deepseek.com",
        }}),
      }});
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "AI 视角切换失败");
      }}
      return payload;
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

    async function fetchPolicyAnalysis(text) {{
      const response = await fetch("/api/policy", {{
        method: "POST",
        headers: {{ "Content-Type": "application/json" }},
        body: JSON.stringify({{ text }}),
      }});
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "政策分析失败");
      }}
      return payload;
    }}

    async function fetchReviewSources() {{
      const response = await fetch("/api/review-sources");
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "盘后复盘源加载失败");
      }}
      return payload;
    }}

    async function fetchTdxPreview(text) {{
      const response = await fetch("/api/tdx-preview", {{
        method: "POST",
        headers: {{ "Content-Type": "application/json" }},
        body: JSON.stringify({{ text }}),
      }});
      const payload = await response.json();
      if (!response.ok || payload.error) {{
        throw new Error(payload.error || "通达信导入预览失败");
      }}
      return payload;
    }}

    async function rerunAiDependentViews() {{
      const jobs = [];

      if (state.reviewSources || elements.reviewDigestGrid.innerHTML.trim()) {{
        jobs.push(
          loadReviewSources().catch((error) => {{
            elements.reviewDigestSummary.textContent = error.message || "盘后复盘刷新失败";
          }})
        );
      }}

      const stockQuery = elements.stockInput.value.trim() || state.stockResult?.symbol || state.stockResult?.name || "";
      if (stockQuery && state.stockResult) {{
        jobs.push(
          fetchStock(stockQuery)
            .then((payload) => {{
              state.stockResult = payload.stock || null;
              renderStockResult();
            }})
            .catch((error) => {{
              elements.stockFeedback.textContent = error.message || "个股分析刷新失败";
              elements.stockFeedback.className = "feedback error";
            }})
        );
      }}

      const policyText = elements.policyInput.value.trim();
      if (policyText && state.policyResult) {{
        jobs.push(
          fetchPolicyAnalysis(policyText)
            .then((payload) => {{
              state.policyResult = payload;
              renderPolicyResult();
            }})
            .catch((error) => {{
              elements.policyFeedback.textContent = error.message || "政策分析刷新失败";
              elements.policyFeedback.className = "feedback error";
            }})
        );
      }}

      if (jobs.length) {{
        await Promise.all(jobs);
      }}
    }}

    async function applyAiMode() {{
      const mode = elements.viewMode.value;
      const enabled = mode === "ai";
      const apiKey = elements.aiKeyInput.value.trim() || null;
      const model = elements.aiModelInput.value.trim() || "deepseek-v4-flash";
      try {{
        const meta = await updateAiMode({{ enabled, apiKey, model }});
        renderAiMeta(meta);
        if (enabled) {{
          elements.aiKeyInput.value = "";
        }}
        await refresh();
        await rerunAiDependentViews();
      }} catch (error) {{
        elements.aiFeedback.textContent = error.message || "AI 视角切换失败";
        elements.aiFeedback.className = "feedback error";
      }}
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

    async function analyzePolicy() {{
      const text = elements.policyInput.value.trim();
      if (!text) {{
        elements.policyFeedback.textContent = "请输入政策、新闻或舆情摘要。";
        elements.policyFeedback.className = "feedback error";
        return;
      }}
      try {{
        const payload = await fetchPolicyAnalysis(text);
        state.policyResult = payload;
        elements.policyFeedback.textContent = `已完成政策机会分析，识别 ${{payload.opportunity_count ?? 0}} 个方向`;
        elements.policyFeedback.className = "feedback";
        renderPolicyResult();
      }} catch (error) {{
        elements.policyFeedback.textContent = error.message || "政策分析失败";
        elements.policyFeedback.className = "feedback error";
      }}
    }}

    async function addPolicyWatch(boardName, sectorType = "concept") {{
      try {{
        const payload = await fetchSingleBoard({{ name: boardName, sectorType }});
        const resolved = normalizeWatchItem({{
          name: payload.board?.name || boardName,
          sectorType: payload.sector_type || sectorType,
        }});
        if (!resolved) {{
          throw new Error("未识别到有效板块名称");
        }}
        if (!isWatched(resolved.name, resolved.sectorType)) {{
          state.watchlist = [...state.watchlist, resolved];
          saveWatchlist();
        }}
        elements.policyFeedback.textContent = `已加入自选：${{resolved.name}}`;
        elements.policyFeedback.className = "feedback";
        await refresh();
      }} catch (error) {{
        elements.policyFeedback.textContent = error.message || "加入自选板块失败";
        elements.policyFeedback.className = "feedback error";
      }}
    }}

    async function loadReviewSources() {{
      try {{
        state.reviewSources = await fetchReviewSources();
        renderReviewSources();
      }} catch (error) {{
        elements.reviewSourceGrid.innerHTML = `<div class="muted">${{error.message || "盘后复盘源加载失败"}}</div>`;
        elements.reviewDigestSummary.textContent = "盘后自动抓取暂时不可用。";
        elements.reviewDigestGrid.innerHTML = "";
        elements.reviewWorkflow.innerHTML = "";
      }}
    }}

    async function previewTdxImport() {{
      const text = elements.tdxInput.value.trim();
      if (!text) {{
        elements.tdxFeedback.textContent = "请先粘贴通达信导出文本。";
        elements.tdxFeedback.className = "feedback error";
        return;
      }}
      try {{
        const payload = await fetchTdxPreview(text);
        state.tdxPreview = payload;
        elements.tdxFeedback.textContent = `已识别 ${{payload.count ?? 0}} 条候选记录`;
        elements.tdxFeedback.className = "feedback";
        renderTdxPreview();
      }} catch (error) {{
        elements.tdxFeedback.textContent = error.message || "通达信导入预览失败";
        elements.tdxFeedback.className = "feedback error";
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
            return {{ ok: false, item, error: error.message || "鎷夊彇澶辫触" }};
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

    function renderStrongBoards(data) {{
      const boards = Array.isArray(data.strong_boards_digest) ? data.strong_boards_digest : [];
      if (!boards.length) {{
        elements.strongBoardGrid.innerHTML = `<div class="muted">当前还没有识别到足够清晰的涨停驱动强势板块。</div>`;
        return;
      }}

      elements.strongBoardGrid.innerHTML = boards.map((board) => {{
        const leaders = Array.isArray(board.leaders) ? board.leaders : [];
        const leaderText = leaders.length
          ? leaders.map((item) => `${{item.name}}${{item.style ? ` / ${{item.style}}` : ""}}`).join("、")
          : "暂无明确核心股";
        return `
          <article class="zone-card blue">
            <div class="board-name-row">
              <p class="board-name">${{board.name}}</p>
              <span class="level-badge ${{levelClass(board.opportunity_level)}}">${{board.profile || "跟踪观察"}}</span>
            </div>
            <div class="score-meta">
              强势分 ${{Number(board.strength_score || 0).toFixed(1)}} |
              涨停数 ${{board.limit_up_count ?? 0}} |
              大涨股 ${{board.strong_up_count ?? 0}} |
              板块涨跌 <span class="${{valueClass(board.board_change_pct)}}">${{formatPct(board.board_change_pct)}}</span>
            </div>
            <div class="summary">${{board.note || ""}}</div>
            <div class="leader-reason">核心观察股：${{leaderText}}</div>
          </article>
        `;
      }}).join("");
    }}

    function renderMarketStrip(data) {{
      const market = data.market || {{}};
      const summary = data.market_summary || "市场分析加载中...";
      const brief = data.market_brief || {{}};
      const shPoints = Number(market.sh_index_level || 0);
      const shChange = Number(market.index_pct_change || 0);
      elements.shIndexPoints.textContent = shPoints > 0 ? shPoints.toFixed(2) : "--";
      elements.shIndexChange.textContent = formatPct(shChange);
      elements.shIndexChange.className = `metric-value ${{valueClass(shChange)}}`;
      elements.marketSummary.textContent = summary;
      elements.marketTrend.textContent = brief.trend || "加载中...";
      elements.marketSentiment.textContent = brief.sentiment || "加载中...";
      elements.marketAction.textContent = brief.action || "加载中...";
    }}

    function renderIntradayNews(data) {{
      const payload = data.intraday_hot_news || {{}};
      const items = Array.isArray(payload.items) ? payload.items : [];
      const statuses = Array.isArray(payload.statuses) ? payload.statuses : [];
      elements.intradayNewsSummary.textContent = payload.summary || "当前还没有盘中热点快讯。";
      if (!items.length) {{
        elements.intradayNewsGrid.innerHTML = `<div class="muted">当前没有可展示的盘中热点。</div>`;
        return;
      }}

      const statusMap = new Map(statuses.map((item) => [item.source_name, item]));
      elements.intradayNewsGrid.innerHTML = items.map((item) => {{
        const status = statusMap.get(item.source_name) || {{}};
        const badgeClass = item.is_sample ? "level-watch" : "level-focus";
        const freshness = item.freshness_label || "时间待确认";
        return `
          <article class="source-card compact">
            <div class="source-title">
              <p class="source-name">${{item.source_name || "盘中快讯"}}</p>
              <span class="level-badge ${{badgeClass}}">${{item.is_sample ? "示例" : freshness}}</span>
            </div>
            <div><strong>${{item.title || ""}}</strong></div>
            <div class="source-meta-row">
              <span class="source-chip">发布时间：${{item.published_at || "--"}}</span>
              <span class="source-chip">抓取时间：${{(item.fetched_at || "").slice(11, 16) || "--"}}</span>
            </div>
            <div class="muted clamp-2">${{item.snippet || status.note || ""}}</div>
            <div class="tags">${{(item.keywords || []).map((keyword) => `<span class="tag">${{keyword}}</span>`).join("")}}</div>
          </article>
        `;
      }}).join("");
    }}

    function renderWeeklyRhythm(data) {{
      const rhythm = data.weekly_rhythm || {{}};
      const plan = rhythm.position_plan || {{}};
      const cards = Array.isArray(rhythm.cards) ? rhythm.cards : [];

      const weekLabel = rhythm.week_label || "--";
      const todayLabel = rhythm.today_label || "今日节奏";
      const marketMode = rhythm.market_mode || "均衡";
      const rhythmNote = rhythm.rhythm_note || "等待更多市场信号。";
      elements.weeklyRhythmSummary.innerHTML = `
        <strong>${{weekLabel}}</strong> | ${{todayLabel}} | 当前模式：<span class="up">${{marketMode}}</span><br>
        ${{rhythmNote}}
      `;

      const positionItems = [
        ["总仓建议", plan.total_position || "--"],
        ["新增仓位", plan.new_position || "--"],
        ["单票上限", plan.single_stock_limit || "--"],
      ];
      elements.positionPlanGrid.innerHTML = positionItems.map(([label, value]) => `
        <article class="position-card">
          <div class="metric-label">${{label}}</div>
          <strong>${{value}}</strong>
        </article>
      `).join("");

      if (!cards.length) {{
        elements.weeklyRhythmGrid.innerHTML = `<div class="muted">当前还没有可用的节奏建议。</div>`;
        return;
      }}

      elements.weeklyRhythmGrid.innerHTML = cards.map((item) => `
        <article class="strategy-card ${{item.accent || "blue"}}">
          <div class="board-name-row">
            <p class="board-name">${{item.phase || "阶段"}}</p>
            <span class="score-meta">${{item.title || "节奏提示"}}</span>
          </div>
          <div class="summary">${{item.action || ""}}</div>
        </article>
      `).join("");
    }}

    function renderTradePools(data) {{
      const pools = data.trade_pools || {{}};
      const openPool = Array.isArray(pools.open_pool) ? pools.open_pool : [];
      const reducePool = Array.isArray(pools.reduce_pool) ? pools.reduce_pool : [];

      const renderPoolItems = (items, emptyText, isOpen) => {{
        if (!items.length) {{
          return `<div class="muted">${{emptyText}}</div>`;
        }}
        return items.map((item) => `
          <article class="pool-item">
            <div class="board-name-row">
              <strong>${{item.name || "--"}}</strong>
              <span class="score-meta">${{item.symbol || "--"}}${{isOpen ? (item.caution ? ` <span style="color: var(--accent-2);">⚠ 追高谨慎</span>` : ` <span style="color: var(--good);">可关注</span>`) : ``}}</span>
            </div>
            <div class="score-meta">
              所属板块：${{item.board_name || "--"}} |
              涨跌幅 <span class="${{valueClass(item.pct_change)}}">${{formatPct(item.pct_change)}}</span>
            </div>
            <div class="leader-reason">${{item.hint || "等待更明确的资金与承接信号。"}}</div>
          </article>
        `).join("");
      }};

      elements.openPoolList.innerHTML = renderPoolItems(
        openPool,
        "当前没有满足条件的开仓候选，先耐心等待更好的时点。",
        true
      );
      elements.reducePoolList.innerHTML = renderPoolItems(
        reducePool,
        "当前没有明显需要减仓或回避的个股。",
        false
      );
    }}

    function renderBattleZones(data) {{
      const zones = Array.isArray(data.battle_zones) ? data.battle_zones : [];
      if (!zones.length) {{
        elements.battleZoneGrid.innerHTML = `<div class="muted">当前还没有形成清晰的作战分区。</div>`;
        return;
      }}

      elements.battleZoneGrid.innerHTML = zones.map((zone) => {{
        const boards = Array.isArray(zone.boards) ? zone.boards : [];
        const boardHtml = boards.length
          ? boards.map((item) => `
              <article class="zone-item">
                <div class="board-name-row">
                  <strong>${{item.name || "--"}}</strong>
                  <span class="level-badge ${{intradayStageClass(item.stage)}}">${{item.stage || "仅观察"}}</span>
                </div>
                <div class="score-meta">机会分：${{Number(item.score || 0).toFixed(1)}}</div>
                <div class="leader-reason">${{item.summary || ""}}</div>
              </article>
            `).join("")
          : `<div class="muted">当前分区暂无明确板块。</div>`;

        return `
          <article class="zone-card ${{zone.accent || "blue"}}">
            <div class="board-name-row">
              <p class="board-name">${{zone.zone || "作战分区"}}</p>
              <span class="score-meta">${{boards.length}} 个板块</span>
            </div>
            <div class="summary">${{zone.tip || ""}}</div>
            <div class="zone-list">${{boardHtml}}</div>
          </article>
        `;
      }}).join("");
    }}

    function renderBoardCards(container, boards, emptyText) {{
      if (!boards.length) {{
        container.innerHTML = `<div class="muted">${{emptyText}}</div>`;
        return;
      }}
      container.innerHTML = boards.map((board) => {{
        const score = board.score;
        const metrics = board.metrics;
        const strength = board.strength || {{}};
        const leaders = (board.leaders || []).slice(0, 3);
        const coreLeader = leaders.find((leader) => leader.bucket === "core") || leaders[0] || null;
        const ladderLeaders = leaders.filter((leader) => leader !== coreLeader).slice(0, 3);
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
                <div class="score-meta">排名 ${{metrics.current_rank}} / 前值 ${{metrics.previous_rank}} | 结构：${{strength.profile || "跟踪观察"}} | 数据源：${{metrics.data_source}}</div>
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
            ${{board.futures_catalyst ? `<div class="score-meta" style="margin-top:6px; color:${{board.futures_catalyst.pct_change > 0 ? "var(--good)" : (board.futures_catalyst.pct_change < 0 ? "var(--danger)" : "var(--muted)")}};">⛓ ${{board.futures_catalyst.label}}（期货供需旁证）</div>` : ""}}
            ${{renderAnalysisViews(
              board.base_view,
              board.ai_view,
              "当前还没有生成底层分析。",
              "盘中默认不做实时 AI 解读，避免持续消耗 token。建议结合盘后综合研判统一看。"
            )}}
            <div class="leaders">
              <div class="leaders-title">板块核心股与梯队候补</div>
              ${{coreLeader ? `
                <div class="leader-section-title">核心确认</div>
                <div class="leader primary">
                  <div class="leader-copy">
                    <div><strong>1. ${{coreLeader.name}}</strong> (${{coreLeader.symbol || "--"}})</div>
                    <div class="leader-style">${{coreLeader.role || coreLeader.style || "龙头确认"}}</div>
                    <div class="leader-tags">${{(coreLeader.tags || []).map((tag) => `<span class="leader-tag">${{tag}}</span>`).join("")}}</div>
                    <div class="leader-reason">${{coreLeader.reason || "当前值得优先观察。"}}</div>
                  </div>
                  <div>涨幅 <span class="${{valueClass(coreLeader.pct_change)}}">${{formatPct(coreLeader.pct_change)}}</span> | 成交额 ${{formatMoney(coreLeader.turnover_amount)}}</div>
                </div>
              ` : ""}}
              ${{ladderLeaders.length ? `
                <div class="leader-section-title">梯队观察候补</div>
                ${{ladderLeaders.map((leader, index) => `
                  <div class="leader">
                    <div class="leader-copy">
                      <div><strong>${{index + 2}}. ${{leader.name}}</strong> (${{leader.symbol || "--"}})</div>
                      <div class="leader-style">${{leader.role || leader.style || "梯队观察"}}</div>
                      <div class="leader-tags">${{(leader.tags || []).map((tag) => `<span class="leader-tag">${{tag}}</span>`).join("")}}</div>
                      <div class="leader-reason">${{leader.reason || "当前值得放入梯队观察池。"}}</div>
                    </div>
                    <div>涨幅 <span class="${{valueClass(leader.pct_change)}}">${{formatPct(leader.pct_change)}}</span> | 成交额 ${{formatMoney(leader.turnover_amount)}}</div>
                  </div>
                `).join("")}}
              ` : coreLeader ? `<div class="muted">当前数据源主要返回板块龙头，若后续接入成分股数据源，这里会补齐同概念的梯队候补票。</div>` : ""}}
              ${{!coreLeader ? `<div class="muted">当前暂无足够强的推荐个股</div>` : ""}}
            </div>
          </article>
        `;
      }}).join("");
    }}

    function policyToneClass(label) {{
      if (String(label || "").includes("利多")) return "level-main";
      if (String(label || "").includes("谨慎")) return "level-noise";
      return "level-watch";
    }}

    function policyRiskClass(label) {{
      if (String(label || "").includes("较低")) return "level-main";
      if (String(label || "").includes("较高")) return "level-noise";
      return "level-focus";
    }}

    function renderBaseView(baseView, emptyText) {{
      if (!baseView) {{
        return `<div class="muted">${{emptyText}}</div>`;
      }}
      const bullets = Array.isArray(baseView.bullets) ? baseView.bullets : [];
      const tags = Array.isArray(baseView.tags) ? baseView.tags : [];
      return `
        <div class="summary">
          <strong>${{baseView.title || "底层分析"}}</strong><br>
          ${{baseView.conclusion || ""}}
          ${{bullets.length ? `<div style="margin-top: 8px;">${{bullets.map((item) => `- ${{item}}`).join("<br>")}}</div>` : ""}}
          ${{tags.length ? `<div class="tags" style="margin-top: 8px;">${{tags.map((tag) => `<span class="tag">${{tag}}</span>`).join("")}}</div>` : ""}}
        </div>
      `;
    }}

    function renderAiView(aiView, emptyText) {{
      if (!aiView) {{
        if (state.aiMeta?.enabled) {{
          return `<div class="summary">AI 已启用，但本次没有返回可展示内容。请检查 Key、模型名称或网络连通性后再刷新。</div>`;
        }}
        return `<div class="muted">${{emptyText}}</div>`;
      }}
      if (aiView.status === "error") {{
        return `<div class="summary">AI 研判暂时不可用：${{aiView.error || "未知错误"}}</div>`;
      }}
      return `
        <div class="summary">
          <strong>AI研判视角</strong><br>
          ${{(aiView.content || "").replace(/\\n/g, "<br>")}}
          <div class="score-meta" style="margin-top: 8px;">${{aiView.provider || "AI"}} | ${{aiView.model || "--"}}</div>
        </div>
      `;
    }}

    function preferAiView() {{
      return elements.viewMode.value === "ai";
    }}

    function renderAnalysisViews(baseView, aiView, baseEmptyText, aiEmptyText) {{
      const baseHtml = renderBaseView(baseView, baseEmptyText);
      const aiHtml = renderAiView(aiView, aiEmptyText);
      return preferAiView() ? `${{aiHtml}}${{baseHtml}}` : `${{baseHtml}}${{aiHtml}}`;
    }}

    function intradayStageClass(stage) {{
      if (stage === "强势确认") return "level-main";
      if (stage === "潜在启动") return "level-focus";
      if (stage === "冲高分歧") return "level-noise";
      return "level-watch";
    }}

    function renderIntradayBoards(boards) {{
      if (!boards.length) {{
        elements.intradayGrid.innerHTML = `<div class="muted">当前还没有足够明确的盘中机会信号。</div>`;
        return;
      }}
      elements.intradayGrid.innerHTML = boards.map((board) => {{
        const intraday = board.intraday || {{}};
        const metrics = board.metrics || {{}};
        const mainline = intraday.mainline || {{}};
        const stocks = Array.isArray(intraday.preferred_stocks) ? intraday.preferred_stocks.slice(0, 3) : [];
        return `
          <article class="intraday-card">
            <div class="board-head">
              <div>
                <div class="board-name-row">
                  <p class="board-name">${{board.name}}</p>
                  <span class="score-meta">盘中优先级 ${{intraday.priority || 1}}</span>
                </div>
                <div class="score-meta">板块涨跌 <span class="${{valueClass(metrics.board_change_pct)}}">${{formatPct(metrics.board_change_pct)}}</span> | 上涨占比 ${{((metrics.advance_ratio || 0) * 100).toFixed(1)}}%</div>
              </div>
              <span class="level-badge ${{intradayStageClass(intraday.stage)}}">${{intraday.stage || "仅观察"}}</span>
            </div>
            <div class="intraday-note">${{intraday.reason || ""}}</div>
            <div class="summary">
              <strong>主线归因</strong><br>
              ${{mainline.label || "局部异动观察"}} | 信号分 ${{Number(mainline.signal_score || 0).toFixed(1)}}<br>
              ${{mainline.note || ""}}
              ${{Array.isArray(mainline.drivers) && mainline.drivers.length ? `<div class="tags" style="margin-top: 8px;">${{mainline.drivers.map((item) => `<span class="tag">${{item}}</span>`).join("")}}</div>` : ""}}
              ${{Array.isArray(mainline.risk_flags) && mainline.risk_flags.length ? `<div class="score-meta" style="margin-top: 8px;">风险：${{mainline.risk_flags.join(" / ")}}</div>` : ""}}
            </div>
            ${{renderAnalysisViews(
              intraday.base_view,
              intraday.ai_view,
              "当前还没有生成盘中底层分析。",
              "盘中默认不做实时 AI 解读，系统会先记录表现，盘后再统一总结。"
            )}}
            <div class="intraday-stock-list">
              ${{stocks.map((stock) => `
                <div class="intraday-stock">
                  <div class="board-name-row">
                    <strong>${{stock.name}}</strong>
                    <span class="score-meta">${{stock.symbol || "--"}} | <span class="${{valueClass(stock.pct_change)}}">${{formatPct(stock.pct_change)}}</span></span>
                  </div>
                  ${{stock.avoid_chasing ? `<span class="mini-badge warn">不宜追高</span>` : ""}}
                  <div class="intraday-hint">${{stock.intraday_hint || stock.reason || ""}}</div>
                </div>
              `).join("") || `<div class="muted">当前没有明确的盘中候选股。</div>`}}
            </div>
          </article>
        `;
      }}).join("");
    }}

    function intradayStageClass(stage) {{
      if (stage === "强势确认") return "level-main";
      if (stage === "潜在启动") return "level-focus";
      if (stage === "冲高分歧") return "level-noise";
      return "level-watch";
    }}

    function renderIntradayBoards(boards) {{
      if (!boards.length) {{
        elements.intradayGrid.innerHTML = `<div class="muted">当前还没有足够明确的盘中机会信号。</div>`;
        return;
      }}
      elements.intradayGrid.innerHTML = boards.map((board) => {{
        const intraday = board.intraday || {{}};
        const metrics = board.metrics || {{}};
        const stocks = Array.isArray(intraday.preferred_stocks) ? intraday.preferred_stocks.slice(0, 3) : [];
        return `
          <article class="intraday-card">
            <div class="board-head">
              <div>
                <div class="board-name-row">
                  <p class="board-name">${{board.name}}</p>
                  <span class="score-meta">盘中优先级 ${{intraday.priority || 1}}</span>
                </div>
                <div class="score-meta">板块涨跌 <span class="${{valueClass(metrics.board_change_pct)}}">${{formatPct(metrics.board_change_pct)}}</span> | 上涨占比 ${{((metrics.advance_ratio || 0) * 100).toFixed(1)}}%</div>
              </div>
              <span class="level-badge ${{intradayStageClass(intraday.stage)}}">${{intraday.stage || "仅观察"}}</span>
            </div>
            <div class="intraday-note">${{intraday.reason || ""}}</div>
            <div class="summary">${{intraday.action || ""}}</div>
            <div class="intraday-stock-list">
              ${{stocks.map((stock) => `
                <div class="intraday-stock">
                  <div class="board-name-row">
                    <strong>${{stock.name}}</strong>
                    <span class="score-meta">${{stock.symbol || "--"}} | <span class="${{valueClass(stock.pct_change)}}">${{formatPct(stock.pct_change)}}</span></span>
                  </div>
                  ${{stock.avoid_chasing ? `<span class="mini-badge warn">不宜追高</span>` : ""}}
                  <div class="intraday-hint">${{stock.intraday_hint || stock.reason || ""}}</div>
                </div>
              `).join("") || `<div class="muted">当前没有明确的盘中候选股。</div>`}}
            </div>
          </article>
        `;
      }}).join("");
    }}

    function renderPolicyResult() {{
      const policy = state.policyResult;
      if (!policy) {{
        elements.policyResult.innerHTML = `<div class="muted">输入政策、新闻或舆情摘要后，这里会给出潜在机会板块、逻辑和受益股。</div>`;
        return;
      }}
      const mode = getAnalysisMode("policy");
      const isDetail = mode === "detail";
      const opportunities = Array.isArray(policy.opportunities) ? policy.opportunities : [];
      const shownOpportunities = opportunities.slice(0, isDetail ? 6 : 2);
      elements.policyResult.innerHTML = `
        <article class="stock-card policy-review-card">
          <div class="policy-meta">
            <span class="level-badge ${{policyToneClass(policy.sentiment_label)}}">${{policy.sentiment_label || "待评估"}}</span>
            <span class="level-badge ${{policyRiskClass(policy.risk_label)}}">${{policy.risk_label || "待评估"}}</span>
            <span class="level-badge level-watch">识别方向 ${{policy.opportunity_count ?? opportunities.length}}</span>
          </div>
          <div class="policy-review-shell">
            <div class="policy-review-main">
              ${{renderAnalysisViews(
                policy.base_view,
                policy.ai_view,
                "当前还没有生成底层分析。",
                "当前还没有接入 AI 研判。配置 DeepSeek 后，这里会补充基金经理视角总结。"
              )}}
            </div>
            <div class="policy-review-side">
              <div class="review-section-label">潜在受益方向</div>
              <div class="policy-grid compact">
                ${{shownOpportunities.map((item) => `
                  <article class="policy-card">
                    <div class="policy-head">
                      <div>
                        <div class="board-name-row">
                          <p class="board-name">${{item.board_name}}</p>
                          <span class="score-meta">${{item.theme || "政策主线"}}</span>
                        </div>
                        <div class="score-meta clamp-2">催化逻辑：${{item.catalyst || "等待更多政策细节"}}</div>
                      </div>
                      <div class="policy-confidence">
                        <strong>${{Number(item.confidence || 0).toFixed(1)}}</strong>
                        <span>政策置信度</span>
                      </div>
                    </div>
                    <div class="summary ${{isDetail ? "" : "clamp-3"}}">${{item.thesis || ""}}</div>
                    <div class="tags">${{(item.keywords || []).slice(0, 4).map((keyword) => `<span class="tag">${{keyword}}</span>`).join("")}}</div>
                    <div class="policy-stocks">
                      ${{(item.stocks || []).slice(0, isDetail ? 4 : 2).map((stock) => `
                        <div class="policy-stock">
                          <div><strong>${{stock.name}}</strong> (${{stock.symbol || "--"}})</div>
                          <div class="leader-reason ${{isDetail ? "" : "clamp-2"}}">${{stock.reason || ""}}</div>
                        </div>
                      `).join("") || `<div class="muted">当前暂无明确受益股候选。</div>`}}
                    </div>
                    <div class="inline-actions">
                      <button class="star-btn" type="button" data-policy-watch="${{item.board_name}}" data-sector="${{item.watch_sector_type || "concept"}}">加入自选板块</button>
                    </div>
                  </article>
                `).join("") || `<div class="muted">当前没有识别到足够清晰的政策机会方向。</div>`}}
              </div>
              ${{!isDetail && opportunities.length > shownOpportunities.length ? `<div class="score-meta">当前仅展示前 ${{shownOpportunities.length}} 个方向，可切到“详细”查看完整结果。</div>` : ""}}
            </div>
          </div>
        </article>
      `;
      attachPolicyEvents();
    }}

    function renderReviewSources() {{
      const payload = state.reviewSources;
      if (!payload) {{
        elements.reviewSourceGrid.innerHTML = `<div class="muted">盘后复盘源加载中...</div>`;
        elements.reviewDigestSummary.textContent = "盘后自动抓取加载中...";
        elements.reviewDigestGrid.innerHTML = "";
        elements.trackingSummary.textContent = "跨日追踪加载中...";
        elements.trackingGrid.innerHTML = "";
        elements.reviewWorkflow.innerHTML = "";
        return;
      }}
      const sources = Array.isArray(payload.sources) ? payload.sources : [];
      elements.reviewSourceGrid.innerHTML = sources.map((item) => `
        <article class="source-card">
          <div class="source-title">
            <p class="source-name">${{item.name}}</p>
            <span class="level-badge level-watch">${{item.category || "复盘源"}}</span>
          </div>
          <div class="source-kv">接入方式：${{item.integration_mode || "--"}}</div>
          <div class="source-kv">更新时间：${{item.update_window || "--"}}</div>
          <div class="muted">${{item.use_case || ""}}</div>
        </article>
      `).join("") || `<div class="muted">当前没有可展示的复盘源。</div>`;

      const digest = payload.auto_digest || {{}};
      const digestItems = Array.isArray(digest.items) ? digest.items : [];
      const autoPolicy = payload.auto_policy || null;
      const autoSummary = [digest.summary, autoPolicy?.summary].filter(Boolean).join(" ");
      elements.reviewDigestSummary.textContent = autoSummary || "当前还没有自动抓取到可用线索。";
      elements.reviewDigestGrid.innerHTML = digestItems.map((item) => `
        <article class="source-card">
          <div class="source-title">
            <p class="source-name">${{item.source_name || "官方来源"}}</p>
            <span class="level-badge level-watch">${{item.category || "线索"}}</span>
          </div>
          <div><strong>${{item.title || ""}}</strong></div>
          <div class="muted">${{item.snippet || ""}}</div>
          <div class="tags">${{(item.matched_keywords || []).map((keyword) => `<span class="tag">${{keyword}}</span>`).join("")}}</div>
        </article>
      `).join("") || `<div class="muted">当前还没有自动抓取到可用线索。</div>`;

      const tracking = payload.tracking_review || {{}};
      const trackingEntries = Array.isArray(tracking.entries) ? tracking.entries : [];
      elements.trackingSummary.textContent = tracking.summary || "当前还没有可展示的跨日追踪记录。";
      elements.trackingGrid.innerHTML = trackingEntries.map((item) => `
        <article class="source-card">
          <div class="source-title">
            <p class="source-name">${{item.name || "待确认"}}</p>
            <span class="level-badge ${{item.status === "延续增强" ? "level-main" : item.status === "次日转弱" || item.status === "冲高失效" ? "level-noise" : "level-watch"}}">${{item.status || "待跟踪"}}</span>
          </div>
          <div class="source-kv">类型：${{item.item_type === "board" ? "板块" : "个股"}}${{item.symbol ? ` | ${{item.symbol}}` : ""}}</div>
          <div class="source-kv">昨日涨幅：${{formatPct(item.previous_change_pct)}} | 今日涨幅：${{item.current_change_pct == null ? "--" : formatPct(item.current_change_pct)}}</div>
          <div class="source-kv">分值对比：${{Number(item.previous_score || 0).toFixed(1)}} → ${{item.current_score == null ? "--" : Number(item.current_score || 0).toFixed(1)}}</div>
          <div class="muted">${{item.summary || ""}}</div>
        </article>
      `).join("") || `<div class="muted">当前还没有可展示的跨日追踪记录。</div>`;

      const workflow = Array.isArray(payload.workflow) ? payload.workflow : [];
      elements.reviewWorkflow.innerHTML = workflow.map((item) => `<li>${{item}}</li>`).join("");
    }}

    function renderReviewSources() {{
      const payload = state.reviewSources;
      if (!payload) {{
        elements.reviewSourceGrid.innerHTML = `<div class="muted">盘后复盘源加载中...</div>`;
        elements.reviewDigestSummary.textContent = "盘后自动抓取加载中...";
        elements.reviewDigestGrid.innerHTML = "";
        elements.trackingSummary.textContent = "跨日追踪加载中...";
        elements.trackingGrid.innerHTML = "";
        elements.reviewWorkflow.innerHTML = "";
        return;
      }}
      const sources = Array.isArray(payload.sources) ? payload.sources : [];
      elements.reviewSourceGrid.innerHTML = sources.map((item) => `
        <article class="source-card compact slim">
          <div class="source-title">
            <p class="source-name">${{item.name}}</p>
            <span class="level-badge level-watch">${{item.category || "复盘源"}}</span>
          </div>
          <div class="source-meta-row">
            <span class="source-chip">接入：${{item.integration_mode || "--"}}</span>
            <span class="source-chip">更新：${{item.update_window || "--"}}</span>
          </div>
          <div class="muted clamp-2">${{item.use_case || ""}}</div>
        </article>
      `).join("") || `<div class="muted">当前没有可展示的复盘源。</div>`;

      const digest = payload.auto_digest || {{}};
      const digestItems = Array.isArray(digest.items) ? digest.items : [];
      const autoPolicy = payload.auto_policy || null;
      const reviewOpportunities = Array.isArray(autoPolicy?.opportunities) ? autoPolicy.opportunities : [];
      const autoSummary = [digest.summary, autoPolicy?.summary].filter(Boolean).join(" ");
      elements.reviewDigestSummary.textContent = autoSummary || "当前还没有自动抓取到可用线索。";
      const compactAnalysis = reviewOpportunities.length <= 1 && digestItems.length <= 3;

      const reviewAnalysisCard = `
        <article class="stock-card review-analysis-card">
          <div class="board-head">
            <div>
              <div class="board-name-row">
                <p class="board-name">盘后综合研判</p>
                <span class="score-meta">自动抓取 + 规则归因 + AI整合</span>
              </div>
              <div class="score-meta">${{payload.summary || autoSummary || "适合盘后一次性梳理次日重点方向。"}}</div>
            </div>
            <span class="level-badge level-watch">映射方向 ${{reviewOpportunities.length}}</span>
          </div>
          <div class="review-analysis-shell ${{compactAnalysis ? "compact" : ""}}">
            <div class="review-analysis-main">
              ${{renderAnalysisViews(
                payload.base_view,
                payload.ai_view,
                "当前还没有生成底层复盘结论。",
                "当前还没有接入 AI 复盘研判。配置 DeepSeek 后，这里会补充整合总结。"
              )}}
            </div>
            <div class="review-analysis-side">
              <div class="review-stat-grid">
                <div class="review-stat-card">
                  <div class="review-stat-label">抓取线索</div>
                  <div class="review-stat-value">${{digestItems.length}}</div>
                </div>
                <div class="review-stat-card">
                  <div class="review-stat-label">映射方向</div>
                  <div class="review-stat-value">${{reviewOpportunities.length}}</div>
                </div>
                <div class="review-stat-card">
                  <div class="review-stat-label">优先级</div>
                  <div class="review-stat-value">${{reviewOpportunities[0] ? Number(reviewOpportunities[0].confidence || 0).toFixed(0) : "--"}}</div>
                </div>
              </div>
              <div class="review-opportunity-list">
                <div class="review-section-label">重点映射方向</div>
                ${{reviewOpportunities.slice(0, compactAnalysis ? 1 : 2).map((item) => `
                  <article class="policy-card">
                    <div class="policy-head">
                      <div>
                        <div class="board-name-row">
                          <p class="board-name">${{item.board_name || "待确认方向"}}</p>
                          <span class="score-meta">${{item.theme || "盘后映射方向"}}</span>
                        </div>
                        <div class="score-meta clamp-2">催化逻辑：${{item.catalyst || "等待更多细节确认"}}</div>
                      </div>
                      <div class="policy-confidence">
                        <strong>${{Number(item.confidence || 0).toFixed(1)}}</strong>
                        <span>规则置信度</span>
                      </div>
                    </div>
                    <div class="summary clamp-3">${{item.thesis || ""}}</div>
                    <div class="tags">${{(item.keywords || []).slice(0, 4).map((keyword) => `<span class="tag">${{keyword}}</span>`).join("")}}</div>
                    <div class="policy-stocks">
                      ${{(item.stocks || []).slice(0, compactAnalysis ? 1 : 2).map((stock) => `
                        <div class="policy-stock">
                          <div><strong>${{stock.name}}</strong> (${{stock.symbol || "--"}})</div>
                          <div class="leader-reason clamp-2">${{stock.reason || ""}}</div>
                        </div>
                      `).join("") || `<div class="muted">当前暂无明确受益股候选。</div>`}}
                    </div>
                  </article>
                `).join("") || `<div class="muted">当前还没有从盘后抓取里提炼出明确板块与个股。</div>`}}
              </div>
            </div>
          </div>
        </article>
      `;

      const digestCards = digestItems.map((item) => `
        <article class="source-card review-clue-card">
          <div class="source-title">
            <p class="source-name">${{item.source_name || "官方来源"}}</p>
            <span class="level-badge level-watch">${{item.category || "线索"}}</span>
          </div>
          <div class="clamp-3"><strong>${{item.title || ""}}</strong></div>
          <div class="muted clamp-2">${{item.snippet || ""}}</div>
          <div class="tags">${{(item.matched_keywords || []).map((keyword) => `<span class="tag">${{keyword}}</span>`).join("")}}</div>
        </article>
      `).join("");
      elements.reviewDigestGrid.innerHTML = reviewAnalysisCard + `
        <div class="review-clue-strip">
          ${{digestCards || `<div class="muted">当前还没有自动抓取到可用线索。</div>`}}
        </div>
      `;

      const tracking = payload.tracking_review || {{}};
      const trackingEntries = Array.isArray(tracking.entries) ? tracking.entries : [];
      elements.trackingSummary.textContent = tracking.summary || "当前还没有可展示的跨日追踪记录。";
      elements.trackingGrid.innerHTML = trackingEntries.map((item) => `
        <article class="source-card compact">
          <div class="source-title">
            <p class="source-name">${{item.name || "待确认"}}</p>
            <span class="level-badge ${{item.status === "延续增强" ? "level-main" : item.status === "次日转弱" || item.status === "冲高失效" ? "level-noise" : "level-watch"}}">${{item.status || "待跟踪"}}</span>
          </div>
          <div class="source-kv">类型：${{item.item_type === "board" ? "板块" : "个股"}}${{item.symbol ? ` | ${{item.symbol}}` : ""}}</div>
          <div class="source-kv">昨日涨幅：${{formatPct(item.previous_change_pct)}} | 今日涨幅：${{item.current_change_pct == null ? "--" : formatPct(item.current_change_pct)}}</div>
          <div class="source-kv">分值对比：${{Number(item.previous_score || 0).toFixed(1)}} → ${{item.current_score == null ? "--" : Number(item.current_score || 0).toFixed(1)}}</div>
          <div class="muted clamp-2">${{item.summary || ""}}</div>
          <div class="tags">${{(item.tags || []).slice(0, 3).map((tag) => `<span class="tag">${{tag}}</span>`).join("")}}</div>
        </article>
      `).join("") || `<div class="muted">当前还没有可展示的跨日追踪记录。</div>`;

      const workflow = Array.isArray(payload.workflow) ? payload.workflow : [];
      elements.reviewWorkflow.innerHTML = workflow.map((item) => `<li>${{item}}</li>`).join("");
    }}

    function renderTdxPreview() {{
      const payload = state.tdxPreview;
      if (!payload) {{
        elements.tdxResult.innerHTML = `<div class="muted">后续可以把这里继续升级成自动读取通达信自选股或板块文件。</div>`;
        return;
      }}
      const items = Array.isArray(payload.items) ? payload.items : [];
      elements.tdxResult.innerHTML = `
        <article class="stock-card">
          <div class="policy-meta">
            <span class="level-badge level-watch">识别记录 ${{payload.count ?? items.length}}</span>
            <span class="level-badge level-focus">${{(payload.supports || []).join(" / ")}}</span>
          </div>
          <div class="summary">${{payload.tip || ""}}</div>
          <div class="policy-grid">
            ${{items.map((item) => `
              <article class="policy-card">
                <div class="board-name-row">
                  <p class="board-name">${{item.symbol}}</p>
                  <span class="score-meta">${{item.name || "未提供名称"}}</span>
                </div>
                <div class="source-kv">分组：${{item.group_name || "未识别分组"}}</div>
                <div class="source-kv">来源：${{item.source || "tdx_text"}}</div>
              </article>
            `).join("") || `<div class="muted">没有识别到有效的通达信代码，请检查粘贴内容。</div>`}}
          </div>
        </article>
      `;
    }}

    function renderStockResult() {{
      const stock = state.stockResult;
      if (!stock) {{
        elements.stockResult.innerHTML = `<div class="muted">建议收盘后输入股票代码或名称，这里会显示更适合复盘判断的个股分析结果。</div>`;
        return;
      }}
      const mode = getAnalysisMode("stock");
      const isDetail = mode === "detail";
      const metrics = stock.metrics || {{}};
      const history = stock.history || {{}};
      const trend = history.trend || {{}};
      const capital = history.capital || {{}};
      const structure = history.structure || {{}};
      const boards = history.boards || {{}};
      const score = stock.score || {{}};
      const code = cleanStockCode(stock.symbol);
      const marketLabel = stockMarketLabel(stock.symbol);
      const stockMeta = marketLabel ? `${{marketLabel}} ${{code}}` : code;
      const boolLabel = (value, positive = "是", negative = "否") => value ? positive : negative;
      const boardNames = Array.isArray(boards.names) ? boards.names : [];
      const visibleContextCards = isDetail ? ["trend", "capital", "structure", "boards"] : ["trend", "capital"];
      elements.stockResult.innerHTML = `
        <article class="stock-card stock-review-card">
          <div class="board-head">
            <div>
              <div class="board-name-row">
                <p class="board-name">${{stock.name}}</p>
                <span class="score-meta">${{stockMeta}}</span>
              </div>
              <div class="score-meta">数据源：${{metrics.data_source || "--"}}${{history.source ? ` | 历史源：${{history.source}}` : ""}}</div>
            </div>
            <div style="display:flex; align-items:center; gap:10px;">
              <span class="level-badge ${{stockLevelClass(score.opportunity_level)}}">${{score.opportunity_level || "--"}}</span>
              <button class="chip-x" type="button" data-clear-stock title="清除分析结果">×</button>
            </div>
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
          <div class="stock-review-shell">
            <div class="stock-review-main">
              ${{renderAnalysisViews(
                stock.base_view,
                stock.ai_view,
                "当前还没有生成底层分析。",
                "当前还没有接入 AI 研判。配置 DeepSeek 后，这里会补充基金经理视角总结。"
              )}}
            </div>
            <div class="stock-context-grid compact">
              ${{visibleContextCards.includes("trend") ? `
              <article class="stock-context-card">
                <div class="stock-context-head">
                  <div class="stock-context-title">近5日 / 10日走势</div>
                  <span class="stock-context-pill">${{history.ready ? "多日背景已接通" : "历史背景不完整"}}</span>
                </div>
                <div class="stock-context-kv">
                  <div><div class="stock-context-k">近5日涨跌</div><div class="stock-context-v ${{valueClass(trend.recent_5d_change)}}">${{formatPct(trend.recent_5d_change)}}</div></div>
                  <div><div class="stock-context-k">近10日涨跌</div><div class="stock-context-v ${{valueClass(trend.recent_10d_change)}}">${{formatPct(trend.recent_10d_change)}}</div></div>
                  <div><div class="stock-context-k">5日上涨天数</div><div class="stock-context-v">${{trend.up_days_5d ?? 0}} / 5</div></div>
                  <div><div class="stock-context-k">10日上涨天数</div><div class="stock-context-v">${{trend.up_days_10d ?? 0}} / 10</div></div>
                </div>
              </article>
              ` : ""}}
              ${{visibleContextCards.includes("capital") ? `
              <article class="stock-context-card">
                <div class="stock-context-head">
                  <div class="stock-context-title">多日资金连续性</div>
                  <span class="stock-context-pill">${{capital.label || "待确认"}}</span>
                </div>
                <div class="stock-context-kv">
                  <div><div class="stock-context-k">连续性评分</div><div class="stock-context-v">${{Number(capital.score || 0).toFixed(1)}}</div></div>
                  <div><div class="stock-context-k">今日主力净流入</div><div class="stock-context-v ${{valueClass(capital.today_inflow_amount)}}">${{formatSignedMoney(capital.today_inflow_amount)}}</div></div>
                  <div><div class="stock-context-k">今日净流入占比</div><div class="stock-context-v ${{valueClass(capital.today_inflow_ratio)}}">${{formatPct(capital.today_inflow_ratio)}}</div></div>
                  <div><div class="stock-context-k">盘中结论</div><div class="stock-context-v">${{Number(capital.score || 0) >= 60 ? "有持续性支撑" : "更适合观察确认"}}</div></div>
                </div>
              </article>
              ` : ""}}
              ${{visibleContextCards.includes("structure") ? `
              <article class="stock-context-card">
                <div class="stock-context-head">
                  <div class="stock-context-title">多日量价结构</div>
                  <span class="stock-context-pill">${{structure.breakout_10d_high ? "结构突破" : "结构跟踪"}}</span>
                </div>
                <div class="stock-context-kv">
                  <div><div class="stock-context-k">5日量比</div><div class="stock-context-v">${{Number(structure.volume_ratio_5d || 0).toFixed(2)}}</div></div>
                  <div><div class="stock-context-k">10日量比</div><div class="stock-context-v">${{Number(structure.volume_ratio_10d || 0).toFixed(2)}}</div></div>
                  <div><div class="stock-context-k">站上 MA5</div><div class="stock-context-v">${{boolLabel(structure.price_above_ma5, "是", "否")}}</div></div>
                  <div><div class="stock-context-k">站上 MA10</div><div class="stock-context-v">${{boolLabel(structure.price_above_ma10, "是", "否")}}</div></div>
                  <div><div class="stock-context-k">突破5日高点</div><div class="stock-context-v">${{boolLabel(structure.breakout_5d_high, "是", "否")}}</div></div>
                  <div><div class="stock-context-k">突破10日高点</div><div class="stock-context-v">${{boolLabel(structure.breakout_10d_high, "是", "否")}}</div></div>
                </div>
              </article>
              ` : ""}}
              ${{visibleContextCards.includes("boards") ? `
              <article class="stock-context-card">
                <div class="stock-context-head">
                  <div class="stock-context-title">所属板块联动</div>
                  <span class="stock-context-pill">${{boardNames.length ? "联动已识别" : "联动待补充"}}</span>
                </div>
                <div class="stock-context-kv">
                  <div><div class="stock-context-k">联动强度</div><div class="stock-context-v">${{Number(boards.score || 0).toFixed(1)}}</div></div>
                  <div><div class="stock-context-k">关联板块数</div><div class="stock-context-v">${{boardNames.length}}</div></div>
                  <div style="grid-column: 1 / -1;"><div class="stock-context-k">板块列表</div><div class="stock-context-v">${{boardNames.join("、") || "暂未识别到明确强势板块"}}</div></div>
                </div>
              </article>
              ` : ""}}
            </div>
          </div>
          ${{!isDetail ? `<div class="score-meta">当前为摘要模式，重点先看走势与资金连续性；切到“详细”可查看量价结构和板块联动。</div>` : ""}}
        </article>
      `;
    }}

    function attachPolicyEvents() {{
      document.querySelectorAll("[data-policy-watch]").forEach((button) => {{
        button.addEventListener("click", () => addPolicyWatch(button.getAttribute("data-policy-watch"), button.getAttribute("data-sector")));
      }});
    }}

    function attachWatchEvents() {{
      document.querySelectorAll("[data-watch]").forEach((button) => {{
        button.addEventListener("click", () => toggleWatch(button.getAttribute("data-watch"), button.getAttribute("data-sector")));
      }});
    }}

    function renderWatchChips() {{
      if (!elements.watchChips) return;
      const list = state.watchlist || [];
      if (!list.length) {{
        elements.watchChips.innerHTML = "";
        return;
      }}
      const sectorLabel = (s) => (s === "concept" ? "概念" : "行业");
      elements.watchChips.innerHTML = list.map((item) => `
        <span class="watch-chip">
          ${{item.name}}<span class="score-meta">${{sectorLabel(item.sectorType)}}</span>
          <button class="chip-x" type="button" data-unwatch="${{item.name}}" data-unwatch-sector="${{item.sectorType}}" title="移除自选">×</button>
        </span>
      `).join("");
      elements.watchChips.querySelectorAll("[data-unwatch]").forEach((btn) => {{
        btn.addEventListener("click", () => toggleWatch(btn.getAttribute("data-unwatch"), btn.getAttribute("data-unwatch-sector")));
      }});
    }}

    function renderBoards(boards) {{
      const isDetail = getAnalysisMode("watch") === "detail";
      const regularBoards = boards.filter((board) => !isWatched(board.name, board.category));
      const watchBoards = isDetail ? state.watchBoards : state.watchBoards.slice(0, 2);
      elements.watchGrid.classList.toggle("summary-view", !isDetail);
      renderWatchChips();
      renderBoardCards(elements.watchGrid, watchBoards, "还没有自选板块。你可以在收盘后输入板块名称，或在板块优选里点击“加入自选”。");
      renderBoardCards(elements.boardGrid, regularBoards, "当前没有可展示的盘后板块数据。");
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
      state.dashboardData = data;
      renderAiMeta(data.ai || null);
      const aiText = data.ai?.enabled
        ? `AI：已启用 ${{data.ai.provider || ""}}`.trim()
        : (data.ai?.configured ? "AI：已配置未启用" : "AI：未接通");
      elements.sourcePill.textContent = `数据源：${{data.source}} | ${{aiText}} | 更新时间：${{data.generated_at}}`;
      renderMarketStrip(data);
      renderStats(data);
      renderIntradayNews(data);
      renderStrongBoards(data);
      renderWeeklyRhythm(data);
      renderTradePools(data);
      renderBattleZones(data);
      await refreshWatchBoards();
      renderIntradayBoards(data.intraday_boards || []);
      renderBoards(data.boards || []);
      renderAlerts(data.alerts || []);
      renderReviewSources();
      renderTdxPreview();
      renderPolicyResult();
      renderStockResult();
    }}

    loadWatchlist();
    loadReviewSources();
    renderAnalysisModeButtons();
    elements.moduleTabs.forEach((button) => {{
      button.addEventListener("click", () => setActiveTab(button.getAttribute("data-tab-target") || "intraday"));
    }});
    elements.analysisModeButtons.forEach((button) => {{
      button.addEventListener("click", () => {{
        setAnalysisMode(
          button.getAttribute("data-analysis-mode") || "",
          button.getAttribute("data-mode-value") || "summary",
        );
      }});
    }});
    elements.viewMode.addEventListener("change", () => {{
      elements.aiBar.classList.toggle("is-normal", elements.viewMode.value === "normal");
      if (state.dashboardData) {{
        renderStrongBoards(state.dashboardData);
        renderWeeklyRhythm(state.dashboardData);
        renderTradePools(state.dashboardData);
        renderBattleZones(state.dashboardData);
        renderIntradayBoards(state.dashboardData.intraday_boards || []);
        renderBoards(state.dashboardData.boards || []);
        renderPolicyResult();
        renderStockResult();
        renderReviewSources();
        renderTdxPreview();
      }}
    }});
    elements.saveAiBtn.addEventListener("click", applyAiMode);
    elements.refreshBtn.addEventListener("click", refresh);
    elements.sectorType.addEventListener("change", refresh);
    elements.topN.addEventListener("change", refresh);
    elements.previewTdxBtn.addEventListener("click", previewTdxImport);
    elements.analyzePolicyBtn.addEventListener("click", analyzePolicy);
    elements.addWatchBtn.addEventListener("click", addCustomWatch);
    elements.analyzeStockBtn.addEventListener("click", analyzeStock);
    elements.stockResult.addEventListener("click", (event) => {{
      if (event.target.closest("[data-clear-stock]")) {{
        state.stockResult = null;
        elements.stockFeedback.textContent = "";
        renderStockResult();
      }}
    }});
    elements.policyInput.addEventListener("keydown", (event) => {{
      if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {{
        event.preventDefault();
        analyzePolicy();
      }}
    }});
    elements.watchInput.addEventListener("keydown", (event) => {{
      if (event.key === "Enter") {{
        event.preventDefault();
        addCustomWatch();
      }}
    }});
    elements.tdxInput.addEventListener("keydown", (event) => {{
      if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {{
        event.preventDefault();
        previewTdxImport();
      }}
    }});
    elements.stockInput.addEventListener("keydown", (event) => {{
      if (event.key === "Enter") {{
        event.preventDefault();
        analyzeStock();
      }}
    }});
    setActiveTab(state.activeTab);
    elements.aiBar.classList.add("is-normal");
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
        if parsed.path == "/api/review-sources":
            self._write_json(self.server.service.get_review_sources())
            return
        self._write_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/api/ai-mode":
            try:
                payload = self._read_json_body()
                enabled = bool(payload.get("enabled", False))
                api_key = payload.get("api_key")
                base_url = payload.get("base_url")
                model = payload.get("model")
                result = self.server.service.set_ai_mode(
                    enabled=enabled,
                    api_key=str(api_key) if api_key is not None else None,
                    base_url=str(base_url) if base_url is not None else None,
                    model=str(model) if model is not None else None,
                )
            except ValueError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            self._write_json(result)
            return
        if parsed.path == "/api/policy":
            try:
                payload = self._read_json_body()
            except ValueError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            text = str(payload.get("text", ""))
            self._write_json(self.server.service.get_policy_analysis(text))
            return
        if parsed.path == "/api/tdx-preview":
            try:
                payload = self._read_json_body()
            except ValueError as exc:
                self._write_json({"error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            text = str(payload.get("text", ""))
            self._write_json(self.server.service.preview_tdx_import(text))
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

    def _read_json_body(self) -> dict[str, Any]:
        content_length = self._safe_int(self.headers.get("Content-Length", "0"), 0)
        raw_body = self.rfile.read(content_length) if content_length > 0 else b""
        if not raw_body:
            return {}
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Invalid JSON body: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("JSON body must be an object")
        return payload
