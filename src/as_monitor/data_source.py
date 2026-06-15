from __future__ import annotations

import contextlib
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, Sequence

from .models import BoardSnapshot, LeadingStockSnapshot, MarketContext, StockSnapshot


PROJECT_ROOT = Path(__file__).resolve().parents[2]
VENDOR_PATH = PROJECT_ROOT / ".vendor"


class DataSourceError(RuntimeError):
    """Raised when live market data cannot be fetched or normalized."""


def _to_float(value: Any, default: float = 0.0) -> float:
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "").replace("%", "")
    if not text or text == "-":
        return default
    multiplier = 1.0
    if text.endswith("\u4ebf"):
        multiplier = 100000000.0
        text = text[:-1]
    elif text.endswith("\u4e07"):
        multiplier = 10000.0
        text = text[:-1]
    try:
        return float(text) * multiplier
    except ValueError:
        return default


def _to_int(value: Any, default: int = 0) -> int:
    return int(round(_to_float(value, default)))


def _pick_first(row: dict[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in row and row[key] not in (None, ""):
            return row[key]
    return default


def _frame_to_rows(frame: Any) -> list[dict[str, Any]]:
    if frame is None:
        return []
    if hasattr(frame, "to_dict"):
        try:
            return list(frame.to_dict(orient="records"))
        except TypeError:
            pass
    if isinstance(frame, list):
        return [item for item in frame if isinstance(item, dict)]
    raise DataSourceError("Unsupported frame type. Expected pandas.DataFrame or list[dict].")


@dataclass(slots=True)
class BoardUniverseItem:
    name: str
    rank: int
    pct_change: float
    net_inflow_amount: float
    net_inflow_ratio: float
    board_type: str
    raw: dict[str, Any]


class TencentFinanceDataSource:
    """Tencent Finance source based on official rank and quote endpoints."""

    RANK_URL = "https://proxy.finance.qq.com/cgi/cgi-bin/rank/pt/getRank"
    QUOTE_URL = "https://qt.gtimg.cn/q="
    SEARCH_URL = "https://smartbox.gtimg.cn/s3/"

    def __init__(
        self,
        timeout: int = 12,
        constituent_source: Any | None = None,
        history_source: Any | None = None,
        history_cache_ttl: float = 300.0,
        board_scan_limit: int = 12,
        auto_constituents_from_history: bool = True,
    ) -> None:
        self.timeout = timeout
        self._cache: dict[str, dict[str, Any]] = {}
        self.history_source = history_source or self._build_default_history_source()
        self.constituent_source = constituent_source
        if auto_constituents_from_history and self.constituent_source is None and self.history_source is not None and hasattr(
            self.history_source, "fetch_board_constituents"
        ):
            self.constituent_source = self.history_source
        self.history_cache_ttl = max(0.0, float(history_cache_ttl))
        self.board_scan_limit = max(2, min(int(board_scan_limit), 20))
        self._stock_history_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._related_board_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    def fetch_board_flow_rank(
        self,
        sector_type: str = "\u884c\u4e1a\u677f\u5757",
        indicator: str = "\u70ed\u5ea6",
        count: int = 20,
    ) -> list[BoardUniverseItem]:
        board_type = self._resolve_board_type(sector_type)
        query = urllib.parse.urlencode(
            {
                "board_type": board_type,
                "sort_type": "priceRatio",
                "direct": "down",
                "offset": "0",
                "count": str(max(1, min(count, 200))),
            }
        )
        text = self._fetch_text(f"{self.RANK_URL}?{query}")
        payload = json.loads(text)
        if payload.get("code") != 0:
            raise DataSourceError(f"Unexpected Tencent rank response: {payload}")
        rows = payload.get("data", {}).get("rank_list", []) or []
        items: list[BoardUniverseItem] = []
        category = "concept" if board_type == "gn" else "industry"
        for index, row in enumerate(rows, start=1):
            name = str(row.get("name", "")).strip()
            if not name:
                continue
            leader = row.get("lzg") or {}
            turnover_wan = _to_float(row.get("turnover"))
            inflow_wan = _to_float(row.get("zljlr"))
            inflow_d5_wan = _to_float(row.get("zljlr_d5"))
            counts = self._parse_rise_count(str(row.get("zgb", "")))
            raw = {
                "leader_name": str(leader.get("name", "")).strip(),
                "leader_symbol": str(leader.get("code", "")).strip(),
                "leader_pct_change": _to_float(leader.get("zdf")),
                "leader_turnover_rate": 0.0,
                "leader_turnover_amount": 0.0,
                "proxy_advancing_count": counts["advancing_count"],
                "proxy_declining_count": counts["declining_count"],
                "proxy_flat_count": 0,
                "proxy_strong_up_count": 1 + int(_to_float(row.get("zdf")) >= 2.5),
                "proxy_limit_up_count": 1 if _to_float(leader.get("zdf")) >= 9.8 else 0,
                "consecutive_inflow_periods": self._estimate_inflow_periods(inflow_wan, inflow_d5_wan),
                "inflow_acceleration": self._estimate_inflow_acceleration(inflow_wan, inflow_d5_wan),
                "previous_rank": index + 2,
                "data_source": "tencent",
                "metrics_are_proxies": False,
            }
            self._cache[name] = raw
            items.append(
                BoardUniverseItem(
                    name=name,
                    rank=index,
                    pct_change=_to_float(row.get("zdf")),
                    net_inflow_amount=inflow_wan * 10000,
                    net_inflow_ratio=self._estimate_inflow_ratio(inflow_wan, turnover_wan),
                    board_type=category,
                    raw=raw,
                )
            )
        if not items:
            raise DataSourceError("Tencent rank endpoint returned no board rows.")
        return items

    def fetch_board_constituents(self, board_name: str, board_type: str, *, live: bool = True) -> list[dict[str, Any]]:
        if self.constituent_source is not None and hasattr(self.constituent_source, "fetch_board_constituents"):
            try:
                try:
                    rows = self.constituent_source.fetch_board_constituents(board_name, board_type, live=live)
                except TypeError:
                    # Constituent source predates the cache-only `live` flag.
                    rows = self.constituent_source.fetch_board_constituents(board_name, board_type)
                if rows:
                    return rows
            except Exception:
                pass
        cached = self._cache.get(board_name, {})
        leader_name = str(cached.get("leader_name", "")).strip()
        if not leader_name:
            return []
        return [
            {
                "\u540d\u79f0": leader_name,
                "\u4ee3\u7801": str(cached.get("leader_symbol", "")),
                "\u6da8\u8dcc\u5e45": _to_float(cached.get("leader_pct_change")),
                "\u6362\u624b\u7387": _to_float(cached.get("leader_turnover_rate")),
                "\u6210\u4ea4\u989d": _to_float(cached.get("leader_turnover_amount")),
            }
        ]

    def fetch_market_context(self) -> MarketContext:
        symbols = ["s_sh000001", "s_sz399001", "s_sz399006"]
        try:
            rows = self._fetch_quote_rows(symbols)
        except DataSourceError:
            return MarketContext()
        if not rows:
            return MarketContext()

        pct_values = [_to_float(row.get("pct_change")) for row in rows if row.get("pct_change") is not None]
        avg_change = sum(pct_values) / len(pct_values) if pct_values else 0.0
        advancing_ratio = _clamp(0.5 + avg_change / 10, 0.25, 0.75)
        return MarketContext(
            sh_index_level=_to_float(rows[0].get("price")) if rows else 0.0,
            index_pct_change=round(avg_change, 2),
            index_turnover_delta=0.0,
            limit_up_count=0,
            limit_down_count=0,
            advancing_ratio=advancing_ratio,
            risk_off=avg_change <= -1.0,
        )

    def fetch_stock_snapshot(self, query: str) -> StockSnapshot:
        resolved = self._resolve_stock_symbol(query)
        quote_rows = self._fetch_quote_rows([resolved["symbol"]])
        if not quote_rows:
            raise DataSourceError(f"Stock quote not found: {query}")
        quote = quote_rows[0]
        try:
            flow = self._fetch_stock_flow(resolved["symbol"])
        except DataSourceError:
            flow = {"main_net_inflow_amount": 0.0, "main_net_inflow_ratio": 0.0}
        try:
            history_context = self._fetch_stock_history_context(resolved["symbol"], flow)
        except Exception:
            history_context = self._build_history_fallback(flow)
        related_board_context = self._safe_related_board_context(resolved["symbol"])
        return StockSnapshot(
            name=resolved["name"] or str(quote.get("name", "")).strip() or query,
            symbol=resolved["symbol"],
            price=_to_float(quote.get("price")),
            change=_to_float(quote.get("change")),
            pct_change=_to_float(quote.get("pct_change")),
            open_price=_to_float(quote.get("open")),
            prev_close=_to_float(quote.get("prev_close")),
            high_price=_to_float(quote.get("high")),
            low_price=_to_float(quote.get("low")),
            volume=_to_float(quote.get("volume")),
            amount=_to_float(quote.get("amount")),
            turnover_rate=_to_float(quote.get("turnover_rate")),
            amplitude=_to_float(quote.get("amplitude")),
            pe_ratio=_to_float(quote.get("pe_ratio")),
            pb_ratio=_to_float(quote.get("pb_ratio")),
            float_market_cap=_to_float(quote.get("float_market_cap")),
            total_market_cap=_to_float(quote.get("total_market_cap")),
            main_net_inflow_amount=_to_float(flow.get("main_net_inflow_amount")),
            main_net_inflow_ratio=_to_float(flow.get("main_net_inflow_ratio")),
            data_source="tencent",
            **history_context,
            **related_board_context,
        )

    def _build_default_history_source(self) -> Any | None:
        try:
            return BaoStockDataSource(min_interval=0.0, max_retries=1)
        except Exception:
            try:
                return AKShareDataSource(min_interval=0.0, max_retries=1)
            except Exception:
                return None

    def _get_ttl_cache(self, cache: dict[str, tuple[float, dict[str, Any]]], key: str) -> dict[str, Any] | None:
        cached = cache.get(key)
        if cached is None:
            return None
        cached_at, payload = cached
        if self.history_cache_ttl > 0 and (time.monotonic() - cached_at) > self.history_cache_ttl:
            cache.pop(key, None)
            return None
        return dict(payload)

    def _set_ttl_cache(self, cache: dict[str, tuple[float, dict[str, Any]]], key: str, payload: dict[str, Any]) -> dict[str, Any]:
        cache[key] = (time.monotonic(), dict(payload))
        return payload

    def _call_history_source(self, func: Any, *, action: str) -> Any:
        if self.history_source is None:
            raise DataSourceError("Historical source is unavailable.")
        if hasattr(self.history_source, "_call_with_resilience"):
            return self.history_source._call_with_resilience(func, action=action)
        return func()

    def _fetch_stock_history_context(self, symbol: str, flow: dict[str, Any]) -> dict[str, Any]:
        cached = self._get_ttl_cache(self._stock_history_cache, symbol)
        if cached is not None:
            return cached

        fallback = self._build_history_fallback(flow)
        if self.history_source is None or not hasattr(self.history_source, "ak"):
            return self._set_ttl_cache(self._stock_history_cache, symbol, fallback)

        plain_code = self._plain_stock_code(symbol)
        market = self._stock_market(symbol)
        if not plain_code or not market:
            return self._set_ttl_cache(self._stock_history_cache, symbol, fallback)

        now = datetime.now()
        start_date = (now - timedelta(days=45)).strftime("%Y%m%d")
        end_date = now.strftime("%Y%m%d")
        history_sources: list[str] = []

        try:
            hist_frame = self._call_history_source(
                lambda: self.history_source.ak.stock_zh_a_hist(
                    symbol=plain_code,
                    period="daily",
                    start_date=start_date,
                    end_date=end_date,
                    adjust="qfq",
                    timeout=4,
                ),
                action=f"fetch stock history for {plain_code}",
            )
            hist_rows = _frame_to_rows(hist_frame)
        except Exception:
            hist_rows = []

        if hist_rows:
            history_sources.append("BaoStock日线" if "bao" in self.history_source.__class__.__name__.lower() else "AKShare日线")
            closes = [_to_float(_pick_first(row, "收盘", "close")) for row in hist_rows]
            highs = [_to_float(_pick_first(row, "最高", "high")) for row in hist_rows]
            lows = [_to_float(_pick_first(row, "最低", "low")) for row in hist_rows]
            volumes = [_to_float(_pick_first(row, "成交量", "volume")) for row in hist_rows]
            pct_changes = [_to_float(_pick_first(row, "涨跌幅", "pct_change")) for row in hist_rows]

            latest_close = closes[-1] if closes else 0.0
            ma5 = self._average_tail(closes, 5)
            ma10 = self._average_tail(closes, 10)
            payload = {
                "recent_5d_change": self._window_change(closes, 5),
                "recent_10d_change": self._window_change(closes, 10),
                "up_days_5d": self._count_positive_tail(pct_changes, 5),
                "up_days_10d": self._count_positive_tail(pct_changes, 10),
                "volume_ratio_5d": self._volume_ratio(volumes, 5),
                "volume_ratio_10d": self._volume_ratio(volumes, 10),
                "price_above_ma5": bool(ma5 and latest_close >= ma5),
                "price_above_ma10": bool(ma10 and latest_close >= ma10),
                "breakout_5d_high": self._is_breakout(latest_close, highs, 5),
                "breakout_10d_high": self._is_breakout(latest_close, highs, 10),
                "history_ready": len(hist_rows) >= 10,
            }
            payload.update(_compute_technicals(closes, highs, lows, volumes))
        else:
            payload = {
                "recent_5d_change": fallback["recent_5d_change"],
                "recent_10d_change": fallback["recent_10d_change"],
                "up_days_5d": fallback["up_days_5d"],
                "up_days_10d": fallback["up_days_10d"],
                "volume_ratio_5d": fallback["volume_ratio_5d"],
                "volume_ratio_10d": fallback["volume_ratio_10d"],
                "price_above_ma5": fallback["price_above_ma5"],
                "price_above_ma10": fallback["price_above_ma10"],
                "breakout_5d_high": fallback["breakout_5d_high"],
                "breakout_10d_high": fallback["breakout_10d_high"],
                "history_ready": False,
            }

        try:
            fund_frame = self._call_history_source(
                lambda: self.history_source.ak.stock_individual_fund_flow(stock=plain_code, market=market),
                action=f"fetch fund flow history for {plain_code}",
            )
            fund_rows = _frame_to_rows(fund_frame)
        except Exception:
            fund_rows = []

        if fund_rows:
            history_sources.append("AKShare资金流")
            net_values = [_to_float(_pick_first(row, "主力净流入-净额", "主力净流入")) for row in fund_rows]
            ratio_values = [_to_float(_pick_first(row, "主力净流入-净占比", "主力净流入净占比")) for row in fund_rows]
            continuity_score = self._score_capital_continuity(net_values, ratio_values, flow)
        else:
            continuity_score = self._score_capital_continuity([], [], flow)

        payload["capital_continuity_score"] = continuity_score
        payload["capital_continuity_label"] = self._label_capital_continuity(continuity_score, fund_rows)
        payload["history_source"] = " + ".join(history_sources) if history_sources else fallback["history_source"]
        if fund_rows:
            payload["history_ready"] = bool(payload["history_ready"])

        fundamentals = self._fetch_stock_fundamentals_safe(symbol)
        if fundamentals:
            payload.update(fundamentals)

        return self._set_ttl_cache(self._stock_history_cache, symbol, {**fallback, **payload})

    def _fetch_stock_fundamentals_safe(self, symbol: str) -> dict[str, Any]:
        source = self.history_source
        if source is None or not hasattr(source, "fetch_stock_fundamentals"):
            return {}
        plain_code = self._plain_stock_code(symbol)
        if not plain_code:
            return {}
        try:
            data = source.fetch_stock_fundamentals(symbol, plain_code)
        except Exception:
            return {}
        if not data or not data.get("fundamental_ready"):
            return {}
        data["fundamental_label"] = self._label_fundamental(
            _to_float(data.get("net_profit_yoy")), _to_float(data.get("roe")), True
        )
        return data

    def _label_fundamental(self, net_profit_yoy: float, roe: float, ready: bool) -> str:
        if not ready:
            return "待确认"
        if net_profit_yoy >= 30:
            return "业绩高增"
        if net_profit_yoy >= 10:
            return "业绩稳增"
        if net_profit_yoy >= 0:
            return "业绩平稳"
        if net_profit_yoy >= -20:
            return "业绩下滑"
        return "业绩大幅下滑"

    def _safe_related_board_context(self, symbol: str) -> dict[str, Any]:
        """Best-effort related-board lookup that never raises.

        The stock page must always load, so any failure (no constituent source,
        network error, unexpected payload) degrades silently to an empty result.
        Latency is bounded inside ``_fetch_related_board_context`` by a time budget.
        """
        empty = {"related_board_names": [], "related_board_score": 0.0}
        if self.constituent_source is None:
            cached = self._get_ttl_cache(self._related_board_cache, symbol)
            return cached or empty
        try:
            return self._fetch_related_board_context(symbol)
        except Exception:
            return empty

    def _fetch_related_board_context(self, symbol: str, *, time_budget: float = 2.0) -> dict[str, Any]:
        cached = self._get_ttl_cache(self._related_board_cache, symbol)
        if cached is not None:
            return cached
        empty = {"related_board_names": [], "related_board_score": 0.0}
        if self.constituent_source is None or not hasattr(self.constituent_source, "fetch_board_constituents"):
            return self._set_ttl_cache(self._related_board_cache, symbol, empty)

        deadline = time.monotonic() + max(0.0, time_budget)
        plain_code = self._plain_stock_code(symbol)
        matches: dict[str, float] = {}
        budget_exceeded = False
        for sector_type in ("行业板块", "概念板块"):
            if time.monotonic() >= deadline:
                budget_exceeded = True
                break
            try:
                items = self.fetch_board_flow_rank(sector_type=sector_type, count=self.board_scan_limit)
            except Exception:
                continue
            for item in items:
                if time.monotonic() >= deadline:
                    budget_exceeded = True
                    break
                try:
                    # Cache-only: related-board enrichment must never block the
                    # synchronous stock request on a live constituent fetch.
                    constituents = self.fetch_board_constituents(item.name, item.board_type, live=False)
                except Exception:
                    continue
                if any(self._constituent_matches_symbol(row, plain_code) for row in constituents):
                    matches[item.name] = max(matches.get(item.name, 0.0), self._score_related_board(item))
            if budget_exceeded:
                break

        if not matches:
            # Don't cache a result that was cut short by the budget — allow a later retry.
            if budget_exceeded:
                return empty
            return self._set_ttl_cache(self._related_board_cache, symbol, empty)

        sorted_matches = sorted(matches.items(), key=lambda item: item[1], reverse=True)
        payload = {
            "related_board_names": [name for name, _ in sorted_matches[:3]],
            "related_board_score": round(sum(score for _, score in sorted_matches[:3]) / min(len(sorted_matches), 3), 1),
        }
        return self._set_ttl_cache(self._related_board_cache, symbol, payload)

    def _build_history_fallback(self, flow: dict[str, Any]) -> dict[str, Any]:
        inflow_ratio = _to_float(flow.get("main_net_inflow_ratio"))
        inflow_amount = _to_float(flow.get("main_net_inflow_amount"))
        base_score = 48.0
        if inflow_amount > 0:
            base_score += _clamp(inflow_ratio, 0.0, 12.0) * 2
        elif inflow_amount < 0:
            base_score -= _clamp(abs(inflow_ratio), 0.0, 10.0) * 2
        base_score = round(_clamp(base_score, 18.0, 78.0), 1)
        return {
            "recent_5d_change": 0.0,
            "recent_10d_change": 0.0,
            "up_days_5d": 0,
            "up_days_10d": 0,
            "volume_ratio_5d": 1.0,
            "volume_ratio_10d": 1.0,
            "price_above_ma5": False,
            "price_above_ma10": False,
            "breakout_5d_high": False,
            "breakout_10d_high": False,
            "capital_continuity_score": base_score,
            "capital_continuity_label": self._label_capital_continuity(base_score, []),
            "history_source": "fallback",
            "history_ready": False,
        }

    def _plain_stock_code(self, symbol: str) -> str:
        digits = "".join(char for char in str(symbol) if char.isdigit())
        return digits[-6:] if len(digits) >= 6 else digits

    def _stock_market(self, symbol: str) -> str:
        normalized = str(symbol).lower()
        if normalized.startswith("sh"):
            return "sh"
        if normalized.startswith("sz"):
            return "sz"
        if normalized.startswith("bj"):
            return "bj"
        return ""

    def _average_tail(self, values: list[float], window: int) -> float:
        if len(values) < window or window <= 0:
            return 0.0
        chunk = values[-window:]
        return sum(chunk) / window if chunk else 0.0

    def _window_change(self, closes: list[float], window: int) -> float:
        if len(closes) <= window:
            return 0.0
        base = closes[-(window + 1)]
        latest = closes[-1]
        if base <= 0:
            return 0.0
        return round((latest / base - 1) * 100, 2)

    def _count_positive_tail(self, values: list[float], window: int) -> int:
        return sum(1 for value in values[-window:] if value > 0)

    def _volume_ratio(self, values: list[float], window: int) -> float:
        if len(values) <= window:
            return 1.0
        base = values[-window - 1 : -1]
        average = sum(base) / len(base) if base else 0.0
        if average <= 0:
            return 1.0
        return round(values[-1] / average, 2)

    def _is_breakout(self, latest_close: float, highs: list[float], window: int) -> bool:
        if len(highs) <= window:
            return False
        previous_high = max(highs[-window - 1 : -1])
        return latest_close >= previous_high > 0

    def _score_capital_continuity(
        self,
        net_values: list[float],
        ratio_values: list[float],
        flow: dict[str, Any],
    ) -> float:
        if not net_values:
            today_ratio = _to_float(flow.get("main_net_inflow_ratio"))
            today_amount = _to_float(flow.get("main_net_inflow_amount"))
            fallback = 45.0 + (_clamp(today_ratio, -10.0, 10.0) * 2.0)
            if today_amount > 0:
                fallback += 8.0
            elif today_amount < 0:
                fallback -= 8.0
            return round(_clamp(fallback, 15.0, 80.0), 1)

        recent_5 = net_values[-5:]
        recent_10 = net_values[-10:]
        ratio_5 = ratio_values[-5:] if ratio_values else []
        positive_5 = sum(1 for value in recent_5 if value > 0)
        positive_10 = sum(1 for value in recent_10 if value > 0)
        avg_ratio_5 = (sum(ratio_5) / len(ratio_5)) if ratio_5 else 0.0
        streak = 0
        for value in reversed(net_values):
            if value > 0:
                streak += 1
            else:
                break
        score = 0.0
        score += positive_5 / max(len(recent_5), 1) * 42
        score += positive_10 / max(len(recent_10), 1) * 20
        score += _clamp(avg_ratio_5 / 8 * 18, -10, 18)
        score += _clamp(streak / 4 * 12, 0, 12)
        if _to_float(flow.get("main_net_inflow_amount")) > 0:
            score += 6.0
        elif _to_float(flow.get("main_net_inflow_amount")) < 0:
            score -= 6.0
        return round(_clamp(score, 5.0, 95.0), 1)

    def _label_capital_continuity(self, score: float, fund_rows: list[dict[str, Any]]) -> str:
        if score >= 78:
            return "持续流入"
        if score >= 60:
            return "偏强流入"
        if score >= 42:
            return "震荡分歧" if fund_rows else "待确认"
        if score >= 26:
            return "承接偏弱"
        return "连续流出"

    def _constituent_matches_symbol(self, row: dict[str, Any], plain_code: str) -> bool:
        code = self._plain_stock_code(str(_pick_first(row, "代码", "股票代码", "证券代码", default="")))
        return bool(code and plain_code and code == plain_code)

    def _score_related_board(self, item: BoardUniverseItem) -> float:
        score = 0.0
        score += _clamp((self.board_scan_limit + 2 - min(item.rank, self.board_scan_limit + 2)) / (self.board_scan_limit + 1) * 38, 0, 38)
        score += _clamp(max(item.pct_change, 0.0) / 6 * 28, 0, 28)
        score += _clamp(max(item.net_inflow_ratio, 0.0) / 8 * 20, 0, 20)
        if item.net_inflow_amount > 0:
            score += 10.0
        return round(_clamp(score, 0.0, 100.0), 1)

    def _fetch_text(self, url: str) -> str:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Referer": "https://stockapp.finance.qq.com/",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                charset = response.headers.get_content_charset() or "utf-8"
                return response.read().decode(charset, errors="ignore")
        except (urllib.error.HTTPError, urllib.error.URLError) as exc:
            raise DataSourceError(f"Failed to fetch Tencent page: {exc}") from exc

    def _resolve_board_type(self, sector_type: str) -> str:
        normalized = sector_type.lower()
        if "concept" in normalized or "\u6982\u5ff5" in sector_type:
            return "gn"
        if "\u4e00\u7ea7" in sector_type or "first" in normalized:
            return "hy"
        return "hy2"

    def _parse_rise_count(self, raw: str) -> dict[str, int]:
        if "/" not in raw:
            return {"advancing_count": 0, "declining_count": 0}
        left, right = raw.split("/", 1)
        advancing = _to_int(left)
        total = _to_int(right)
        declining = max(0, total - advancing)
        return {"advancing_count": advancing, "declining_count": declining}

    def _estimate_inflow_ratio(self, inflow_wan: float, turnover_wan: float) -> float:
        if turnover_wan <= 0:
            return 0.0
        return inflow_wan / turnover_wan * 100

    def _estimate_inflow_periods(self, inflow_wan: float, inflow_d5_wan: float) -> int:
        if inflow_wan <= 0:
            return 0
        if inflow_d5_wan > 0:
            return 3
        return 1

    def _estimate_inflow_acceleration(self, inflow_wan: float, inflow_d5_wan: float) -> float:
        if inflow_wan <= 0:
            return 0.0
        if inflow_d5_wan <= 0:
            return 0.6
        daily_average = inflow_d5_wan / 5
        if abs(daily_average) < 1:
            return 0.0
        return _clamp((inflow_wan - daily_average) / abs(daily_average), 0.0, 1.0)

    def _resolve_stock_symbol(self, query: str) -> dict[str, str]:
        text = str(query).strip()
        if not text:
            raise DataSourceError("Stock query is required.")
        normalized = text.lower().replace(" ", "")
        if normalized.startswith(("sh", "sz", "bj")) and len(normalized) >= 8:
            return {"symbol": normalized, "name": ""}
        if normalized.isdigit() and len(normalized) == 6:
            market = "sh" if normalized.startswith(("5", "6", "9")) else "sz"
            return {"symbol": f"{market}{normalized}", "name": ""}

        search_url = f"{self.SEARCH_URL}?v=2&t=all&c=1&q={urllib.parse.quote(text)}"
        response = self._fetch_search_text(search_url)
        candidates = self._parse_search_candidates(response)
        if not candidates:
            raise DataSourceError(f"Stock not found: {query}")

        exact = next(
            (
                item
                for item in candidates
                if item["code"] == normalized
                or item["symbol"] == normalized
                or self._normalize_search_text(item["name"]) == self._normalize_search_text(text)
            ),
            None,
        )
        picked = exact or candidates[0]
        return {"symbol": picked["symbol"], "name": picked["name"]}

    def _fetch_search_text(self, url: str) -> str:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Referer": "https://gu.qq.com/",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return response.read().decode("gbk", errors="ignore")
        except (urllib.error.HTTPError, urllib.error.URLError) as exc:
            raise DataSourceError(f"Failed to search stock: {exc}") from exc

    @staticmethod
    def _decode_unicode_escapes(text: str) -> str:
        r"""把腾讯搜索返回里的 ``\uXXXX`` 字面转义解码回中文；不影响已是中文的部分。"""
        if "\\u" not in text:
            return text
        out: list[str] = []
        i = 0
        n = len(text)
        while i < n:
            if text[i] == "\\" and i + 6 <= n and text[i + 1] == "u":
                hexs = text[i + 2 : i + 6]
                try:
                    out.append(chr(int(hexs, 16)))
                    i += 6
                    continue
                except ValueError:
                    pass
            out.append(text[i])
            i += 1
        return "".join(out)

    def _parse_search_candidates(self, payload: str) -> list[dict[str, str]]:
        if '"' not in payload:
            return []
        raw = payload.split('"', 1)[1].rsplit('"', 1)[0]
        if not raw:
            return []
        # 搜索接口名字常为 \uXXXX 转义，先解码回中文，否则取到的"名字"是字面 \u 字符。
        raw = self._decode_unicode_escapes(raw)
        candidates: list[dict[str, str]] = []
        for chunk in raw.split("^"):
            parts = [part.strip() for part in chunk.split("~")]
            if len(parts) < 3:
                continue
            market = parts[0].lower()
            code = parts[1]
            if market not in {"sh", "sz", "bj"} or not code.isdigit():
                continue
            name = next((part for part in reversed(parts) if part and any("\u4e00" <= char <= "\u9fff" for char in part)), "")
            if not name:
                name = parts[2]
            candidates.append(
                {
                    "symbol": f"{market}{code}",
                    "code": code,
                    "name": name,
                }
            )
        return candidates

    def _normalize_search_text(self, value: str) -> str:
        return "".join(str(value).strip().lower().split())

    def _fetch_stock_flow(self, symbol: str) -> dict[str, float]:
        payload = self._fetch_text(f"{self.QUOTE_URL}ff_{urllib.parse.quote(symbol)}")
        for chunk in payload.split(";"):
            chunk = chunk.strip()
            if not chunk or "=" not in chunk:
                continue
            _, right = chunk.split("=", 1)
            values = right.strip().strip('"').split("~")
            if len(values) < 5:
                continue
            return {
                "main_net_inflow_amount": _to_float(values[3]) * 10000,
                "main_net_inflow_ratio": _to_float(values[4]),
            }
        return {"main_net_inflow_amount": 0.0, "main_net_inflow_ratio": 0.0}

    def _fetch_quote_rows(self, symbols: Sequence[str]) -> list[dict[str, Any]]:
        if not symbols:
            return []
        query = urllib.parse.quote(",".join(symbols))
        payload = self._fetch_text(f"{self.QUOTE_URL}{query}")
        rows: list[dict[str, Any]] = []
        for chunk in payload.split(";"):
            chunk = chunk.strip()
            if not chunk or "=" not in chunk:
                continue
            left, right = chunk.split("=", 1)
            symbol = left.replace("v_", "").strip()
            values = right.strip().strip('"').split("~")
            if len(values) < 6:
                continue
            if symbol.startswith("s_"):
                rows.append(
                    {
                        "symbol": symbol,
                        "name": values[1] if len(values) > 1 else symbol,
                        "price": _to_float(values[3] if len(values) > 3 else 0),
                        "change": _to_float(values[4] if len(values) > 4 else 0),
                        "pct_change": _to_float(values[5] if len(values) > 5 else 0),
                        "volume": _to_float(values[6] if len(values) > 6 else 0),
                        "amount": _to_float(values[7] if len(values) > 7 else 0),
                    }
                )
                continue

            rows.append(
                {
                    "symbol": symbol,
                    "name": values[1] if len(values) > 1 else symbol,
                    "price": _to_float(values[3] if len(values) > 3 else 0),
                    "prev_close": _to_float(values[4] if len(values) > 4 else 0),
                    "open": _to_float(values[5] if len(values) > 5 else 0),
                    "volume": _to_float(values[6] if len(values) > 6 else 0),
                    "amount": _to_float(values[37] if len(values) > 37 else 0) * 10000,
                    "change": _to_float(values[31] if len(values) > 31 else 0),
                    "pct_change": _to_float(values[32] if len(values) > 32 else 0),
                    "high": _to_float(values[33] if len(values) > 33 else 0),
                    "low": _to_float(values[34] if len(values) > 34 else 0),
                    "turnover_rate": _to_float(values[38] if len(values) > 38 else 0),
                    "pe_ratio": _to_float(values[39] if len(values) > 39 else 0),
                    "amplitude": _to_float(values[43] if len(values) > 43 else 0),
                    "float_market_cap": _to_float(values[44] if len(values) > 44 else 0) * 100000000,
                    "total_market_cap": _to_float(values[45] if len(values) > 45 else 0) * 100000000,
                    "pb_ratio": _to_float(values[46] if len(values) > 46 else 0),
                }
            )
        return rows


class BaoStockDataSource:
    """BaoStock wrapper used for daily history fallback and replay context."""

    class _BaoStockFacade:
        def __init__(self, owner: "BaoStockDataSource") -> None:
            self._owner = owner

        def stock_zh_a_hist(
            self,
            *,
            symbol: str,
            period: str = "daily",
            start_date: str = "",
            end_date: str = "",
            adjust: str = "qfq",
            timeout: int = 4,
        ) -> list[dict[str, Any]]:
            return self._owner.fetch_stock_history_rows(
                symbol=symbol,
                plain_code=symbol,
                start_date=start_date,
                end_date=end_date,
            )

        def stock_individual_fund_flow(self, *, stock: str, market: str) -> list[dict[str, Any]]:
            return []

    def __init__(
        self,
        bs_module: Any | None = None,
        *,
        min_interval: float = 1.0,
        max_retries: int = 2,
        sleep_fn: Any | None = None,
        clock_fn: Any | None = None,
    ) -> None:
        if bs_module is None:
            try:
                import baostock as bs_module  # type: ignore
            except ImportError as exc:
                if VENDOR_PATH.exists():
                    sys.path.insert(0, str(VENDOR_PATH))
                    try:
                        import baostock as bs_module  # type: ignore
                    except ImportError:
                        raise DataSourceError(
                            "BaoStock is not installed. Run `pip install baostock` first."
                        ) from exc
                else:
                    raise DataSourceError(
                        "BaoStock is not installed. Run `pip install baostock` first."
                    ) from exc
        self.bs = bs_module
        self.ak = self._BaoStockFacade(self)
        self.min_interval = max(0.0, float(min_interval))
        self.max_retries = max(1, int(max_retries))
        self.sleep_fn = sleep_fn or time.sleep
        self.clock_fn = clock_fn or time.monotonic
        self._last_request_at = 0.0
        self._logged_in = False

    def fetch_stock_fundamentals(self, symbol: str, plain_code: str) -> dict[str, Any]:
        """拉取最新一期季报基本面(净利同比、ROE、净利率)。

        从当前季度往前最多回看 5 个季度，取第一个有数据的(应对季报披露滞后)。
        best-effort：任何失败返回 {}，调用方降级。
        """
        market = self._market_for_symbol(symbol, plain_code)
        if market not in {"sh", "sz"}:
            return {}
        code = f"{market}.{plain_code}"
        now = datetime.now()
        year, quarter = now.year, (now.month - 1) // 3 + 1
        candidates: list[tuple[int, int]] = []
        for _ in range(5):
            candidates.append((year, quarter))
            quarter -= 1
            if quarter == 0:
                quarter, year = 4, year - 1
        for cand_year, cand_quarter in candidates:
            try:
                profit_rows = self._call_with_resilience(
                    lambda y=cand_year, q=cand_quarter: self._query_financial_rows(self.bs.query_profit_data, code, y, q),
                    action=f"fetch profit {code} {cand_year}Q{cand_quarter}",
                )
            except Exception:
                continue
            if not profit_rows:
                continue
            profit = profit_rows[-1]
            try:
                growth_rows = self._call_with_resilience(
                    lambda y=cand_year, q=cand_quarter: self._query_financial_rows(self.bs.query_growth_data, code, y, q),
                    action=f"fetch growth {code} {cand_year}Q{cand_quarter}",
                )
            except Exception:
                growth_rows = []
            growth = growth_rows[-1] if growth_rows else {}
            return {
                "roe": round(_to_float(profit.get("roeAvg")) * 100, 2),
                "net_profit_yoy": round(_to_float(growth.get("YOYPNI")) * 100, 2),
                "revenue_yoy": round(_to_float(growth.get("YOYNI")) * 100, 2),
                "report_period": str(profit.get("statDate", "")).strip(),
                "fundamental_ready": True,
            }
        return {}

    def fetch_kline(
        self,
        *,
        symbol: str,
        plain_code: str,
        frequency: str = "d",
        start_date: str,
        end_date: str,
    ) -> list[dict[str, Any]]:
        """通用多周期 K 线:frequency = d(日)/w(周)/30(30分钟)等。best-effort。

        分钟线字段含 time、无 pctChg;日/周线含 turn/pctChg。统一返回原始字段 dict。
        """
        market = self._market_for_symbol(symbol, plain_code)
        if market not in {"sh", "sz"}:
            return []
        code = f"{market}.{plain_code}"
        if frequency in {"5", "15", "30", "60"}:
            fields = "date,time,open,high,low,close,volume,amount"
            adjustflag = "3"
        else:
            fields = "date,open,high,low,close,volume,amount,turn,pctChg"
            adjustflag = "2"
        return self._call_with_resilience(
            lambda: self._query_kline(code, fields, start_date, end_date, frequency, adjustflag),
            action=f"fetch {frequency} kline for {code}",
        )

    def _query_kline(
        self, code: str, fields: str, start_date: str, end_date: str, frequency: str, adjustflag: str
    ) -> list[dict[str, Any]]:
        self._ensure_login()
        result = self.bs.query_history_k_data_plus(
            code,
            fields,
            start_date=self._normalize_date(start_date),
            end_date=self._normalize_date(end_date),
            frequency=frequency,
            adjustflag=adjustflag,
        )
        if str(getattr(result, "error_code", "0")) != "0":
            raise DataSourceError(f"BaoStock kline query failed: {getattr(result, 'error_msg', '?')}")
        rows: list[dict[str, Any]] = []
        while getattr(result, "next")() and getattr(result, "error_code", "0") == "0":
            rows.append(dict(zip(getattr(result, "fields", []), getattr(result, "get_row_data")())))
        return rows

    def _query_financial_rows(self, query_fn: Any, code: str, year: int, quarter: int) -> list[dict[str, Any]]:
        self._ensure_login()
        result = query_fn(code=code, year=year, quarter=quarter)
        if str(getattr(result, "error_code", "0")) != "0":
            raise DataSourceError(f"BaoStock financial query failed: {getattr(result, 'error_msg', '?')}")
        rows: list[dict[str, Any]] = []
        while getattr(result, "next")() and getattr(result, "error_code", "0") == "0":
            rows.append(dict(zip(getattr(result, "fields", []), getattr(result, "get_row_data")())))
        return rows

    def fetch_stock_history_rows(
        self,
        *,
        symbol: str,
        plain_code: str,
        start_date: str,
        end_date: str,
    ) -> list[dict[str, Any]]:
        market = self._market_for_symbol(symbol, plain_code)
        if market not in {"sh", "sz"}:
            return []
        code = f"{market}.{plain_code}"
        rows = self._call_with_resilience(
            lambda: self._query_history_rows(
                code=code,
                start_date=start_date,
                end_date=end_date,
                adjustflag="2",
            ),
            action=f"fetch BaoStock history for {code}",
        )
        return rows

    def fetch_stock_fund_flow_rows(
        self,
        *,
        symbol: str,
        plain_code: str,
        market: str,
    ) -> list[dict[str, Any]]:
        return []

    def _query_history_rows(
        self,
        *,
        code: str,
        start_date: str,
        end_date: str,
        adjustflag: str,
    ) -> list[dict[str, Any]]:
        self._ensure_login()
        result = self.bs.query_history_k_data_plus(
            code,
            "date,code,open,high,low,close,preclose,volume,amount,turn,pctChg",
            start_date=self._normalize_date(start_date),
            end_date=self._normalize_date(end_date),
            frequency="d",
            adjustflag=adjustflag,
        )
        error_code = str(getattr(result, "error_code", "0"))
        if error_code != "0":
            raise DataSourceError(f"BaoStock history query failed: {getattr(result, 'error_msg', error_code)}")

        rows: list[dict[str, Any]] = []
        while getattr(result, "next")() and getattr(result, "error_code", "0") == "0":
            row = dict(zip(getattr(result, "fields", []), getattr(result, "get_row_data")()))
            rows.append(
                {
                    "日期": row.get("date", ""),
                    "代码": row.get("code", ""),
                    "开盘": row.get("open", ""),
                    "最高": row.get("high", ""),
                    "最低": row.get("low", ""),
                    "收盘": row.get("close", ""),
                    "前收": row.get("preclose", ""),
                    "成交量": row.get("volume", ""),
                    "成交额": row.get("amount", ""),
                    "换手率": row.get("turn", ""),
                    "涨跌幅": row.get("pctChg", ""),
                    "close": row.get("close", ""),
                    "high": row.get("high", ""),
                    "volume": row.get("volume", ""),
                    "pct_change": row.get("pctChg", ""),
                }
            )
        return rows

    def _normalize_date(self, value: str) -> str:
        text = str(value or "").strip()
        if len(text) == 8 and text.isdigit():
            return f"{text[:4]}-{text[4:6]}-{text[6:]}"
        return text

    def _market_for_symbol(self, symbol: str, plain_code: str) -> str:
        normalized = str(symbol).lower()
        if normalized.startswith(("sh", "sz")):
            return normalized[:2]
        if plain_code.startswith(("5", "6", "9")):
            return "sh"
        return "sz"

    def _ensure_login(self) -> None:
        if self._logged_in:
            return
        with contextlib.redirect_stdout(io.StringIO()):
            login_result = self.bs.login()
        if str(getattr(login_result, "error_code", "0")) != "0":
            raise DataSourceError(f"BaoStock login failed: {getattr(login_result, 'error_msg', 'unknown error')}")
        self._logged_in = True

    def _respect_rate_limit(self) -> None:
        if self.min_interval <= 0:
            return
        now = self.clock_fn()
        elapsed = now - self._last_request_at
        if self._last_request_at > 0 and elapsed < self.min_interval:
            self.sleep_fn(self.min_interval - elapsed)

    def _call_with_resilience(self, func: Any, *, action: str) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.max_retries):
            self._respect_rate_limit()
            try:
                result = func()
                self._last_request_at = self.clock_fn()
                return result
            except Exception as exc:
                self._last_request_at = self.clock_fn()
                last_error = exc
                if attempt >= self.max_retries - 1:
                    break
                backoff = self.min_interval + (attempt * 0.8)
                self.sleep_fn(backoff)
        raise DataSourceError(f"BaoStock failed to {action} after {self.max_retries} attempts: {last_error}")


class AKShareDataSource:
    """Optional AKShare wrapper retained for future use."""

    def __init__(
        self,
        ak_module: Any | None = None,
        *,
        min_interval: float = 3.0,
        max_retries: int = 3,
        constituent_cache_ttl: float = 900.0,
        disk_cache_ttl: float = 86400.0,
        persistent_cache_path: str | Path | None = None,
        post_close_time: tuple[int, int] = (15, 10),
        sleep_fn: Any | None = None,
        clock_fn: Any | None = None,
        now_fn: Any | None = None,
    ) -> None:
        if ak_module is None:
            try:
                import akshare as ak_module  # type: ignore
            except ImportError as exc:
                raise DataSourceError(
                    "AKShare is not installed. Run `pip install akshare --upgrade` first."
                ) from exc
        self.ak = ak_module
        self.min_interval = max(0.0, float(min_interval))
        self.max_retries = max(1, int(max_retries))
        self.constituent_cache_ttl = max(0.0, float(constituent_cache_ttl))
        self.disk_cache_ttl = max(0.0, float(disk_cache_ttl))
        self.post_close_time = dt_time(hour=post_close_time[0], minute=post_close_time[1])
        self.sleep_fn = sleep_fn or time.sleep
        self.clock_fn = clock_fn or time.monotonic
        self.now_fn = now_fn or datetime.now
        self._last_request_at = 0.0
        self._constituent_cache: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}
        self._persistent_cache_path = Path(persistent_cache_path) if persistent_cache_path else (
            Path(__file__).resolve().parents[2] / "data_cache" / "akshare_constituents.json"
        )
        self._persistent_cache_loaded = False
        self._persistent_cache: dict[str, dict[str, Any]] = {}

    def fetch_board_flow_rank(self, sector_type: str = "\u6982\u5ff5\u8d44\u91d1\u6d41", indicator: str = "\u4eca\u65e5") -> list[BoardUniverseItem]:
        try:
            frame = self._call_with_resilience(
                lambda: self.ak.stock_sector_fund_flow_rank(indicator=indicator, sector_type=sector_type),
                action="fetch board flow rank",
            )
        except Exception as exc:
            raise DataSourceError(f"Failed to fetch board flow rank: {exc}") from exc

        rows = _frame_to_rows(frame)
        items: list[BoardUniverseItem] = []
        board_type = "concept" if "\u6982\u5ff5" in sector_type else "industry"
        for index, row in enumerate(rows, start=1):
            name = str(_pick_first(row, "\u540d\u79f0", "\u677f\u5757\u540d\u79f0", default="")).strip()
            if not name:
                continue
            items.append(
                BoardUniverseItem(
                    name=name,
                    rank=_to_int(_pick_first(row, "\u5e8f\u53f7", "\u6392\u540d", default=index), index),
                    pct_change=_to_float(_pick_first(row, "\u4eca\u65e5\u6da8\u8dcc\u5e45", "\u6da8\u8dcc\u5e45")),
                    net_inflow_amount=_to_float(
                        _pick_first(row, "\u4eca\u65e5\u4e3b\u529b\u51c0\u6d41\u5165-\u51c0\u989d", "\u4e3b\u529b\u51c0\u6d41\u5165-\u51c0\u989d", "\u4e3b\u529b\u51c0\u6d41\u5165")
                    ),
                    net_inflow_ratio=_to_float(
                        _pick_first(row, "\u4eca\u65e5\u4e3b\u529b\u51c0\u6d41\u5165-\u51c0\u5360\u6bd4", "\u4e3b\u529b\u51c0\u6d41\u5165-\u51c0\u5360\u6bd4", "\u4e3b\u529b\u51c0\u6d41\u5165\u51c0\u5360\u6bd4")
                    ),
                    board_type=board_type,
                    raw={"data_source": "akshare", "metrics_are_proxies": False},
                )
            )
        return items

    def fetch_board_constituents(self, board_name: str, board_type: str, *, live: bool = True) -> list[dict[str, Any]]:
        cache_key = (board_type, board_name)
        cached_rows = self._get_cached_constituents(cache_key)
        if cached_rows is not None:
            return cached_rows
        disk_cached_rows = self._get_persistent_cached_constituents(cache_key)
        if disk_cached_rows is not None:
            self._constituent_cache[cache_key] = (self.clock_fn(), disk_cached_rows)
            return disk_cached_rows
        if not live:
            # Cache-only mode (used to enrich a stock with related boards): never
            # block on a live network call. Fall back to stale disk cache if any —
            # board membership changes slowly, so a stale list is still useful —
            # otherwise return empty and let the page render without it.
            stale_rows = self._get_persistent_cached_constituents(cache_key, allow_stale=True)
            if stale_rows is not None:
                self._constituent_cache[cache_key] = (self.clock_fn(), stale_rows)
                return stale_rows
            return []
        if not self._should_attempt_live_fetch():
            return []
        try:
            if board_type == "industry":
                frame = self._call_with_resilience(
                    lambda: self.ak.stock_board_industry_cons_em(symbol=board_name),
                    action=f"fetch constituents for {board_name}",
                )
            else:
                frame = self._call_with_resilience(
                    lambda: self.ak.stock_board_concept_cons_em(symbol=board_name),
                    action=f"fetch constituents for {board_name}",
                )
        except Exception as exc:
            stale_rows = self._get_persistent_cached_constituents(cache_key, allow_stale=True)
            if stale_rows is not None:
                self._constituent_cache[cache_key] = (self.clock_fn(), stale_rows)
                return stale_rows
            raise DataSourceError(f"Failed to fetch constituents for {board_name}: {exc}") from exc
        rows = _frame_to_rows(frame)
        self._constituent_cache[cache_key] = (self.clock_fn(), rows)
        self._save_persistent_cached_constituents(cache_key, rows)
        return rows

    def fetch_market_context(self) -> MarketContext:
        if not hasattr(self.ak, "stock_zh_a_spot_em"):
            return MarketContext()
        try:
            rows = _frame_to_rows(
                self._call_with_resilience(
                    lambda: self.ak.stock_zh_a_spot_em(),
                    action="fetch market spot",
                )
            )
        except Exception as exc:
            raise DataSourceError(f"Failed to fetch market spot: {exc}") from exc

        advances = 0
        declines = 0
        flats = 0
        limit_up = 0
        limit_down = 0
        for row in rows:
            pct_change = _to_float(_pick_first(row, "\u6da8\u8dcc\u5e45", "\u6700\u65b0\u6da8\u8dcc\u5e45"))
            if pct_change > 0:
                advances += 1
            elif pct_change < 0:
                declines += 1
            else:
                flats += 1
            if pct_change >= 9.8:
                limit_up += 1
            if pct_change <= -9.8:
                limit_down += 1

        total = advances + declines + flats
        return MarketContext(
            sh_index_level=0.0,
            advancing_ratio=(advances / total) if total else 0.5,
            limit_up_count=limit_up,
            limit_down_count=limit_down,
            risk_off=declines > advances and limit_down > max(5, limit_up),
        )

    def _get_cached_constituents(self, cache_key: tuple[str, str]) -> list[dict[str, Any]] | None:
        cached = self._constituent_cache.get(cache_key)
        if cached is None:
            return None
        cached_at, rows = cached
        if self.constituent_cache_ttl and (self.clock_fn() - cached_at) > self.constituent_cache_ttl:
            self._constituent_cache.pop(cache_key, None)
            return None
        return rows

    def _should_attempt_live_fetch(self) -> bool:
        current_time = self.now_fn().time()
        return current_time >= self.post_close_time

    def _persistent_key(self, cache_key: tuple[str, str]) -> str:
        return f"{cache_key[0]}::{cache_key[1]}"

    def _load_persistent_cache(self) -> None:
        if self._persistent_cache_loaded:
            return
        self._persistent_cache_loaded = True
        try:
            if self._persistent_cache_path.exists():
                self._persistent_cache = json.loads(self._persistent_cache_path.read_text(encoding="utf-8"))
        except Exception:
            self._persistent_cache = {}

    def _get_persistent_cached_constituents(
        self,
        cache_key: tuple[str, str],
        *,
        allow_stale: bool = False,
    ) -> list[dict[str, Any]] | None:
        self._load_persistent_cache()
        payload = self._persistent_cache.get(self._persistent_key(cache_key))
        if not isinstance(payload, dict):
            return None
        rows = payload.get("rows")
        cached_at = float(payload.get("cached_at") or 0.0)
        if not isinstance(rows, list):
            return None
        if not allow_stale and self.disk_cache_ttl > 0 and (time.time() - cached_at) > self.disk_cache_ttl:
            return None
        return [item for item in rows if isinstance(item, dict)]

    def _save_persistent_cached_constituents(self, cache_key: tuple[str, str], rows: list[dict[str, Any]]) -> None:
        self._load_persistent_cache()
        self._persistent_cache[self._persistent_key(cache_key)] = {
            "cached_at": time.time(),
            "rows": rows,
        }
        try:
            self._persistent_cache_path.parent.mkdir(parents=True, exist_ok=True)
            self._persistent_cache_path.write_text(
                json.dumps(self._persistent_cache, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception:
            pass

    def _respect_rate_limit(self) -> None:
        if self.min_interval <= 0:
            return
        now = self.clock_fn()
        elapsed = now - self._last_request_at
        if self._last_request_at > 0 and elapsed < self.min_interval:
            self.sleep_fn(self.min_interval - elapsed)

    def _call_with_resilience(self, func: Any, *, action: str) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.max_retries):
            self._respect_rate_limit()
            try:
                result = func()
                self._last_request_at = self.clock_fn()
                return result
            except Exception as exc:
                self._last_request_at = self.clock_fn()
                last_error = exc
                if attempt >= self.max_retries - 1:
                    break
                backoff = self.min_interval + (attempt * 1.5)
                self.sleep_fn(backoff)
        raise DataSourceError(f"AKShare failed to {action} after {self.max_retries} attempts: {last_error}")


class BaiduFinanceDataSource:
    """Baidu Finance (gushitong) source for board constituent stocks.

    Tencent supplies the board ranking and board-level metrics (资金/扩散/领涨股);
    Baidu supplies each board's member stocks. Both use 申万 board names, so a
    board name from Tencent maps 1:1 to a Baidu block via the suggest endpoint —
    no cross-source taxonomy mismatch. Reachable where Eastmoney is blocked and
    needs no API token. Used only as a ``constituent_source``.
    """

    SUG_URL = "https://finance.pae.baidu.com/selfselect/sug"
    CONSTITUENTS_URL = "https://finance.pae.baidu.com/sapi/v1/constituents"

    # 常见申万板块名->百度 block 码的种子映射(码稳定),即使 sug 被限流也能直接命中。
    SEED_BLOCK_CODES = {
        "半导体": "270100", "小金属": "240500", "电子化学品Ⅱ": "270600",
        "能源金属": "240600", "玻璃玻纤": "610200", "其他电子Ⅱ": "270400",
        "煤炭开采": "740100", "光伏设备": "630500",
    }

    def __init__(
        self,
        timeout: int = 6,
        cache_ttl: float = 180.0,
        rows: int = 50,
        clock_fn: Any | None = None,
        code_cache_path: str | Path | None = None,
        min_interval: float = 0.25,
    ) -> None:
        self.timeout = timeout
        self.cache_ttl = max(0.0, float(cache_ttl))
        self.rows = max(5, min(int(rows), 100))
        self.clock_fn = clock_fn or time.monotonic
        # 请求节流:百度接口对高频敏感(易 403),两次请求间至少间隔 min_interval 秒。
        self.min_interval = max(0.0, float(min_interval))
        self._last_request_at = 0.0
        # 熔断器:连续失败(403/空)达到阈值后,停打百度一段时间(冷却),避免持续 403
        # 反而把 IP 限流续上,给百度恢复的喘息时间;期间一律返回旧缓存/空。
        self._fail_count = 0
        self._breaker_threshold = 4
        self._breaker_cooldown = 600.0  # 秒
        self._breaker_until = 0.0
        # board name -> baidu block code。码稳定，持久化到磁盘并用种子表兜底，
        # 这样 name->code 几乎不再调 sug，避免 sug 被限流(403)导致成分股全拿不到。
        self._code_cache_path = Path(code_cache_path) if code_cache_path else (
            Path(__file__).resolve().parents[2] / "data_cache" / "baidu_block_codes.json"
        )
        self._code_cache: dict[str, str] = dict(self.SEED_BLOCK_CODES)
        self._load_code_cache()
        self._failed_codes: set[str] = set()  # 本会话已失败的名字(不再重试，避免继续打 sug)
        self._cons_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}

    def _load_code_cache(self) -> None:
        try:
            if self._code_cache_path.exists():
                data = json.loads(self._code_cache_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._code_cache.update({str(k): str(v) for k, v in data.items() if str(v).strip()})
        except Exception:
            pass

    def _save_code_cache(self) -> None:
        try:
            self._code_cache_path.parent.mkdir(parents=True, exist_ok=True)
            self._code_cache_path.write_text(
                json.dumps(self._code_cache, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception:
            pass

    def _respect_rate_limit(self) -> None:
        if self.min_interval <= 0:
            return
        now = time.monotonic()
        elapsed = now - self._last_request_at
        if self._last_request_at > 0 and elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_request_at = time.monotonic()

    def _breaker_open(self) -> bool:
        return self._breaker_until > time.monotonic()

    def _record_failure(self) -> None:
        self._fail_count += 1
        if self._fail_count >= self._breaker_threshold:
            self._breaker_until = time.monotonic() + self._breaker_cooldown

    def _record_success(self) -> None:
        self._fail_count = 0
        self._breaker_until = 0.0

    def _fetch_json(self, url: str, referer: str = "https://finance.baidu.com/") -> dict[str, Any]:
        self._respect_rate_limit()
        request = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0", "Referer": referer, "Accept": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            charset = response.headers.get_content_charset() or "utf-8"
            return json.loads(response.read().decode(charset, errors="ignore"))

    def _resolve_block_code(self, board_name: str) -> str:
        key = str(board_name).strip()
        if not key:
            return ""
        if key in self._code_cache:  # 种子 + 已持久化(只存真实码)
            return self._code_cache[key]
        if key in self._failed_codes:  # 本会话已失败，不再打 sug(避免被限流)
            return ""
        code = ""
        try:
            data = self._fetch_json(
                f"{self.SUG_URL}?wd={urllib.parse.quote(key)}&skip_login=1&finClientType=pc",
                referer="https://gushitong.baidu.com/",
            )
            blocks = [
                item
                for item in (data.get("Result", {}) or {}).get("stock", [])
                if item.get("type") == "block" and item.get("market") == "ab"
            ]
            exact = next((b for b in blocks if str(b.get("name", "")).strip() == key), None)
            picked = exact or (blocks[0] if blocks else None)
            if picked is not None:
                code = str(picked.get("code", "")).strip()
        except Exception:
            code = ""
        if code:
            self._code_cache[key] = code
            self._save_code_cache()  # 成功解析的码持久化，永久复用
        else:
            self._failed_codes.add(key)
        return code

    def fetch_board_constituents(self, board_name: str, board_type: str, *, live: bool = True) -> list[dict[str, Any]]:
        cached = self._cons_cache.get(board_name)
        if cached is not None and (self.cache_ttl <= 0 or (self.clock_fn() - cached[0]) <= self.cache_ttl):
            return cached[1]
        if not live:
            # Cache-only mode (related-board enrichment): never block on a live call.
            return cached[1] if cached is not None else []
        if self._breaker_open():
            # 熔断打开期间:不再打百度(让其恢复),直接返回旧缓存/空。
            return cached[1] if cached is not None else []

        code = self._resolve_block_code(board_name)
        if not code:
            # 解析不到板块码:保留上次成功结果(若有),不要用空覆盖。
            return cached[1] if cached is not None else []
        url = (
            f"{self.CONSTITUENTS_URL}?market=ab&code={code}&financeType=block"
            f"&sortKey=marketValue&style=heatmap&rn={self.rows}&pn=0&finClientType=pc"
        )
        try:
            data = self._fetch_json(url)
            body = (((data.get("Result") or {}).get("list") or {}).get("body")) or []
        except Exception:
            body = []
        if not body:
            # 拉取失败/被限流(403)→ 记一次失败(累计触发熔断),并返回上次成功结果，
            # 避免板块退化成只有领涨股(全高位)。
            self._record_failure()
            return cached[1] if cached is not None else []
        self._record_success()
        rows: list[dict[str, Any]] = []
        for entry in body:
            raw = entry.get("rawData") or {}
            rows.append(
                {
                    "名称": str(entry.get("name", "")).strip(),
                    "代码": str(entry.get("code", "")).strip(),
                    "涨跌幅": _to_float(raw.get("pxChangeRate", entry.get("pxChangeRate"))),
                    "换手率": _to_float(raw.get("turnoverRatio", entry.get("turnoverRatio"))),
                    "成交额": _to_float(raw.get("amount", entry.get("amount"))),
                }
            )
        # 按涨跌幅降序，让真正的领涨/强势股排在前面成为 leading stocks。
        rows.sort(key=lambda item: item.get("涨跌幅", 0.0), reverse=True)
        self._cons_cache[board_name] = (self.clock_fn(), rows)
        return rows


class SinaFinanceDataSource:
    """新浪财经板块源（概念 + 行业，板块榜 + 成分股，一站式）。

    新浪板块比腾讯细很多：概念约 175 个 ``gn_*`` 节点、行业约 84 个 ``hangye_*`` 节点。
    ``newFLJK.php?param=class`` 给概念榜、``param=industry`` 给行业榜（名称/成分数/涨幅/
    成交额/龙头股），``getHQNodeData`` 给该板块成分股。节点自带 code，取成分股无需
    "名字→代码"模糊匹配，比百度更可靠。

    实现 ``fetch_board_flow_rank`` / ``fetch_board_constituents`` /
    ``fetch_market_context`` 三个鸭子方法，可直接放入 :class:`LiveSnapshotService`。
    大盘上下文复用腾讯（一条指数 quote）。复用百度同构的熔断/限流/TTL 缓存。
    """

    CLASS_URL_BASE = "http://money.finance.sina.com.cn/q/view/newFLJK.php?param="
    # board_type -> (param, 节点前缀)
    _BOARD_PARAMS = {
        "concept": ("class", "gn_"),
        "industry": ("industry", "hangye_"),
    }
    NODE_URL = (
        "http://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHQNodeData"
    )

    def __init__(
        self,
        timeout: int = 6,
        cache_ttl: float = 180.0,
        class_ttl: float = 120.0,
        rows: int = 60,
        min_amount: float = 5000_0000.0,  # 成交额下限(元)，过滤低流动性小板块去噪
        clock_fn: Any | None = None,
        market_source: Any | None = None,
    ) -> None:
        self.timeout = timeout
        self.cache_ttl = max(0.0, float(cache_ttl))
        self.class_ttl = max(0.0, float(class_ttl))
        self.rows = max(5, min(int(rows), 100))
        self.min_amount = max(0.0, float(min_amount))
        self.clock_fn = clock_fn or time.monotonic
        self.min_interval = 0.2
        self._last_request_at = 0.0
        # 熔断器：连续失败达阈值后停打一段时间，期间返回旧缓存/空。
        self._fail_count = 0
        self._breaker_threshold = 4
        self._breaker_cooldown = 600.0
        self._breaker_until = 0.0
        # 概念/行业各自的 class 表缓存 + name->node 映射(按 board_type 区分)；成分股按 node 缓存。
        self._class_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._name_to_node: dict[str, dict[str, str]] = {"concept": {}, "industry": {}}
        self._cons_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._market_source = market_source

    @staticmethod
    def _board_type_of(sector_type: str) -> str:
        return "concept" if "概念" in str(sector_type) else "industry"

    # --- 韧性辅助（与百度同构）---
    def _respect_rate_limit(self) -> None:
        if self.min_interval <= 0:
            return
        now = time.monotonic()
        elapsed = now - self._last_request_at
        if self._last_request_at > 0 and elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_request_at = time.monotonic()

    def _breaker_open(self) -> bool:
        return self._breaker_until > time.monotonic()

    def _record_failure(self) -> None:
        self._fail_count += 1
        if self._fail_count >= self._breaker_threshold:
            self._breaker_until = time.monotonic() + self._breaker_cooldown

    def _record_success(self) -> None:
        self._fail_count = 0
        self._breaker_until = 0.0

    def _fetch_text(self, url: str) -> str:
        self._respect_rate_limit()
        request = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"},
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            charset = response.headers.get_content_charset() or "gbk"
            return response.read().decode(charset, errors="ignore")

    # --- 板块榜（class/industry 表）---
    def _load_class_table(self, board_type: str = "concept") -> list[dict[str, Any]]:
        param, prefix = self._BOARD_PARAMS.get(board_type, self._BOARD_PARAMS["concept"])
        cached = self._class_cache.get(board_type)
        if cached is not None and (self.class_ttl <= 0 or (self.clock_fn() - cached[0]) <= self.class_ttl):
            return cached[1]
        if self._breaker_open():
            return cached[1] if cached is not None else []
        try:
            text = self._fetch_text(self.CLASS_URL_BASE + param)
            start = text.find("{")
            end = text.rfind("}")
            data = json.loads(text[start : end + 1]) if start >= 0 and end > start else {}
        except Exception:
            data = {}
        if not data:
            self._record_failure()
            return cached[1] if cached is not None else []
        self._record_success()
        boards: list[dict[str, Any]] = []
        name_to_node: dict[str, str] = {}
        for node, raw in data.items():
            node = str(node)
            if not node.startswith(prefix):
                continue
            parts = str(raw).split(",")
            if len(parts) < 13:
                continue
            name = parts[1].strip()
            if not name:
                continue
            # 字段顺序：node,name,count,均价,?,板块涨幅,量,成交额,龙头码,龙头涨幅,龙头价,龙头价变,龙头名
            boards.append(
                {
                    "node": node,
                    "name": name,
                    "count": _to_int(parts[2], 0),
                    "change_pct": _to_float(parts[5]),
                    "amount": _to_float(parts[7]),
                    "leader_symbol": parts[8].strip(),
                    "leader_change": _to_float(parts[9]),
                    "leader_name": parts[12].strip(),
                }
            )
            name_to_node[name] = node
        if boards:
            self._class_cache[board_type] = (self.clock_fn(), boards)
            self._name_to_node[board_type] = name_to_node
        return boards

    def fetch_board_flow_rank(
        self,
        sector_type: str = "概念板块",
        indicator: str = "今日",
        count: int = 60,
    ) -> list[BoardUniverseItem]:
        board_type = self._board_type_of(sector_type)
        boards = self._load_class_table(board_type)
        # 过滤低流动性小板块去噪；若全被过滤掉则回退原始集合。
        filtered = [b for b in boards if b["amount"] >= self.min_amount] or boards
        filtered = sorted(filtered, key=lambda b: (b["change_pct"], b["amount"]), reverse=True)
        items: list[BoardUniverseItem] = []
        for idx, b in enumerate(filtered[: max(1, count)]):
            items.append(
                BoardUniverseItem(
                    name=b["name"],
                    rank=idx + 1,
                    pct_change=b["change_pct"],
                    net_inflow_amount=0.0,
                    net_inflow_ratio=0.0,
                    board_type=board_type,
                    raw={
                        "node": b["node"],
                        "leader_pct_change": b["leader_change"],
                        "leader_name": b["leader_name"],
                        "leader_symbol": b["leader_symbol"],
                        "amount": b["amount"],
                    },
                )
            )
        return items

    # --- 成分股（getHQNodeData）---
    def fetch_board_constituents(
        self, board_name: str, board_type: str, *, live: bool = True
    ) -> list[dict[str, Any]]:
        cached = self._cons_cache.get(board_name)
        if cached is not None and (self.cache_ttl <= 0 or (self.clock_fn() - cached[0]) <= self.cache_ttl):
            return cached[1]
        if not live:
            return cached[1] if cached is not None else []
        if self._breaker_open():
            return cached[1] if cached is not None else []
        bt = board_type if board_type in self._BOARD_PARAMS else "concept"
        node = self._name_to_node.get(bt, {}).get(board_name)
        if not node:
            self._load_class_table(bt)  # 补全 name->node 映射
            node = self._name_to_node.get(bt, {}).get(board_name)
        if not node:
            # 跨类型兜底：另一类型里找(防止 board_type 传错)。
            for other in self._BOARD_PARAMS:
                node = self._name_to_node.get(other, {}).get(board_name)
                if node:
                    break
        if not node:
            return cached[1] if cached is not None else []
        url = (
            f"{self.NODE_URL}?page=1&num={self.rows}&sort=changepercent&asc=0"
            f"&node={node}&symbol=&_s_r_a=page"
        )
        try:
            text = self._fetch_text(url)
            body = json.loads(text) if text.strip().startswith("[") else []
        except Exception:
            body = []
        if not body:
            self._record_failure()
            return cached[1] if cached is not None else []
        self._record_success()
        rows: list[dict[str, Any]] = []
        for entry in body:
            if not isinstance(entry, dict):
                continue
            rows.append(
                {
                    "名称": str(entry.get("name", "")).strip(),
                    "代码": str(entry.get("code", entry.get("symbol", ""))).strip(),
                    "涨跌幅": _to_float(entry.get("changepercent")),
                    "换手率": _to_float(entry.get("turnoverratio")),
                    "成交额": _to_float(entry.get("amount")),
                }
            )
        rows.sort(key=lambda item: item.get("涨跌幅", 0.0), reverse=True)
        self._cons_cache[board_name] = (self.clock_fn(), rows)
        return rows

    # --- 大盘上下文（复用腾讯指数 quote）---
    def fetch_market_context(self) -> MarketContext:
        try:
            if self._market_source is None:
                self._market_source = TencentFinanceDataSource(
                    timeout=self.timeout, auto_constituents_from_history=False
                )
            return self._market_source.fetch_market_context()
        except Exception:
            return MarketContext()


class LiveSnapshotService:
    """Build scoring snapshots from live market rows."""

    def __init__(self, data_source: Any) -> None:
        self.data_source = data_source

    def fetch_top_board_snapshots(
        self,
        sector_type: str = "\u884c\u4e1a\u677f\u5757",
        indicator: str = "\u4eca\u65e5",
        top_n: int = 10,
        scan_count: int | None = None,
    ) -> tuple[list[BoardSnapshot], MarketContext]:
        # \u5148\u626b\u63cf\u66f4\u591a\u677f\u5757(\u9ed8\u8ba4\u7ea6 5\u00d7top_n\uff0c\u81f3\u5c1140),\u7528\u4e0d\u4f9d\u8d56\u6210\u5206\u80a1\u7684\u8f7b\u91cf\u4ee3\u7406\u5206\u9884\u6392\u5e8f\uff0c
        # \u9009\u51fa\u5f3a\u5ea6\u9760\u524d\u7684 top_n\uff0c\u518d\u53ea\u5bf9\u8fd9\u51e0\u4e2a\u62c9\u6210\u5206\u80a1\u505a\u5b8c\u6574\u5feb\u7167\u3002\u8fd9\u6837\u65e2\u4e0d\u518d\u201c\u53ea\u53d6\u6da8\u5e45\u524dN\u3001
        # \u6f0f\u6389\u6da8\u505c\u591a/\u8d44\u91d1\u5f3a\u7684\u677f\u5757\u201d\uff0c\u53c8\u4e0d\u589e\u52a0\u6210\u5206\u80a1\u8bf7\u6c42\u6570(\u6210\u5206\u80a1\u53ea\u62c9\u9009\u4e2d\u7684\u90a3\u51e0\u4e2a)\u3002
        scan = max(top_n, scan_count or min(60, max(40, top_n * 5)))
        universe = self.data_source.fetch_board_flow_rank(sector_type=sector_type, indicator=indicator, count=scan)
        market = self.data_source.fetch_market_context() if hasattr(self.data_source, "fetch_market_context") else MarketContext()
        ranked = sorted(universe, key=self._universe_prelim_score, reverse=True)[:top_n]
        snapshots: list[BoardSnapshot] = []
        for item in ranked:
            constituents = []
            if hasattr(self.data_source, "fetch_board_constituents"):
                constituents = self.data_source.fetch_board_constituents(item.name, item.board_type)
            snapshot = self._build_board_snapshot(item=item, constituents=constituents)
            snapshots.append(snapshot)
        return snapshots, market

    def _universe_prelim_score(self, item: BoardUniverseItem) -> float:
        """\u4e0d\u4f9d\u8d56\u6210\u5206\u80a1\u7684\u8f7b\u91cf\u5f3a\u5ea6\u4ee3\u7406\uff0c\u7528\u4e8e\u4ece\u5927\u5019\u9009\u6c60\u91cc\u7c97\u9009\u5f3a\u677f\u5757\u3002

        \u7efc\u5408:\u677f\u5757\u6da8\u5e45 + \u4e3b\u529b\u51c0\u6d41\u5165 + \u4e0a\u6da8\u5bb6\u6570\u5360\u6bd4 + \u9886\u6da8\u80a1\u662f\u5426\u6da8\u505c\u3002\u4ec5\u7528\u817e\u8baf\u699c\u5355
        \u5df2\u6709\u5b57\u6bb5\uff0c0 \u989d\u5916\u8bf7\u6c42\u3002\u771f\u6b63\u7684\u7cbe\u6392\u4ecd\u7531\u4e0b\u6e38\u7528\u771f\u5b9e\u6210\u5206\u80a1\u7b97\u51fa\u7684\u5f3a\u5ea6\u5206\u5b8c\u6210\u3002
        """
        raw = item.raw or {}
        advancing = _to_int(raw.get("proxy_advancing_count"), 0)
        declining = _to_int(raw.get("proxy_declining_count"), 0)
        total = advancing + declining
        advance_ratio = advancing / total if total else 0.0
        score = 0.0
        score += _clamp(max(item.pct_change, 0.0) / 6 * 40, 0, 40)
        score += _clamp(item.net_inflow_amount / 8_0000_0000 * 25, 0, 25)
        score += advance_ratio * 25
        if _to_float(raw.get("leader_pct_change")) >= 9.8:
            score += 10.0
        return score

    def fetch_named_board_snapshot(
        self,
        board_name: str,
        sector_type: str = "\u884c\u4e1a\u677f\u5757",
        indicator: str = "\u4eca\u65e5",
        search_count: int = 120,
    ) -> tuple[BoardSnapshot, MarketContext]:
        target = self._normalize_board_name(board_name)
        if not target:
            raise DataSourceError("Board name is required.")

        universe = self.data_source.fetch_board_flow_rank(
            sector_type=sector_type,
            indicator=indicator,
            count=search_count,
        )
        matched = self._find_board_item(universe, target)
        if matched is None:
            raise DataSourceError(f"Board not found: {board_name}")

        constituents = []
        if hasattr(self.data_source, "fetch_board_constituents"):
            constituents = self.data_source.fetch_board_constituents(matched.name, matched.board_type)
        market = self.data_source.fetch_market_context() if hasattr(self.data_source, "fetch_market_context") else MarketContext()
        return self._build_board_snapshot(item=matched, constituents=constituents), market

    def _find_board_item(self, universe: Sequence[BoardUniverseItem], target: str) -> BoardUniverseItem | None:
        exact_match = next((item for item in universe if self._normalize_board_name(item.name) == target), None)
        if exact_match is not None:
            return exact_match
        return next((item for item in universe if target in self._normalize_board_name(item.name)), None)

    def _normalize_board_name(self, board_name: str) -> str:
        return "".join(str(board_name).strip().lower().split())

    def _build_board_snapshot(
        self,
        item: BoardUniverseItem,
        constituents: Sequence[dict[str, Any]],
    ) -> BoardSnapshot:
        proxy_advancing = _to_int(item.raw.get("proxy_advancing_count"), 0)
        proxy_declining = _to_int(item.raw.get("proxy_declining_count"), 0)
        proxy_flat = _to_int(item.raw.get("proxy_flat_count"), 0)
        proxy_strong = _to_int(item.raw.get("proxy_strong_up_count"), 0)
        proxy_limit = _to_int(item.raw.get("proxy_limit_up_count"), 0)

        advancing_count = proxy_advancing
        declining_count = proxy_declining
        flat_count = proxy_flat
        strong_up_count = proxy_strong
        limit_up_count = proxy_limit
        leading_stocks: list[LeadingStockSnapshot] = []
        turnover_amount = 0.0
        real_limit_up = 0
        real_strong_up = 0

        for row in constituents:
            pct_change = _to_float(_pick_first(row, "\u6da8\u8dcc\u5e45", "\u6da8\u8dcc", "\u6da8\u8dcc\u5e45:\u524d\u590d\u6743"))
            turnover_rate = _to_float(_pick_first(row, "\u6362\u624b\u7387", "\u6362\u624b"))
            stock_turnover_amount = _to_float(_pick_first(row, "\u6210\u4ea4\u989d", "\u6210\u4ea4\u91d1\u989d"))
            if pct_change >= 9.8:
                real_limit_up += 1
            if pct_change >= 5:
                real_strong_up += 1
            name = str(_pick_first(row, "\u540d\u79f0", "\u80a1\u7968\u540d\u79f0", default="")).strip()
            symbol = str(_pick_first(row, "\u4ee3\u7801", "\u80a1\u7968\u4ee3\u7801", "symbol", default="")).strip()

            if not proxy_advancing and not proxy_declining and not proxy_flat:
                if pct_change > 0:
                    advancing_count += 1
                elif pct_change < 0:
                    declining_count += 1
                else:
                    flat_count += 1
                if pct_change >= 5:
                    strong_up_count += 1
                if pct_change >= 9.8:
                    limit_up_count += 1

            if name:
                leading_stocks.append(
                    LeadingStockSnapshot(
                        name=name,
                        symbol=symbol,
                        pct_change=pct_change,
                        turnover_rate=turnover_rate,
                        turnover_amount=stock_turnover_amount,
                        is_limit_up=pct_change >= 9.8,
                        is_near_limit_up=7 <= pct_change < 9.8,
                    )
                )
                turnover_amount += stock_turnover_amount

        if not leading_stocks and item.raw.get("leader_name"):
            leader_pct = _to_float(item.raw.get("leader_pct_change"))
            leading_stocks.append(
                LeadingStockSnapshot(
                    name=str(item.raw.get("leader_name", "")),
                    symbol=str(item.raw.get("leader_symbol", "")),
                    pct_change=leader_pct,
                    turnover_rate=_to_float(item.raw.get("leader_turnover_rate")),
                    turnover_amount=_to_float(item.raw.get("leader_turnover_amount")),
                    is_limit_up=leader_pct >= 9.8,
                    is_near_limit_up=7 <= leader_pct < 9.8,
                )
            )

        # 用真实成分股统计覆盖腾讯的粗代理(代理把涨停数基本只记成 0/1，无法区分
        # “涨停扩散”和“单核冲板”)。扩散度(advancing_count)仍用腾讯全板块 zgb，
        # 因为百度成分股只取了市值前 50，统计上涨家数占比会偏窄。
        if constituents:
            limit_up_count = max(limit_up_count, real_limit_up)
            strong_up_count = max(strong_up_count, real_strong_up)

        # 保留全部成分股(而非只 top-20)，否则在 50 只的大板块里，低位补涨票(涨幅排在
        # 20 名之后)会被截掉，开仓池又退化成只有高位龙头。下游展示/推荐各自再限制数量。
        leaders = sorted(
            leading_stocks,
            key=lambda stock: (stock.is_limit_up, stock.pct_change, stock.turnover_amount, stock.turnover_rate),
            reverse=True,
        )[:60]

        return BoardSnapshot(
            name=item.name,
            category=item.board_type,
            net_inflow_amount=item.net_inflow_amount,
            net_inflow_ratio=item.net_inflow_ratio,
            turnover_amount=turnover_amount,
            board_change_pct=item.pct_change,
            current_rank=item.rank,
            previous_rank=_to_int(item.raw.get("previous_rank"), item.rank + 2),
            consecutive_inflow_periods=_to_int(item.raw.get("consecutive_inflow_periods"), 1 if item.pct_change > 0 else 0),
            inflow_acceleration=_to_float(item.raw.get("inflow_acceleration")),
            advancing_count=advancing_count,
            declining_count=declining_count,
            flat_count=flat_count,
            strong_up_count=strong_up_count,
            limit_up_count=limit_up_count,
            leading_stocks=leaders,
            is_tail_session=False,
            intraday_high_fade_ratio=0.0,
            data_source=str(item.raw.get("data_source", "live")),
            metrics_are_proxies=bool(item.raw.get("metrics_are_proxies", False)),
        )


def _clamp(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))


def _ema(values: list[float], period: int) -> list[float]:
    if not values:
        return []
    k = 2.0 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(out[-1] + k * (v - out[-1]))
    return out


def _compute_technicals(
    closes: list[float], highs: list[float], lows: list[float], volumes: list[float]
) -> dict[str, Any]:
    """由日线计算 KDJ(9,3,3)/MACD(12,26,9)/低位放量/趋势反转信号。数据不足返回 tech_ready=False。"""
    n = len(closes)
    if n < 27 or len(highs) < n or len(lows) < n or len(volumes) < n:
        return {"tech_ready": False}
    # KDJ
    k_prev, d_prev = 50.0, 50.0
    k_series: list[float] = []
    d_series: list[float] = []
    j_last = 50.0
    for i in range(n):
        lo = min(lows[max(0, i - 8):i + 1])
        hi = max(highs[max(0, i - 8):i + 1])
        rsv = (closes[i] - lo) / (hi - lo) * 100 if hi > lo else 50.0
        k_prev = 2 / 3 * k_prev + 1 / 3 * rsv
        d_prev = 2 / 3 * d_prev + 1 / 3 * k_prev
        k_series.append(k_prev)
        d_series.append(d_prev)
        j_last = 3 * k_prev - 2 * d_prev
    kdj_golden = k_series[-2] <= d_series[-2] and k_series[-1] > d_series[-1]
    kdj_low_golden = kdj_golden and k_series[-1] < 45
    # MACD
    ema12 = _ema(closes, 12)
    ema26 = _ema(closes, 26)
    dif = [a - b for a, b in zip(ema12, ema26)]
    dea = _ema(dif, 9)
    macd_golden = len(dif) >= 2 and dif[-2] <= dea[-2] and dif[-1] > dea[-1]
    macd_above = dif[-1] > 0
    # 低位放量:最新价处于近20日相对低位(<=40%) + 量比放大(>=1.5)
    window = closes[-20:]
    lo20, hi20 = min(window), max(window)
    pos = (closes[-1] - lo20) / (hi20 - lo20) if hi20 > lo20 else 0.5
    base_vol = sum(volumes[-6:-1]) / 5 if len(volumes) >= 6 else 0.0
    vol_ratio = volumes[-1] / base_vol if base_vol > 0 else 1.0
    low_vol = pos <= 0.4 and vol_ratio >= 1.5
    # 趋势反转:前期偏弱(近10日跌)+(KDJ低位金叉 或 MACD金叉)+ 放量
    recent10 = (closes[-1] / closes[-11] - 1) * 100 if n > 11 and closes[-11] > 0 else 0.0
    reversal = recent10 < 0 and (kdj_low_golden or macd_golden) and vol_ratio >= 1.3
    signals: list[str] = []
    if kdj_low_golden:
        signals.append("KDJ低位金叉")
    elif kdj_golden:
        signals.append("KDJ金叉")
    if macd_golden:
        signals.append("MACD金叉")
    if macd_above:
        signals.append("MACD水上")
    if low_vol:
        signals.append("低位放量")
    if reversal:
        signals.append("趋势反转迹象")
    return {
        "tech_ready": True,
        "kdj_k": round(k_series[-1], 1),
        "kdj_d": round(d_series[-1], 1),
        "kdj_j": round(j_last, 1),
        "kdj_golden_cross": bool(kdj_golden),
        "macd_dif": round(dif[-1], 3),
        "macd_dea": round(dea[-1], 3),
        "macd_golden_cross": bool(macd_golden),
        "macd_above_zero": bool(macd_above),
        "low_position_volume": bool(low_vol),
        "trend_reversal": bool(reversal),
        "tech_signals": signals,
    }
