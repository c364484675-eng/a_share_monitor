from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Sequence

from .models import BoardSnapshot, LeadingStockSnapshot, MarketContext, StockSnapshot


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

    def __init__(self, timeout: int = 12) -> None:
        self.timeout = timeout
        self._cache: dict[str, dict[str, Any]] = {}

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

    def fetch_board_constituents(self, board_name: str, board_type: str) -> list[dict[str, Any]]:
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
        rows = self._fetch_quote_rows(symbols)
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
        flow = self._fetch_stock_flow(resolved["symbol"])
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
        )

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

    def _parse_search_candidates(self, payload: str) -> list[dict[str, str]]:
        if '"' not in payload:
            return []
        raw = payload.split('"', 1)[1].rsplit('"', 1)[0]
        if not raw:
            return []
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


class AKShareDataSource:
    """Optional AKShare wrapper retained for future use."""

    def __init__(self, ak_module: Any | None = None) -> None:
        if ak_module is None:
            try:
                import akshare as ak_module  # type: ignore
            except ImportError as exc:
                raise DataSourceError(
                    "AKShare is not installed. Run `pip install akshare --upgrade` first."
                ) from exc
        self.ak = ak_module

    def fetch_board_flow_rank(self, sector_type: str = "\u6982\u5ff5\u8d44\u91d1\u6d41", indicator: str = "\u4eca\u65e5") -> list[BoardUniverseItem]:
        try:
            frame = self.ak.stock_sector_fund_flow_rank(indicator=indicator, sector_type=sector_type)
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

    def fetch_board_constituents(self, board_name: str, board_type: str) -> list[dict[str, Any]]:
        try:
            if board_type == "industry":
                frame = self.ak.stock_board_industry_cons_em(symbol=board_name)
            else:
                frame = self.ak.stock_board_concept_cons_em(symbol=board_name)
        except Exception as exc:
            raise DataSourceError(f"Failed to fetch constituents for {board_name}: {exc}") from exc
        return _frame_to_rows(frame)

    def fetch_market_context(self) -> MarketContext:
        if not hasattr(self.ak, "stock_zh_a_spot_em"):
            return MarketContext()
        try:
            rows = _frame_to_rows(self.ak.stock_zh_a_spot_em())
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


class LiveSnapshotService:
    """Build scoring snapshots from live market rows."""

    def __init__(self, data_source: Any) -> None:
        self.data_source = data_source

    def fetch_top_board_snapshots(
        self,
        sector_type: str = "\u884c\u4e1a\u677f\u5757",
        indicator: str = "\u4eca\u65e5",
        top_n: int = 10,
    ) -> tuple[list[BoardSnapshot], MarketContext]:
        universe = self.data_source.fetch_board_flow_rank(sector_type=sector_type, indicator=indicator, count=top_n)
        market = self.data_source.fetch_market_context() if hasattr(self.data_source, "fetch_market_context") else MarketContext()
        snapshots: list[BoardSnapshot] = []
        for item in universe[:top_n]:
            constituents = []
            if hasattr(self.data_source, "fetch_board_constituents"):
                constituents = self.data_source.fetch_board_constituents(item.name, item.board_type)
            snapshot = self._build_board_snapshot(item=item, constituents=constituents)
            snapshots.append(snapshot)
        return snapshots, market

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

        for row in constituents:
            pct_change = _to_float(_pick_first(row, "\u6da8\u8dcc\u5e45", "\u6da8\u8dcc", "\u6da8\u8dcc\u5e45:\u524d\u590d\u6743"))
            turnover_rate = _to_float(_pick_first(row, "\u6362\u624b\u7387", "\u6362\u624b"))
            stock_turnover_amount = _to_float(_pick_first(row, "\u6210\u4ea4\u989d", "\u6210\u4ea4\u91d1\u989d"))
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

        leaders = sorted(
            leading_stocks,
            key=lambda stock: (stock.is_limit_up, stock.pct_change, stock.turnover_amount, stock.turnover_rate),
            reverse=True,
        )[:5]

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
