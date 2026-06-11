"""期货 -> A 股板块 联动信号。

用新浪财经期货实时行情(`hq.sinajs.cn`，不被封、无需 token)把主要商品期货
当日的强弱映射成对应 A 股板块的「催化标签」。期货是资金对供需(例如夏季用电
预期 -> 动力煤/焦煤)的实时定价，可作为板块强弱的环境面旁证。

设计原则:作为**独立的催化标签/旁证**呈现，不直接改板块总分(避免噪音与过拟合)。
所有网络调用都是 best-effort，失败时返回空信号，绝不影响页面。
"""

from __future__ import annotations

import urllib.request
from typing import Any

SINA_FUTURES_URL = "https://hq.sinajs.cn/list="

# (新浪主力连续合约代码, 显示名, 关联 A 股板块名关键词)
# 关键词用于和腾讯/申万板块名做包含匹配，命中即把该期货当作板块催化。
FUTURES_BOARD_MAP: list[dict[str, Any]] = [
    {"symbol": "nf_JM0", "name": "焦煤", "keywords": ["焦煤", "煤炭", "焦炭"]},
    {"symbol": "nf_J0", "name": "焦炭", "keywords": ["焦炭", "煤炭"]},
    {"symbol": "nf_ZC0", "name": "动力煤", "keywords": ["煤炭", "动力煤"]},
    {"symbol": "nf_RB0", "name": "螺纹钢", "keywords": ["钢铁", "普钢", "特钢"]},
    {"symbol": "nf_I0", "name": "铁矿石", "keywords": ["钢铁", "采掘"]},
    {"symbol": "nf_CU0", "name": "沪铜", "keywords": ["有色", "工业金属", "铜"]},
    {"symbol": "nf_AL0", "name": "沪铝", "keywords": ["有色", "工业金属", "铝"]},
    {"symbol": "nf_NI0", "name": "沪镍", "keywords": ["有色", "能源金属", "镍"]},
    {"symbol": "nf_AU0", "name": "沪金", "keywords": ["黄金", "贵金属", "有色"]},
    {"symbol": "nf_AG0", "name": "沪银", "keywords": ["贵金属", "白银", "有色"]},
    {"symbol": "nf_FG0", "name": "玻璃", "keywords": ["玻璃", "玻璃玻纤", "建材"]},
    {"symbol": "nf_SA0", "name": "纯碱", "keywords": ["纯碱", "化工", "化学制品"]},
    {"symbol": "nf_SC0", "name": "原油", "keywords": ["石油", "油气"]},
    {"symbol": "nf_LH0", "name": "生猪", "keywords": ["养殖", "猪", "农牧", "饲料"]},
    {"symbol": "nf_M0", "name": "豆粕", "keywords": ["饲料", "种植", "农业"]},
    {"symbol": "nf_CF0", "name": "棉花", "keywords": ["纺织", "棉纺", "服装"]},
]


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return default


def _fetch_sina_text(symbols: list[str], timeout: int) -> str:
    request = urllib.request.Request(
        SINA_FUTURES_URL + ",".join(symbols),
        headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("gbk", errors="ignore")


def fetch_futures_quotes(timeout: int = 4) -> list[dict[str, Any]]:
    """拉取映射表里的期货主力连续行情。best-effort，失败返回 []。

    新浪 nf_ 字段:[0]名称 [2]开 [3]高 [4]低 [8]最新价 [10]昨结算价。
    涨跌幅 = (最新 - 昨结算) / 昨结算 * 100。
    """
    symbols = [item["symbol"] for item in FUTURES_BOARD_MAP]
    by_symbol = {item["symbol"]: item for item in FUTURES_BOARD_MAP}
    try:
        text = _fetch_sina_text(symbols, timeout)
    except Exception:
        return []

    quotes: list[dict[str, Any]] = []
    for line in text.strip().split("\n"):
        line = line.strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        symbol = key.split("hq_str_")[-1].strip()
        meta = by_symbol.get(symbol)
        if meta is None:
            continue
        fields = val.strip().strip('";').split(",")
        if len(fields) < 11:
            continue
        last = _to_float(fields[8])
        prev_settle = _to_float(fields[10])
        if last <= 0 or prev_settle <= 0:
            continue
        pct_change = round((last - prev_settle) / prev_settle * 100, 2)
        quotes.append(
            {
                "symbol": symbol,
                "name": meta["name"],
                "keywords": meta["keywords"],
                "last": last,
                "prev_settle": prev_settle,
                "pct_change": pct_change,
                "high": _to_float(fields[3]),
                "low": _to_float(fields[4]),
            }
        )
    quotes.sort(key=lambda item: item["pct_change"], reverse=True)
    return quotes


def build_futures_snapshot(timeout: int = 4) -> dict[str, Any]:
    """聚合期货信号:整体 items + 偏强/偏弱清单,供面板展示。"""
    quotes = fetch_futures_quotes(timeout=timeout)
    strong = [q for q in quotes if q["pct_change"] >= 1.0]
    weak = [q for q in quotes if q["pct_change"] <= -1.0]
    return {
        "available": bool(quotes),
        "items": quotes,
        "strong": strong,
        "weak": weak,
        "summary": _build_summary(strong, weak),
    }


def _build_summary(strong: list[dict[str, Any]], weak: list[dict[str, Any]]) -> str:
    if not strong and not weak:
        return "主要商品期货今日波动不大，暂无明显的板块催化方向。"
    parts: list[str] = []
    if strong:
        parts.append("走强:" + "、".join(f"{q['name']}{q['pct_change']:+.1f}%" for q in strong[:4]))
    if weak:
        parts.append("走弱:" + "、".join(f"{q['name']}{q['pct_change']:+.1f}%" for q in weak[:4]))
    return "；".join(parts) + "。期货走向可作为对应板块的供需旁证。"


def match_board_futures(board_name: str, snapshot: dict[str, Any]) -> dict[str, Any] | None:
    """给定板块名，返回命中的期货催化(取相关度最高的一条),无则 None。"""
    if not board_name or not snapshot.get("items"):
        return None
    name = str(board_name)
    matched: list[dict[str, Any]] = [
        q for q in snapshot["items"] if any(kw in name for kw in q.get("keywords", []))
    ]
    if not matched:
        return None
    # 取绝对涨跌幅最大的期货作为代表催化
    lead = max(matched, key=lambda q: abs(q["pct_change"]))
    direction = "利好" if lead["pct_change"] > 0 else ("利空" if lead["pct_change"] < 0 else "中性")
    return {
        "future_name": lead["name"],
        "pct_change": lead["pct_change"],
        "direction": direction,
        "label": f"期货{direction}:{lead['name']}{lead['pct_change']:+.1f}%",
        "others": [
            {"name": q["name"], "pct_change": q["pct_change"]}
            for q in sorted(matched, key=lambda q: abs(q["pct_change"]), reverse=True)[1:3]
        ],
    }
