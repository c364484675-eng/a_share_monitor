from __future__ import annotations

import re
from dataclasses import asdict, dataclass


@dataclass(slots=True)
class ReviewSource:
    name: str
    category: str
    url: str
    integration_mode: str
    update_window: str
    use_case: str
    priority: int = 0


@dataclass(slots=True)
class TdxWatchItem:
    symbol: str
    name: str = ""
    group_name: str = ""
    source: str = "tdx_text"


def default_review_sources() -> list[ReviewSource]:
    return sorted(
        [
            ReviewSource(
                name="中国政府网",
                category="政策总源",
                url="https://www.gov.cn/",
                integration_mode="official_web",
                update_window="盘后至晚间",
                use_case="跟踪国务院、部委政策和政策解读，适合抓中期产业催化。",
                priority=100,
            ),
            ReviewSource(
                name="国家发改委",
                category="产业政策",
                url="https://www.ndrc.gov.cn/",
                integration_mode="official_web",
                update_window="盘后至晚间",
                use_case="跟踪基建、能源、设备更新、产业规划类政策催化。",
                priority=95,
            ),
            ReviewSource(
                name="工信部",
                category="产业政策",
                url="https://www.miit.gov.cn/",
                integration_mode="rss_or_web",
                update_window="盘后至晚间",
                use_case="跟踪半导体、机器人、算力、通信、低空经济等产业方向。",
                priority=98,
            ),
            ReviewSource(
                name="中国证监会",
                category="监管政策",
                url="https://www.csrc.gov.cn/",
                integration_mode="official_web",
                update_window="盘后至晚间",
                use_case="跟踪资本市场制度、并购重组、分红回购、行业监管变化。",
                priority=92,
            ),
            ReviewSource(
                name="巨潮资讯网",
                category="公告披露",
                url="https://www.cninfo.com.cn/",
                integration_mode="official_web",
                update_window="盘后集中",
                use_case="盘后公告主阵地，适合抓订单、中标、回购、减持、并购、调研纪要。",
                priority=99,
            ),
            ReviewSource(
                name="上海证券交易所",
                category="交易所披露",
                url="https://www.sse.com.cn/",
                integration_mode="official_web",
                update_window="盘后集中",
                use_case="补充上交所公告、监管问询、行业专题和市场数据。",
                priority=88,
            ),
            ReviewSource(
                name="深圳证券交易所",
                category="交易所披露",
                url="https://www.szse.cn/",
                integration_mode="official_web",
                update_window="盘后集中",
                use_case="补充深交所公告、监管动态、行业专题和互动信息。",
                priority=88,
            ),
            ReviewSource(
                name="通达信",
                category="终端补充",
                url="https://www.tdx.com.cn/",
                integration_mode="manual_export_or_terminal",
                update_window="收盘后导出",
                use_case="导入自选股、自定义板块、条件选股结果，作为盘后复盘候选池。",
                priority=90,
            ),
        ],
        key=lambda item: item.priority,
        reverse=True,
    )


def build_review_workflow() -> list[str]:
    return [
        "先看政策和监管源，判断有没有新的中期催化方向。",
        "再看巨潮和交易所公告，确认哪些公司拿到订单、回购、并购或调研催化。",
        "然后和板块强弱、资金表现、个股评分交叉验证，筛掉已经透支的高位票。",
        "最后叠加通达信自选股或自定义板块，输出次日重点跟踪池。",
    ]


def parse_tdx_watch_text(text: str) -> list[TdxWatchItem]:
    cleaned = str(text or "").strip()
    if not cleaned:
        return []

    items: list[TdxWatchItem] = []
    seen: set[str] = set()
    current_group = ""
    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]") and len(line) > 2:
            current_group = line[1:-1].strip()
            continue

        match = re.search(r"(?P<symbol>(?:sh|sz)?\d{6})", line, flags=re.IGNORECASE)
        if not match:
            continue

        symbol = match.group("symbol").lower()
        digits = symbol[-6:]
        if digits in seen:
            continue
        seen.add(digits)

        name_part = line.replace(match.group("symbol"), " ").strip(" ,-|\t")
        items.append(
            TdxWatchItem(
                symbol=digits,
                name=name_part[:24],
                group_name=current_group,
            )
        )
    return items


def build_tdx_preview_payload(text: str) -> dict[str, object]:
    items = parse_tdx_watch_text(text)
    return {
        "count": len(items),
        "items": [asdict(item) for item in items[:50]],
        "supports": [
            "通达信自选股文本",
            "自定义板块导出文本",
            "条件选股结果复制文本",
        ],
        "tip": "先从通达信复制文本到这里预览，后续再接自动导入或定时任务。",
    }
