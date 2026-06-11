from __future__ import annotations

import html
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime


@dataclass(slots=True)
class IntradayNewsItem:
    source_name: str
    title: str
    url: str
    published_at: str = ""
    fetched_at: str = ""
    freshness_label: str = ""
    snippet: str = ""
    keywords: list[str] = field(default_factory=list)
    is_sample: bool = False


@dataclass(slots=True)
class IntradayNewsStatus:
    source_name: str
    status: str
    item_count: int = 0
    note: str = ""


class IntradayHotNewsCollector:
    """Fetch intraday hot clues with graceful degradation."""

    _TAG_RE = re.compile(r"<[^>]+>")
    _SPACE_RE = re.compile(r"\s+")
    _ANCHOR_RE = re.compile(r"<a\b[^>]*href=['\"](?P<href>[^'\"]+)['\"][^>]*>(?P<text>.*?)</a>", re.IGNORECASE | re.DOTALL)
    _TIME_RE = re.compile(r"(?P<hour>[01]?\d|2[0-3]):(?P<minute>[0-5]\d)")
    _INVALID_TEXT = ("更多", "登录", "注册", "APP", "下载", "广告", "专题", "ICP备", "公网安备", "版权所有", "关于我们")

    def __init__(self, timeout: int = 6, max_items_per_source: int = 4) -> None:
        self.timeout = timeout
        self.max_items_per_source = max_items_per_source

    def collect(self, fallback_sample: bool = True) -> dict[str, object]:
        items: list[IntradayNewsItem] = []
        statuses: list[IntradayNewsStatus] = []
        fetched_at = datetime.now().isoformat(timespec="seconds")

        for source_name, fetcher in (
            ("财联社电报", self._fetch_cls_items),
            ("腾讯财经热点", self._fetch_tencent_items),
        ):
            try:
                rows = fetcher(fetched_at=fetched_at)
                if rows:
                    items.extend(rows[: self.max_items_per_source])
                    statuses.append(
                        IntradayNewsStatus(
                            source_name=source_name,
                            status="ok",
                            item_count=min(len(rows), self.max_items_per_source),
                            note="已抓取最新盘中热点。",
                        )
                    )
                elif fallback_sample:
                    sample = self._sample_items(source_name=source_name, fetched_at=fetched_at)
                    items.extend(sample)
                    statuses.append(
                        IntradayNewsStatus(
                            source_name=source_name,
                            status="fallback",
                            item_count=len(sample),
                            note="未识别到实时内容，先用示例占位。",
                        )
                    )
                else:
                    statuses.append(
                        IntradayNewsStatus(
                            source_name=source_name,
                            status="empty",
                            note="当前未识别到可展示的热点。",
                        )
                    )
            except (urllib.error.URLError, TimeoutError, ValueError) as exc:
                if fallback_sample:
                    sample = self._sample_items(source_name=source_name, fetched_at=fetched_at)
                    items.extend(sample)
                    statuses.append(
                        IntradayNewsStatus(
                            source_name=source_name,
                            status="fallback",
                            item_count=len(sample),
                            note=f"抓取失败，先用示例占位：{exc}",
                        )
                    )
                else:
                    statuses.append(
                        IntradayNewsStatus(
                            source_name=source_name,
                            status="error",
                            note=str(exc),
                        )
                    )

        deduped = self._dedupe(items)
        live_count = sum(1 for item in deduped if not item.is_sample)
        sample_count = sum(1 for item in deduped if item.is_sample)
        summary = (
            f"盘中热点共整理 {len(deduped)} 条；"
            f"实时抓取 {live_count} 条，"
            f"示例占位 {sample_count} 条。"
        )
        return {
            "generated_at": fetched_at,
            "summary": summary,
            "items": [asdict(item) for item in deduped[:8]],
            "statuses": [asdict(item) for item in statuses],
        }

    def _fetch_cls_items(self, *, fetched_at: str) -> list[IntradayNewsItem]:
        url = "https://www.cls.cn/telegraph"
        text = self._fetch_text(url)
        return self._extract_items(
            text=text,
            base_url=url,
            source_name="财联社电报",
            fetched_at=fetched_at,
            source_keywords=("涨价", "算力", "政策", "机器人", "半导体", "医药", "并购", "电池", "军工"),
        )

    def _fetch_tencent_items(self, *, fetched_at: str) -> list[IntradayNewsItem]:
        url = "https://finance.qq.com/"
        text = self._fetch_text(url)
        return self._extract_items(
            text=text,
            base_url=url,
            source_name="腾讯财经热点",
            fetched_at=fetched_at,
            source_keywords=("A股", "板块", "资金", "热点", "政策", "市场", "公司", "业绩", "涨停"),
        )

    def _fetch_text(self, url: str) -> str:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Referer": "https://finance.qq.com/",
            },
            method="GET",
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            raw = response.read()
            charset = response.headers.get_content_charset() or "utf-8"
            return raw.decode(charset, errors="ignore")

    def _extract_items(
        self,
        *,
        text: str,
        base_url: str,
        source_name: str,
        fetched_at: str,
        source_keywords: tuple[str, ...],
    ) -> list[IntradayNewsItem]:
        candidates: list[IntradayNewsItem] = []
        for match in self._ANCHOR_RE.finditer(text):
            href = match.group("href").strip()
            if not href or href.startswith("#") or href.startswith("javascript:"):
                continue
            title = self._clean_text(match.group("text"))
            if not self._is_valid_title(title):
                continue

            context_start = max(0, match.start() - 120)
            context_end = min(len(text), match.end() + 120)
            context = self._clean_text(text[context_start:context_end])
            time_match = self._TIME_RE.search(context)
            published_at = time_match.group(0) if time_match else ""
            keywords = [item for item in source_keywords if item in title][:4]
            snippet = context[:60] if context and context != title else ""
            candidates.append(
                IntradayNewsItem(
                    source_name=source_name,
                    title=title,
                    url=urllib.parse.urljoin(base_url, href),
                    published_at=published_at,
                    fetched_at=fetched_at,
                    freshness_label=self._freshness_label(published_at),
                    snippet=snippet,
                    keywords=keywords,
                    is_sample=False,
                )
            )

        ranked = sorted(
            self._dedupe(candidates),
            key=lambda item: (len(item.keywords), bool(item.published_at), len(item.title)),
            reverse=True,
        )
        return ranked[: self.max_items_per_source]

    def _clean_text(self, value: str) -> str:
        cleaned = self._TAG_RE.sub(" ", value)
        cleaned = html.unescape(cleaned)
        cleaned = self._SPACE_RE.sub(" ", cleaned).strip(" \t\r\n-_|")
        return cleaned

    def _is_valid_title(self, title: str) -> bool:
        if len(title) < 10 or len(title) > 64:
            return False
        if any(token.lower() in title.lower() for token in self._INVALID_TEXT):
            return False
        chinese_chars = sum(1 for char in title if "\u4e00" <= char <= "\u9fff")
        return chinese_chars >= 6

    def _freshness_label(self, published_at: str) -> str:
        if not published_at:
            return "时间待确认"
        try:
            now = datetime.now()
            published = datetime.strptime(published_at, "%H:%M").replace(year=now.year, month=now.month, day=now.day)
            delta = max(0, int((now - published).total_seconds() // 60))
        except ValueError:
            return "时间待确认"
        if delta <= 15:
            return "15分钟内"
        if delta <= 60:
            return "1小时内"
        return "1小时以上"

    def _sample_items(self, *, source_name: str, fetched_at: str) -> list[IntradayNewsItem]:
        if source_name == "财联社电报":
            return [
                IntradayNewsItem(
                    source_name=source_name,
                    title="示例：午后政策与产业催化线索可重点映射到机器人、算力和电力设备",
                    url="https://www.cls.cn/telegraph",
                    published_at="14:10",
                    fetched_at=fetched_at,
                    freshness_label="示例",
                    snippet="当实时抓取失败时，这里先保留结构占位，避免页面空白。",
                    keywords=["政策", "机器人", "算力"],
                    is_sample=True,
                )
            ]
        return [
            IntradayNewsItem(
                source_name=source_name,
                title="示例：市场热点更适合作为盘中提示，收盘后再结合公告与板块强度确认",
                url="https://finance.qq.com/",
                published_at="13:45",
                fetched_at=fetched_at,
                freshness_label="示例",
                snippet="热点源负责盘中提示，不直接替代盘后确认。",
                keywords=["热点", "板块", "确认"],
                is_sample=True,
            )
        ]

    def _dedupe(self, items: list[IntradayNewsItem]) -> list[IntradayNewsItem]:
        seen: set[str] = set()
        deduped: list[IntradayNewsItem] = []
        for item in items:
            key = f"{item.source_name}:{item.title}"
            if key in seen:
                continue
            seen.add(key)
            deduped.append(item)
        return deduped
