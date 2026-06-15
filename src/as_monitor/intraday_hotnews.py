from __future__ import annotations

import html
import json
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

    def __init__(
        self,
        timeout: int = 6,
        max_items_per_source: int = 100,
        max_history: int = 100,
        max_day_titles: int = 600,
    ) -> None:
        self.timeout = timeout
        self.max_items_per_source = max_items_per_source
        self.max_history = max_history
        # 滚动留存：按 (来源:标题) 去重，累计保留最近的快讯，最多 max_history 条(用于网页展示)，
        # 这样网页刷新时不会只剩当前一批，而是把当天陆续抓到的快讯堆叠成可滑动列表。
        self._history: list[IntradayNewsItem] = []
        self._history_keys: set[str] = set()
        # 当天全量标题缓冲：不受 100 条展示上限影响，累积当天所有抓到过的快讯标题(去重，
        # 最多 max_day_titles 条，按当天日期重置)，专供盘后总结让 AI 看到当天更全的信息面。
        self.max_day_titles = max_day_titles
        self._day_titles: list[str] = []
        self._day_title_keys: set[str] = set()
        self._day_titles_date = ""

    def _merge_history(self, fresh_items: list[IntradayNewsItem]) -> list[IntradayNewsItem]:
        """把本次抓到的非示例快讯并入留存缓冲，最新的排在最前。"""
        new_rows = [item for item in fresh_items if not item.is_sample]
        prepend: list[IntradayNewsItem] = []
        for item in new_rows:
            key = f"{item.source_name}:{item.title}"
            if key in self._history_keys:
                continue
            self._history_keys.add(key)
            prepend.append(item)
        if prepend:
            self._history = (prepend + self._history)[: self.max_history]
            # 同步裁剪后的 key 集合，避免内存里残留已被挤出的条目。
            self._history_keys = {f"{item.source_name}:{item.title}" for item in self._history}
        # 同步并入"当天全量标题"缓冲(独立于展示上限，跨当天累积)。
        self._merge_day_titles(new_rows)
        return self._history

    def _merge_day_titles(self, new_rows: list[IntradayNewsItem]) -> None:
        today = datetime.now().strftime("%Y-%m-%d")
        if today != self._day_titles_date:
            # 跨自然日重置，避免把昨天的信息面混进今天的盘后总结。
            self._day_titles = []
            self._day_title_keys = set()
            self._day_titles_date = today
        fresh: list[str] = []
        for item in new_rows:
            title = (item.title or "").strip()
            if not title or title in self._day_title_keys:
                continue
            self._day_title_keys.add(title)
            fresh.append(title)
        if fresh:
            self._day_titles = (fresh + self._day_titles)[: self.max_day_titles]
            self._day_title_keys = set(self._day_titles)

    def day_titles(self, limit: int = 80) -> list[str]:
        """当天累积的快讯标题(最新在前)，供盘后总结让 AI 看到更全的信息面。"""
        return list(self._day_titles[: max(1, limit)])

    def collect(self, fallback_sample: bool = True) -> dict[str, object]:
        items: list[IntradayNewsItem] = []
        statuses: list[IntradayNewsStatus] = []
        fetched_at = datetime.now().isoformat(timespec="seconds")

        # 财联社(cls.cn/telegraph)与腾讯财经热点经实测均抓不到内容(需 JS 渲染/被挡)，
        # 已移除，只保留稳定可用的新浪 7×24 快讯。
        for source_name, fetcher in (
            ("新浪7×24快讯", self._fetch_sina_items),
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
        # 把本次抓到的实时快讯并入滚动留存；若历史里已有内容则以历史为准(累计展示)，
        # 否则在完全没有实时数据时用本批(可能是示例)兜底，保证页面不空白。
        history = self._merge_history(deduped)
        if history:
            display_items = history[: self.max_history]
        else:
            display_items = deduped[: self.max_history]
        live_count = sum(1 for item in display_items if not item.is_sample)
        sample_count = sum(1 for item in display_items if item.is_sample)
        summary = (
            f"盘中快讯已留存 {len(display_items)} 条(上限 {self.max_history})；"
            f"实时 {live_count} 条，示例占位 {sample_count} 条。"
        )
        return {
            "generated_at": fetched_at,
            "summary": summary,
            "items": [asdict(item) for item in display_items],
            "statuses": [asdict(item) for item in statuses],
        }

    _SINA_KEYWORDS = (
        "涨停", "涨价", "算力", "机器人", "半导体", "医药", "并购", "重组", "电池", "军工",
        "政策", "减持", "回购", "订单", "AI", "固态", "稀土", "光伏", "消费", "免税", "芯片", "数据中心",
    )

    def _fetch_sina_items(self, *, fetched_at: str) -> list[IntradayNewsItem]:
        url = (
            "https://zhibo.sina.com.cn/api/zhibo/feed?page=1&page_size=100&zhibo_id=152"
            "&tag_id=0&dire=f&dpc=1&type=0"
        )
        text = self._fetch_text(url, referer="https://finance.sina.com.cn/7x24/")
        try:
            data = json.loads(text)
        except (ValueError, TypeError):
            return []
        rows = (((data.get("result") or {}).get("data") or {}).get("feed") or {}).get("list") or []
        items: list[IntradayNewsItem] = []
        for row in rows:
            raw = str(row.get("rich_text") or row.get("content") or "").strip()
            title = self._clean_text(raw)
            if not title or len(title) < 6:
                continue
            create_time = str(row.get("create_time", "")).strip()
            published_at = create_time[11:16] if len(create_time) >= 16 else ""
            keywords = [item for item in self._SINA_KEYWORDS if item in title][:4]
            # 优先用每条快讯自带的文章链接(docurl),可精确跳转查阅完整信息;否则回退到7×24总页。
            doc_url = str(row.get("docurl") or ((row.get("ext") or {}).get("docurl") if isinstance(row.get("ext"), dict) else "") or "").strip()
            item_url = doc_url or "https://finance.sina.com.cn/7x24/"
            items.append(
                IntradayNewsItem(
                    source_name="新浪7×24快讯",
                    title=title[:80],
                    url=item_url,
                    published_at=published_at,
                    fetched_at=fetched_at,
                    freshness_label=self._freshness_label(published_at),
                    snippet="",
                    keywords=keywords,
                    is_sample=False,
                )
            )
        return items[: self.max_items_per_source]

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

    def _fetch_text(self, url: str, referer: str = "https://finance.qq.com/") -> str:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Referer": referer,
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
