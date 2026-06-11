from __future__ import annotations

import html
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field

from .review_sources import ReviewSource


@dataclass(slots=True)
class ReviewDigestItem:
    source_name: str
    category: str
    title: str
    url: str
    snippet: str = ""
    matched_keywords: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ReviewDigestStatus:
    source_name: str
    status: str
    mode: str
    item_count: int = 0
    note: str = ""


class PostCloseReviewCollector:
    """Collect post-close clues from relatively stable official sources."""

    _ANCHOR_RE = re.compile(r"<a\b[^>]*href=['\"](?P<href>[^'\"]+)['\"][^>]*>(?P<text>.*?)</a>", re.IGNORECASE | re.DOTALL)
    _TAG_RE = re.compile(r"<[^>]+>")
    _SPACE_RE = re.compile(r"\s+")
    _INVALID_TEXT = ("首页", "更多", "English", "APP", "下载", "注册", "登录", "微博", "微信")

    def __init__(self, timeout: int = 8, max_items_per_source: int = 3) -> None:
        self.timeout = timeout
        self.max_items_per_source = max_items_per_source

    def collect(self, sources: list[ReviewSource], fallback_sample: bool = True) -> dict[str, object]:
        items: list[ReviewDigestItem] = []
        statuses: list[ReviewDigestStatus] = []

        for source in sources:
            if not self._supports_auto_fetch(source):
                statuses.append(
                    ReviewDigestStatus(
                        source_name=source.name,
                        status="manual",
                        mode=source.integration_mode,
                        note="当前版本先作为手动补充源。",
                    )
                )
                continue

            try:
                text = self._fetch_text(source.url)
                extracted = self._extract_items(text=text, source=source)
                if extracted:
                    items.extend(extracted[: self.max_items_per_source])
                    statuses.append(
                        ReviewDigestStatus(
                            source_name=source.name,
                            status="ok",
                            mode=source.integration_mode,
                            item_count=min(len(extracted), self.max_items_per_source),
                            note="已抓到最新标题线索。",
                        )
                    )
                elif fallback_sample:
                    sample_items = self._sample_items_for_source(source)
                    items.extend(sample_items)
                    statuses.append(
                        ReviewDigestStatus(
                            source_name=source.name,
                            status="fallback",
                            mode=source.integration_mode,
                            item_count=len(sample_items),
                            note="官网结构暂未识别到有效标题，先用本地示例占位。",
                        )
                    )
                else:
                    statuses.append(
                        ReviewDigestStatus(
                            source_name=source.name,
                            status="empty",
                            mode=source.integration_mode,
                            note="未识别到可用标题。",
                        )
                    )
            except (urllib.error.URLError, TimeoutError, ValueError) as exc:
                if fallback_sample:
                    sample_items = self._sample_items_for_source(source)
                    items.extend(sample_items)
                    statuses.append(
                        ReviewDigestStatus(
                            source_name=source.name,
                            status="fallback",
                            mode=source.integration_mode,
                            item_count=len(sample_items),
                            note=f"抓取失败，先用示例占位：{exc}",
                        )
                    )
                else:
                    statuses.append(
                        ReviewDigestStatus(
                            source_name=source.name,
                            status="error",
                            mode=source.integration_mode,
                            note=str(exc),
                        )
                    )

        deduped = self._dedupe_items(items)
        ok_count = sum(1 for item in statuses if item.status == "ok")
        fallback_count = sum(1 for item in statuses if item.status == "fallback")
        manual_count = sum(1 for item in statuses if item.status == "manual")
        summary = (
            f"本轮共整理 {len(deduped)} 条盘后线索；"
            f"自动抓取成功 {ok_count} 个源，"
            f"示例补位 {fallback_count} 个源，"
            f"手动补充 {manual_count} 个源。"
        )

        return {
            "summary": summary,
            "items": [asdict(item) for item in deduped[:12]],
            "statuses": [asdict(item) for item in statuses],
        }

    def _supports_auto_fetch(self, source: ReviewSource) -> bool:
        if source.integration_mode not in {"official_web", "rss_or_web"}:
            return False
        if "巨潮" in source.name or "通达信" in source.name:
            return False
        return True

    def _fetch_text(self, url: str) -> str:
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept-Language": "zh-CN,zh;q=0.9",
            },
            method="GET",
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            raw = response.read()
            charset = response.headers.get_content_charset() or "utf-8"
            return raw.decode(charset, errors="ignore")

    def _extract_items(self, text: str, source: ReviewSource) -> list[ReviewDigestItem]:
        keywords = self._keywords_for_source(source)
        candidates: list[ReviewDigestItem] = []

        for match in self._ANCHOR_RE.finditer(text):
            href = match.group("href").strip()
            if not href or href.startswith("javascript:") or href.startswith("#"):
                continue

            title = self._clean_text(match.group("text"))
            if not self._is_valid_title(title):
                continue

            hits = [keyword for keyword in keywords if keyword in title]
            if keywords and not hits and len(candidates) >= self.max_items_per_source * 2:
                continue

            url = urllib.parse.urljoin(source.url, href)
            snippet = f"{source.category}线索：{title}"
            candidates.append(
                ReviewDigestItem(
                    source_name=source.name,
                    category=source.category,
                    title=title,
                    url=url,
                    snippet=snippet,
                    matched_keywords=hits[:3],
                )
            )

        if not candidates:
            return []

        ranked = sorted(
            candidates,
            key=lambda item: (len(item.matched_keywords), len(item.title)),
            reverse=True,
        )
        return self._dedupe_items(ranked)[: self.max_items_per_source]

    def _keywords_for_source(self, source: ReviewSource) -> tuple[str, ...]:
        seed = f"{source.name} {source.category} {source.use_case}"
        base_keywords = [
            "政策",
            "公告",
            "通知",
            "方案",
            "意见",
            "会议",
            "监管",
            "产业",
            "数据",
            "算力",
            "半导体",
            "机器人",
            "低空",
            "电网",
            "并购",
            "回购",
            "订单",
        ]
        return tuple(keyword for keyword in base_keywords if keyword in seed or keyword in source.use_case)

    def _clean_text(self, value: str) -> str:
        cleaned = self._TAG_RE.sub(" ", value)
        cleaned = html.unescape(cleaned)
        cleaned = self._SPACE_RE.sub(" ", cleaned).strip(" \t\r\n-_|")
        return cleaned

    def _is_valid_title(self, title: str) -> bool:
        if len(title) < 8 or len(title) > 60:
            return False
        if any(token.lower() in title.lower() for token in self._INVALID_TEXT):
            return False
        chinese_chars = sum(1 for char in title if "\u4e00" <= char <= "\u9fff")
        return chinese_chars >= 4

    def _dedupe_items(self, items: list[ReviewDigestItem]) -> list[ReviewDigestItem]:
        seen: set[str] = set()
        deduped: list[ReviewDigestItem] = []
        for item in items:
            key = f"{item.source_name}:{item.title}"
            if key in seen:
                continue
            seen.add(key)
            deduped.append(item)
        return deduped

    def _sample_items_for_source(self, source: ReviewSource) -> list[ReviewDigestItem]:
        samples = {
            "中国政府网": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "国务院常务会议关注新质生产力与重点产业升级",
                    source.url,
                    "适合盘后提炼政策主线。",
                    ["政策", "产业"],
                )
            ],
            "国家发改委": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "发改委围绕设备更新与重点投资方向发布新安排",
                    source.url,
                    "更适合映射设备、基建、能源方向。",
                    ["产业", "设备更新"],
                )
            ],
            "工信部": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "工信部继续强调算力、机器人与先进制造发展",
                    source.url,
                    "适合映射算力、机器人、半导体链。",
                    ["算力", "机器人"],
                )
            ],
            "中国证监会": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "证监会就并购重组与资本市场改革释放新信号",
                    source.url,
                    "适合盘后关注券商、并购、回购线索。",
                    ["监管", "并购"],
                )
            ],
            "上海证券交易所": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "上交所盘后公告与监管问询适合补充个股异动线索",
                    source.url,
                    "适合交叉验证公告催化。",
                    ["公告", "监管"],
                )
            ],
            "深圳证券交易所": [
                ReviewDigestItem(
                    source.name,
                    source.category,
                    "深交所盘后披露适合补充订单、回购与互动线索",
                    source.url,
                    "适合交叉验证次日观察池。",
                    ["公告", "回购"],
                )
            ],
        }
        return samples.get(source.name, [])


def build_sample_review_digest(sources: list[ReviewSource]) -> dict[str, object]:
    collector = PostCloseReviewCollector()
    return collector.collect(sources, fallback_sample=True)
