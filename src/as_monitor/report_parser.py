from __future__ import annotations

import re


def _compact_text(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def _slice_between(text: str, start_marker: str, end_markers: tuple[str, ...]) -> str:
    start = text.find(start_marker)
    if start < 0:
        return ""
    start += len(start_marker)
    end_positions = [text.find(marker, start) for marker in end_markers if text.find(marker, start) >= 0]
    end = min(end_positions) if end_positions else len(text)
    return text[start:end].strip()


def _split_points(text: str, limit: int = 4) -> list[str]:
    cleaned = _compact_text(text)
    if not cleaned:
        return []
    parts = re.split(r"[;；。!?！]\s*", cleaned)
    points: list[str] = []
    for item in parts:
        sentence = item.strip(" -:：，,")
        if len(sentence) < 10:
            continue
        points.append(sentence)
        if len(points) >= limit:
            break
    return points


def _extract_companies(section_text: str) -> list[dict[str, object]]:
    pattern = re.compile(r"([\u4e00-\u9fffA-Za-z]{2,12})\s*(\d{6})")
    seen: set[str] = set()
    results: list[dict[str, object]] = []
    for match in pattern.finditer(section_text):
        name = match.group(1).strip()
        symbol = match.group(2)
        if symbol in seen:
            continue
        seen.add(symbol)
        window = section_text[match.end() : match.end() + 260]
        reasons = _split_points(window, limit=3)
        results.append(
            {
                "name": name,
                "symbol": symbol,
                "reasons": reasons,
                "stage": "观察跟踪" if len(reasons) <= 1 else "值得复盘",
            }
        )
        if len(results) >= 10:
            break
    return results


def _extract_hot_reports(section_text: str) -> list[str]:
    anchor = "今日热门研报TOP5"
    start = section_text.find(anchor)
    if start < 0:
        return []
    raw = section_text[start + len(anchor) :]
    lines = [line.strip() for line in re.split(r"[\r\n]+", raw) if line.strip()]
    reports: list[str] = []
    for line in lines:
        if len(line) < 8:
            continue
        reports.append(line)
        if len(reports) >= 5:
            break
    return reports


def _extract_related_stocks(section_text: str) -> list[str]:
    match = re.search(r"A股相关公司[:：]\s*([^。；\n]+)", section_text)
    if not match:
        return []
    return [item.strip() for item in re.split(r"[、,，]", match.group(1)) if item.strip()][:8]


def parse_report_text(text: str) -> dict[str, object]:
    raw_text = str(text or "").strip()
    if not raw_text:
        return {
            "input_text": "",
            "headline": "待输入",
            "publish_time": "",
            "company_count": 0,
            "companies": [],
            "macro_points": [],
            "industry_points": [],
            "related_stocks": [],
            "hot_reports": [],
            "sections": {},
            "summary": "请先粘贴研报截图识别文本或研报摘要。",
        }

    publish_match = re.search(r"(20\d{2}[./年-]\d{1,2}[./月-]\d{1,2}[^ \n]{0,12}星期[一二三四五六日天]?)", raw_text)
    headline_match = re.search(r"(风口研报[^ \n]{0,20})", raw_text)
    headline = headline_match.group(1) if headline_match else "盘后研报拆解"
    publish_time = publish_match.group(1) if publish_match else ""

    industry_company = _slice_between(raw_text, "行业/公司", ("宏观策略", "宏观策略·机构观点", "产业跟踪"))
    macro_section = _slice_between(raw_text, "宏观策略", ("产业跟踪", "风口研报·数据雷达"))
    if not macro_section:
        macro_section = _slice_between(raw_text, "宏观策略·机构观点", ("产业跟踪", "风口研报·数据雷达"))
    industry_tracking = _slice_between(raw_text, "产业跟踪", ("风口研报·数据雷达",))
    radar_section = _slice_between(raw_text, "风口研报·数据雷达", tuple())

    companies = _extract_companies(industry_company)
    macro_points = _split_points(macro_section, limit=4)
    industry_points = _split_points(industry_tracking, limit=4)
    related_stocks = _extract_related_stocks(industry_tracking)
    hot_reports = _extract_hot_reports(radar_section)

    summary_parts = []
    if companies:
        summary_parts.append(f"识别到 {len(companies)} 只重点公司")
    if related_stocks:
        summary_parts.append(f"提取到 {len(related_stocks)} 只行业映射股")
    if macro_points:
        summary_parts.append("已拆出宏观策略观点")
    if hot_reports:
        summary_parts.append("已拆出热门研报线索")
    summary = "，".join(summary_parts) if summary_parts else "已完成文本拆解，但原始内容可识别结构有限。"

    return {
        "input_text": raw_text,
        "headline": headline,
        "publish_time": publish_time,
        "company_count": len(companies),
        "companies": companies,
        "macro_points": macro_points,
        "industry_points": industry_points,
        "related_stocks": related_stocks,
        "hot_reports": hot_reports,
        "sections": {
            "industry_company": _compact_text(industry_company)[:800],
            "macro": _compact_text(macro_section)[:800],
            "industry_tracking": _compact_text(industry_tracking)[:800],
            "radar": _compact_text(radar_section)[:800],
        },
        "summary": summary,
    }
