from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .models import BoardSnapshot, MarketContext, PolicyAnalysisResult, ScoreResult, StockScoreResult, StockSnapshot


AI_CONFIG_PATH = Path(__file__).resolve().parents[2] / "data_cache" / "ai_config.json"


def load_ai_config() -> dict[str, Any]:
    """读取本地 AI 配置(api_key / base_url / model / judgment_enabled)。

    存放于 data_cache/ai_config.json(已 gitignore),让 Key 配置一次后持久保存，
    不必每次手动填入，也不写进源码/版本库。
    """
    try:
        if AI_CONFIG_PATH.exists():
            data = json.loads(AI_CONFIG_PATH.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
    except Exception:
        pass
    return {}


def save_ai_config(updates: dict[str, Any]) -> None:
    """合并写入本地 AI 配置。best-effort，失败静默。"""
    try:
        current = load_ai_config()
        current.update({k: v for k, v in updates.items() if v is not None})
        AI_CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
        AI_CONFIG_PATH.write_text(json.dumps(current, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _market_text(market: MarketContext | None, *, index_label: str = "指数涨跌") -> str:
    if market is None:
        return "暂无市场环境补充。"
    return (
        f"{index_label}: {market.index_pct_change:.2f}%, "
        f"上涨占比: {market.advancing_ratio:.2%}, "
        f"涨停/跌停: {market.limit_up_count}/{market.limit_down_count}, "
        f"风险偏好: {'偏弱' if market.risk_off else '偏强'}"
    )


def build_board_manager_prompt(snapshot: BoardSnapshot, score: ScoreResult, market: MarketContext | None = None) -> str:
    return (
        "你是一位偏基本面与交易结合的专业公募基金经理，请基于以下结构化数据给出简洁研判。\n"
        "要求:\n"
        "1. 先给一句结论：可关注 / 观察 / 不追高。\n"
        "2. 用基金经理晨会口吻写 3 句以内。\n"
        "3. 明确资金、扩散、龙头、风险四个维度。\n"
        "4. 不要编造新闻，不要给出具体买卖指令。\n"
        f"板块快照: {json.dumps(asdict(snapshot), ensure_ascii=False)}\n"
        f"规则评分: {json.dumps(asdict(score), ensure_ascii=False)}\n"
        f"市场环境: {_market_text(market)}\n"
    )


def build_stock_manager_prompt(snapshot: StockSnapshot, score: StockScoreResult, market: MarketContext | None = None) -> str:
    return (
        "你是一位偏基本面与交易结合的专业公募基金经理，请基于以下结构化数据给出个股研判。\n"
        "要求:\n"
        "1. 先给一句结论：可关注 / 观察 / 不追高。\n"
        "2. 用基金经理晨会口吻写 3 到 5 句。\n"
        "3. 明确趋势、资金、位置、风险四个维度。\n"
        "4. 不要编造新闻，不要给出具体买卖指令。\n"
        f"个股快照: {json.dumps(asdict(snapshot), ensure_ascii=False)}\n"
        f"规则评分: {json.dumps(asdict(score), ensure_ascii=False)}\n"
        f"市场环境: {_market_text(market, index_label='上证涨跌')}\n"
    )


def build_policy_manager_prompt(result: PolicyAnalysisResult) -> str:
    return (
        "你是一位 A 股主动权益基金经理，请根据下面的政策/舆情规则分析结果，输出盘后复盘视角的研判。\n"
        "要求:\n"
        "1. 先给一句总判断：主线预备方向 / 主题催化 / 仅事件扰动。\n"
        "2. 再写 3 到 5 句，说明持续性、受益方向、风险点、明日观察重点。\n"
        "3. 不要编造额外新闻，不要给出具体买卖指令。\n"
        f"政策分析结果: {json.dumps(asdict(result), ensure_ascii=False)}\n"
    )


def build_review_manager_prompt(review_payload: dict[str, Any]) -> str:
    digest = review_payload.get("auto_digest") or {}
    auto_policy = review_payload.get("auto_policy") or {}
    return (
        "你是一位 A 股主动权益基金经理，请基于盘后自动抓取结果和规则分析结果做整合复盘。\n"
        "要求:\n"
        "1. 先给一句总判断：主线机会 / 事件催化 / 仅观察。\n"
        "2. 再用 4 句以内说明：政策主线、涉及板块、潜在受益股、主要风险。\n"
        "3. 优先整合底层规则已经识别出的板块与个股，不要脱离底层结果另起炉灶。\n"
        "4. 不要编造新闻，不要给出具体买卖指令。\n"
        f"自动抓取摘要: {json.dumps(digest, ensure_ascii=False)}\n"
        f"规则分析结果: {json.dumps(auto_policy, ensure_ascii=False)}\n"
    )


def build_intraday_manager_prompt(
    snapshot: BoardSnapshot,
    score: ScoreResult,
    intraday: dict[str, Any],
    market: MarketContext | None = None,
) -> str:
    return (
        "你是一位偏交易执行的 A 股基金经理，请根据盘中板块快照、规则评分和盘中信号，输出简洁判断。\n"
        "要求:\n"
        "1. 先给结论：主线跟踪 / 潜伏观察 / 谨慎冲高。\n"
        "2. 再用 3 句以内说明：强度、扩散、梯队、风险。\n"
        "3. 不要脱离给定数据自行编造催化。\n"
        "4. 不要给出具体买卖指令。\n"
        f"板块快照: {json.dumps(asdict(snapshot), ensure_ascii=False)}\n"
        f"规则评分: {json.dumps(asdict(score), ensure_ascii=False)}\n"
        f"盘中信号: {json.dumps(intraday, ensure_ascii=False)}\n"
        f"市场环境: {_market_text(market)}\n"
    )


def build_scheduled_judgment_prompt(
    window_label: str,
    boards: list[dict[str, Any]],
    open_pool: list[dict[str, Any]],
    market: MarketContext | None = None,
    previous: dict[str, Any] | None = None,
    news_titles: list[str] | None = None,
) -> str:
    top_boards = [
        f"{b.get('name','')}(强度{float(b.get('strength',{}).get('strength_score',0)):.0f}/"
        f"{b.get('intraday',{}).get('stage','')})"
        for b in boards[:5]
    ]
    picks = [
        f"{s.get('name','')}{s.get('symbol','')} {float(s.get('pct_change',0)):+.1f}% "
        f"[{'追高谨慎' if s.get('caution') else '可关注'}]({s.get('board_name','')})"
        for s in open_pool[:6]
    ]
    prev_block = ""
    review_line = ""
    if previous and str(previous.get("text", "")).strip():
        prev_label = previous.get("label", "上一次")
        prev_text = str(previous.get("text", "")).strip()
        prev_block = f"\n上一次「{prev_label}」研判内容(供你复盘):\n{prev_text}\n"
        review_line = (
            f"0. **先复盘**「{prev_label}」那次研判：到现在这段时间里，它判断的方向/强弱/风险是否兑现、"
            "有无变化或证伪(1-2 句),再据此推进本次研判。\n"
        )
    news = [t for t in (news_titles or []) if t][:40]
    news_block = f"\n截至当前的当天快讯(信息面):\n{' | '.join(news)}\n" if news else ""
    news_line = "结合上面的信息面(政策/产业/事件)印证或修正板块判断；" if news else ""
    return (
        f"你是一位 A 股主动权益基金经理，现在是「{window_label}」时段。请**结合大盘走势与当天信息面**，"
        "并**承接上一次研判**，基于今日规则引擎筛出的强势板块和开仓候选，给出一段简洁研判。要求:\n"
        + review_line +
        "1. 结合大盘(指数涨跌、情绪强弱、上涨家数)判断今日是进攻/均衡/防守，并据此给出**总体仓位倾向**(加/控/减)。\n"
        f"2. {news_line}给一句总判断：当前重点关注方向。\n"
        "3. 指出开仓候选里哪些适合低吸/补涨、哪些已高位需回避追高(大盘弱时更应保守)。\n"
        "4. 提示主要风险与下一时段观察重点。\n"
        "5. 6-9 句，不编造新闻(只能引用下方给出的快讯)，不给具体买卖指令。\n"
        f"大盘走势: {_market_text(market)}\n"
        f"强势板块: {'、'.join(top_boards) or '暂无'}\n"
        f"开仓候选: {'；'.join(picks) or '暂无'}\n"
        + news_block
        + prev_block
    )


def build_postclose_summary_prompt(
    boards: list[dict[str, Any]],
    open_pool: list[dict[str, Any]],
    market: MarketContext | None = None,
    news_titles: list[str] | None = None,
    session_digest: str = "",
    previous: dict[str, Any] | None = None,
) -> str:
    """盘后总结专用：综合全天板块走势 + 信息面，给出当天总结 + 次日预测。"""
    top_boards = [
        f"{b.get('name','')}(强度{float(b.get('strength',{}).get('strength_score',0)):.0f}/"
        f"涨{float(b.get('metrics',{}).get('board_change_pct',0)):.1f}%/"
        f"涨停{int(b.get('metrics',{}).get('limit_up_count',0))})"
        for b in boards[:6]
    ]
    picks = [
        f"{s.get('name','')}{s.get('symbol','')} {float(s.get('pct_change',0)):+.1f}%({s.get('board_name','')})"
        for s in open_pool[:6]
    ]
    news = [t for t in (news_titles or []) if t][:60]
    prev_block = ""
    review_line = ""
    if previous and str(previous.get("text", "")).strip():
        prev_label = previous.get("label", "上一次")
        prev_block = f"\n盘中最后一次「{prev_label}」研判(供复盘):\n{str(previous.get('text','')).strip()}\n"
        review_line = f"0. 先简短复盘「{prev_label}」的判断今日是否兑现(1-2 句)。\n"
    return (
        "你是一位 A 股主动权益基金经理，现在是**盘后总结**时段。请综合**全天大盘走势、板块强弱与信息面(快讯)**，"
        "做一份当天总结并给出次日预测。要求:\n"
        + review_line +
        "1. 【当天总结】用 3-5 句概括：大盘定调(指数/情绪/上涨家数)、全天最强的资金主线与板块、"
        "开仓候选表现、信息面(政策/产业/事件)对盘面的影响。\n"
        "2. 【次日预测】用 3-5 句给出：可能延续的主线、需要次日开盘验证的方向、需规避的高位/退潮方向、"
        "重点关注的板块或事件，以及**次日总体仓位倾向**(加/控/减)。\n"
        "3. 不编造具体新闻标题/研报评级/目标价；不确定处说明“需进一步观察”。不给具体买卖指令。\n"
        f"全天大盘: {_market_text(market)}\n"
        f"当日强势板块: {'、'.join(top_boards) or '暂无'}\n"
        f"开仓候选表现: {'；'.join(picks) or '暂无'}\n"
        f"盘中沉淀: {session_digest or '暂无'}\n"
        f"今日信息面(快讯): {' | '.join(news) or '暂无'}\n"
        + prev_block
    )


def build_multiday_judgment_prompt(items: list[dict[str, Any]]) -> str:
    def _tf_text(tf: dict[str, Any], label: str) -> str:
        if not tf or not tf.get("ok"):
            return ""
        return f"{label}{tf.get('cum', 0):+.1f}%({tf.get('direction', '')})"

    lines: list[str] = []
    for it in items:
        fund = it.get("fundamental") or {}
        mf = it.get("multiframe") or {}
        traj = " / ".join(f"{float(d.get('pct', 0)):+.1f}%" for d in it.get("daily", [])) or "暂无日线"
        if fund.get("fundamental_ready"):
            fund_txt = (
                f"净利同比 {fund.get('net_profit_yoy','?')}% / ROE {fund.get('roe','?')}% / "
                f"营收同比 {fund.get('revenue_yoy','?')}%(报告期 {fund.get('report_period','?')})"
            )
        else:
            fund_txt = "季报数据暂缺"
        tf_parts = [
            _tf_text(mf.get("weekly"), "周线近4周"),
            _tf_text(mf.get("m30"), "30分近8根"),
        ]
        tf_txt = "；多周期:" + "、".join(p for p in tf_parts if p) if any(tf_parts) else ""
        fut = it.get("futures") or {}
        fut_txt = f"；相关期货:{fut.get('label')}" if fut and fut.get("label") else ""
        lines.append(
            f"- {it.get('name','')}{it.get('symbol','')}（板块 {it.get('parent_board') or '—'}，"
            f"首次追踪 {it.get('first_date','')}）：日线近5日 {traj}，累计 {it.get('cum',0)}%{tf_txt}；{fund_txt}{fut_txt}"
        )
    return (
        "你是一位 A 股主动权益基金经理。以下是系统近期追踪过的个股，含**日线(近5日)、周线(近4周)、30分钟线(近8根)**"
        "三个周期的真实走势、季报基本面，以及**所属板块**和**相关商品期货催化**(若该板块与有色/能源/农产品等期货相关)。\n"
        "请做**多周期共振 + 板块/期货联动**的综合研判:\n"
        "1. 逐只点评(每只 1-2 句):结合日线/周线/30分钟判断趋势是否同向(多周期共振走强=较强信号;周线弱而日线强=可能反弹/需谨慎);"
        "业绩是否支撑;所属板块强弱与相关期货催化(利好/利空)是否支持;当前位置是否安全。\n"
        "2. 整体结论:多周期共振 + 板块/期货共振最好的 1-2 只(值得继续关注)及理由,以及多周期走弱/背离/期货利空应回避或兑现的。\n"
        "3. 重要约束:你无法联网获取实时新闻和券商研报，请仅基于以上走势/季报/板块/期货数据、结合你对相关公司/行业的既有认知做判断，"
        "不要编造具体的新闻标题、研报评级或目标价；不确定处说明“需进一步核实”。\n"
        "数据:\n" + "\n".join(lines) + "\n"
    )


def build_watch_stock_prompt(items: list[dict[str, Any]]) -> str:
    """自选股加减仓研判提示词：要求 AI 对每只票给出动作标签(严格 JSON 输出便于解析)。"""

    def _tf_text(tf: dict[str, Any], label: str) -> str:
        if not tf or not tf.get("ok"):
            return ""
        return f"{label}{tf.get('cum', 0):+.1f}%({tf.get('direction', '')})"

    lines: list[str] = []
    for it in items:
        fund = it.get("fundamental") or {}
        mf = it.get("multiframe") or {}
        tech = it.get("tech") or {}
        if fund.get("fundamental_ready"):
            fund_txt = (
                f"净利同比 {fund.get('net_profit_yoy','?')}% / ROE {fund.get('roe','?')}% / "
                f"营收同比 {fund.get('revenue_yoy','?')}%(报告期 {fund.get('report_period','?')})"
            )
        else:
            fund_txt = "季报数据暂缺"
        tf_parts = [
            _tf_text(mf.get("weekly"), "周线近4周"),
            _tf_text(mf.get("daily"), "日线近5日"),
            _tf_text(mf.get("m30"), "30分近8根"),
        ]
        tf_txt = "；多周期:" + "、".join(p for p in tf_parts if p) if any(tf_parts) else "；多周期数据暂缺"
        tech_txt = ""
        if tech:
            sigs = tech.get("signals") or []
            tech_txt = f"；技术信号:{'、'.join(sigs)}" if sigs else ""
        lines.append(
            f"- {it.get('name','')}({it.get('symbol','')})：当前涨跌 {it.get('pct_change',0):+.2f}%"
            f"{tf_txt}{tech_txt}；{fund_txt}"
        )
    return (
        "你是一位 A 股主动权益基金经理，需要对持有/观察的自选股给出**加减仓动作建议**。\n"
        "判断维度：日线/周线/30分钟多周期趋势是否共振、技术信号(低位放量/趋势反转/KDJ金叉等)、"
        "季报基本面是否支撑、当前位置是否安全。\n"
        "重要约束：你无法联网获取实时新闻和券商研报，请仅基于以上多周期走势、技术信号与季报数据、"
        "结合你对相关公司/行业的既有认知判断，不要编造新闻标题/研报评级/目标价。\n"
        "动作只能从这四个里选一个：加仓、减仓、清仓、继续观察。\n"
        "**只输出一个 JSON 数组**，不要任何额外文字，格式：\n"
        '[{"symbol":"代码","name":"名称","action":"加仓|减仓|清仓|继续观察","reason":"一句话理由(20字内)"}]\n'
        "数据:\n" + "\n".join(lines) + "\n"
    )


def build_manager_prompt(snapshot: BoardSnapshot, score: ScoreResult, market: MarketContext | None = None) -> str:
    return build_board_manager_prompt(snapshot, score, market)


class OpenAICompatibleClient:
    """Minimal client for OpenAI-compatible chat completions APIs."""

    def __init__(self, base_url: str | None = None, api_key: str | None = None, model: str | None = None) -> None:
        cfg = load_ai_config()
        resolved_api_key = api_key or os.getenv("DEEPSEEK_API_KEY") or os.getenv("OPENAI_API_KEY") or cfg.get("api_key") or ""
        resolved_base_url = base_url or os.getenv("DEEPSEEK_BASE_URL") or os.getenv("OPENAI_BASE_URL") or cfg.get("base_url") or ""
        if not resolved_base_url and resolved_api_key:
            resolved_base_url = "https://api.deepseek.com"

        self.base_url = resolved_base_url.rstrip("/")
        self.api_key = resolved_api_key
        self.model = model or os.getenv("DEEPSEEK_MODEL") or os.getenv("OPENAI_MODEL") or cfg.get("model") or "deepseek-v4-flash"

    def is_configured(self) -> bool:
        return bool(self.base_url and self.api_key and self.model)

    def provider_label(self) -> str:
        base = self.base_url.lower()
        if "deepseek" in base:
            return "DeepSeek"
        return "OpenAI-compatible"

    def update_config(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
    ) -> None:
        if api_key is not None:
            self.api_key = api_key.strip()
        if base_url is not None:
            self.base_url = base_url.strip().rstrip("/")
        elif not self.base_url and self.api_key:
            self.base_url = "https://api.deepseek.com"
        if model is not None and model.strip():
            self.model = model.strip()
        # 持久化到本地配置文件，使 Key 配置一次后长期生效(下次启动自动加载)。
        save_ai_config({"api_key": self.api_key, "base_url": self.base_url, "model": self.model})

    def clear_config(self) -> None:
        self.api_key = ""

    def summarize(self, prompt: str, timeout: int = 30) -> str:
        if not self.is_configured():
            raise RuntimeError("OpenAI-compatible client is not configured.")

        endpoint = f"{self.base_url}/chat/completions"
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": "你是一名专业的 A 股基金经理助理，擅长把规则信号整理成简洁、克制、可执行的研判摘要。"},
                {"role": "user", "content": prompt},
            ],
            "temperature": 0.2,
        }
        request = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="ignore")
            raise RuntimeError(f"API request failed: {exc.code} {detail}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"API request failed: {exc.reason}") from exc

        try:
            content = body["choices"][0]["message"]["content"].strip()
        except (KeyError, IndexError, TypeError, AttributeError) as exc:
            raise RuntimeError(f"AI response parse failed: {json.dumps(body, ensure_ascii=False)}") from exc
        if not content:
            raise RuntimeError("AI returned empty content.")
        return content
