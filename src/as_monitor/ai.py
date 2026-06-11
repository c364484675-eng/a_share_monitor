from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from dataclasses import asdict
from typing import Any

from .models import BoardSnapshot, MarketContext, PolicyAnalysisResult, ScoreResult, StockScoreResult, StockSnapshot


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


def build_manager_prompt(snapshot: BoardSnapshot, score: ScoreResult, market: MarketContext | None = None) -> str:
    return build_board_manager_prompt(snapshot, score, market)


class OpenAICompatibleClient:
    """Minimal client for OpenAI-compatible chat completions APIs."""

    def __init__(self, base_url: str | None = None, api_key: str | None = None, model: str | None = None) -> None:
        resolved_api_key = api_key or os.getenv("DEEPSEEK_API_KEY") or os.getenv("OPENAI_API_KEY") or ""
        resolved_base_url = base_url or os.getenv("DEEPSEEK_BASE_URL") or os.getenv("OPENAI_BASE_URL") or ""
        if not resolved_base_url and resolved_api_key:
            resolved_base_url = "https://api.deepseek.com"

        self.base_url = resolved_base_url.rstrip("/")
        self.api_key = resolved_api_key
        self.model = model or os.getenv("DEEPSEEK_MODEL") or os.getenv("OPENAI_MODEL") or "deepseek-v4-flash"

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
