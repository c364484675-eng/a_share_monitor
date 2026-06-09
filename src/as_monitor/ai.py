from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from dataclasses import asdict
from typing import Any

from .models import BoardSnapshot, MarketContext, ScoreResult


def build_manager_prompt(snapshot: BoardSnapshot, score: ScoreResult, market: MarketContext | None = None) -> str:
    market_text = "无市场环境补充"
    if market:
        market_text = (
            f"指数涨跌: {market.index_pct_change:.2f}%, "
            f"市场上涨占比: {market.advancing_ratio:.2%}, "
            f"涨停/跌停: {market.limit_up_count}/{market.limit_down_count}, "
            f"风险偏好偏弱: {'是' if market.risk_off else '否'}"
        )
    return (
        "你是一位偏基本面和交易结合的专业公募基金经理，请基于以下结构化数据输出简洁研判。\n"
        "要求:\n"
        "1. 先给结论: 可关注 / 观察 / 不追高\n"
        "2. 用基金经理晨会口吻写 3 句话\n"
        "3. 明确资金、扩散、龙头、风险四个维度\n"
        "4. 不要编造新闻，不要给具体买卖指令\n\n"
        f"板块快照: {json.dumps(asdict(snapshot), ensure_ascii=False)}\n"
        f"评分结果: {json.dumps(asdict(score), ensure_ascii=False)}\n"
        f"市场环境: {market_text}\n"
    )


class OpenAICompatibleClient:
    """Minimal client for OpenAI-compatible chat completions APIs."""

    def __init__(self, base_url: str | None = None, api_key: str | None = None, model: str | None = None) -> None:
        self.base_url = (base_url or os.getenv("OPENAI_BASE_URL") or "").rstrip("/")
        self.api_key = api_key or os.getenv("OPENAI_API_KEY") or ""
        self.model = model or os.getenv("OPENAI_MODEL") or "gpt-4.1-mini"

    def is_configured(self) -> bool:
        return bool(self.base_url and self.api_key and self.model)

    def summarize(self, prompt: str, timeout: int = 30) -> str:
        if not self.is_configured():
            raise RuntimeError("OpenAI-compatible client is not configured.")
        endpoint = f"{self.base_url}/chat/completions"
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": "你是一名专业 A 股基金经理助理。"},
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
        return body["choices"][0]["message"]["content"].strip()
