from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.ai import OpenAICompatibleClient, build_manager_prompt
from as_monitor.sample_data import demo_board_snapshots, demo_market_context
from as_monitor.scoring import BoardScoringEngine


def main() -> None:
    market = demo_market_context()
    engine = BoardScoringEngine()
    client = OpenAICompatibleClient()

    print("A股板块评分演示")
    print("=" * 72)
    for snapshot in demo_board_snapshots():
        result = engine.score(snapshot, market)
        print(f"[{snapshot.category}] {snapshot.name}")
        print(f"机会分: {result.total_score:.2f} | 级别: {result.opportunity_level}")
        print(
            "分项: "
            f"资金={result.breakdown.capital_strength:.1f}, "
            f"持续={result.breakdown.persistence:.1f}, "
            f"扩散={result.breakdown.breadth:.1f}, "
            f"龙头={result.breakdown.leader_quality:.1f}, "
            f"风险扣分={result.breakdown.risk_penalty:.1f}"
        )
        print(f"标签: {', '.join(result.tags) if result.tags else '无'}")
        print(f"摘要: {result.summary}")
        if client.is_configured():
            prompt = build_manager_prompt(snapshot, result, market)
            try:
                ai_summary = client.summarize(prompt)
            except RuntimeError as exc:
                ai_summary = f"AI 调用失败: {exc}"
            print(f"AI研判: {ai_summary}")
        else:
            prompt = build_manager_prompt(snapshot, result, market)
            prompt_preview = prompt[:180].replace("\n", " ")
            print(f"AI提示词预览: {prompt_preview}...")
        print("-" * 72)

    print("结构化输出示例")
    print("=" * 72)
    payload = engine.explain(demo_board_snapshots()[0], market)
    print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
