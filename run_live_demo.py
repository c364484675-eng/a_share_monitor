from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.data_source import DataSourceError, LiveSnapshotService, TencentFinanceDataSource
from as_monitor.sample_data import demo_board_snapshots, demo_market_context
from as_monitor.scoring import BoardScoringEngine


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run live A-share sector monitoring demo.")
    parser.add_argument(
        "--sector-type",
        choices=["industry", "concept"],
        default="industry",
        help="Which board universe to fetch.",
    )
    parser.add_argument("--top", type=int, default=5, help="How many top boards to fetch.")
    parser.add_argument(
        "--fallback-sample",
        action="store_true",
        help="Fallback to built-in sample data if live data is unavailable.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    engine = BoardScoringEngine()
    sector_type = "\u884c\u4e1a\u677f\u5757" if args.sector_type == "industry" else "\u6982\u5ff5\u677f\u5757"

    try:
        service = LiveSnapshotService(TencentFinanceDataSource())
        snapshots, market = service.fetch_top_board_snapshots(sector_type=sector_type, top_n=args.top)
        source_label = "Tencent Finance live data"
    except DataSourceError as exc:
        if not args.fallback_sample:
            print(f"\u5b9e\u65f6\u6570\u636e\u4e0d\u53ef\u7528: {exc}")
            print("\u4f60\u53ef\u4ee5\u5148\u52a0\u4e0a --fallback-sample \u770b\u6d41\u7a0b\uff0c\u6216\u7a0d\u540e\u518d\u8fde\u8c03\u817e\u8baf\u9875\u9762\u6570\u636e\u3002")
            return 1
        category = "industry" if args.sector_type == "industry" else "concept"
        snapshots = [item for item in demo_board_snapshots() if item.category == category][: args.top]
        market = demo_market_context()
        source_label = f"sample fallback ({exc})"

    print(f"A\u80a1\u5b9e\u65f6\u677f\u5757\u8bc4\u5206\u6f14\u793a | source={source_label}")
    print("=" * 72)
    for snapshot in snapshots:
        result = engine.score(snapshot, market)
        print(f"[{snapshot.category}] {snapshot.name}")
        print(f"\u677f\u5757\u6da8\u8dcc: {snapshot.board_change_pct:.2f}% | \u673a\u4f1a\u5206: {result.total_score:.2f} | \u7ea7\u522b: {result.opportunity_level}")
        print(
            "\u5206\u9879: "
            f"\u8d44\u91d1={result.breakdown.capital_strength:.1f}, "
            f"\u6301\u7eed={result.breakdown.persistence:.1f}, "
            f"\u6269\u6563={result.breakdown.breadth:.1f}, "
            f"\u9f99\u5934={result.breakdown.leader_quality:.1f}, "
            f"\u98ce\u9669\u6263\u5206={result.breakdown.risk_penalty:.1f}"
        )
        print(f"\u6807\u7b7e: {', '.join(result.tags) if result.tags else '\u65e0'}")
        print(f"\u6458\u8981: {result.summary}")
        print("-" * 72)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
