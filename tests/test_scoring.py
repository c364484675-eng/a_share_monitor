from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.sample_data import demo_board_snapshots, demo_market_context, demo_stock_snapshots
from as_monitor.scoring import BoardScoringEngine, StockScoringEngine


class BoardScoringEngineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = BoardScoringEngine()
        self.stock_engine = StockScoringEngine()
        self.market = demo_market_context()
        self.snapshots = demo_board_snapshots()
        self.stock_snapshots = demo_stock_snapshots()

    def test_strong_board_scores_above_weak_board(self) -> None:
        strong = self.engine.score(self.snapshots[0], self.market)
        weak = self.engine.score(self.snapshots[2], self.market)
        self.assertGreater(strong.total_score, weak.total_score)
        self.assertEqual(strong.opportunity_level, "主线候选")

    def test_negative_inflow_adds_risk_penalty(self) -> None:
        weak = self.engine.score(self.snapshots[2], self.market)
        self.assertGreaterEqual(weak.breakdown.risk_penalty, 6.0)

    def test_tags_include_breadth_when_board_is_spreading(self) -> None:
        strong = self.engine.score(self.snapshots[0], self.market)
        self.assertIn("板块扩散良好", strong.tags)

    def test_attack_structure_prefers_limit_up_spread(self) -> None:
        attack = self.engine.describe_attack_structure(self.snapshots[0])
        self.assertEqual(attack["profile"], "涨停扩散")
        self.assertGreaterEqual(attack["strength_score"], 70)

    def test_stock_scoring_prefers_strong_stock(self) -> None:
        strong = self.stock_engine.score(self.stock_snapshots[0], self.market)
        weak = self.stock_engine.score(self.stock_snapshots[2], self.market)
        self.assertGreater(strong.total_score, weak.total_score)
        self.assertIn(strong.opportunity_level, {"优先跟踪", "重点观察"})


if __name__ == "__main__":
    unittest.main()
