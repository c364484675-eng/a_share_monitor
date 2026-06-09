from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.dashboard import DashboardService
from as_monitor.sample_data import demo_board_snapshots, demo_market_context, demo_stock_snapshots


class SampleDashboardService(DashboardService):
    def fetch_snapshots(self, sector_type: str, top_n: int, fallback_sample: bool):
        category = "concept" if sector_type == "concept" else "industry"
        snapshots = [item for item in demo_board_snapshots() if item.category == category]
        return snapshots[:top_n], demo_market_context(), "sample"

    def fetch_stock_snapshot(self, query: str, fallback_sample: bool):
        matched = next((item for item in demo_stock_snapshots() if query in {item.name, item.symbol, item.symbol[2:]}), None)
        if matched is None:
            matched = demo_stock_snapshots()[0]
        return matched, demo_market_context(), "sample"


class DashboardServiceTests(unittest.TestCase):
    def test_dashboard_payload_contains_boards_and_alerts(self) -> None:
        service = SampleDashboardService()
        payload = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)

        self.assertEqual(payload["source"], "sample")
        self.assertTrue(payload["boards"])
        self.assertIn("alerts", payload)
        self.assertEqual(payload["boards"][0]["name"], "半导体")
        self.assertEqual(payload["boards"][0]["score"]["opportunity_level"], "主线候选")
        self.assertEqual(len(payload["boards"][0]["leaders"]), 3)

    def test_alerts_are_not_duplicated_on_same_signal(self) -> None:
        service = SampleDashboardService()
        first = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)
        second = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)

        self.assertEqual(len(first["alerts"]), 1)
        self.assertEqual(len(second["alerts"]), 1)

    def test_stock_payload_contains_analysis(self) -> None:
        service = SampleDashboardService()
        payload = service.get_stock_data(query="北方华创", fallback_sample=True)

        self.assertEqual(payload["source"], "sample")
        self.assertEqual(payload["stock"]["name"], "北方华创")
        self.assertIn("score", payload["stock"])
        self.assertIn(payload["stock"]["score"]["opportunity_level"], {"可关注", "重点观察", "仅跟踪", "不追高"})
