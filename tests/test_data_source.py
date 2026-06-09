from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.data_source import LiveSnapshotService, TencentFinanceDataSource


class FakeTencentFinanceDataSource(TencentFinanceDataSource):
    def _fetch_text(self, url: str) -> str:
        if "ff_sz002371" in url:
            return 'v_ff_sz002371="1~北方华创~sz002371~8600.00~8.20~0~0~0";'
        if "qt.gtimg.cn" in url and "sz002371" in url and "ff_" not in url:
            return (
                'v_sz002371="51~北方华创~002371~356.80~332.20~340.20~182345~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~20260608150000~24.60~7.41~359.90~338.50~0~460000~7.80~42.60~0~0~6.44~1180.00~1350.00~6.80";'
            )
        if "qt.gtimg.cn" in url:
            return (
                'v_s_sh000001="1~上证指数~000001~3360.11~+11.38~+0.34%~120000~1000000";'
                'v_s_sz399001="1~深证成指~399001~10200.55~-5.12~-0.05%~98000~850000";'
                'v_s_sz399006="1~创业板指~399006~1980.20~+8.88~+0.45%~88000~760000";'
            )
        return """
        {
          "code": 0,
          "msg": "ok",
          "data": {
            "rank_list": [
              {
                "code": "pt01801077",
                "name": "半导体",
                "zdf": "4.30",
                "zljlr": "45109.32",
                "zljlr_d5": "19977.68",
                "turnover": "1556951",
                "zgb": "11/28",
                "lzg": {"code": "sh688256", "name": "寒武纪", "zdf": "11.30", "zxj": "999.99"}
              },
              {
                "code": "pt01801078",
                "name": "机器人",
                "zdf": "2.10",
                "zljlr": "21888.10",
                "zljlr_d5": "9988.22",
                "turnover": "1200000",
                "zgb": "8/20",
                "lzg": {"code": "sz002031", "name": "巨轮智能", "zdf": "9.97", "zxj": "9.99"}
              }
            ]
          }
        }
        """

    def _fetch_search_text(self, url: str) -> str:
        return 'v_hint="sz~002371~0~北方华创~bfhc";'


class LiveSnapshotServiceTests(unittest.TestCase):
    def test_builds_snapshots_from_fake_tencent(self) -> None:
        service = LiveSnapshotService(FakeTencentFinanceDataSource())
        snapshots, market = service.fetch_top_board_snapshots(sector_type="行业板块", top_n=2)

        self.assertEqual(len(snapshots), 2)
        self.assertEqual(snapshots[0].name, "半导体")
        self.assertEqual(snapshots[0].category, "industry")
        self.assertFalse(snapshots[0].metrics_are_proxies)
        self.assertAlmostEqual(snapshots[0].board_change_pct, 4.3)
        self.assertEqual(snapshots[0].leading_stocks[0].name, "寒武纪")
        self.assertGreater(snapshots[0].net_inflow_amount, 400000000)
        self.assertAlmostEqual(market.index_pct_change, 0.25, places=2)

    def test_concept_request_maps_to_concept_category(self) -> None:
        items = FakeTencentFinanceDataSource().fetch_board_flow_rank(sector_type="概念板块")
        self.assertTrue(items)
        self.assertEqual(items[0].board_type, "concept")

    def test_fetches_stock_snapshot_by_name(self) -> None:
        source = FakeTencentFinanceDataSource()
        snapshot = source.fetch_stock_snapshot("北方华创")
        self.assertEqual(snapshot.symbol, "sz002371")
        self.assertEqual(snapshot.name, "北方华创")
        self.assertAlmostEqual(snapshot.pct_change, 7.41, places=2)
        self.assertGreater(snapshot.main_net_inflow_amount, 0)


if __name__ == "__main__":
    unittest.main()
