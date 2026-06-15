from __future__ import annotations

from datetime import datetime
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.data_source import (
    AKShareDataSource,
    DataSourceError,
    LiveSnapshotService,
    SinaFinanceDataSource,
    TencentFinanceDataSource,
)
from as_monitor.models import MarketContext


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


class FakeSinaFinanceDataSource(SinaFinanceDataSource):
    """离线新浪源：注入伪 class 表 + 伪 getHQNodeData，不联网。"""

    def _fetch_text(self, url: str) -> str:
        if "newFLJK" in url:
            return (
                'var S_Finance_bankuai_class = {'
                '"gn_aaa":"gn_aaa,测试概念A,10,30.0,1.0,5.5,1000,800000000,sz000001,9.97,12.0,1.0,龙头A",'
                '"gn_bbb":"gn_bbb,测试概念B,8,20.0,1.0,2.0,500,300000000,sz000002,3.0,8.0,0.2,龙头B",'
                '"hy_zzz":"hy_zzz,不该出现的行业,5,1.0,1.0,1.0,1,1,sz000009,1.0,1.0,1.0,X"}'
            )
        if "getHQNodeData" in url and "node=gn_aaa" in url:
            return (
                '[{"symbol":"sz000001","code":"000001","name":"龙头A","changepercent":9.97,'
                '"turnoverratio":5.0,"amount":669690566},'
                '{"symbol":"sz000003","code":"000003","name":"成员C","changepercent":2.5,'
                '"turnoverratio":3.0,"amount":100000000}]'
            )
        return "[]"

    def fetch_market_context(self) -> MarketContext:  # 避免联网取大盘
        return MarketContext()


class SinaFinanceDataSourceTests(unittest.TestCase):
    def test_flow_rank_parses_concepts_only_sorted_by_change(self) -> None:
        items = FakeSinaFinanceDataSource().fetch_board_flow_rank(count=10)
        names = [item.name for item in items]
        self.assertEqual(names, ["测试概念A", "测试概念B"])  # 行业前缀被过滤；按涨幅降序
        self.assertEqual(items[0].board_type, "concept")
        self.assertAlmostEqual(items[0].pct_change, 5.5)
        self.assertEqual(items[0].raw["node"], "gn_aaa")
        self.assertEqual(items[0].raw["leader_name"], "龙头A")

    def test_constituents_remap_to_chinese_keys(self) -> None:
        rows = FakeSinaFinanceDataSource().fetch_board_constituents("测试概念A", "concept")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["名称"], "龙头A")  # 按涨跌幅降序
        self.assertEqual(rows[0]["代码"], "000001")
        self.assertAlmostEqual(rows[0]["涨跌幅"], 9.97)
        self.assertIn("成交额", rows[0])

    def test_live_service_builds_snapshot_with_real_limit_up(self) -> None:
        service = LiveSnapshotService(FakeSinaFinanceDataSource())
        snapshots, _ = service.fetch_top_board_snapshots(sector_type="概念板块", top_n=1)
        self.assertEqual(snapshots[0].name, "测试概念A")
        self.assertEqual(snapshots[0].category, "concept")
        self.assertEqual(snapshots[0].limit_up_count, 1)  # 龙头A 9.97% 计为涨停
        self.assertEqual(snapshots[0].leading_stocks[0].name, "龙头A")


class FakeAKShareModule:
    def __init__(self) -> None:
        self.industry_calls = 0
        self.fail_times = 0

    def stock_board_industry_cons_em(self, symbol: str):
        self.industry_calls += 1
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RuntimeError("remote disconnected")
        return [
            {"名称": "北方华创", "代码": "002371", "涨跌幅": 7.8, "换手率": 9.4, "成交额": 46_0000_0000},
            {"名称": "中微公司", "代码": "688012", "涨跌幅": 6.4, "换手率": 8.7, "成交额": 39_0000_0000},
        ]

    def stock_board_concept_cons_em(self, symbol: str):
        return [{"名称": "埃斯顿", "代码": "002747", "涨跌幅": 7.2, "换手率": 10.8, "成交额": 21_0000_0000}]

    def stock_sector_fund_flow_rank(self, indicator: str, sector_type: str):
        return [{"名称": "半导体", "序号": 1, "今日涨跌幅": 4.3, "今日主力净流入-净额": 12_6000_0000, "今日主力净流入-净占比": 6.9}]

    def stock_zh_a_spot_em(self):
        return [{"涨跌幅": 9.9}, {"涨跌幅": -1.2}, {"涨跌幅": 0.8}]


class AKShareDataSourceTests(unittest.TestCase):
    def test_constituent_cache_reuses_recent_rows(self) -> None:
        clock = {"now": 100.0}
        sleep_calls: list[float] = []
        module = FakeAKShareModule()
        with tempfile.TemporaryDirectory() as tmpdir:
            source = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                constituent_cache_ttl=900.0,
                persistent_cache_path=Path(tmpdir) / "akshare_constituents.json",
                sleep_fn=sleep_calls.append,
                clock_fn=lambda: clock["now"],
                now_fn=lambda: datetime(2026, 6, 9, 15, 30, 0),
            )

            first = source.fetch_board_constituents("半导体", "industry")
            second = source.fetch_board_constituents("半导体", "industry")

        self.assertEqual(len(first), 2)
        self.assertEqual(second[0]["名称"], "北方华创")
        self.assertEqual(module.industry_calls, 1)
        self.assertFalse(sleep_calls)

    def test_constituent_request_retries_after_disconnect(self) -> None:
        module = FakeAKShareModule()
        module.fail_times = 2
        sleep_calls: list[float] = []
        with tempfile.TemporaryDirectory() as tmpdir:
            source = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                max_retries=3,
                constituent_cache_ttl=0.0,
                persistent_cache_path=Path(tmpdir) / "akshare_constituents.json",
                sleep_fn=sleep_calls.append,
                clock_fn=lambda: 100.0,
                now_fn=lambda: datetime(2026, 6, 9, 15, 30, 0),
            )

            rows = source.fetch_board_constituents("半导体", "industry")

        self.assertEqual(len(rows), 2)
        self.assertEqual(module.industry_calls, 3)
        self.assertEqual(len(sleep_calls), 2)

    def test_constituent_request_raises_after_exhausting_retries(self) -> None:
        module = FakeAKShareModule()
        module.fail_times = 3
        with tempfile.TemporaryDirectory() as tmpdir:
            source = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                max_retries=2,
                constituent_cache_ttl=0.0,
                persistent_cache_path=Path(tmpdir) / "akshare_constituents.json",
                sleep_fn=lambda _: None,
                clock_fn=lambda: 100.0,
                now_fn=lambda: datetime(2026, 6, 9, 15, 30, 0),
            )

            with self.assertRaises(DataSourceError):
                source.fetch_board_constituents("半导体", "industry")

    def test_skips_live_fetch_before_post_close_without_cache(self) -> None:
        module = FakeAKShareModule()
        with tempfile.TemporaryDirectory() as tmpdir:
            source = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                constituent_cache_ttl=0.0,
                persistent_cache_path=Path(tmpdir) / "akshare_constituents.json",
                sleep_fn=lambda _: None,
                clock_fn=lambda: 100.0,
                now_fn=lambda: datetime(2026, 6, 9, 14, 30, 0),
            )

            rows = source.fetch_board_constituents("半导体", "industry")

        self.assertEqual(rows, [])
        self.assertEqual(module.industry_calls, 0)

    def test_uses_persistent_cache_before_post_close(self) -> None:
        module = FakeAKShareModule()
        with tempfile.TemporaryDirectory() as tmpdir:
            cache_path = Path(tmpdir) / "akshare_constituents.json"
            source = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                constituent_cache_ttl=0.0,
                disk_cache_ttl=86400.0,
                persistent_cache_path=cache_path,
                sleep_fn=lambda _: None,
                clock_fn=lambda: 100.0,
                now_fn=lambda: datetime(2026, 6, 9, 15, 30, 0),
            )
            source.fetch_board_constituents("半导体", "industry")

            source_cached = AKShareDataSource(
                ak_module=module,
                min_interval=0.0,
                constituent_cache_ttl=0.0,
                disk_cache_ttl=86400.0,
                persistent_cache_path=cache_path,
                sleep_fn=lambda _: None,
                clock_fn=lambda: 200.0,
                now_fn=lambda: datetime(2026, 6, 10, 10, 0, 0),
            )
            rows = source_cached.fetch_board_constituents("半导体", "industry")

        self.assertEqual(rows[0]["名称"], "北方华创")


if __name__ == "__main__":
    unittest.main()
