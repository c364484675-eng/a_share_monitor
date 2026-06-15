from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.dashboard import DashboardService
from as_monitor.sample_data import demo_board_snapshots, demo_market_context, demo_stock_snapshots
from as_monitor.tracking_store import TrackingJournalStore


class FakeAIClient:
    def __init__(self, text: str = "AI judgement ready") -> None:
        self.text = text
        self.model = "deepseek-v4-flash"

    def is_configured(self) -> bool:
        return True

    def provider_label(self) -> str:
        return "DeepSeek"

    def summarize(self, prompt: str, timeout: int = 30) -> str:
        return self.text


class FakeReviewCollector:
    def collect(self, sources, fallback_sample: bool = True):
        return {
            "summary": "已整理 2 条盘后线索。",
            "items": [
                {
                    "source_name": "中国政府网",
                    "category": "政策总源",
                    "title": "国务院会议关注算力与先进制造",
                    "url": "https://www.gov.cn/",
                    "snippet": "适合映射算力、机器人等政策方向。",
                    "matched_keywords": ["算力", "产业"],
                },
                {
                    "source_name": "上交所",
                    "category": "交易所披露",
                    "title": "上交所盘后披露补充并购与公告线索",
                    "url": "https://www.sse.com.cn/",
                    "snippet": "适合交叉验证公告催化。",
                    "matched_keywords": ["公告", "并购"],
                },
            ],
            "statuses": [],
        }


class FakeErrorAIClient(FakeAIClient):
    def summarize(self, prompt: str, timeout: int = 30) -> str:
        raise RuntimeError("simulated ai failure")


class SampleDashboardService(DashboardService):
    def __init__(self, **kwargs):
        # Default to an in-memory journal so sample test runs never write into
        # the real data_cache/tracking_journal.json (which would pollute the
        # next-day tracking comparison with fake data).
        kwargs.setdefault("journal_store", TrackingJournalStore(persist=False))
        super().__init__(**kwargs)

    def _build_multiday_tracking(self, days: int = 5, max_items: int = 6, cache_ttl: float = 600.0):
        # 测试里跳过 baostock 网络拉取，保持单测快速、确定。
        return {"available": False, "days": days, "items": []}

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
        service = SampleDashboardService(review_collector=FakeReviewCollector())
        payload = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)

        self.assertEqual(payload["source"], "sample")
        self.assertTrue(payload["boards"])
        self.assertIn("alerts", payload)

        first_board = payload["boards"][0]
        self.assertIn("name", first_board)
        self.assertIn("score", first_board)
        self.assertIn("strength", first_board)
        self.assertGreaterEqual(len(first_board["leaders"]), 1)
        self.assertIn("style", first_board["leaders"][0])
        self.assertIn("role", first_board["leaders"][0])
        self.assertIn("tags", first_board["leaders"][0])
        self.assertIn("intraday", first_board)

    def test_dashboard_payload_contains_intraday_boards(self) -> None:
        service = SampleDashboardService(ai_client=FakeAIClient("盘中AI判断"))
        payload = service.get_dashboard_data(sector_type="industry", top_n=4, fallback_sample=True)

        self.assertTrue(payload["intraday_boards"])
        first_intraday = payload["intraday_boards"][0]["intraday"]
        self.assertIn("stage", first_intraday)
        self.assertIn("action", first_intraday)
        self.assertIn("preferred_stocks", first_intraday)
        self.assertIn("mainline", first_intraday)
        self.assertIn("label", first_intraday["mainline"])
        self.assertIn("drivers", first_intraday["mainline"])
        self.assertIn("base_view", first_intraday)
        self.assertIn("ai_view", first_intraday)
        self.assertIsNone(first_intraday["ai_view"])

    def test_dashboard_payload_contains_strategy_modules(self) -> None:
        service = SampleDashboardService()
        payload = service.get_dashboard_data(sector_type="industry", top_n=4, fallback_sample=True)

        self.assertIn("weekly_rhythm", payload)
        self.assertIn("trade_pools", payload)
        self.assertIn("battle_zones", payload)
        self.assertIn("strong_boards_digest", payload)

        weekly_rhythm = payload["weekly_rhythm"]
        self.assertTrue(weekly_rhythm["week_label"])
        self.assertEqual(len(weekly_rhythm["cards"]), 4)
        self.assertIn("total_position", weekly_rhythm["position_plan"])

        trade_pools = payload["trade_pools"]
        self.assertIn("open_pool", trade_pools)
        self.assertIn("reduce_pool", trade_pools)
        self.assertIsInstance(trade_pools["open_pool"], list)
        self.assertIsInstance(trade_pools["reduce_pool"], list)

        battle_zones = payload["battle_zones"]
        self.assertEqual(len(battle_zones), 4)
        self.assertTrue(all("zone" in item and "tip" in item for item in battle_zones))

        strong_boards = payload["strong_boards_digest"]
        self.assertTrue(strong_boards)
        self.assertIn("profile", strong_boards[0])
        self.assertIn("strength_score", strong_boards[0])

    def test_alerts_are_not_duplicated_on_same_signal(self) -> None:
        service = SampleDashboardService()
        first = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)
        second = service.get_dashboard_data(sector_type="industry", top_n=3, fallback_sample=True)

        self.assertEqual(len(first["alerts"]), 1)
        self.assertEqual(len(second["alerts"]), 1)

    def test_stock_payload_contains_analysis(self) -> None:
        service = SampleDashboardService()
        sample_stock = demo_stock_snapshots()[0]
        payload = service.get_stock_data(query=sample_stock.name, fallback_sample=True)

        self.assertEqual(payload["source"], "sample")
        self.assertEqual(payload["stock"]["name"], sample_stock.name)
        self.assertIn("score", payload["stock"])
        self.assertIn("base_view", payload["stock"])
        self.assertIn("history", payload["stock"])
        self.assertTrue(payload["stock"]["score"]["opportunity_level"])
        self.assertTrue(payload["stock"]["history"]["ready"])
        self.assertGreater(payload["stock"]["history"]["capital"]["score"], 0)
        self.assertIn("半导体", payload["stock"]["history"]["boards"]["names"])
        self.assertIn("ai", payload)

    def test_stock_payload_can_include_ai_view(self) -> None:
        service = SampleDashboardService(ai_client=FakeAIClient("深度研判"))
        sample_stock = demo_stock_snapshots()[0]
        payload = service.get_stock_data(query=sample_stock.name, fallback_sample=True)

        self.assertEqual(payload["ai"]["provider"], "DeepSeek")
        self.assertEqual(payload["stock"]["ai_view"]["status"], "ok")
        self.assertIn("深度研判", payload["stock"]["ai_view"]["content"])

    def test_ai_mode_can_be_enabled_and_disabled(self) -> None:
        service = SampleDashboardService(ai_client=FakeAIClient("视角"))

        enabled_meta = service.set_ai_mode(enabled=True)
        disabled_meta = service.set_ai_mode(enabled=False)

        self.assertTrue(enabled_meta["enabled"])
        self.assertFalse(disabled_meta["enabled"])

    def test_ai_mode_requires_key_when_client_not_configured(self) -> None:
        # 显式注入"未配置"的客户端，避免受本地 data_cache/ai_config.json(可能已存真实 Key)影响。
        class _UnconfiguredAIClient:
            model = "deepseek-v4-flash"

            def is_configured(self) -> bool:
                return False

            def provider_label(self) -> str:
                return "OpenAI-compatible"

            def update_config(self, **kwargs) -> None:
                return None

        service = SampleDashboardService(ai_client=_UnconfiguredAIClient())

        with self.assertRaises(ValueError):
            service.set_ai_mode(enabled=True)

    def test_board_recommendations_can_include_potential_candidates(self) -> None:
        service = SampleDashboardService()
        payload = service.get_dashboard_data(sector_type="concept", top_n=3, fallback_sample=True)

        leaders = payload["boards"][0]["leaders"]
        self.assertTrue(leaders)
        self.assertTrue(any(item["style"] for item in leaders))
        self.assertTrue(any("reason" in item for item in leaders))
        self.assertTrue(any(item.get("bucket") == "watch" for item in leaders))
        self.assertTrue(any(item.get("role") for item in leaders))
        self.assertTrue(any(item.get("tags") for item in leaders))

    def test_policy_analysis_returns_opportunities(self) -> None:
        service = SampleDashboardService()
        payload = service.get_policy_analysis("工信部提出加快算力基础设施建设，支持国产芯片、数据中心和工业智能化升级。")

        self.assertIn("summary", payload)
        self.assertGreaterEqual(payload["opportunity_count"], 1)
        self.assertTrue(any(item["board_name"] in {"半导体", "算力", "机器人"} for item in payload["opportunities"]))
        self.assertIn("stocks", payload["opportunities"][0])

    def test_review_sources_include_official_and_tdx_channels(self) -> None:
        service = SampleDashboardService()
        payload = service.get_review_sources()

        self.assertTrue(payload["sources"])
        names = {item["name"] for item in payload["sources"]}
        self.assertIn("中国政府网", names)
        self.assertIn("巨潮资讯网", names)
        self.assertIn("通达信", names)
        self.assertTrue(payload["workflow"])
        self.assertIn("auto_digest", payload)
        self.assertTrue(payload["auto_digest"]["items"])
        self.assertIn("auto_policy", payload)
        self.assertIn("base_view", payload)
        self.assertIn("ai_view", payload)
        self.assertIn("session_digest", payload)

    def test_dashboard_board_payload_contains_dual_analysis(self) -> None:
        service = SampleDashboardService(ai_client=FakeAIClient("板块AI视角"))
        payload = service.get_dashboard_data(sector_type="industry", top_n=1, fallback_sample=True)

        board = payload["boards"][0]
        self.assertIn("base_view", board)
        self.assertIn("ai_view", board)
        self.assertIsNone(board["ai_view"])

    def test_tdx_preview_extracts_symbols_from_text(self) -> None:
        service = SampleDashboardService()
        payload = service.preview_tdx_import("[机器人]\n002747 埃斯顿\n300607 拓斯达\n688256 寒武纪")

        self.assertEqual(payload["count"], 3)
        self.assertEqual(payload["items"][0]["symbol"], "002747")
        self.assertEqual(payload["items"][0]["group_name"], "机器人")

    def test_policy_analysis_can_include_ai_view(self) -> None:
        service = SampleDashboardService(ai_client=FakeAIClient("政策视角"))
        payload = service.get_policy_analysis("算力政策支持")

        self.assertEqual(payload["ai"]["provider"], "DeepSeek")
        self.assertEqual(payload["ai_view"]["status"], "ok")
        self.assertIn("政策视角", payload["ai_view"]["content"])

    def test_stock_payload_surfaces_ai_errors(self) -> None:
        service = SampleDashboardService(ai_client=FakeErrorAIClient())
        sample_stock = demo_stock_snapshots()[0]
        payload = service.get_stock_data(query=sample_stock.name, fallback_sample=True)

        self.assertEqual(payload["stock"]["ai_view"]["status"], "error")
        self.assertIn("simulated ai failure", payload["stock"]["ai_view"]["error"])

    def test_stock_analysis_is_persisted_for_cross_day_tracking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = TrackingJournalStore(Path(tmp_dir) / "tracking.json")
            service = SampleDashboardService(journal_store=store)
            sample_stock = demo_stock_snapshots()[0]

            service.get_stock_data(query=sample_stock.name, fallback_sample=True)

            records = store.all_records()
            self.assertTrue(any(item["item_type"] == "stock" for item in records))
            self.assertTrue(any(item["source"] == "manual_stock" for item in records))

    def test_review_sources_include_cross_day_tracking_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            store = TrackingJournalStore(Path(tmp_dir) / "tracking.json")
            store.upsert(
                {
                    "date": "2026-06-09",
                    "created_at": "2026-06-09T15:05:00",
                    "item_type": "stock",
                    "source": "close_candidate",
                    "stage": "收盘推荐",
                    "name": "北方华创",
                    "symbol": "sz002371",
                    "parent_board": "半导体",
                    "change_pct": 2.3,
                    "score": 78.0,
                    "summary": "昨日确认强势。",
                    "tags": ["持续流入"],
                }
            )
            store.upsert(
                {
                    "date": "2026-06-10",
                    "created_at": "2026-06-10T15:05:00",
                    "item_type": "stock",
                    "source": "close_candidate",
                    "stage": "收盘推荐",
                    "name": "北方华创",
                    "symbol": "sz002371",
                    "parent_board": "半导体",
                    "change_pct": 3.1,
                    "score": 82.0,
                    "summary": "今日继续走强。",
                    "tags": ["延续"],
                }
            )
            service = SampleDashboardService(journal_store=store)

            payload = service.get_review_sources()

            self.assertIn("tracking_review", payload)
            self.assertTrue(payload["tracking_review"]["entries"])
            first_entry = payload["tracking_review"]["entries"][0]
            self.assertEqual(first_entry["name"], "北方华创")
            self.assertEqual(first_entry["parent_board"], "半导体")
            self.assertEqual(first_entry["status"], "延续增强")


if __name__ == "__main__":
    unittest.main()
