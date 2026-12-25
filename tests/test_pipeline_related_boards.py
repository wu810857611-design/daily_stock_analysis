# -*- coding: utf-8 -*-
"""Regression tests for pipeline-level related board enrichment."""

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from api.v1.schemas.history import ReportDetails
from data_provider.base import DataFetcherManager
from src.core.pipeline import StockAnalysisPipeline
from src.services.market_hotspot_service import MarketHotspotService
from src.services.market_structure_service import MarketStructureService
from src.utils.data_processing import (
    extract_board_detail_fields,
    extract_market_structure_detail_field,
)


class _SlowConceptRankingFetcher:
    name = "SlowConceptRankingFetcher"

    def __init__(self) -> None:
        self.calls = 0
        self._lock = threading.Lock()

    def get_concept_rankings(self, n: int = 5):
        with self._lock:
            self.calls += 1
        time.sleep(0.05)
        return (
            [{"name": f"top-{n}", "change_pct": 1.2}],
            [{"name": f"bottom-{n}", "change_pct": -0.8}],
        )


class _HangingConceptRankingFetcher:
    def __init__(self, delay_seconds: float = 0.5) -> None:
        self.calls = 0
        self.delay_seconds = delay_seconds

    def get_concept_rankings(self, n: int = 5):
        self.calls += 1
        time.sleep(self.delay_seconds)
        return (
            [{"name": f"top-{n}", "change_pct": 1.0}],
            [{"name": f"bottom-{n}", "change_pct": -1.0}],
        )


class PipelineRelatedBoardsTestCase(unittest.TestCase):
    def tearDown(self) -> None:
        DataFetcherManager.clear_concept_rankings_cache_for_tests()

    def _close_pipeline(self):
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.close_analysis_date = date(2026, 11, 30)
        pipeline.config = SimpleNamespace(fundamental_stage_timeout_seconds=0.3)
        pipeline._close_market_context_slots = threading.BoundedSemaphore(2)
        pipeline._close_rankings_lock = threading.Lock()
        pipeline._close_rankings = {}
        pipeline.fetcher_manager = MagicMock()
        pipeline.market_hotspot_service = MagicMock()
        pipeline.market_hotspot_service.get_sector_rankings.return_value = ([{"name": "白酒"}], [])
        pipeline.market_hotspot_service.get_concept_rankings.return_value = ([], [])
        pipeline.fetcher_manager.get_belong_boards.return_value = [{"name": "白酒", "type": "行业"}]
        return pipeline

    def test_today_only_spot_recovery_and_shared_late_primary(self):
        pipeline = self._close_pipeline()
        release = threading.Event()

        def blocked(_):
            release.wait(2)
            return [{"name": "late"}], []

        pipeline.market_hotspot_service.get_sector_rankings.side_effect = blocked
        ranking = ([{"name": "强", "change_pct": 2}], [{"name": "弱", "change_pct": -1}])
        try:
            with patch("src.core.pipeline.get_market_now") as now, \
                    patch("src.core.pipeline.fetch_close_spot_rankings", return_value=ranking) as backup:
                now.return_value.date.return_value = pipeline.close_analysis_date
                now.return_value.hour = 18
                for _ in range(2):
                    outputs = pipeline._start_close_rankings("cn", {"market": "cn"})
                    for key in ("boards", "concept_boards"):
                        self.assertEqual(outputs[key].result(1), (*ranking, "sina_spot"))
                self.assertEqual(backup.call_count, 2)
                pipeline.market_hotspot_service.get_sector_rankings.assert_called_once()
                pipeline._close_rankings.clear()
                now.return_value.date.return_value = date(2026, 12, 1)
                pipeline._start_close_rankings("cn", {"market": "cn"})["concept_boards"].result(1)
                self.assertEqual(backup.call_count, 2)
        finally:
            release.set()

    def test_spot_rankings_filter_unusable_rows_and_keep_dataset_separate(self):
        import pandas as pd
        from src.services.market_hotspot_service import fetch_close_spot_rankings
        frame = pd.DataFrame({"板块": ["甲", "乙", "丙", "丁", "", "甲", "戊", "己"],
                              "涨跌幅": [3, 0, -2, 1, 7, 3, float("inf"), "无"]})
        with patch("src.services.research_execution.run_isolated", side_effect=lambda f, *a, **k: f()), \
                patch("akshare.stock_sector_spot", return_value=frame) as fetch:
            top, bottom = fetch_close_spot_rankings("concept_rankings", 2, 1)
            self.assertEqual([r["name"] for r in top + bottom], ["甲", "丁", "丙", "乙"])
            fetch.assert_called_once_with(indicator="概念")
            self.assertEqual(fetch_close_spot_rankings("sector_rankings", 5, 1), ([], []))
            fetch.assert_called_with(indicator="行业")

    def test_close_stalled_rankings_shared_across_stocks_and_no_refetch(self):
        pipeline = self._close_pipeline()
        release = threading.Event()

        def stalled(_):
            release.wait(3)
            return [], []

        pipeline.market_hotspot_service.get_concept_rankings.side_effect = stalled
        base = {"market": "cn", "boards": {"status": "failed"}}
        try:
            with ThreadPoolExecutor(2) as pool:
                outcomes = list(pool.map(lambda code: pipeline._enrich_market_context(
                    code=code, stock_name="案例", market="cn", fundamental_context=base,
                    trade_date=pipeline.close_analysis_date, market_phase_summary=None,
                ), ["600519", "600094"]))
            for enriched, structure in outcomes:
                self.assertEqual(enriched["belong_boards"][0]["name"], "白酒")
                self.assertEqual(enriched["boards"]["status"], "failed")
                self.assertIsNotNone(structure)
                self.assertIn("白酒", str(structure))
            pipeline.market_hotspot_service.get_concept_rankings.assert_called_once()
            pipeline.market_hotspot_service.get_sector_rankings.assert_called_once()
            pipeline.fetcher_manager.get_concept_rankings.assert_not_called()
            pipeline.fetcher_manager.get_sector_rankings.assert_not_called()
            self.assertNotIn("belong_boards", base)
        finally:
            release.set()

    def test_close_preserves_membership_if_structure_exceeds_deadline(self):
        pipeline = self._close_pipeline()
        release = threading.Event()
        pipeline._build_market_structure_context = lambda **kw: release.wait(3)
        base = {"market": "cn", "boards": {"status": "ok", "data": {"top": [{"name": "已有"}]}}}
        try:
            enriched, structure = pipeline._enrich_market_context(
                code="600519", stock_name="案例", market="cn", fundamental_context=base,
                trade_date=pipeline.close_analysis_date, market_phase_summary=None,
            )
            self.assertIsNone(structure)
            self.assertEqual(enriched["belong_boards"][0]["name"], "白酒")
            pipeline.market_hotspot_service.get_sector_rankings.assert_not_called()
            self.assertNotIn("belong_boards", base)
        finally:
            release.set()

    def test_stalled_close_board_query_releases_the_stock_worker(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.close_analysis_date = date(2026, 11, 30)
        pipeline.config = SimpleNamespace(fundamental_stage_timeout_seconds=0.1)
        pipeline._close_market_context_slots = threading.BoundedSemaphore(1)
        pipeline.fetcher_manager = MagicMock()
        pipeline._build_market_structure_context = MagicMock(return_value={})
        release = threading.Event()
        started = threading.Event()

        def stalled(*_):
            started.set()
            release.wait(timeout=2)
            return []

        pipeline.fetcher_manager.get_belong_boards.side_effect = stalled
        fundamental = {"market": "cn"}
        args = dict(code="600094", stock_name="案例", market="cn", fundamental_context=fundamental,
                    trade_date=pipeline.close_analysis_date, market_phase_summary=None)
        try:
            self.assertEqual(pipeline._enrich_market_context(**args), (fundamental, None))
            self.assertTrue(started.is_set())
            self.assertEqual(pipeline._enrich_market_context(**{**args, "code": "600519"}), (fundamental, None))
            pipeline.fetcher_manager.get_belong_boards.assert_called_once()
        finally:
            release.set()

    def test_attach_belong_boards_shallow_copies_context_before_injecting(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.return_value = [{"name": "白酒", "type": "行业"}]

        cached_context = {
            "market": "cn",
            "status": "ok",
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("600519", cached_context)

        self.assertIsNot(enriched, cached_context)
        self.assertNotIn("belong_boards", cached_context)
        self.assertEqual(enriched["belong_boards"], [{"name": "白酒", "type": "行业"}])

    def test_attach_belong_boards_adds_concept_rankings_for_cn(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.return_value = [{"name": "机器人概念", "type": "概念"}]
        pipeline.fetcher_manager.get_concept_rankings.return_value = (
            [{"name": "机器人概念", "change_pct": 4.2}],
            [{"name": "转基因", "change_pct": -2.05}],
        )

        context = {
            "market": "cn",
            "status": "ok",
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("600519", context)

        self.assertEqual(enriched["concept_boards"]["data"]["top"][0]["name"], "机器人概念")
        self.assertEqual(enriched["concept_boards"]["data"]["bottom"][0]["change_pct"], -2.05)

    def test_attach_belong_boards_reuses_concept_rankings_per_pipeline_run(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.side_effect = [
            [{"name": "Robot Theme", "type": "concept"}],
            [{"name": "AI Theme", "type": "concept"}],
        ]
        pipeline.fetcher_manager.get_concept_rankings.return_value = (
            [{"name": "Robot Theme", "change_pct": 4.2}],
            [{"name": "Chip Theme", "change_pct": -2.05}],
        )

        context = {
            "market": "cn",
            "status": "ok",
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        first = pipeline._attach_belong_boards_to_fundamental_context("600519", context)
        second = pipeline._attach_belong_boards_to_fundamental_context("000001", context)

        pipeline.fetcher_manager.get_concept_rankings.assert_called_once_with(5)
        self.assertEqual(first["concept_boards"]["data"]["top"][0]["name"], "Robot Theme")
        self.assertEqual(second["concept_boards"]["data"]["top"][0]["name"], "Robot Theme")

    def test_empty_concept_rankings_are_reused_by_market_structure_builds(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.side_effect = [
            [{"name": "Robot Theme", "type": "concept"}],
            [{"name": "AI Theme", "type": "concept"}],
        ]
        pipeline.fetcher_manager.get_concept_rankings.return_value = ([], [])

        context = {
            "market": "cn",
            "status": "ok",
            "coverage": {"boards": "ok"},
            "boards": {
                "status": "ok",
                "data": {
                    "top": [{"name": "Technology", "change_pct": 1.2}],
                    "bottom": [],
                },
            },
        }

        first = pipeline._attach_belong_boards_to_fundamental_context("600519", context)
        second = pipeline._attach_belong_boards_to_fundamental_context("000001", context)

        self.assertEqual(first["concept_boards"]["status"], "partial")
        self.assertEqual(first["concept_boards"]["data"]["top"], [])
        self.assertTrue(first["concept_boards"]["data"]["fetch_attempted"])
        self.assertEqual(
            extract_board_detail_fields(
                {"fundamental_context": first}
            )["concept_rankings"],
            {"top": [], "bottom": [], "status": "partial"},
        )

        market_structure_service = MarketStructureService(
            fetcher_manager=pipeline.fetcher_manager,
        )
        market_structure_service.build_context(
            code="600519",
            stock_name="First",
            market="cn",
            fundamental_context=first,
        )
        market_structure_service.build_context(
            code="000001",
            stock_name="Second",
            market="cn",
            fundamental_context=second,
        )

        pipeline.fetcher_manager.get_concept_rankings.assert_called_once_with(5)

    def test_get_concept_rankings_for_market_no_long_block_with_hanging_fetcher(self) -> None:
        fetcher = _HangingConceptRankingFetcher()
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = fetcher
        pipeline.market_hotspot_service = MarketHotspotService(
            fetcher_manager=fetcher,
            ranking_fetch_timeout_seconds=0.05,
        )
        pipeline._concept_rankings_cache = {}
        pipeline._concept_rankings_cache_lock = threading.Lock()

        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(pipeline._get_concept_rankings_for_market, "cn")
            second = executor.submit(pipeline._get_concept_rankings_for_market, "cn")
            first_result = first.result()
            second_result = second.result()

        duration = time.perf_counter() - start
        self.assertLess(duration, 0.30)
        self.assertEqual(first_result, ([], []))
        self.assertEqual(second_result, ([], []))
        self.assertGreaterEqual(fetcher.calls, 1)

    def test_concept_rankings_cache_is_shared_across_manager_instances(self) -> None:
        fetcher = _SlowConceptRankingFetcher()
        first_manager = DataFetcherManager.__new__(DataFetcherManager)
        first_manager._fetchers = [fetcher]
        second_manager = DataFetcherManager.__new__(DataFetcherManager)
        second_manager._fetchers = [fetcher]

        with ThreadPoolExecutor(max_workers=2) as executor:
            first_result, second_result = list(
                executor.map(
                    lambda manager: manager.get_concept_rankings(5),
                    [first_manager, second_manager],
                )
            )

        self.assertEqual(fetcher.calls, 1)
        self.assertEqual(first_result, second_result)

        first_result[0][0]["name"] = "mutated"
        fresh_result = second_manager.get_concept_rankings(5)

        self.assertEqual(fetcher.calls, 1)
        self.assertEqual(fresh_result[0][0]["name"], "top-5")

    def test_extract_board_details_exposes_concept_rankings(self) -> None:
        snapshot = {
            "fundamental_context": {
                "belong_boards": [{"name": "机器人概念", "type": "概念"}],
                "concept_boards": {
                    "status": "ok",
                    "data": {
                        "top": [{"name": "机器人概念", "change_pct": "4.2%", "source": "akshare"}],
                        "bottom": [],
                    },
                },
            },
        }

        extracted = extract_board_detail_fields(snapshot)
        details = ReportDetails(context_snapshot=snapshot)

        self.assertEqual(extracted["concept_rankings"]["top"][0]["name"], "机器人概念")
        self.assertEqual(extracted["concept_rankings"]["top"][0]["change_pct"], 4.2)
        self.assertEqual(extracted["concept_rankings"]["top"][0]["source"], "akshare")
        self.assertEqual(details.concept_rankings["top"][0]["name"], "机器人概念")

    def test_extract_market_structure_details_from_enhanced_context(self) -> None:
        snapshot = {
            "enhanced_context": {
                "market_structure_context": {
                    "schema_version": "market-structure-v1",
                    "status": "partial",
                    "market": "cn",
                    "market_theme_context": {
                        "schema_version": "market-theme-v1",
                        "status": "partial",
                        "market": "cn",
                        "active_themes": [{"name": "机器人概念"}],
                    },
                    "stock_market_position": {
                        "schema_version": "stock-market-position-v1",
                        "status": "partial",
                        "stock_code": "300024",
                        "market": "cn",
                        "primary_theme": {"name": "机器人概念"},
                    },
                }
            }
        }

        extracted = extract_market_structure_detail_field(snapshot)
        details = ReportDetails(context_snapshot=snapshot)

        self.assertEqual(extracted["stock_market_position"]["primary_theme"]["name"], "机器人概念")
        self.assertEqual(details.market_structure["market_theme_context"]["active_themes"][0]["name"], "机器人概念")

    def test_extract_market_structure_details_from_raw_result_fallback(self) -> None:
        payload = {
            "schema_version": "market-structure-v1",
            "status": "partial",
            "market": "cn",
            "market_theme_context": {
                "schema_version": "market-theme-v1",
                "status": "partial",
                "market": "cn",
                "active_themes": [{"name": "机器人概念"}],
            },
            "stock_market_position": {
                "schema_version": "stock-market-position-v1",
                "status": "partial",
                "stock_code": "300024",
                "market": "cn",
                "primary_theme": {"name": "机器人概念"},
            },
        }

        extracted = extract_market_structure_detail_field(
            None,
            {"market_structure_context": payload},
        )
        details = ReportDetails(raw_result={"market_structure_context": payload})

        self.assertEqual(extracted["stock_market_position"]["primary_theme"]["name"], "机器人概念")
        self.assertEqual(details.market_structure["market_theme_context"]["active_themes"][0]["name"], "机器人概念")

    def test_attach_belong_boards_copies_existing_board_list(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()

        existing_boards = [{"name": "白酒", "type": "行业"}]
        context = {
            "market": "cn",
            "status": "ok",
            "belong_boards": existing_boards,
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("600519", context)

        self.assertIsNot(enriched, context)
        self.assertEqual(enriched["belong_boards"], existing_boards)
        self.assertIsNot(enriched["belong_boards"], existing_boards)
        pipeline.fetcher_manager.get_belong_boards.assert_not_called()

    def test_attach_belong_boards_refetches_empty_cn_board_list(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.return_value = [{"name": "白酒", "type": "行业"}]

        context = {
            "market": "cn",
            "status": "ok",
            "belong_boards": [],
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("600519", context)

        self.assertEqual(enriched["belong_boards"], [{"name": "白酒", "type": "行业"}])
        pipeline.fetcher_manager.get_belong_boards.assert_called_once_with("600519")

    def test_attach_belong_boards_skips_provider_for_non_cn(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()

        context = {"market": "us", "status": "not_supported"}
        enriched = pipeline._attach_belong_boards_to_fundamental_context("AAPL", context)

        self.assertEqual(enriched["belong_boards"], [])
        pipeline.fetcher_manager.get_belong_boards.assert_not_called()

    def test_attach_belong_boards_preserves_adapter_boards_for_offshore(self) -> None:
        """HK/US adapters populate belong_boards from yfinance; pipeline must not clobber."""
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()

        existing_boards = [
            {"name": "Technology", "type": "行业"},
            {"name": "Consumer Electronics", "type": "概念"},
        ]
        context = {"market": "us", "status": "ok", "belong_boards": existing_boards}
        enriched = pipeline._attach_belong_boards_to_fundamental_context("AAPL", context)

        self.assertEqual(enriched["belong_boards"], existing_boards)
        pipeline.fetcher_manager.get_belong_boards.assert_not_called()

    def test_attach_belong_boards_skips_provider_when_board_block_not_supported(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()

        context = {
            "market": "cn",
            "status": "partial",
            "coverage": {"boards": "not_supported"},
            "boards": {"status": "not_supported", "data": {}},
            "errors": ["etf not fully supported"],
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("159915", context)

        self.assertEqual(enriched["belong_boards"], [])
        pipeline.fetcher_manager.get_belong_boards.assert_not_called()

    def test_attach_belong_boards_skips_provider_when_pipeline_disabled_payload(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()

        context = {
            "market": "cn",
            "status": "not_supported",
            "coverage": {"boards": "not_supported"},
            "boards": {"status": "not_supported", "data": {}},
            "errors": ["fundamental pipeline disabled"],
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("600519", context)

        self.assertEqual(enriched["belong_boards"], [])
        pipeline.fetcher_manager.get_belong_boards.assert_not_called()

    def test_attach_belong_boards_uses_normalized_a_share_code_when_market_missing(self) -> None:
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.fetcher_manager = MagicMock()
        pipeline.fetcher_manager.get_belong_boards.return_value = [{"name": "白酒"}]

        context = {
            "status": "ok",
            "coverage": {"boards": "ok"},
            "boards": {"status": "ok", "data": {"top": [], "bottom": []}},
        }

        enriched = pipeline._attach_belong_boards_to_fundamental_context("SH600519", context)

        self.assertEqual(enriched["belong_boards"], [{"name": "白酒"}])
        pipeline.fetcher_manager.get_belong_boards.assert_called_once_with("SH600519")

if __name__ == "__main__":
    unittest.main()


def test_only_complete_recent_close_rankings_can_recover_a_later_batch(tmp_path):
    from datetime import datetime, timedelta
    from src.services.market_hotspot_service import close_ranking_snapshot
    now = datetime.fromisoformat("2026-12-24T18:04:00+08:00")
    db = tmp_path / "db.sqlite"
    top = [{"name": f"T{i}", "change_pct": 10 - i} for i in range(5)]
    bottom = [{"name": f"B{i}", "change_pct": -10 + i} for i in range(5)]
    dataset = "sector_rankings"
    assert close_ranking_snapshot(db, dataset, now.date(), now, save=(top, bottom, "sina_spot"))
    assert not close_ranking_snapshot(db, dataset, now.date(), now, save=(top, [], "primary"))
    assert not close_ranking_snapshot(db, "concept_rankings", now.date(), now)
    for stamp in (now - timedelta(seconds=1), now + timedelta(minutes=61), now + timedelta(days=1)):
        assert not close_ranking_snapshot(db, dataset, stamp.date(), stamp)
    pipeline = PipelineRelatedBoardsTestCase()._close_pipeline()
    pipeline.config.database_path = db
    pipeline.close_analysis_date = now.date()
    pipeline.market_hotspot_service.get_sector_rankings.return_value = ([], [])
    pipeline._build_market_structure_context = MagicMock(return_value={})
    with patch("src.core.pipeline.get_market_now", return_value=now + timedelta(minutes=20)), \
            patch("src.core.pipeline.fetch_close_spot_rankings", return_value=([], [])):
        pipeline._enrich_market_context(code="002759", stock_name="天际股份", market="cn",
                                        fundamental_context={"market": "cn"}, trade_date=now.date(),
                                        market_phase_summary=None)
    inputs = pipeline._build_market_structure_context.call_args.kwargs["fundamental_context"]
    assert inputs["boards"]["status"] == "partial"
    assert inputs["boards"]["data"]["provider"] == "same_day_cache"
    assert inputs["boards"]["data"]["cached_at"] == now.isoformat()
    assert inputs["boards"]["data"]["top"] == top
    assert not inputs["concept_boards"]["data"]["top"]
