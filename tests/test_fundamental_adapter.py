# -*- coding: utf-8 -*-
"""
Tests for fundamental adapter helpers.
"""

import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from data_provider.fundamental_adapter import (
    AkshareFundamentalAdapter,
    _build_dividend_payload,
    _extract_latest_row,
    _parse_dividend_plan_to_per_share,
)


class TestFundamentalAdapter(unittest.TestCase):
    def test_parse_dividend_plan_to_per_share_supports_cn_patterns(self) -> None:
        self.assertAlmostEqual(_parse_dividend_plan_to_per_share("10派3元(含税)"), 0.3, places=6)
        self.assertAlmostEqual(_parse_dividend_plan_to_per_share("每10股派发2.5元"), 0.25, places=6)
        self.assertAlmostEqual(_parse_dividend_plan_to_per_share("每股派0.8元"), 0.8, places=6)
        self.assertIsNone(_parse_dividend_plan_to_per_share("仅送股，不现金分红"))

    def test_extract_latest_row_returns_none_when_code_mismatch(self) -> None:
        df = pd.DataFrame(
            {
                "股票代码": ["600000", "000001"],
                "值": [1, 2],
            }
        )
        row = _extract_latest_row(df, "600519")
        self.assertIsNone(row)

    def test_extract_latest_row_fallback_when_no_code_column(self) -> None:
        df = pd.DataFrame({"值": [1, 2]})
        row = _extract_latest_row(df, "600519")
        self.assertIsNotNone(row)
        self.assertEqual(row["值"], 1)

    def test_dragon_tiger_no_match_with_code_column_is_ok(self) -> None:
        adapter = AkshareFundamentalAdapter()
        df = pd.DataFrame(
            {
                "股票代码": ["600000"],
                "日期": ["2026-01-01"],
            }
        )
        with patch.object(adapter, "_call_df_candidates", return_value=(df, "stock_lhb_stock_statistic_em", [])):
            result = adapter.get_dragon_tiger_flag("600519")
        self.assertEqual(result["status"], "ok")
        self.assertFalse(result["is_on_list"])
        self.assertEqual(result["recent_count"], 0)

    def test_dragon_tiger_match_is_ok(self) -> None:
        adapter = AkshareFundamentalAdapter()
        today = pd.Timestamp.now().strftime("%Y-%m-%d")
        df = pd.DataFrame(
            {
                "股票代码": ["600519"],
                "日期": [today],
            }
        )
        with patch.object(adapter, "_call_df_candidates", return_value=(df, "stock_lhb_stock_statistic_em", [])):
            result = adapter.get_dragon_tiger_flag("600519")
        self.assertEqual(result["status"], "ok")
        self.assertTrue(result["is_on_list"])
        self.assertGreaterEqual(result["recent_count"], 1)

    def test_fundamental_bundle_includes_financial_report_and_dividend_payload(self) -> None:
        adapter = AkshareFundamentalAdapter()
        now = datetime.now()
        within_ttm = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        future_day = (now + timedelta(days=10)).strftime("%Y-%m-%d")
        old_day = (now - timedelta(days=500)).strftime("%Y-%m-%d")
        fin_df = pd.DataFrame(
            {
                "股票代码": ["600519"],
                "报告期": [within_ttm],
                "营业总收入": [1000.0],
                "归母净利润": [300.0],
                "经营活动产生的现金流量净额": [500.0],
                "净资产收益率": [18.2],
                "营业收入同比": [12.0],
                "净利润同比": [9.5],
            }
        )
        forecast_df = pd.DataFrame({"股票代码": ["600519"], "预告": ["预增"]})
        quick_df = pd.DataFrame({"股票代码": ["600519"], "快报": ["快报摘要"]})
        dividend_df = pd.DataFrame(
            {
                "股票代码": ["600519", "600519", "600519", "600519"],
                "除息日": [within_ttm, within_ttm, future_day, old_day],
                "分配方案": ["10派3元(含税)", "10派3元(含税)", "10派5元", "10派1元"],
            }
        )

        with patch.object(
            adapter,
            "_call_df_candidates",
            side_effect=[
                (fin_df, "stock_financial_abstract", []),
                (forecast_df, "stock_yjyg_em", []),
                (quick_df, "stock_yjkb_em", []),
                (dividend_df, "stock_fhps_detail_em", []),
                (None, None, []),
                (None, None, []),
            ],
        ):
            result = adapter.get_fundamental_bundle("600519")

        financial_report = result["earnings"].get("financial_report", {})
        self.assertEqual(financial_report.get("report_date"), within_ttm)
        self.assertEqual(financial_report.get("revenue"), 1000.0)
        self.assertEqual(financial_report.get("net_profit_parent"), 300.0)
        self.assertEqual(financial_report.get("operating_cash_flow"), 500.0)
        self.assertEqual(financial_report.get("roe"), 18.2)

        dividend_payload = result["earnings"].get("dividend", {})
        events = dividend_payload.get("events", [])
        self.assertEqual(len(events), 2)  # duplicate + future day filtered
        self.assertEqual(dividend_payload.get("ttm_event_count"), 1)
        self.assertAlmostEqual(dividend_payload.get("ttm_cash_dividend_per_share"), 0.3, places=6)

    def test_build_dividend_payload_returns_empty_when_code_not_matched(self) -> None:
        now = datetime.now().strftime("%Y-%m-%d")
        df = pd.DataFrame(
            {
                "股票代码": ["000001"],
                "除息日": [now],
                "分配方案": ["10派3元(含税)"],
            }
        )

        payload = _build_dividend_payload(df, stock_code="600519")
        self.assertEqual(payload, {})

    def test_build_dividend_payload_skips_after_tax_plan(self) -> None:
        now = datetime.now().strftime("%Y-%m-%d")
        df = pd.DataFrame(
            {
                "股票代码": ["600519"],
                "除息日": [now],
                "分配方案": ["10派3元(税后)"],
            }
        )

        payload = _build_dividend_payload(df, stock_code="600519")
        self.assertEqual(payload, {})

    def test_build_dividend_payload_ttm_window_boundary(self) -> None:
        now = datetime.now()
        day_365 = (now - timedelta(days=365)).strftime("%Y-%m-%d")
        day_366 = (now - timedelta(days=366)).strftime("%Y-%m-%d")
        df = pd.DataFrame(
            {
                "股票代码": ["600519", "600519"],
                "除息日": [day_365, day_366],
                "分配方案": ["10派3元(含税)", "10派5元(含税)"],
            }
        )

        payload = _build_dividend_payload(df, stock_code="600519")
        self.assertEqual(payload.get("ttm_event_count"), 1)
        self.assertAlmostEqual(payload.get("ttm_cash_dividend_per_share"), 0.3, places=6)


if __name__ == "__main__":
    unittest.main()


def test_institution_requires_unambiguous_same_issuer_and_period():
    adapter = AkshareFundamentalAdapter()
    row = {"证券代码": "300308", "持股比例增幅": 1.2}
    for records in [[row, row], [{"证券代码": "300502", "持股比例增幅": 1.2}], [{"持股比例增幅": 1.2}]]:
        with patch.object(adapter, "_call_df_candidates", return_value=(pd.DataFrame(records), "fixture", [])):
            assert not adapter.get_supplement("300308", "institution", "2025-09-30")["institution"]
    with patch.object(adapter, "_call_df_candidates") as lookup:
        assert not adapter.get_supplement("300308", "institution", None)["institution"]
        lookup.assert_not_called()


def test_quarter_missing_issuer_can_only_recover_verified_fund_subset(monkeypatch):
    calls = []
    adapter = AkshareFundamentalAdapter()

    def lookup(options):
        (source, kwargs), = options
        calls.append((source, kwargs))
        if source == "stock_institute_hold":
            return pd.DataFrame([{"证券代码": "600519", "机构数": 50}]), source, []
        assert source == "stock_report_fund_hold"
        assert kwargs == {"symbol": "基金持仓", "date": "20260930"}
        return pd.DataFrame([
            {"股票代码": 26, "持有基金家数": 3, "报告期": "2026-09-30"},
            {"股票代码": 27, "持有基金家数": 5, "报告期": "2026-06-30"},
            {"股票代码": 28, "持有基金家数": 7, "报告期": "2026-09-30"},
            {"股票代码": 28, "持有基金家数": 8, "报告期": "2026-09-30"},
        ]), source, []

    monkeypatch.setattr(adapter, "_call_df_candidates", lookup)
    partial = adapter.get_supplement("000026", "institution", "2026-09-30")
    assert partial["institution"] == {"scope": "fund_only", "report_date": "2026-09-30", "fund_count": 3}
    assert "institution:unverified_issuer" in partial["errors"]
    assert adapter.cached_institution("000026", "2026-09-30")["institution"] == partial["institution"]
    assert not adapter.cached_institution("000026", "2026-06-30")["institution"]
    for symbol in ("000027", "000028", "000029"):
        assert not adapter.get_supplement(symbol, "institution", "2026-09-30")["institution"]
    assert len(calls) == 2


def test_earnings_tables_are_period_scoped_and_never_use_another_issuer(monkeypatch):
    adapter = AkshareFundamentalAdapter()
    calls = []

    def lookup(options):
        source, kwargs = options[0]
        if source == "stock_fhps_detail_em":
            return None, None, []
        assert kwargs == {"date": "20260930"}
        calls.append(source)
        return pd.DataFrame([{"股票代码": "300308", "业绩变动": "预增", "每股收益": 1.5}]), source, []

    monkeypatch.setattr(adapter, "_call_df_candidates", lookup)
    assert not adapter.get_supplement("300502", "earnings", "2026-09-30")["earnings"]
    assert adapter.get_supplement("300308", "earnings", "2026-09-30")["earnings"] == {
        "forecast_summary": "预增", "quick_report_summary": "每股收益 1.5 元"}
    assert calls == ["stock_yjyg_em", "stock_yjkb_em"]
