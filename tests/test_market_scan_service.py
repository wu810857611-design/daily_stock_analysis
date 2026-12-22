# -*- coding: utf-8 -*-
"""Offline contract tests for the layered full-market scanner."""

from __future__ import annotations

import copy
import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Mapping, Sequence
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest
import yaml

from scripts import intraday_session, market_scan_reviewer_smoke
from scripts import market_scan
from scripts.market_scan import (
    MARKET_SCAN_REVIEW_SYSTEM_PROMPT,
    build_litellm_reviewer,
    persist_result_and_notify,
)
from scripts.intraday_session import (
    RealtimeQuote,
    enqueue_adaptive_plan_reviews,
    load_candidate_plans,
    load_state_v2,
)
from src.services.market_scan_service import (
    MARKET_A,
    MARKET_HK,
    MarketScanConfig,
    MarketScanDeadlineExceeded,
    MarketScanService,
    default_a_snapshot_loader,
    default_hk_all_snapshot_loader,
    render_market_scan_markdown,
    validate_trade_plan,
)
import src.services.market_scan_service as market_scan_service_module
from src.services.position_sizing_policy import classify_opportunity
from src.services.tencent_market_snapshot import load_fresh_hk_membership_snapshot


NOW = datetime(2026, 7, 28, 14, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
ROOT_DIR = Path(__file__).resolve().parent.parent


def _a_snapshot() -> Mapping[str, Any]:
    return {
        "as_of": NOW.isoformat(),
        "source": "fake_a_full_market",
        "is_full_a_universe": True,
        "records": [
            {"代码": "600001", "名称": "甲公司", "最新价": 100, "涨跌幅": 2.5, "成交量": 1_000_000, "成交额": 900_000_000, "换手率": 3.0, "量比": 1.4, "市盈率-动态": 20, "市净率": 2.0},
            {"代码": "600002", "名称": "乙公司", "最新价": 100, "涨跌幅": 3.0, "成交量": 900_000, "成交额": 800_000_000, "换手率": 2.5, "量比": 1.2, "市盈率-动态": 25, "市净率": 2.5},
            {"代码": "600003", "名称": "丙公司", "最新价": 100, "涨跌幅": 1.5, "成交量": 800_000, "成交额": 700_000_000, "换手率": 2.0, "量比": 1.1},
            {"代码": "600004", "名称": "*ST风险", "最新价": 10, "涨跌幅": 1.0, "成交量": 700_000, "成交额": 600_000_000},
            {"代码": "600005", "名称": "停牌股", "最新价": 0, "涨跌幅": 0, "成交量": 0, "成交额": 0},
            {"代码": "600006", "名称": "追高股", "最新价": 30, "涨跌幅": 12, "成交量": 600_000, "成交额": 500_000_000},
            {"代码": "600007", "名称": "N新上市", "最新价": 30, "涨跌幅": 5, "成交量": 600_000, "成交额": 500_000_000},
        ],
    }


def _hk_snapshot(*, include_non_connect: bool = True) -> Mapping[str, Any]:
    records = [
        {"代码": "00700", "名称": "腾讯控股", "最新价": 100, "涨跌幅": 2.0, "成交量": 1_000_000, "成交额": 700_000_000, "is_connect": True},
        {"代码": "00981", "名称": "中芯国际", "最新价": 100, "涨跌幅": 3.0, "成交量": 900_000, "成交额": 650_000_000, "is_connect": True},
    ]
    if include_non_connect:
        records.append(
            {"代码": "09999", "名称": "非港股通", "最新价": 100, "涨跌幅": 1.0, "成交量": 800_000, "成交额": 600_000_000, "is_connect": False}
        )
    return {
        "as_of": NOW.isoformat(),
        "source": "fake_hk_connect",
        "is_connect_universe": True,
        "records": records,
    }


def _history(_code: str, _days: int) -> Any:
    dates = pd.date_range("2026-03-01", periods=90, freq="B")
    close = np.linspace(82.0, 100.0, len(dates)) + np.sin(np.linspace(0, 5, len(dates))) * 0.25
    frame = pd.DataFrame(
        {
            "date": dates,
            "open": close * 0.998,
            "high": close * 1.01,
            "low": close * 0.99,
            "close": close,
            "volume": np.linspace(800_000, 1_000_000, len(dates)),
            "amount": np.linspace(80_000_000, 100_000_000, len(dates)),
        }
    )
    return frame, "fake_history"


class ReviewRecorder:
    def __init__(
        self,
        verdict: str = "pass",
        *,
        hard_risk: bool = False,
        confidence: float = 0.8,
        watch_reason_code: str | None = None,
    ):
        self.verdict = verdict
        self.hard_risk = hard_risk
        self.confidence = confidence
        self.watch_reason_code = watch_reason_code
        self.calls: list[list[Dict[str, Any]]] = []

    def __call__(self, candidates: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
        copied = [dict(candidate) for candidate in candidates]
        self.calls.append(copied)
        return {
            "reviews": [
                {
                    "code": candidate["code"],
                    "verdict": self.verdict,
                    "confidence": self.confidence,
                    "hard_risk": self.hard_risk,
                    "watch_reason_code": (
                        self.watch_reason_code
                        or ("passed" if self.verdict == "pass" else "other")
                    ),
                    "thesis": f"{self.verdict} from fake reviewer",
                    "risks": [],
                    "invalidators": ["跌破程序止损"],
                }
                for candidate in candidates
            ]
        }


def _config(tmp_path: Path, **overrides: Any) -> MarketScanConfig:
    values = {
        "top_a_history": 2,
        "top_hk_history": 1,
        "final_top_n": 3,
        "min_a_amount": 1.0,
        "min_hk_amount": 1.0,
        "min_history_bars": 60,
        "a_cache_path": tmp_path / "a_share.json",
        "hk_cache_path": tmp_path / "hk_connect.json",
        "hk_membership_cache_path": tmp_path / "hk_connect_membership.json",
        "runtime_state_path": tmp_path / "runtime.json",
    }
    values.update(overrides)
    return MarketScanConfig(**values)


def _service(
    tmp_path: Path,
    *,
    qwen: Any,
    deepseek: Any,
    history_loader: Any = _history,
    a_loader: Any = _a_snapshot,
    hk_loader: Any = _hk_snapshot,
    hk_all_loader: Any = None,
    hk_membership_loader: Any = None,
    config_overrides: Mapping[str, Any] | None = None,
    clock: Any = None,
    research_loader: Any = None,
) -> MarketScanService:
    return MarketScanService(
        a_snapshot_loader=a_loader,
        hk_connect_snapshot_loader=hk_loader,
        hk_all_snapshot_loader=hk_all_loader,
        hk_membership_snapshot_loader=hk_membership_loader,
        history_loader=history_loader,
        qwen_reviewer=qwen,
        deepseek_reviewer=deepseek,
        research_evidence_loader=research_loader,
        config=_config(tmp_path, **dict(config_overrides or {})),
        clock=clock or (lambda: NOW),
    )


def test_research_field_counts_do_not_claim_complete_evidence(tmp_path):
    def research(candidate):
        return {"attempted": True, "status": "partial", "missing_fields": ["news", "announcement_body"],
                "fundamentals": {"status": "partial", "data": {
                    "valuation": {"status": "partial", "data": {"pe_ratio": 12.5}},
                    "earnings": {"status": "partial", "data": {"financial_report": {
                        "report_date": "2026-06-30", "operating_cash_flow": 100,
                    }}},
                }}, "announcements": {"items": [{"title": "官方索引", "content_reviewed": False}]}}
    result = _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(), research_loader=research).run()
    funnel = result["diagnostics"]["buy_funnel"]
    fields = funnel["research_field_coverage"]
    assert fields["pe_ratio"] == funnel["research_attempted_count"]
    assert fields["operating_cash_flow"] > 0 and fields["revenue"] == 0
    assert fields["announcement_body_excerpt"] == 0 and funnel["research_complete_count"] == 0
    markdown = render_market_scan_markdown(result)
    assert "正文摘录不等于全文审查" in markdown and "研究字段缺口" in markdown


def test_l1_is_vectorised_and_makes_zero_history_or_llm_calls(tmp_path: Path) -> None:
    qwen = ReviewRecorder()
    deepseek = ReviewRecorder()
    history_calls: list[str] = []

    def history_loader(code: str, days: int) -> Any:
        history_calls.append(code)
        return _history(code, days)

    service = _service(
        tmp_path,
        qwen=qwen,
        deepseek=deepseek,
        history_loader=history_loader,
    )
    result = service.run_l1()

    assert result.diagnostics["l1_llm_calls"] == 0
    assert qwen.calls == []
    assert deepseek.calls == []
    assert history_calls == []
    assert {item["code"] for item in result.a_candidates} <= {
        "600001",
        "600002",
        "600003",
    }
    assert result.diagnostics[MARKET_A]["filtered"]["st_or_delisting"] == 1
    assert result.diagnostics[MARKET_A]["filtered"]["suspended_or_zero_turnover"] >= 1
    assert result.diagnostics[MARKET_A]["filtered"]["extreme_chase"] == 1
    assert result.diagnostics[MARKET_A]["filtered"]["new_listing_name"] == 1


def test_default_snapshot_provider_timeout_falls_through_to_next_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    frame = pd.DataFrame(_a_snapshot()["records"])
    fake_akshare = SimpleNamespace(
        stock_zh_a_spot_em=lambda: frame,
        stock_zh_a_spot_tx=lambda: frame,
        stock_zh_a_spot=lambda: frame,
    )

    def bounded_call(callback, **kwargs):
        provider = str(kwargs["provider"])
        calls.append(provider)
        if provider.endswith("stock_zh_a_spot_em"):
            raise MarketScanDeadlineExceeded(
                stage_name="a_share_snapshot_provider",
                item_or_symbol=MARKET_A,
                provider=provider,
                timeout_budget=0.01,
                scope="call",
            )
        return callback()

    monkeypatch.setitem(sys.modules, "akshare", fake_akshare)
    monkeypatch.setattr(
        market_scan_service_module, "_call_with_hard_timeout", bounded_call
    )
    payload = default_a_snapshot_loader()
    assert payload["source"] == "akshare.stock_zh_a_spot_tx"
    assert calls == ["akshare.stock_zh_a_spot_em", "akshare.stock_zh_a_spot_tx"]
    assert "MarketScanDeadlineExceeded" in payload["provider_errors"][0]


def test_tencent_raw_rank_schema_maps_fields_and_cny_units_before_l1(monkeypatch):
    # Tencent getBoardRankList / AkShare stock_zh_a_spot_tx raw response.
    frame = pd.DataFrame([{
        "code": "sh600519", "name": "贵州茅台", "zxj": "1331.88", "zdf": "0.52",
        "volume": "34136.00", "turnover": "452540", "hsl": "0.27", "lb": "0.92",
        "pe_ttm": "20.45", "pn": "6.63", "zsz": "16649.59", "zdf_d60": "0.33",
    }])
    def unavailable():
        raise RuntimeError("upstream unavailable")
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(
        stock_zh_a_spot_em=unavailable, stock_zh_a_spot_tx=lambda: frame,
        stock_zh_a_spot=unavailable,
    ))
    monkeypatch.setattr(market_scan_service_module, "_call_with_hard_timeout", lambda callback, **kwargs: callback())
    payload = default_a_snapshot_loader()
    assert payload["source"] == "akshare.stock_zh_a_spot_tx"
    normal = market_scan_service_module._normalise_snapshot(
        payload["records"], market=MARKET_A, now=NOW,
    ).iloc[0]
    assert normal["code"] == "600519"
    assert normal["price"] == 1331.88 and normal["change_pct"] == 0.52
    assert normal["amount"] == 4525400000 and normal["volume"] == 34136
    assert normal["total_mv"] == pytest.approx(1664959000000)
    assert normal["pe"] == 20.45 and normal["pb"] == 6.63
    assert normal["turnover_rate"] == 0.27 and normal["volume_ratio"] == 0.92
    # An unparseable mandatory amount still rejects this provider.
    frame.loc[0, "turnover"] = "--"
    with pytest.raises(market_scan_service_module.MarketScanError, match="low_coverage=amount"):
        default_a_snapshot_loader()


def test_critical_snapshot_timeout_fails_closed_without_cache(tmp_path: Path) -> None:
    def hanging_snapshot() -> Any:
        time.sleep(0.2)
        return _a_snapshot()

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=hanging_snapshot,
        config_overrides={
            "enabled_markets": (MARKET_A,),
            "snapshot_retries": 1,
            "snapshot_provider_timeout_seconds": 0.01,
            "snapshot_stage_timeout_seconds": 0.1,
        },
    ).run()
    assert result["market_operational_status"][MARKET_A] == "blocked"
    assert result["operational_status"] == "failed"
    assert result["safe_to_push"] is False
    assert result["candidates"] == []


def test_one_history_timeout_does_not_block_other_symbols(tmp_path: Path) -> None:
    calls: list[str] = []

    def sometimes_hanging(code: str, days: int) -> Any:
        calls.append(code)
        if len(calls) == 1:
            time.sleep(0.2)
        return _history(code, days)

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        history_loader=sometimes_hanging,
        config_overrides={"history_symbol_timeout_seconds": 0.01},
    ).run()
    assert len(calls) == 3
    assert "history_timeout" in result["diagnostics"]["history_rejections"].values()
    assert result["diagnostics"]["history_accepted_count"] >= 1


def test_history_stage_deadline_ends_batch_and_marks_scan_failed(tmp_path: Path) -> None:
    def hanging_history(code: str, days: int) -> Any:
        time.sleep(0.2)
        return _history(code, days)

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        history_loader=hanging_history,
        config_overrides={
            "history_symbol_timeout_seconds": 0.02,
            "history_stage_timeout_seconds": 0.025,
        },
    ).run()
    assert "market_scan_stage_timeout:history" in result["operational_failures"]
    assert "history_stage_timeout" in result["diagnostics"]["history_rejections"].values()
    assert result["operational_status"] == "failed"
    assert result["safe_to_push"] is False


def test_total_budget_exits_before_external_runner_timeout(tmp_path: Path) -> None:
    from threading import Event

    release_history = Event()

    def hanging_history(code: str, days: int) -> Any:
        release_history.wait(timeout=5.0)
        return _history(code, days)

    service = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        history_loader=hanging_history,
        config_overrides={
            "enabled_markets": (MARKET_A,),
            "history_symbol_timeout_seconds": 4.0,
            "total_timeout_seconds": 1.0,
        },
    )
    started = time.monotonic()
    try:
        with pytest.raises(MarketScanDeadlineExceeded) as exc_info:
            service.run()
    finally:
        release_history.set()
    assert exc_info.value.scope == "total"
    assert time.monotonic() - started < 3.0
    runtime = json.loads((tmp_path / "runtime.json").read_text(encoding="utf-8"))
    assert runtime["status"] == "timeout"
    assert runtime["last_stage_event"]["item_or_symbol"].endswith("600001")


def test_noncritical_research_timeout_keeps_complete_model_review(
    tmp_path: Path,
) -> None:
    def hanging_research(_candidate: Mapping[str, Any]) -> Mapping[str, Any]:
        time.sleep(0.2)
        return {"status": "available", "fundamentals": {"pe": 12}}

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        research_loader=hanging_research,
        config_overrides={"research_symbol_timeout_seconds": 0.01},
    ).run()
    assert result["review_complete"] is True
    assert result["operational_status"] == "healthy"
    assert result["diagnostics"]["research_evidence_errors"]
    assert all(
        errors == ["research_evidence_timeout"]
        for errors in result["diagnostics"]["research_evidence_errors"].values()
    )


def test_efinance_timeout_uses_daemon_worker_and_returns_promptly() -> None:
    from concurrent.futures import TimeoutError as FuturesTimeoutError

    from data_provider.efinance_fetcher import _ef_call_with_timeout

    started = time.monotonic()
    with pytest.raises(FuturesTimeoutError):
        _ef_call_with_timeout(lambda: time.sleep(0.2), timeout=0.01)
    assert time.monotonic() - started < 0.1


def test_closed_market_is_not_loaded_and_open_market_remains_healthy(
    tmp_path: Path,
) -> None:
    def closed_a_loader() -> Any:
        raise AssertionError("closed A-share market must not fetch a snapshot")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=closed_a_loader,
        config_overrides={"enabled_markets": (MARKET_HK,)},
    ).run()

    assert result["operational_status"] == "healthy"
    assert result["market_operational_status"] == {
        MARKET_A: "closed",
        MARKET_HK: "healthy",
    }
    assert result["diagnostics"]["buy_funnel"]["a_snapshot_input_count"] == 0
    assert result["diagnostics"]["buy_funnel"]["hk_snapshot_input_count"] > 0
    assert result["diagnostics"]["market_session_status"] == {
        MARKET_A: "closed",
        MARKET_HK: "active",
    }
    report = render_market_scan_markdown(result)
    assert "A股快照：休市；本轮未抓取、未筛选" in report
    assert "港股通成分：来源=fake_hk_connect" in report


def test_only_shortlist_loads_history_and_models_review_final_batch_independently(
    tmp_path: Path,
) -> None:
    qwen = ReviewRecorder()
    deepseek = ReviewRecorder()
    history_calls: list[str] = []

    def history_loader(code: str, days: int) -> Any:
        history_calls.append(code)
        return _history(code, days)

    service = _service(
        tmp_path,
        qwen=qwen,
        deepseek=deepseek,
        history_loader=history_loader,
    )
    result = service.run()

    assert len(history_calls) == 3
    assert len(qwen.calls) == 1
    assert len(deepseek.calls) == 1
    assert len(qwen.calls[0]) == len(result["candidates"]) <= 3
    assert qwen.calls[0] is not deepseek.calls[0]
    assert all(
        {
            "amount",
            "turnover_rate",
            "volume_ratio",
            "pe",
            "pb",
            "data_availability",
            "review_request",
        }
        <= set(candidate)
        for candidate in qwen.calls[0]
    )
    assert result["diagnostics"]["llm_calls"] == {"qwen": 1, "deepseek": 1}
    assert all(
        (candidate["facts"] or {}).get("snapshot_fetched_at") == NOW.isoformat()
        and (candidate["facts"] or {}).get("snapshot_source")
        for candidate in qwen.calls[0]
    )
    assert all(
        candidate["action"] == "conditional_buy"
        for candidate in result["candidates"]
    )
    assert all(
        candidate["research_status"] == "actionable"
        for candidate in result["candidates"]
    )
    assert all(
        candidate["simulation_advice"] == "进入买入区后建议首笔建仓2.5%"
        for candidate in result["candidates"]
    )
    assert all(candidate["data_availability"]["level2"] == "unavailable" for candidate in result["candidates"])
    assert all(candidate["position_state"] == "flat" for candidate in result["candidates"])
    assert all(
        candidate["eligible_for_intraday_review"] is True
        for candidate in result["candidates"]
    )
    assert result["diagnostics"]["buy_funnel"]["actionable_count"] == len(
        result["candidates"]
    )
    assert result["auto_order_enabled"] is False


def test_production_scan_artifact_is_accepted_by_intraday_buy_gate(
    tmp_path: Path,
) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=ReviewRecorder("pass"),
    ).run()
    artifact = tmp_path / "latest.json"
    artifact.write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")

    loaded = load_candidate_plans(artifact, now=NOW)

    assert loaded
    assert {item["code"] for item in loaded} == {
        item["code"] for item in result["candidates"]
    }
    assert all(float(item["data_quality"]) >= 0.70 for item in loaded)
    assert all(item["position_state"] == "flat" for item in loaded)
    candidate = loaded[0]
    plan = candidate["plan"]
    entry_price = float(plan["entry_mid"])
    quote = RealtimeQuote(
        symbol=str(candidate["code"]),
        name=str(candidate["name"]),
        price=entry_price,
        change_pct=0.0,
        provider_timestamp=NOW.isoformat(),
        fetched_at=NOW.isoformat(),
        stale_seconds=0.0,
        is_stale=False,
        source="integration_fixture",
    )
    state = load_state_v2(tmp_path / "missing_state.json", now=NOW)
    assert enqueue_adaptive_plan_reviews(
        state,
        now=NOW,
        quotes=[quote],
        candidates=[candidate],
    ) == 1
    assert state["event_ledger"][-1]["condition"] == "adaptive_entry_review"


def test_hk_universe_strictly_excludes_non_connect_symbols(tmp_path: Path) -> None:
    service = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        config_overrides={"top_hk_history": 3, "final_top_n": 3},
    )

    result = service.run_l1()

    assert {item["code"] for item in result.hk_candidates} == {"HK00700", "HK00981"}
    assert result.diagnostics["hk_connect_strict"] is True
    cached = json.loads((tmp_path / "hk_connect.json").read_text(encoding="utf-8"))
    membership = json.loads(
        (tmp_path / "hk_connect_membership.json").read_text(encoding="utf-8")
    )
    assert cached["is_connect_universe"] is True
    assert set(cached["membership_codes"]) == {"HK00700", "HK00981"}
    assert set(membership["membership_codes"]) == {"HK00700", "HK00981"}
    assert {item["code"] for item in cached["records"]} == {"HK00700", "HK00981"}


def test_a_snapshot_provider_failure_uses_fresh_cache_without_rewriting_asof(
    tmp_path: Path,
) -> None:
    _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
    ).run_l1()
    original = json.loads((tmp_path / "a_share.json").read_text(encoding="utf-8"))

    def broken_a_loader() -> Any:
        raise TimeoutError("provider timeout")

    later = NOW + timedelta(hours=1)
    cached_result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=broken_a_loader,
        clock=lambda: later,
        config_overrides={"a_cache_max_age_hours": 2.0},
    ).run_l1()

    assert cached_result.a_safe_halt is False
    assert cached_result.as_of[MARKET_A] == original["as_of"]
    assert cached_result.as_of[MARKET_A] != later.isoformat()
    assert cached_result.diagnostics["a_snapshot_source"].endswith(":last_good_cache")


def test_a_snapshot_success_is_used_directly_after_cache_write(tmp_path: Path) -> None:
    calls = []
    snapshot = dict(_a_snapshot())
    snapshot.pop("as_of")
    snapshot["fetched_at"] = (NOW + timedelta(seconds=20)).isoformat()
    snapshot["provider_errors"] = ["akshare.stock_zh_a_spot_em:Push2RateLimitError"]

    def load_snapshot() -> Mapping[str, Any]:
        calls.append(snapshot["source"])
        return snapshot

    result = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(), a_loader=load_snapshot,
    ).run_l1()

    cached = json.loads((tmp_path / "a_share.json").read_text(encoding="utf-8"))
    assert calls == [snapshot["source"]]
    assert result.a_safe_halt is False
    assert result.diagnostics["a_snapshot_source"] == snapshot["source"]
    assert result.diagnostics["a_snapshot_provider_errors"] == snapshot["provider_errors"]
    assert result.diagnostics["a_snapshot_fetched_at"] == cached["fetched_at"] == snapshot["fetched_at"]
    assert result.as_of[MARKET_A] == cached["as_of"] == ""
    assert "membership_codes" not in cached


@pytest.mark.parametrize("a_sina_name", ["stock_zh_a_spot_sina", "stock_zh_a_spot"])
def test_default_full_market_loaders_use_independent_fallbacks(
    monkeypatch: Any, a_sina_name: str
) -> None:
    a_calls: list[str] = []
    hk_calls: list[str] = []

    def broken_a() -> Any:
        a_calls.append("eastmoney")
        raise TimeoutError("eastmoney unavailable")

    def sina_a() -> pd.DataFrame:
        a_calls.append("sina")
        return pd.DataFrame(
            [{"代码": "sh600001", "名称": "甲公司", "最新价": 10, "涨跌幅": 1.0, "成交量": 1, "成交额": 1}]
        )

    def broken_hk() -> Any:
        hk_calls.append("eastmoney")
        raise TimeoutError("eastmoney unavailable")

    def sina_hk() -> pd.DataFrame:
        hk_calls.append("sina")
        return pd.DataFrame(
            [{"代码": "00700", "中文名称": "腾讯控股", "最新价": 100, "成交量": 1, "成交额": 1}]
        )

    monkeypatch.setitem(
        sys.modules,
        "akshare",
        SimpleNamespace(
            stock_zh_a_spot_em=broken_a,
            stock_zh_a_spot_tx=lambda: (_ for _ in ()).throw(
                TimeoutError("tencent unavailable")
            ),
            stock_hk_spot_em=broken_hk,
            **{a_sina_name: sina_a},
        ),
    )
    # The bounded client must work even when the SDK exports neither Sina HK name.
    monkeypatch.setattr(market_scan_service_module, "_load_sina_hk_spot_bounded", sina_hk)

    a_payload = default_a_snapshot_loader()
    hk_payload = default_hk_all_snapshot_loader()

    assert a_calls == ["eastmoney", "sina"]
    assert hk_calls == ["sina"]
    assert a_payload["source"] == "akshare.stock_zh_a_spot"
    assert hk_payload["source"] == "akshare.stock_hk_spot"
    assert a_payload["provider_errors"]
    assert hk_payload["provider_errors"] == []


def test_default_a_snapshot_uses_tencent_before_sina(monkeypatch: Any) -> None:
    calls: list[str] = []

    def broken_eastmoney() -> Any:
        calls.append("eastmoney")
        raise TimeoutError("eastmoney unavailable")

    def tencent() -> pd.DataFrame:
        calls.append("tencent")
        return pd.DataFrame(
            [{"code": "sh600001", "name": "甲公司", "price": 10, "change_pct": 1.0, "volume": 1, "amount": 1}]
        )

    monkeypatch.setitem(
        sys.modules,
        "akshare",
        SimpleNamespace(
            stock_zh_a_spot_em=broken_eastmoney,
            stock_zh_a_spot_tx=tencent,
            stock_zh_a_spot=lambda: calls.append("sina"),
        ),
    )

    payload = default_a_snapshot_loader()

    assert calls == ["eastmoney", "tencent"]
    assert payload["source"] == "akshare.stock_zh_a_spot_tx"


def _tencent_quote_line(
    symbol: str,
    *,
    timestamp: str,
    price: str = "100.00",
    amount_hkd: str = "30000000.00",
) -> str:
    fields = [""] * 38
    fields[1] = "腾讯控股"
    fields[3] = price
    fields[4] = "99.00"
    fields[6] = "1000000"
    fields[30] = timestamp
    fields[32] = "1.01"
    fields[37] = amount_hkd
    return f'v_{symbol}="{"~".join(fields)}";'


def test_tencent_hk_membership_fallback_keeps_only_fresh_timestamped_quotes() -> None:
    class FakeResponse:
        def __init__(self, body: str):
            self.body = body.encode("gbk")

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def read(self) -> bytes:
            return self.body

    body = "\n".join(
        [
            _tencent_quote_line("hk00700", timestamp="20260728142940"),
            _tencent_quote_line("hk00981", timestamp="20260728142500"),
        ]
    )
    calls: list[str] = []

    def opener(outgoing: Any, *, timeout: float) -> FakeResponse:
        calls.append(outgoing.full_url)
        assert timeout == 8.0
        return FakeResponse(body)

    payload = load_fresh_hk_membership_snapshot(
        ["HK00700", "HK00981"],
        now=NOW,
        opener=opener,
        endpoints=("https://example.test/q=",),
    )

    assert len(calls) == 1
    assert payload["requested_count"] == 2
    assert payload["fresh_count"] == 1
    assert payload["records"] == [
        {
            "code": "HK00700",
            "name": "腾讯控股",
            "price": 100.0,
            "change_pct": 1.01,
            "volume": 1_000_000.0,
            "amount": 30_000_000.0,
            "provider_timestamp": "2026-07-28T14:29:40+08:00",
            "is_connect": True,
        }
    ]


def test_tencent_hk_membership_fallback_uses_alternate_route() -> None:
    class FakeResponse:
        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def read(self) -> bytes:
            return _tencent_quote_line(
                "hk00700", timestamp="20260728142940"
            ).encode("gbk")

    def opener(outgoing: Any, *, timeout: float) -> FakeResponse:
        assert timeout == 8.0
        if outgoing.full_url.startswith("https://primary.test"):
            raise TimeoutError("primary unavailable")
        return FakeResponse()

    payload = load_fresh_hk_membership_snapshot(
        ["HK00700"],
        now=NOW,
        opener=opener,
        endpoints=("https://primary.test/q=", "https://alternate.test/q="),
    )

    assert payload["fresh_count"] == 1
    assert payload["provider_errors"] == [
        "primary:TimeoutError:primary unavailable"
    ]
    assert payload["route_stats"][-1] == {
        "route": "alternate",
        "requested_keys": ["r_hk00700"],
        "requested": 1,
        "fresh": 1,
        "rejection_counts": {},
        "failed": False,
    }


def test_tencent_hk_membership_fallback_rejects_all_stale_quotes() -> None:
    class FakeResponse:
        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def read(self) -> bytes:
            return _tencent_quote_line(
                "hk00700", timestamp="20260728142500"
            ).encode("gbk")

    with pytest.raises(RuntimeError, match="no fresh timestamped quotes"):
        load_fresh_hk_membership_snapshot(
            ["HK00700"],
            now=NOW,
            opener=lambda *_args, **_kwargs: FakeResponse(),
            endpoints=("https://primary.test/q=",),
        )


def test_hk_cached_membership_keeps_fresh_targeted_quotes_when_gap_backup_fails(
    tmp_path: Path,
) -> None:
    _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder()).run_l1()
    calls: list[str] = []

    def broken_connect_loader() -> Any:
        raise TimeoutError("connect endpoint unavailable")

    def membership_loader(codes: Sequence[str]) -> Mapping[str, Any]:
        calls.append("membership")
        assert set(codes) == {"HK00700", "HK00981"}
        return {
            "source": "tencent.hk_membership_batch",
            "as_of": (NOW + timedelta(hours=1)).isoformat(),
            "is_connect_universe": True,
            "requested_count": 2,
            "fresh_count": 1,
            "route_stats": [{"route": "primary", "requested": 2, "fresh": 1}],
            "records": [
                {
                    "code": "HK00700",
                    "name": "腾讯控股",
                    "price": 101,
                    "change_pct": 1,
                    "volume": 1_000,
                    "amount": 1_000,
                }
            ],
        }

    def all_hk_loader() -> Any:
        calls.append("all_hk")
        raise TimeoutError("independent backup unavailable")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_connect_loader,
        hk_membership_loader=membership_loader,
        hk_all_loader=all_hk_loader,
        clock=lambda: NOW + timedelta(hours=1),
        config_overrides={"hk_cache_max_age_hours": 0.1},
    ).run_l1()

    assert calls == ["membership", "all_hk"]
    assert result.hk_safe_halt is False
    assert result.diagnostics["hk_snapshot_source"] == "tencent.hk_membership_batch"
    assert result.diagnostics["hk_quote_requested_count"] == 2
    assert result.diagnostics["hk_quote_fresh_count"] == 1
    assert result.diagnostics["hk_quote_gap_recovery"]["error"].startswith("TimeoutError:")
    assert {item["code"] for item in result.hk_candidates} == {"HK00700"}


@pytest.mark.parametrize(("age", "amount", "initially_full", "recovers"), [
    (90, 1000, False, True),
    (91, 1000, False, False),
    (-1, 1000, False, False),
    (-31, 1000, False, False),
    (None, 1000, False, False),
    (10, 0, False, False),
    (10, 1000, True, False),
])
def test_hk_partial_tencent_only_supplements_missing_verified_members(
    tmp_path, age, amount, initially_full, recovers,
):
    _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder()).run_l1()
    observed = NOW + timedelta(hours=1)
    calls = []

    def connect_loader():
        raise TimeoutError("connect endpoint unavailable")

    def quote(code, price=101, **extra):
        return {"code": code, "name": code, "price": price, "volume": 1000,
                "amount": 1000, "change_pct": 1, **extra}

    def tencent_loader(codes):
        assert codes == ["HK00700", "HK00981"]
        rows = [quote("HK00700", provider_timestamp=observed.isoformat())]
        if initially_full:
            rows.append(quote("HK00981", provider_timestamp=observed.isoformat()))
        return {"is_connect_universe": True, "source": "tencent", "records": rows}

    def all_hk_loader():
        calls.append("sina")
        stamp = None if age is None else (observed - timedelta(seconds=age)).isoformat()
        return {"is_full_hk_universe": True, "source": "sina", "records": [
            quote("HK00700", price=999, provider_timestamp=observed.isoformat()),
            quote("HK09988", provider_timestamp=observed.isoformat()),
            quote("HK00981", amount=amount, provider_timestamp=stamp),
        ]}

    service = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
        hk_loader=connect_loader, hk_membership_loader=tencent_loader,
        hk_all_loader=all_hk_loader, clock=lambda: observed,
    )
    result = service.run_l1()
    cache = json.loads(service.config.hk_cache_path.read_text())
    prices = {row["code"]: row["price"] for row in cache["records"]}
    assert prices["HK00700"] == 101
    assert "HK09988" not in prices
    assert result.diagnostics["hk_snapshot_coverage"]["missing_codes"] == (
        [] if recovers or initially_full else ["HK00981"]
    )
    assert result.diagnostics["hk_snapshot_source"] == ("tencent+sina" if recovers else "tencent")
    gap = result.diagnostics["hk_quote_gap_recovery"]
    if initially_full:
        assert calls == [] and gap == {}
    else:
        assert calls == ["sina"]
        assert gap["source"] == "sina" and gap["requested_count"] == 1
        assert gap["remaining_missing_count"] == (0 if recovers else 1)
        assert bool(gap["recovered"]) is recovers
        assert gap["future_timestamp_count"] == int(age is not None and age < 0)
        assert gap["stale_timestamp_count"] == int(age is not None and age > 90)
        assert gap["invalid_timestamp_count"] == int(age is None)


def test_hk_gap_targets_only_missing_codes_before_full_market_fallback(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    def unavailable():
        raise TimeoutError("connect endpoint unavailable")

    def primary(codes):
        assert codes == ["HK00700", "HK00981"]
        return {"is_connect_universe": True, "source": "tencent", "records": [
            {"code": "HK00700", "name": "TENCENT", "price": 100, "change_pct": 1,
             "amount": 1000, "volume": 10, "provider_timestamp": NOW.isoformat()},
        ]}

    requested = []
    def targeted(codes):
        requested.extend(codes)
        return {"is_connect_universe": True, "source": "sina.hk_membership_batch", "records": [
            {"code": "HK00981", "name": "SMIC", "price": 20, "change_pct": 1,
             "amount": 1000, "volume": 50, "provider_timestamp": NOW.isoformat()},
        ]}

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       hk_membership_loader=primary)
    service.hk_gap_snapshot_loader = targeted
    service.hk_all_snapshot_loader = lambda: pytest.fail("full-market fallback not required")
    diag = service.run_l1().diagnostics
    recovered = json.loads(service.config.hk_cache_path.read_text())["records"]
    assert requested == ["HK00981"]
    assert {row["code"]: row["price"] for row in recovered} == {"HK00700": 100, "HK00981": 20}
    assert diag["hk_quote_gap_recovery"]["remaining_missing_count"] == 0


@pytest.mark.parametrize("recover", [True, False])
def test_hk_merge_refreshes_only_expired_members_and_never_admits_stale_quotes(tmp_path, recover):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    current = NOW
    requests = []

    def unavailable():
        raise TimeoutError("connect endpoint unavailable")

    def row(code, age=0):
        return {"code": code, "name": code, "price": 100, "change_pct": 1,
                "amount": 1000, "volume": 50,
                "provider_timestamp": (current - timedelta(seconds=age)).isoformat()}

    def tencent(codes):
        requests.append(codes)
        records = [row("HK00700", 89)] if len(requests) == 1 else [
            row("HK00700", 2 if recover else 91), row("HK09988"),
        ]
        return {"is_connect_universe": True, "source": "tencent", "records": records}

    def targeted(codes):
        nonlocal current
        assert codes == ["HK00981"]
        current += timedelta(seconds=3)
        return {"is_connect_universe": True, "source": "sina", "records": [row("HK00981")]}

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       hk_membership_loader=tencent, clock=lambda: current)
    service.hk_gap_snapshot_loader = targeted
    service.hk_all_snapshot_loader = lambda: pytest.fail("partial fresh coverage must not wait for full-market pagination")
    result = service.run_l1()
    diag = result.diagnostics
    assert requests == [["HK00700", "HK00981"], ["HK00700"]]
    assert diag["hk_snapshot_coverage"]["missing_codes"] == ([] if recover else ["HK00700"])
    recovery = diag["hk_quote_gap_recovery"]
    assert recovery["expired_before_finalisation"] == ["HK00700"]
    availability = diag["hk_snapshot_coverage"]["intraday"]
    assert availability["expired_during_collection_codes"] == ([] if recover else ["HK00700"])
    assert availability["response_count"] == 2 and not availability["unverified_codes"]
    assert set(recovery["recovered"]) == ({"HK00700", "HK00981"} if recover else {"HK00981"})
    assert recovery["refresh"]["stale_timestamp_count"] == int(not recover)
    if not recover:
        assert recovery["full_market_fallback"] == {
            "status": "skipped", "reason": "fresh_targeted_quotes_available",
        }
    cache = json.loads(service.config.hk_cache_path.read_text())["records"]
    assert "HK09988" not in {row["code"] for row in cache}


@pytest.mark.parametrize("refresh_age,elapsed,expected_price", [(1, 3, 101), (90, 1, 100)])
def test_hk_refresh_includes_expiring_quotes_and_never_replaces_with_older_price(
    tmp_path, refresh_age, elapsed, expected_price,
):
    current = NOW
    requests = []

    def row(code, price, age):
        return {"code": code, "name": code, "price": price, "change_pct": 1,
                "amount": 1000, "volume": 50,
                "provider_timestamp": (current - timedelta(seconds=age)).isoformat()}

    def tencent(codes):
        nonlocal current
        requests.append(codes)
        if len(requests) == 1:
            records = [row("HK00700", 100, 88), row("HK00981", 20, 0)]
        else:
            current += timedelta(seconds=elapsed)
            records = [row("HK00700", 101, refresh_age)]
        return {"is_connect_universe": True, "source": "tencent", "records": records}

    service = _service(tmp_path, qwen=None, deepseek=None, hk_membership_loader=tencent,
                       clock=lambda: current)
    service.hk_gap_snapshot_loader = lambda _: pytest.fail("The first snapshot covers both members")
    result = service.run_l1()
    assert requests == [["HK00700", "HK00981"], ["HK00700"]]
    assert result.diagnostics["hk_snapshot_coverage"]["covered_count"] == 2
    assert result.diagnostics["hk_quote_gap_recovery"]["refresh"]["expiring_requested_count"] == 1
    assert result.diagnostics["hk_snapshot_source"] == "tencent"
    cache = json.loads(service.config.hk_cache_path.read_text())
    assert {row["code"]: row["price"] for row in cache["records"]}["HK00700"] == expected_price


def test_hk_intraday_known_connect_throttle_does_not_retry_or_accept_undated_cache(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    attempts = []

    class Push2RateLimitError(RuntimeError):
        pass

    def throttled():
        attempts.append("eastmoney")
        raise Push2RateLimitError("temporarily rate limited")

    def unavailable(_codes):
        raise TimeoutError("timestamped quotes unavailable")

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=throttled,
                       hk_membership_loader=unavailable, config_overrides={"snapshot_retries": 2})
    service.hk_gap_snapshot_loader = unavailable
    result = service.run_l1()
    assert attempts == ["eastmoney"]
    assert result.diagnostics["hk_snapshot_coverage"]["expected_count"] == 2
    assert result.diagnostics["hk_snapshot_coverage"]["covered_count"] == 0
    assert not result.hk_candidates


def test_hk_zero_fresh_targeted_coverage_still_uses_full_market_last_resort(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    calls = []

    def unavailable():
        raise TimeoutError("connect endpoint unavailable")

    def empty(label, codes):
        calls.append(label)
        assert codes == ["HK00700", "HK00981"]
        return {"is_connect_universe": True, "records": []}

    def broad():
        calls.append("all_hk")
        rows = [
            {"code": code, "name": code, "price": 100, "change_pct": 1,
             "amount": 1000, "volume": 50, "provider_timestamp": (NOW - timedelta(seconds=age)).isoformat()}
            for code, age in (("HK00700", 90), ("HK00981", 91), ("HK09988", 0))
        ]
        return {"is_full_hk_universe": True, "source": "all_hk", "records": rows}

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       hk_membership_loader=lambda codes: empty("tencent", codes), hk_all_loader=broad)
    service.hk_gap_snapshot_loader = lambda codes: empty("sina", codes)
    diag = service.run_l1().diagnostics
    assert calls == ["tencent", "sina", "tencent", "all_hk"]
    assert diag["hk_snapshot_source"] == "all_hk"
    assert diag["hk_snapshot_coverage"]["missing_codes"] == ["HK00981"]
    gap = diag["hk_quote_gap_recovery"]
    assert gap["remaining_missing_count"] == 1
    assert set(gap["recovered"]) == {"HK00700"}
    assert gap["full_market_fallback"]["stale_timestamp_count"] == 1


@pytest.mark.parametrize("package,age,amount,expected", [
    ("hk_l1", 90, 25000, True),
    ("hk_l1", 91, 25000, False),
    ("hk_l1", -1, 25000, False),
    ("hk_l1", 10, None, False),
    ("hk_basic", 0, 25000, False),
])
def test_hk_independent_gap_requires_entitlement_timestamp_and_turnover(
    tmp_path, monkeypatch, package, age, amount, expected,
):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz)

    monkeypatch.setattr(intraday_session, "datetime", FixedDateTime)
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    monkeypatch.setenv("MARKET_SCAN_LONGBRIDGE_OAUTH_CLIENT_ID", "scanner-fixture")
    monkeypatch.setenv("LONGBRIDGE_OAUTH_CLIENT_ID", "monitor-fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    token_dir = tmp_path / ".longbridge" / "openapi" / "tokens"
    token_dir.mkdir(parents=True)
    (token_dir / "scanner-fixture").write_text('{"access_token":"offline-fixture"}')
    requests = []

    def quote(symbols):
        requests.append(symbols)
        return [
            {"symbol": symbol, "last_done": 20, "prev_close": 19.5, "volume": 100,
             "turnover": amount, "timestamp": (NOW - timedelta(seconds=age)).timestamp()}
            for symbol in ("981.HK", "9988.HK")
        ]

    context = SimpleNamespace(quote=quote, quote_package_details=lambda: [{"key": package}])

    def oauth_builder(client_id):
        assert client_id == "scanner-fixture"
        return SimpleNamespace(build=lambda _callback: "scanner-oauth")

    def from_oauth(oauth, *, enable_print_quote_packages):
        assert oauth == "scanner-oauth"
        assert enable_print_quote_packages is False
        return object()

    sdk = SimpleNamespace(
        Config=SimpleNamespace(from_oauth=from_oauth),
        OAuthBuilder=oauth_builder,
        QuoteContext=lambda config: context,
    )
    monkeypatch.setitem(sys.modules, "longbridge.openapi", sdk)

    def unavailable():
        raise TimeoutError("connect endpoint unavailable")

    def tencent(codes):
        rows = [{"code": "HK00700", "name": "TENCENT", "price": 100, "change_pct": 1,
                 "amount": 1000, "volume": 10, "provider_timestamp": NOW.isoformat()}]
        return {"is_connect_universe": True, "source": "tencent",
                "records": rows if "HK00700" in codes else []}

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       hk_membership_loader=tencent)
    service.hk_gap_snapshot_loader = lambda codes: {"is_connect_universe": True, "source": "sina", "records": []}
    service.hk_independent_gap_loader = market_scan.build_hk_independent_gap_loader()
    service.hk_all_snapshot_loader = lambda: pytest.fail("partial fresh coverage must skip all-HK pagination")
    diag = service.run_l1().diagnostics
    assert requests == [["981.HK", "700.HK"]]
    assert diag["hk_snapshot_coverage"]["missing_codes"] == ([] if expected else ["HK00981"])
    assert diag["hk_snapshot_source"] == ("tencent+longbridge.hk_membership_batch" if expected else "tencent")
    independent = diag["hk_quote_gap_recovery"]["independent"]
    assert set(independent["recovered"]) == ({"HK00981"} if expected else set())
    assert independent["live_snapshot_count"] == int(package == "hk_l1" and age >= 0)
    assert independent["future_at_receipt_count"] == int(package == "hk_l1" and age < 0)
    assert independent["stale_price_at_receipt_count"] == int(package == "hk_l1" and age > 90)
    rows = json.loads(service.config.hk_cache_path.read_text())["records"]
    assert {row["code"] for row in rows} == ({"HK00700", "HK00981"} if expected else {"HK00700"})


@pytest.mark.parametrize("independent_age,expected_price", [(0, 102), (90, None)])
def test_independent_refresh_keeps_expiring_member_only_with_newer_valid_trade(
    tmp_path, independent_age, expected_price,
):
    current = NOW
    requests = []

    def row(code, price, age):
        return {"code": code, "price": price, "change_pct": 0, "volume": 10, "amount": 1000,
                "provider_timestamp": (current - timedelta(seconds=age)).isoformat()}

    def independent(codes):
        nonlocal current
        requests.append(list(codes))
        current += timedelta(seconds=6)
        return {"is_connect_universe": True, "source": "longbridge", "records": [
            row("HK00700", 102, independent_age), row("HK00981", 20, 1),
        ]}

    def tencent(codes):
        nonlocal current
        if not requests:
            rows = [row("HK00700", 100, 86)]
        else:
            current += timedelta(seconds=1)
            rows = []
        return {"is_connect_universe": True, "records": rows, "source": "tencent"}

    service = _service(tmp_path, qwen=None, deepseek=None, clock=lambda: current,
                       hk_membership_loader=tencent)
    service.hk_gap_snapshot_loader = lambda _: {"is_connect_universe": True, "records": []}
    service.hk_independent_gap_loader = independent
    diag = service.run_l1().diagnostics
    assert requests == [["HK00700", "HK00981"]]
    assert diag["hk_quote_gap_recovery"]["independent"]["expiring_requested_count"] == 1
    assert diag["hk_snapshot_coverage"]["missing_codes"] == (["HK00700"] if expected_price is None else [])
    cache = json.loads(service.config.hk_cache_path.read_text())
    prices = {row["code"]: row["price"] for row in cache["records"]}
    assert prices.get("HK00700") == expected_price


@pytest.mark.parametrize("age,control_age,amount,entitled,received_offset,expected", [
    (90, 5, 2000, True, 0, "fresh"),
    (90.000001, 5, 2000, True, 0, "old_price"),
    (900, 5, 2000, True, 0, "old_price"),
    (900, 900, 2000, True, 0, "unverified"),
    (900, 5, None, True, 0, "unverified"),
    (900, 5, 0, True, 0, "unverified"),
    (900, 5, 2000, False, 0, "unverified"),
    (900, 5, 2000, True, -1, "unverified"),
    (900, 5, 2000, True, 1, "unverified"),
    (86400, 5, 2000, True, 0, "unverified"),
    (-0.1, 5, 2000, True, 0, "unverified"),
])
def test_hk_scan_separates_live_response_from_price_eligibility(
    tmp_path, age, control_age, amount, entitled, received_offset, expected,
):
    def tencent(codes):
        row = {"code": "HK00700", "price": 100, "change_pct": 1, "volume": 1000, "amount": 100000,
               "provider_timestamp": (NOW - timedelta(seconds=5)).isoformat()}
        return {"is_connect_universe": True, "source": "tencent", "records": [row] if "HK00700" in codes else []}

    def batch(symbols):
        assert symbols == ["HK00981", "HK00700"]
        # An independently returned control price must not overwrite the research snapshot.
        records = [
            {"symbol": "700.HK", "last_done": 110, "prev_close": 109, "volume": 100, "turnover": 11000,
             "timestamp": NOW - timedelta(seconds=control_age)},
            {"symbol": "981.HK", "last_done": 100, "prev_close": 98, "volume": 20, "turnover": amount,
             "timestamp": NOW - timedelta(seconds=age)},
        ]
        return intraday_session.parse_longbridge_batch(
            records, symbols, fetched_at=NOW + timedelta(seconds=received_offset), realtime_entitled=entitled,
        )

    qwen, deepseek = ReviewRecorder(), ReviewRecorder()
    service = _service(tmp_path, qwen=qwen, deepseek=deepseek, hk_membership_loader=tencent,
                       config_overrides={"min_net_rr": 0.1, "top_hk_history": 2, "final_top_n": 4})
    service.hk_gap_snapshot_loader = lambda _: {"is_connect_universe": True, "records": []}
    service.hk_independent_gap_loader = market_scan.ScanLongbridgeQuotes(
        SimpleNamespace(fetch=batch, realtime_entitled=entitled, last_error={})
    )
    result = service.run()
    diag = result["diagnostics"]
    coverage = diag["hk_snapshot_coverage"]
    gap = diag["hk_quote_gap_recovery"]["independent"]
    assert gap["control_code"] == "HK00700" and gap["requested_count"] == 2 and "error" not in gap
    assert coverage["covered_count"] == (2 if expected == "fresh" else 1)
    assert coverage["missing_codes"] == ([] if expected == "fresh" else ["HK00981"])
    assert coverage["intraday"] == {
        "response_count": 1 if expected == "unverified" else 2,
        "stale_at_receipt_codes": ["HK00981"] if expected == "old_price" else [],
        "expired_during_collection_codes": [],
        "unverified_codes": ["HK00981"] if expected == "unverified" else [],
    }
    assert diag["hk_connect_strict"] is (expected == "fresh")
    prices = {row["code"]: row["price"] for row in json.loads(service.config.hk_cache_path.read_text())["records"]}
    assert prices["HK00700"] == 100
    assert ("HK00981" in prices) is (expected == "fresh")
    hk = {c["code"]: c for c in result["candidates"] if c["market"] == MARKET_HK}
    assert ("HK00981" in hk) is (expected == "fresh")
    assert result["market_operational_status"][MARKET_A] == "healthy"
    assert result["market_operational_status"][MARKET_HK] == ("degraded" if expected == "unverified" else "healthy")
    assert hk["HK00700"]["eligible_for_intraday_review"] is (expected != "unverified")
    assert ("hk_connect_snapshot_incomplete" in result["operational_failures"]) is (expected == "unverified")
    if expected == "old_price":
        assert result["operational_status"] == "healthy"
        report = render_market_scan_markdown(result)
        assert "已核验行情响应=2/2" in report and "90秒内有效报价=1/2" in report
        assert "该市场已安全阻断" not in report and "无成交" not in report
        artifact = tmp_path / "latest.json"
        artifact.write_text(json.dumps(result), encoding="utf-8")
        candidates = [item for item in load_candidate_plans(artifact, now=NOW) if item["market"] == MARKET_HK]
        assert [item["code"] for item in candidates] == ["HK00700"]
        # Even this eligible name needs a current price at the point of review.
        for age, expected_events in [(90.000001, 0), (90, 1)]:
            quote = RealtimeQuote(symbol="HK00700", price=candidates[0]["plan"]["entry_mid"],
                                  provider_timestamp=NOW.isoformat(), fetched_at=NOW.isoformat(),
                                  is_stale=False, provider_snapshot_fresh=True)
            assert enqueue_adaptive_plan_reviews(
                load_state_v2(tmp_path / "no-state.json", now=NOW), now=NOW + timedelta(seconds=age),
                quotes=[quote], candidates=candidates,
            ) == expected_events
        # Snapshot rows may outlive a provider outage, but live receipts may not.
        def unavailable(*args):
            raise TimeoutError("no connection")

        service.hk_membership_snapshot_loader = unavailable
        cached = service.run()
        assert "intraday" not in cached["diagnostics"]["hk_snapshot_coverage"]
        assert cached["market_operational_status"][MARKET_HK] == "degraded"


def test_hk_intraday_response_cannot_reuse_stale_or_aggregate_evidence():
    coverage = {"expected_count": 5, "missing_codes": ["HK00001", "HK00002", "HK00003", "HK00004"]}
    recovery = {"expired_before_finalisation": ["HK00001", "HK00002"],
                "independent": {"live_snapshot_count": 5, "stale_at_receipt": {"HK00004": {}},
                                "validated_stale_codes": ["HK00001"], "fresh_at_receipt": {"HK00003": {}}}}
    split = market_scan_service_module._hk_intraday_availability
    assert split(coverage, recovery, started=NOW, finished=NOW + timedelta(seconds=8)) == {
        "response_count": 4, "stale_at_receipt_codes": ["HK00001"],
        "expired_during_collection_codes": ["HK00002", "HK00003"], "unverified_codes": ["HK00004"],
    }
    for delay in (91, -1):
        late = split(coverage, recovery, started=NOW, finished=NOW + timedelta(seconds=delay))
        assert late["response_count"] == 1 and late["unverified_codes"] == coverage["missing_codes"]


def test_longbridge_rejects_future_at_receipt_even_if_merge_would_accept_it():
    quotes = intraday_session.parse_longbridge_batch(
        [SimpleNamespace(symbol="981.HK", last_done=20, prev_close=19, volume=100, turnover=2000,
                         timestamp=NOW + timedelta(seconds=1))], ["HK00981"],
        fetched_at=NOW, realtime_entitled=True,
    )
    adapter = market_scan.ScanLongbridgeQuotes(SimpleNamespace(fetch=lambda _: quotes, realtime_entitled=True))
    result = adapter(["HK00981"])
    assert result["records"] == []
    assert result["future_at_receipt_count"] == 1


def test_longbridge_trade_audit_uses_original_receipt_and_final_missing_codes():
    requested = []

    def trades(symbol, count):
        requested.append((symbol, count))
        ages = {"HK00001": [120, 30, -600], "HK00003": [-500, -400], "HK00005": [250, 200, -600]}[symbol]
        return [SimpleNamespace(timestamp=NOW - timedelta(seconds=n), volume=1, price=10) for n in ages]

    receipts = {
        f"HK0000{i}": {"received_at": NOW.isoformat(), "price_at": (NOW - timedelta(minutes=i+2)).isoformat()}
        for i in range(1, 7)
    }
    gap = {"independent": {"stale_at_receipt": receipts}}
    diag = {"hk_quote_gap_recovery": gap, "hk_snapshot_coverage": {"missing_codes": list(receipts)[:-1]}}
    assert market_scan.ScanLongbridgeQuotes(SimpleNamespace(recent_trades=trades)).audit_stale_trades(diag)
    audit = gap["trade_audit"]
    assert audit["eligible_count"] == 5
    assert requested == [("HK00001", 100), ("HK00003", 100), ("HK00005", 100)]
    assert {code: item["status"] for code, item in audit["observations"].items()} == {
        "HK00001": "trade_in_window", "HK00003": "insufficient_history", "HK00005": "no_trade_reported_in_window",
    }
    assert diag["hk_snapshot_coverage"]["missing_codes"] == list(receipts)[:-1]


@pytest.mark.parametrize("ages,expected", [
    ([], "insufficient_history"), ([300, 100], "latest_print_predates_window"),
    ([90], "trade_in_window"), ([0], "trade_in_window"), ([-1, -2], "insufficient_history"),
    ([91, -1], "no_trade_reported_in_window"),
])
def test_trade_window_requires_tape_on_both_sides_for_negative_evidence(ages, expected):
    trades = [SimpleNamespace(timestamp=NOW - timedelta(seconds=n), volume=10, price=2) for n in ages]
    assert market_scan._trade_window_observation(trades, NOW)["status"] == expected


def test_trade_audit_error_preserves_failed_coverage_and_stops_requests():
    def denied(symbol, count):
        raise PermissionError("no trades entitlement")

    stale = {s: {"received_at": NOW.isoformat(), "price_at": (NOW - timedelta(minutes=3)).isoformat()}
             for s in ("HK00700", "HK00981")}
    gap = {"independent": {"stale_at_receipt": stale}}
    diag = {"hk_quote_gap_recovery": gap, "hk_snapshot_coverage": {"missing_codes": list(stale)}}
    assert not market_scan.ScanLongbridgeQuotes(SimpleNamespace(recent_trades=denied)).audit_stale_trades(diag)
    assert gap["trade_audit"]["observations"] == {"HK00700": {"status": "unavailable", "error_type": "PermissionError"}}


@pytest.mark.parametrize("cache_exists", [False, True])
def test_hk_gap_oauth_never_logs_in_interactively(tmp_path, monkeypatch, capsys, cache_exists):
    monkeypatch.setenv("MARKET_SCAN_LONGBRIDGE_OAUTH_CLIENT_ID", "scanner-fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    token_dir = tmp_path / ".longbridge" / "openapi" / "tokens"
    token_dir.mkdir(parents=True)
    (token_dir / "monitor-fixture").write_text('{"access_token":"monitor-only"}')
    if cache_exists:
        (token_dir / "scanner-fixture").write_text('{"access_token":"expired-scanner"}')

    def oauth_builder(client_id):
        assert cache_exists and client_id == "scanner-fixture"
        return SimpleNamespace(build=lambda callback: callback("https://example.test/private-authorization"))

    sdk = SimpleNamespace(
        OAuthBuilder=oauth_builder,
        Config=SimpleNamespace(),
        QuoteContext=lambda _config: pytest.fail("scan must not connect without scanner authorization"),
    )
    monkeypatch.setitem(sys.modules, "longbridge.openapi", sdk)
    payload = market_scan.build_hk_independent_gap_loader()(["HK00981"])
    assert payload["records"] == []
    assert payload["provider_errors"] == ["RuntimeError"]
    assert "private-authorization" not in capsys.readouterr().err


def test_hk_connect_primary_keeps_invalid_rows_in_expected_coverage(tmp_path):
    result = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
        hk_loader=lambda: {"is_connect_universe": True, "records": [
            {"code": "HK00700", "name": "腾讯控股", "price": 101, "change_pct": 1,
             "volume": 1000, "amount": 1000},
            {"code": "HK00981", "name": "中芯国际", "price": 101, "change_pct": 1,
             "volume": 1000, "amount": None},
        ]},
    ).run_l1()
    coverage = result.diagnostics["hk_snapshot_coverage"]
    assert coverage["expected_count"] == 2
    assert coverage["covered_count"] == 1
    assert coverage["missing_codes"] == coverage["invalid_codes"] == ["HK00981"]
    assert [candidate["code"] for candidate in result.hk_candidates] == ["HK00700"]


def test_snapshot_retry_uses_bounded_backoff_before_recovery(tmp_path: Path) -> None:
    calls = 0
    sleeps: list[float] = []

    def flaky_a_loader() -> Mapping[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("temporary disconnect")
        return _a_snapshot()

    service = MarketScanService(
        a_snapshot_loader=flaky_a_loader,
        hk_connect_snapshot_loader=_hk_snapshot,
        history_loader=_history,
        qwen_reviewer=ReviewRecorder(),
        deepseek_reviewer=ReviewRecorder(),
        config=_config(
            tmp_path,
            snapshot_retries=2,
            snapshot_retry_backoff_seconds=1.25,
        ),
        clock=lambda: NOW,
        sleeper=sleeps.append,
    )

    result = service.run_l1()

    assert result.a_safe_halt is False
    assert calls == 2
    assert sleeps == [1.25]
    assert result.diagnostics["a_snapshot_provider_errors"]


def test_hk_quote_fallback_filters_fresh_all_market_quotes_by_cached_membership(
    tmp_path: Path,
) -> None:
    _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
    ).run_l1()

    def broken_connect_loader() -> Any:
        raise TimeoutError("connect endpoint unavailable")

    def all_hk_loader() -> Mapping[str, Any]:
        return {
            "source": "fake_all_hk",
            "as_of": (NOW + timedelta(hours=1)).isoformat(),
            "is_full_hk_universe": True,
            "records": [
                {
                    "代码": "00700",
                    "中文名称": "腾讯控股",
                    "最新价": 101,
                    "涨跌幅": 1,
                    "成交量": 1_000,
                    "成交额": 1_000,
                },
                {
                    "代码": "09999",
                    "中文名称": "非港股通",
                    "最新价": 103,
                    "涨跌幅": 1,
                    "成交量": 1_000,
                    "成交额": 1_000,
                },
            ],
        }

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_connect_loader,
        hk_all_loader=all_hk_loader,
        clock=lambda: NOW + timedelta(hours=1),
        config_overrides={
            "hk_cache_max_age_hours": 0.1,
            "top_hk_history": 2,
        },
    ).run_l1()

    assert result.hk_safe_halt is False
    assert {item["code"] for item in result.hk_candidates} == {"HK00700"}
    assert result.diagnostics["hk_snapshot_source"] == "fake_all_hk"
    assert result.diagnostics["hk_membership_source"] == "fake_hk_connect"
    cached = json.loads((tmp_path / "hk_connect.json").read_text(encoding="utf-8"))
    assert {item["code"] for item in cached["records"]} == {"HK00700"}
    assert set(cached["membership_codes"]) == {"HK00700", "HK00981"}
    assert cached["membership_fetched_at"] == NOW.isoformat()


def test_legacy_hk_cache_source_is_rendered_as_quote_source_only(
    tmp_path: Path,
) -> None:
    _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
    ).run_l1()
    cache_path = tmp_path / "hk_connect.json"
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    cache["source"] = "fake_all_hk:cached_connect_membership"
    cache_path.write_text(json.dumps(cache), encoding="utf-8")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=lambda: (_ for _ in ()).throw(TimeoutError("provider timeout")),
    ).run_l1()

    assert result.diagnostics["hk_snapshot_source"] == "fake_all_hk:last_good_cache"
    assert result.diagnostics["hk_membership_source"] == "fake_hk_connect"


def test_dedicated_hk_membership_survives_volatile_quote_cache_loss(
    tmp_path: Path,
) -> None:
    _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
    ).run_l1()
    (tmp_path / "hk_connect.json").unlink()

    def broken_connect_loader() -> Any:
        raise TimeoutError("connect endpoint unavailable")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_connect_loader,
        hk_all_loader=lambda: {
            "source": "fake_all_hk",
            "as_of": (NOW + timedelta(hours=1)).isoformat(),
            "is_full_hk_universe": True,
            "records": [
                {
                    "代码": "00700",
                    "中文名称": "腾讯控股",
                    "最新价": 101,
                    "涨跌幅": 1,
                    "成交量": 1_000,
                    "成交额": 1_000,
                },
                {
                    "代码": "09999",
                    "中文名称": "非港股通",
                    "最新价": 103,
                    "涨跌幅": 1,
                    "成交量": 1_000,
                    "成交额": 1_000,
                },
            ],
        },
        clock=lambda: NOW + timedelta(hours=1),
        config_overrides={"top_hk_history": 2},
    ).run_l1()

    assert result.hk_safe_halt is False
    assert {item["code"] for item in result.hk_candidates} == {"HK00700"}


def test_hk_membership_near_expiry_is_visible_but_keeps_hard_boundary(
    tmp_path: Path,
) -> None:
    _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
    ).run_l1()
    later = NOW + timedelta(days=34)

    def broken_connect_loader() -> Any:
        raise TimeoutError("connect endpoint unavailable")

    def fresh_all_hk_loader() -> Mapping[str, Any]:
        return {
            "source": "fake_all_hk",
            "as_of": later.isoformat(),
            "fetched_at": later.isoformat(),
            "is_full_hk_universe": True,
            "records": _hk_snapshot(include_non_connect=False)["records"],
        }

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_connect_loader,
        hk_all_loader=fresh_all_hk_loader,
        clock=lambda: later,
    ).run()

    assert result["operational_status"] == "healthy"
    assert result["diagnostics"]["hk_membership_age_hours"] == pytest.approx(816)
    assert result["diagnostics"]["hk_membership_remaining_hours"] == pytest.approx(24)
    assert result["diagnostics"]["hk_membership_warning_level"] == "critical"
    assert result["operational_warnings"] == [
        "hk_connect_membership_cache_expires_within_24h"
    ]
    report = render_market_scan_markdown(result)
    assert "距硬到期=24.0小时" in report
    assert "预警=critical" in report


def test_fetch_time_is_not_fabricated_as_provider_market_timestamp(tmp_path: Path) -> None:
    def a_without_provider_time() -> Mapping[str, Any]:
        payload = dict(_a_snapshot())
        payload.pop("as_of", None)
        return payload

    def hk_without_provider_time() -> Mapping[str, Any]:
        payload = dict(_hk_snapshot())
        payload.pop("as_of", None)
        return payload

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=a_without_provider_time,
        hk_loader=hk_without_provider_time,
    ).run_l1()

    assert result.as_of[MARKET_A] == ""
    assert result.as_of[MARKET_HK] == ""
    assert result.diagnostics["a_snapshot_fetched_at"] == NOW.isoformat()
    assert result.diagnostics["hk_snapshot_fetched_at"] == NOW.isoformat()
    report = render_market_scan_markdown(
        _service(
            tmp_path,
            qwen=ReviewRecorder(),
            deepseek=ReviewRecorder(),
            a_loader=a_without_provider_time,
            hk_loader=hk_without_provider_time,
        ).run()
    )
    assert "A股快照：研究快照可用" in report
    assert "提供方时间=提供方未返回" in report
    assert "研究快照不等于盘中新鲜报价" in report


def test_a_snapshot_stale_cache_blocks_only_a_market(tmp_path: Path) -> None:
    stale_time = NOW - timedelta(hours=10)
    (tmp_path / "a_share.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": stale_time.isoformat(),
                "as_of": stale_time.isoformat(),
                "source": "stale_fixture",
                "is_full_a_universe": True,
                "records": _a_snapshot()["records"],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    def broken_a_loader() -> Any:
        raise TimeoutError("provider timeout")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=broken_a_loader,
        config_overrides={
            "a_cache_max_age_hours": 1.0,
            "min_net_rr": 0.1,
        },
    ).run()

    assert result["safe_to_push"] is True
    assert result["operational_status"] == "degraded"
    assert "a_share_full_market_snapshot_unavailable" in result[
        "operational_failures"
    ]
    assert result["diagnostics"]["a_full_market_strict"] is False
    assert result["candidates"]
    assert all(item["market"] == MARKET_HK for item in result["candidates"])
    assert all(item["action"] == "conditional_buy" for item in result["candidates"])
    assert result["push_block_reasons"] == []
    assert result["market_block_reasons"][MARKET_A]


def test_expired_hk_cache_blocks_only_hk_when_provider_fails(tmp_path: Path) -> None:
    stale_time = NOW - timedelta(hours=10)
    cache_path = tmp_path / "hk_connect.json"
    cache_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": stale_time.isoformat(),
                "as_of": stale_time.isoformat(),
                "source": "stale_fixture",
                "is_connect_universe": True,
                "records": _hk_snapshot(include_non_connect=False)["records"],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    def broken_hk_loader() -> Any:
        raise TimeoutError("provider timeout")

    service = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_hk_loader,
        config_overrides={"hk_cache_max_age_hours": 1.0},
    )
    result = service.run()

    assert result["safe_to_push"] is True
    assert result["operational_status"] == "degraded"
    assert result["diagnostics"]["hk_connect_strict"] is False
    assert result["diagnostics"][MARKET_HK]["input_count"] == 0
    assert result["push_block_reasons"] == []
    assert result["market_block_reasons"][MARKET_HK]
    assert all(item["market"] == MARKET_A for item in result["candidates"])
    assert all(item["action"] == "conditional_buy" for item in result["candidates"])


def test_fresh_hk_quotes_cannot_extend_expired_connect_membership(
    tmp_path: Path,
) -> None:
    cache_path = tmp_path / "hk_connect.json"
    cache_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "saved_at": (NOW - timedelta(minutes=30)).isoformat(),
                "as_of": (NOW - timedelta(minutes=30)).isoformat(),
                "membership_fetched_at": (NOW - timedelta(days=36)).isoformat(),
                "source": "fresh_quotes_with_expired_membership",
                "is_connect_universe": True,
                "membership_codes": ["HK00700", "HK00981"],
                "records": _hk_snapshot(include_non_connect=False)["records"],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    def broken_hk_loader() -> Any:
        raise TimeoutError("provider timeout")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        hk_loader=broken_hk_loader,
        config_overrides={
            "hk_cache_max_age_hours": 6.0,
            "hk_membership_cache_max_age_hours": 24.0 * 35.0,
        },
    ).run()

    assert result["operational_status"] == "degraded"
    assert result["diagnostics"]["hk_connect_strict"] is False
    assert "hk_connect_snapshot_unavailable" in result["operational_failures"]


def test_both_market_snapshots_unavailable_still_fail_closed(tmp_path: Path) -> None:
    def broken_loader() -> Any:
        raise TimeoutError("all providers unavailable")

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=broken_loader,
        hk_loader=broken_loader,
    ).run()

    assert result["operational_status"] == "failed"
    assert result["safe_to_push"] is False
    assert result["candidates"] == []
    assert set(result["operational_failures"]) == {
        "a_share_full_market_snapshot_unavailable",
        "hk_connect_snapshot_unavailable",
    }


def test_trade_plan_rr_boundary_is_inclusive() -> None:
    base = {
        "entry_low": 99.0,
        "entry_high": 101.0,
        "stop_loss": 95.0,
        "take_profit_1": 109.0,
        "take_profit_2": 114.0,
        "net_rr": 1.8,
    }

    accepted = validate_trade_plan(base, min_net_rr=1.8)
    rejected = validate_trade_plan({**base, "net_rr": 1.799}, min_net_rr=1.8)

    assert accepted.valid is True
    assert rejected.valid is False
    assert rejected.reasons == ("net_rr_below_minimum",)


def test_actionable_quality_cannot_be_configured_below_intraday_gate() -> None:
    with pytest.raises(ValueError, match="between 0.70 and 1"):
        MarketScanConfig(min_actionable_data_quality=0.69)


def test_model_conflict_or_hard_risk_downgrades_to_watch(tmp_path: Path) -> None:
    conflict = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=ReviewRecorder("watch"),
    ).run()

    assert conflict["candidates"]
    assert all(candidate["action"] == "watch" for candidate in conflict["candidates"])
    assert all(candidate["model_disagreement"] is True for candidate in conflict["candidates"])

    hard_risk = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=ReviewRecorder("pass", hard_risk=True),
    ).run()
    assert all(candidate["action"] == "watch" for candidate in hard_risk["candidates"])
    assert all(candidate["hard_risk_veto"] is True for candidate in hard_risk["candidates"])


def test_finalists_receive_available_research_evidence_before_both_reviews(
    tmp_path: Path,
) -> None:
    qwen = ReviewRecorder("pass")
    deepseek = ReviewRecorder("pass")
    requested: list[str] = []

    def research_loader(candidate: Mapping[str, Any]) -> Mapping[str, Any]:
        requested.append(str(candidate["code"]))
        return {
            "attempted": True,
            "status": "partial",
            "fetched_at": NOW.isoformat(),
            "fundamentals": {
                "status": "available",
                "data": {"financial_indicators": {"roe": 18.2}},
            },
            "announcements_and_news": {
                "status": "partial",
                "evidence_type": "news_search_not_verified_exchange_announcements",
                "items": [{"title": "候选公司公开事件", "source": "fixture"}],
            },
            "errors": [],
        }

    result = _service(
        tmp_path,
        qwen=qwen,
        deepseek=deepseek,
        research_loader=research_loader,
    ).run()

    assert requested == [item["code"] for item in result["candidates"]]
    assert len(qwen.calls) == len(deepseek.calls) == 1
    assert all(
        candidate["research_evidence_attempted"] is True
        and candidate["facts"]["fundamentals"]
        and candidate["facts"]["announcements_and_news"]["items"]
        for candidate in qwen.calls[0]
    )
    funnel = result["diagnostics"]["buy_funnel"]
    assert funnel["research_requested_count"] == len(result["candidates"])
    assert funnel["research_attempted_count"] == len(result["candidates"])
    assert funnel["research_available_count"] == len(result["candidates"])


def test_unavailable_research_is_data_gap_not_incomplete_model_review(
    tmp_path: Path,
) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=ReviewRecorder("pass"),
        research_loader=lambda _candidate: {
            "attempted": True,
            "status": "unavailable",
            "fundamentals": {"status": "unavailable", "data": {}},
            "announcements_and_news": {"status": "unavailable", "items": []},
            "errors": ["research_provider_unavailable"],
        },
    ).run()

    assert result["review_errors"] == {}
    assert all(candidate["review_complete"] is True for candidate in result["candidates"])
    assert not any(
        candidate["action_reason"] == "dual_model_review_incomplete"
        for candidate in result["candidates"]
    )
    funnel = result["diagnostics"]["buy_funnel"]
    assert funnel["research_attempted_count"] == len(result["candidates"])
    assert funnel["research_available_count"] == 0


def test_rejected_announcement_diagnostics_stay_in_artifact_not_model_inputs(tmp_path: Path) -> None:
    import json
    marker = "REJECTED_OTHER_ISSUER_TEXT_MUST_NOT_REACH_MODELS"
    qwen, deepseek = ReviewRecorder("watch"), ReviewRecorder("watch")
    def research_loader(candidate):
        return {"attempted": True, "status": "partial", "fundamentals": {},
                "announcements": {"status": "partial", "content_reviewed": False,
                    "rejected_rows": [{"title": marker, "reason": "identity_mismatch"}],
                    "items": [{"title": "已通过校验的正式公告索引", "body_excerpt_available": False,
                               "body_status": "announcement_document_identity_mismatch",
                               "body_diagnostics": {"header_excerpt": marker}}]},
                "diagnostics": [{"evidence_diagnostics": {"header_excerpt": marker},
                                 "execution": {"phases": [{"phase": "official_pdf_text_started", "elapsed_seconds": 0.1}]}}],
                "errors": ["announcement_body:announcement_document_identity_mismatch"]}
    result = _service(tmp_path, qwen=qwen, deepseek=deepseek, research_loader=research_loader).run()
    for reviewer in (qwen, deepseek):
        assert reviewer.calls
        assert marker not in json.dumps(reviewer.calls, ensure_ascii=False)
        assert "official_pdf_text_started" not in json.dumps(reviewer.calls, ensure_ascii=False)
        assert all(candidate["facts"]["official_announcements"]["items"][0]["body_status"]
                   == "announcement_document_identity_mismatch" for candidate in reviewer.calls[0])
    for candidate in result["candidates"]:
        retained = candidate["research_evidence"]["announcements"]
        assert retained["rejected_rows"][0]["title"] == marker
        assert retained["items"][0]["body_diagnostics"]["header_excerpt"] == marker
        assert candidate["research_evidence"]["diagnostics"][0]["execution"]["phases"][0]["phase"] == "official_pdf_text_started"


def test_null_research_wrapper_is_not_counted_as_available(tmp_path: Path) -> None:
    result = _service(tmp_path, qwen=ReviewRecorder("watch"), deepseek=ReviewRecorder("watch"), research_loader=lambda _candidate: {
        "attempted": True, "status": "partial",
        "fundamentals": {"status": "partial", "data": {
            "valuation": {"status": "partial", "data": {"pe": None, "pb": None}},
        }}, "errors": ["fundamental_timeout"],
    }).run()
    funnel = result["diagnostics"]["buy_funnel"]
    assert funnel["research_available_count"] == 0
    assert funnel["research_complete_count"] == 0
    assert funnel["research_unavailable_count"] == len(result["candidates"])
    assert "research_evidence_provider_degraded" in result["operational_warnings"]
    assert result["review_complete"] is True


def test_research_warning_and_recovery_notify_once_and_retry_delivery(tmp_path: Path) -> None:
    import scripts.market_scan as scan_script
    result = _service(tmp_path, qwen=ReviewRecorder("watch"), deepseek=ReviewRecorder("watch"), research_loader=lambda _candidate: {
        "status": "unavailable", "errors": ["fundamental_timeout"],
    }).run()
    delivered = []
    kwargs = {"report_path": tmp_path / "report.md", "result_path": tmp_path / "report.json",
              "state_dir": tmp_path / "health", "notify": True,
              "notifier": lambda title, content: delivered.append(title) or True}
    assert scan_script.persist_result_and_notify(result, **kwargs)["notification_sent"]
    assert not scan_script.persist_result_and_notify(result, **kwargs)["notification_attempted"]
    recovered = copy.deepcopy(result)
    recovered["operational_warnings"] = []
    fail_kwargs = {**kwargs, "notifier": lambda *args: False}
    failed = scan_script.persist_result_and_notify(recovered, **fail_kwargs)
    assert failed["notification_kind"] == "research_recovery" and failed["outbox_pending"]
    outcome = scan_script.persist_result_and_notify(recovered, **kwargs)
    assert outcome["notification_kind"] == "research_recovery" and outcome["notification_sent"]
    assert delivered[-1] == "全市场研究取数来源已恢复"
    assert not scan_script.persist_result_and_notify(recovered, **kwargs)["notification_attempted"]


def test_one_pass_one_noncritical_watch_enters_only_standard_manual_review(
    tmp_path: Path,
) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass", confidence=0.95),
        deepseek=ReviewRecorder(
            "watch",
            confidence=0.95,
            watch_reason_code="non_critical_data_gap",
        ),
        research_loader=lambda _candidate: {
            "attempted": True,
            "status": "partial",
            "fundamentals": {"status": "partial", "data": {}},
            "announcements_and_news": {"status": "unavailable", "items": []},
            "errors": [],
        },
    ).run()

    assert result["candidates"]
    for candidate in result["candidates"]:
        assert candidate["action"] == "conditional_buy"
        assert candidate["model_disagreement"] is True
        assert candidate["conditional_review"] is True
        assert candidate["consensus_mode"] == (
            "conditional_one_pass_one_noncritical_watch"
        )
        assert candidate["opportunity_tier"] == "standard"
        assert candidate["initial_position_fraction"] == pytest.approx(0.025)
        assert candidate["add_position_fraction"] == pytest.approx(0.025)
        assert candidate["cash_floor_ratio"] == pytest.approx(0.15)
        assert candidate["max_single_position_ratio"] == pytest.approx(0.15)
    funnel = result["diagnostics"]["buy_funnel"]
    assert funnel["conditional_consensus_count"] == len(result["candidates"])
    assert funnel["eligible_consensus_count"] == len(result["candidates"])


@pytest.mark.parametrize(
    "deepseek",
    [
        ReviewRecorder("watch", watch_reason_code="trend_or_entry_uncertain"),
        ReviewRecorder("watc", watch_reason_code="non_critical_data_gap"),
        ReviewRecorder("reject", watch_reason_code="hard_risk"),
        ReviewRecorder("watch", hard_risk=True, watch_reason_code="hard_risk"),
    ],
)
def test_conditional_consensus_never_bypasses_other_watch_reject_or_hard_risk(
    tmp_path: Path,
    deepseek: ReviewRecorder,
) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=deepseek,
        research_loader=lambda _candidate: {
            "attempted": True,
            "status": "partial",
        },
    ).run()

    assert all(candidate["action"] == "watch" for candidate in result["candidates"])
    assert all(
        candidate["eligible_for_intraday_review"] is False
        for candidate in result["candidates"]
    )


def test_v4_prompt_and_report_separate_facts_inferences_views_and_mark_l2_unavailable(
    tmp_path: Path,
) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass"),
        deepseek=ReviewRecorder("pass"),
    ).run()
    candidate = result["candidates"][0]
    report = render_market_scan_markdown(result)

    assert all(token in MARKET_SCAN_REVIEW_SYSTEM_PROMPT for token in ("facts", "inferences", "view"))
    assert "Level-2" in MARKET_SCAN_REVIEW_SYSTEM_PROMPT
    assert candidate["data_availability"]["order_book_l1"] == "unavailable"
    assert candidate["data_availability"]["level2"] == "unavailable"
    assert candidate["scenario_probabilities"] is None
    assert candidate["t_trade"]["eligible"] is False
    assert candidate["scope"] == "simulation"
    assert candidate["policy_market"] in {"cn", "hk"}
    assert candidate["confidence"] <= candidate["data_quality"]
    assert candidate["simulation_advice"] == "进入买入区后建议首笔建仓2.5%"
    assert candidate["simulated_portfolio_weight"] == pytest.approx(0.025)
    assert candidate["opportunity_tier"] == "standard"
    assert candidate["cash_floor_ratio"] == pytest.approx(0.15)
    assert candidate["max_single_position_ratio"] == pytest.approx(0.15)
    assert candidate["initial_position_fraction"] == pytest.approx(0.025)
    assert candidate["add_position_fraction"] == pytest.approx(0.025)
    assert candidate["eligible_for_intraday_review"] is True
    assert "## 买入候选漏斗" in report
    assert "### 已核验事实" in report
    assert "### 规则推断（不是事实）" in report
    assert "### 审慎观点" in report
    assert "Level-2=unavailable" in report


def test_high_conviction_scan_emits_exceptional_dynamic_sizing(tmp_path: Path) -> None:
    result = _service(
        tmp_path,
        qwen=ReviewRecorder("pass", confidence=0.92),
        deepseek=ReviewRecorder("pass", confidence=0.94),
    ).run()

    candidate = result["candidates"][0]
    assert candidate["rank"] <= 3
    assert candidate["plan"]["net_rr"] >= 2.0
    assert candidate["opportunity_tier"] == "exceptional"
    assert candidate["cash_floor_ratio"] == pytest.approx(0.0)
    assert candidate["max_single_position_ratio"] == pytest.approx(0.50)
    assert candidate["simulated_portfolio_weight"] == pytest.approx(0.10)
    assert candidate["initial_position_fraction"] == pytest.approx(0.10)
    assert candidate["add_position_fraction"] == pytest.approx(0.05)
    assert candidate["opportunity_tier_evidence"] == {
        "rank": candidate["rank"],
        "data_quality": candidate["data_quality"],
        "net_rr": candidate["plan"]["net_rr"],
        "qwen_confidence": 0.92,
        "deepseek_confidence": 0.94,
    }


@pytest.mark.parametrize(
    (
        "rank",
        "data_quality",
        "net_rr",
        "qwen_confidence",
        "deepseek_confidence",
        "expected_tier",
        "expected_cash_floor",
        "expected_position_limit",
        "expected_initial_fraction",
        "expected_add_fraction",
    ),
    [
        (6, 0.80, 3.5, 0.95, 0.95, "standard", 0.15, 0.15, 0.025, 0.025),
        (4, 0.80, 2.0, 0.85, 0.88, "strong", 0.05, 0.35, 0.05, 0.05),
        (3, 0.80, 2.0, 0.90, 0.93, "exceptional", 0.0, 0.50, 0.10, 0.05),
    ],
)
def test_opportunity_tier_controls_soft_cash_floor_and_dynamic_concentration(
    rank: int,
    data_quality: float,
    net_rr: float,
    qwen_confidence: float,
    deepseek_confidence: float,
    expected_tier: str,
    expected_cash_floor: float,
    expected_position_limit: float,
    expected_initial_fraction: float,
    expected_add_fraction: float,
) -> None:
    policy = classify_opportunity(
        rank=rank,
        data_quality=data_quality,
        net_rr=net_rr,
        qwen_confidence=qwen_confidence,
        deepseek_confidence=deepseek_confidence,
    )

    assert policy.tier == expected_tier
    assert policy.cash_floor_ratio == pytest.approx(expected_cash_floor)
    assert policy.max_single_position_ratio == pytest.approx(
        expected_position_limit
    )
    assert policy.initial_position_fraction == pytest.approx(
        expected_initial_fraction
    )
    assert policy.add_position_fraction == pytest.approx(expected_add_fraction)


def test_membership_maintenance_warning_is_pushed_once_per_threshold(
    tmp_path: Path,
) -> None:
    calls: list[tuple[str, str]] = []
    result = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: NOW.isoformat()},
        "safe_to_push": True,
        "push_block_reasons": [],
        "operational_status": "healthy",
        "operational_failures": [],
        "operational_warnings": [
            "hk_connect_membership_cache_expires_within_72h"
        ],
        "market_operational_status": {MARKET_A: "healthy", MARKET_HK: "healthy"},
        "diagnostics": {},
        "candidates": [],
    }

    def notifier(title: str, content: str) -> bool:
        calls.append((title, content))
        return True

    first = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=notifier,
    )
    duplicate = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=notifier,
    )
    escalated = persist_result_and_notify(
        {
            **result,
            "operational_warnings": [
                "hk_connect_membership_cache_expires_within_24h"
            ],
        },
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=notifier,
    )

    assert first["notification_kind"] == "warning"
    assert first["notification_sent"] is True
    assert duplicate["notification_kind"] == ""
    assert duplicate["notification_attempted"] is False
    assert escalated["notification_kind"] == "warning"
    assert len(calls) == 2
    assert all(title == "全市场买入链路维护预警" for title, _ in calls)


def test_candidate_change_and_warning_share_one_notification(
    tmp_path: Path,
) -> None:
    calls: list[tuple[str, str]] = []
    result = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: NOW.isoformat()},
        "safe_to_push": True,
        "push_block_reasons": [],
        "operational_status": "healthy",
        "operational_failures": [],
        "operational_warnings": [
            "hk_connect_membership_cache_expires_within_72h"
        ],
        "market_operational_status": {MARKET_A: "healthy", MARKET_HK: "healthy"},
        "diagnostics": {},
        "candidates": [
            {
                "rank": 1,
                "code": "600001",
                "name": "甲公司",
                "action": "conditional_buy",
                "plan": {
                    "entry_low": 99,
                    "entry_high": 100,
                    "stop_loss": 95,
                    "take_profit_1": 110,
                    "take_profit_2": 115,
                    "net_rr": 2.0,
                },
                "qwen_review": {"verdict": "pass"},
                "deepseek_review": {"verdict": "pass"},
            }
        ],
    }

    def notifier(title: str, content: str) -> bool:
        calls.append((title, content))
        return True

    first = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=notifier,
    )
    duplicate = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=notifier,
    )

    health = json.loads(
        (tmp_path / "state" / "operational_health.json").read_text(
            encoding="utf-8"
        )
    )
    assert first["notification_kind"] == "candidate_change"
    assert duplicate["notification_kind"] == ""
    assert len(calls) == 1
    assert calls[0][0] == "A股+港股通全市场候选变化"
    assert "hk_connect_membership_cache_expires_within_72h" in calls[0][1]
    assert health["last_alerted_warning_fingerprint"]


def test_push_failure_does_not_lose_report_or_independent_history(tmp_path: Path) -> None:
    result = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: NOW.isoformat()},
        "safe_to_push": True,
        "push_block_reasons": [],
        "candidates": [
            {
                "rank": 1,
                "code": "600001",
                "name": "甲公司",
                "action": "conditional_buy",
                "plan": {
                    "entry_low": 99,
                    "entry_high": 100,
                    "stop_loss": 95,
                    "take_profit_1": 110,
                    "take_profit_2": 115,
                    "net_rr": 2.0,
                },
                "qwen_review": {"verdict": "pass"},
                "deepseek_review": {"verdict": "pass"},
            }
        ],
        "disclaimer": "simulation only",
    }

    def broken_notifier(_title: str, _content: str) -> None:
        raise RuntimeError("PushPlus unavailable")

    outcome = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=broken_notifier,
    )

    assert outcome["persisted"] is True
    assert outcome["notification_attempted"] is True
    assert outcome["notification_sent"] is False
    assert "PushPlus unavailable" in outcome["notification_error"]
    assert outcome["outbox_pending"] is True
    assert (tmp_path / "reports" / "scan.md").is_file()
    assert (tmp_path / "reports" / "scan.json").is_file()
    assert (tmp_path / "state" / "latest.json").is_file()
    history_lines = (tmp_path / "state" / "history.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(history_lines) == 1
    assert json.loads(history_lines[0])["candidates"][0]["code"] == "600001"
    assert not (tmp_path / "state" / "last_notified.json").exists()
    assert (tmp_path / "state" / "notification_outbox.json").is_file()

    retry_calls: list[str] = []

    def successful_notifier(title: str, _content: str) -> bool:
        retry_calls.append(title)
        return True

    retried = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=successful_notifier,
    )
    assert retried["obvious_change"] is True
    assert retried["notification_sent"] is True
    assert retry_calls
    assert (tmp_path / "state" / "last_notified.json").is_file()
    assert not (tmp_path / "state" / "notification_outbox.json").exists()

    def should_not_run(_title: str, _content: str) -> bool:
        raise AssertionError("unchanged result should not be sent after confirmed success")

    unchanged = persist_result_and_notify(
        result,
        report_path=tmp_path / "reports" / "scan.md",
        result_path=tmp_path / "reports" / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=should_not_run,
    )
    assert unchanged["obvious_change"] is False
    assert unchanged["notification_attempted"] is False


def test_false_notification_result_stays_pending_and_retries_next_run(tmp_path: Path) -> None:
    result = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: NOW.isoformat()},
        "safe_to_push": True,
        "push_block_reasons": [],
        "candidates": [
            {"code": "600001", "action": "conditional_buy", "plan": {}}
        ],
        "disclaimer": "simulation only",
    }
    false_calls: list[int] = []

    def false_notifier(_title: str, _content: str) -> bool:
        false_calls.append(1)
        return False

    first = persist_result_and_notify(
        result,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=false_notifier,
    )
    assert first["notification_sent"] is False
    assert first["outbox_pending"] is True
    assert len(false_calls) == 1
    assert not (tmp_path / "state" / "last_notified.json").exists()

    second = persist_result_and_notify(
        result,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda _title, _content: True,
    )
    assert second["obvious_change"] is True
    assert second["notification_sent"] is True


def test_watch_only_candidate_churn_is_persisted_without_pushplus(tmp_path: Path) -> None:
    first = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: NOW.isoformat()},
        "safe_to_push": True,
        "operational_status": "healthy",
        "operational_failures": [],
        "candidates": [{"code": "600001", "action": "watch", "plan": {}}],
        "disclaimer": "simulation only",
    }
    calls: list[str] = []
    first_outcome = persist_result_and_notify(
        first,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, _content: calls.append(title) or True,
    )
    assert first_outcome["obvious_change"] is False
    assert first_outcome["notification_attempted"] is False

    second = {
        **first,
        "generated_at": (NOW + timedelta(minutes=30)).isoformat(),
        "candidates": [{"code": "600002", "action": "watch", "plan": {}}],
    }
    second_outcome = persist_result_and_notify(
        second,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, _content: calls.append(title) or True,
    )
    assert second_outcome["obvious_change"] is False
    assert second_outcome["notification_attempted"] is False
    assert calls == []
    assert len(
        (tmp_path / "state" / "history.jsonl").read_text(encoding="utf-8").splitlines()
    ) == 2


def test_actionable_candidate_removal_is_still_a_material_change(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    actionable = {
        "generated_at": NOW.isoformat(),
        "safe_to_push": True,
        "operational_status": "healthy",
        "operational_failures": [],
        "candidates": [
            {"code": "600001", "action": "conditional_buy", "plan": {}}
        ],
        "disclaimer": "simulation only",
    }
    persist_result_and_notify(
        actionable,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=state_dir,
        notify=True,
        notifier=lambda _title, _content: True,
    )
    removed = persist_result_and_notify(
        {
            **actionable,
            "generated_at": (NOW + timedelta(minutes=30)).isoformat(),
            "candidates": [{"code": "600002", "action": "watch", "plan": {}}],
        },
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=state_dir,
        notify=True,
        notifier=lambda _title, _content: True,
    )
    assert removed["notification_kind"] == "candidate_change"
    assert removed["notification_sent"] is True


def test_operational_failure_alert_is_deduped_and_recovery_is_sent_once(
    tmp_path: Path,
) -> None:
    failure = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: "", MARKET_HK: ""},
        "safe_to_push": False,
        "push_block_reasons": ["全市场快照不可用"],
        "operational_status": "failed",
        "operational_failures": ["a_share_full_market_snapshot_unavailable"],
        "diagnostics": {"buy_funnel": {"snapshot_input_count": 0}},
        "candidates": [],
        "disclaimer": "simulation only",
    }
    calls: list[tuple[str, str]] = []

    first = persist_result_and_notify(
        failure,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, content: calls.append((title, content)) or True,
    )
    assert first["notification_kind"] == "failure"
    assert first["notification_sent"] is True
    assert calls[0][0] == "全市场买入链路故障"
    assert "硬止损风险提醒继续有效" in calls[0][1]

    changed_failure = {
        **failure,
        "safe_to_push": True,
        "candidates": [{"code": "600001", "action": "conditional_buy", "plan": {}}],
    }
    second = persist_result_and_notify(
        changed_failure,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda _title, _content: (_ for _ in ()).throw(
            AssertionError("unhealthy candidate changes must not bypass health deduplication")
        ),
    )
    assert second["notification_attempted"] is False

    recovery = {
        **failure,
        "generated_at": (NOW + timedelta(hours=1)).isoformat(),
        "safe_to_push": True,
        "push_block_reasons": [],
        "operational_status": "healthy",
        "operational_failures": [],
        "candidates": [{"code": "600001", "action": "watch", "plan": {}}],
    }
    recovered = persist_result_and_notify(
        recovery,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, content: calls.append((title, content)) or True,
    )
    assert recovered["notification_kind"] == "recovery"
    assert calls[-1][0] == "全市场买入链路已恢复"

    stable = persist_result_and_notify(
        recovery,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda _title, _content: (_ for _ in ()).throw(
            AssertionError("same recovery must be deduplicated")
        ),
    )
    assert stable["notification_attempted"] is False


def test_closed_failed_market_does_not_emit_false_recovery(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    failure = {
        "generated_at": NOW.isoformat(),
        "safe_to_push": True,
        "operational_status": "degraded",
        "operational_failures": ["hk_connect_snapshot_unavailable"],
        "market_operational_status": {MARKET_A: "healthy", MARKET_HK: "blocked"},
        "candidates": [],
        "disclaimer": "simulation only",
    }
    persist_result_and_notify(
        failure,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=state_dir,
        notify=True,
        notifier=lambda _title, _content: True,
    )

    calls: list[str] = []
    hk_closed = persist_result_and_notify(
        {
            **failure,
            "generated_at": (NOW + timedelta(days=1)).isoformat(),
            "operational_status": "healthy",
            "operational_failures": [],
            "market_operational_status": {MARKET_A: "healthy", MARKET_HK: "closed"},
        },
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=state_dir,
        notify=True,
        notifier=lambda title, _content: calls.append(title) or True,
    )
    assert hk_closed["notification_kind"] == ""
    assert hk_closed["notification_attempted"] is False
    health = json.loads(
        (state_dir / "operational_health.json").read_text(encoding="utf-8")
    )
    assert health["current_status"] == "pending_recovery"
    assert health["failure_alert_active"] is True

    hk_reopened = persist_result_and_notify(
        {
            **failure,
            "generated_at": (NOW + timedelta(days=2)).isoformat(),
            "operational_status": "healthy",
            "operational_failures": [],
            "market_operational_status": {MARKET_A: "healthy", MARKET_HK: "healthy"},
        },
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=state_dir,
        notify=True,
        notifier=lambda title, _content: calls.append(title) or True,
    )
    assert hk_reopened["notification_kind"] == "recovery"
    assert calls == ["全市场买入链路已恢复"]


def test_partial_market_degradation_dedupes_health_but_allows_healthy_market_change(
    tmp_path: Path,
) -> None:
    degraded = {
        "generated_at": NOW.isoformat(),
        "as_of": {MARKET_A: NOW.isoformat(), MARKET_HK: ""},
        "safe_to_push": True,
        "push_block_reasons": [],
        "market_block_reasons": {MARKET_A: [], MARKET_HK: ["blocked"]},
        "operational_status": "degraded",
        "operational_failures": ["hk_connect_snapshot_unavailable"],
        "diagnostics": {"buy_funnel": {"snapshot_input_count": 1}},
        "candidates": [{"code": "600001", "action": "watch", "plan": {}}],
        "disclaimer": "simulation only",
    }
    calls: list[tuple[str, str]] = []

    first = persist_result_and_notify(
        degraded,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, content: calls.append((title, content)) or True,
    )
    assert first["notification_kind"] == "failure"
    assert calls[-1][0] == "全市场买入链路部分降级"

    changed = {
        **degraded,
        "generated_at": (NOW + timedelta(minutes=30)).isoformat(),
        "candidates": [
            {"code": "600001", "action": "conditional_buy", "plan": {}}
        ],
    }
    second = persist_result_and_notify(
        changed,
        report_path=tmp_path / "scan.md",
        result_path=tmp_path / "scan.json",
        state_dir=tmp_path / "state",
        notify=True,
        notifier=lambda title, content: calls.append((title, content)) or True,
    )
    assert second["notification_kind"] == "candidate_change"
    assert len(calls) == 2


def test_market_scan_workflow_is_independent_simulation_with_fixed_state_artifact() -> None:
    path = ROOT_DIR / ".github" / "workflows" / "02-market-scan.yml"
    text = path.read_text(encoding="utf-8")
    workflow = yaml.load(text, Loader=yaml.BaseLoader)
    job = workflow["jobs"]["scan"]
    steps = job["steps"]

    assert workflow["on"]["schedule"]
    assert any(
        item.get("cron") == "5 11 * * 1-5"
        for item in workflow["on"]["schedule"]
    )
    assert job["env"]["MARKET_SCAN_MODE"] == "simulation_only"
    assert "LLM_DASHSCOPE_API_KEY" in job["env"]
    assert "LLM_DEEPSEEK_API_KEY" in job["env"]
    assert any(step.get("uses") == "actions/cache/restore@v4" for step in steps)
    assert any(step.get("uses") == "actions/cache/save@v4" for step in steps)
    state_upload = next(
        step
        for step in steps
        if step.get("name") == "上传固定名状态供其他模拟工作流恢复"
    )
    assert state_upload["with"]["name"] == "market-scan-state"
    assert state_upload["with"]["path"] == "market-scan-state.tar.gz"
    assert "tar -czf market-scan-state.tar.gz data/market_scan/" in text
    assert "actions/artifacts?name=market-scan-state" in text
    assert "unsafe market-scan entry" in text
    assert "scripts/market_scan.py" in text
    assert "MARKET_SCAN_TOTAL_TIMEOUT_SECONDS" in job["env"]
    assert "--history-symbol-timeout-seconds" in text
    assert "data/market_scan/runtime.json" in text
    assert "严格确认买入链路健康" in text
    assert "SCAN_EXIT_CODE" in text
    assert "00-daily-analysis.yml" not in text
    assert "01-adaptive-market-monitor.yml" not in text
    assert "broker" not in text.lower()


def test_structured_reviewers_disable_thinking_and_avoid_json_truncation(
    monkeypatch: Any,
) -> None:
    # This test inspects request policy in the parent; real worker deadlines
    # and SDK hangs are exercised separately in test_market_scan_review_deadline.
    monkeypatch.setattr(market_scan, "run_isolated", lambda callback, *_a, **_k: callback())
    calls: list[Dict[str, Any]] = []

    def fake_completion(**kwargs: Any) -> Any:
        calls.append(kwargs)
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    finish_reason="stop",
                    message=SimpleNamespace(
                        content=(
                            '{"reviews":[{"code":"600001","verdict":"watch",'
                            '"confidence":0,"hard_risk":false,"thesis":"",'
                            '"risks":[],"invalidators":[],"facts":[],'
                            '"inferences":[],"view":""}]}'
                        )
                    ),
                )
            ]
        )

    monkeypatch.setitem(
        sys.modules,
        "litellm",
        SimpleNamespace(completion=fake_completion),
    )
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "qwen3.6-flash")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "test-qwen-key")
    monkeypatch.setenv(
        "LLM_DASHSCOPE_BASE_URL",
        "https://dashscope.example/compatible-mode/v1",
    )
    monkeypatch.setenv("MARKET_SCAN_DEEPSEEK_MODEL", "deepseek-v4-flash")
    monkeypatch.setenv("LLM_DEEPSEEK_API_KEY", "test-deepseek-key")
    monkeypatch.setenv("LLM_DEEPSEEK_BASE_URL", "https://deepseek.example")

    qwen = build_litellm_reviewer("qwen")
    deepseek = build_litellm_reviewer("deepseek")
    assert qwen is not None
    assert deepseek is not None
    assert len(qwen([{"code": "600001"}])["reviews"]) == 1
    assert len(deepseek([{"code": "600001"}])["reviews"]) == 1

    qwen_kwargs, deepseek_kwargs = calls
    assert qwen_kwargs["extra_body"] == {"enable_thinking": False}
    assert "max_tokens" not in qwen_kwargs
    assert deepseek_kwargs["extra_body"] == {"thinking": {"type": "disabled"}}
    assert deepseek_kwargs["max_tokens"] == 12_000
    assert qwen_kwargs["response_format"] == {"type": "json_object"}
    assert deepseek_kwargs["response_format"] == {"type": "json_object"}
    assert qwen_kwargs["num_retries"] == deepseek_kwargs["num_retries"] == 0


@pytest.mark.parametrize(
    ("finish_reason", "content", "reason_code"),
    [
        (None, '{"reviews":[]}', "response_finish_reason"),
        ("length", '{"reviews":[]}', "response_finish_reason"),
        ("stop", "", "response_empty_content"),
        ("stop", "not-json", "response_json_missing"),
    ],
)
def test_structured_reviewer_fails_closed_on_incomplete_or_invalid_response(
    monkeypatch: Any,
    finish_reason: Any,
    content: str,
    reason_code: str,
) -> None:
    def fake_completion(**_kwargs: Any) -> Any:
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    finish_reason=finish_reason,
                    message=SimpleNamespace(content=content),
                )
            ]
        )

    monkeypatch.setitem(
        sys.modules,
        "litellm",
        SimpleNamespace(completion=fake_completion),
    )
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "qwen3.6-flash")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "test-qwen-key")
    monkeypatch.delenv("LLM_DASHSCOPE_MODELS", raising=False)
    reviewer = build_litellm_reviewer("qwen")
    assert reviewer is not None

    with pytest.raises(ValueError, match=reason_code):
        reviewer([{"code": "600001"}])
    assert reviewer.diagnostics["request_count"] == 2
    assert reviewer.diagnostics["error_code"] == reason_code


def test_reviewer_smoke_is_isolated_from_scan_state_and_notifications(
    monkeypatch: Any,
) -> None:
    def fake_builder(label: str) -> Any:
        def review(payload: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
            assert payload[0]["smoke_test"] is True
            return {
                "reviews": [
                    {
                        "code": "600000",
                        "verdict": "watch",
                        "confidence": 0.0,
                        "hard_risk": False,
                        "facts": [],
                        "inferences": [],
                        "risks": ["验收占位样本无行情"],
                        "invalidators": [],
                        "thesis": f"{label} smoke",
                        "view": "仅验证格式",
                    }
                ]
            }

        return review

    monkeypatch.setattr(
        market_scan_reviewer_smoke,
        "build_litellm_reviewer",
        fake_builder,
    )
    result = market_scan_reviewer_smoke.run_smoke()

    assert result["success"] is True
    assert result["fetched_market_data"] is False
    assert result["state_mutated"] is False
    assert result["notification_sent"] is False
    assert result["auto_order_enabled"] is False
    assert set(result["checks"]) == {"qwen", "deepseek"}


def _install_review_completion(monkeypatch: Any, completion: Any) -> None:
    # Retry-policy unit tests deliberately keep their scripted SDK counters in
    # this process. Dedicated tests run the actual kill/reap boundary.
    monkeypatch.setattr(market_scan, "run_isolated", lambda callback, *_a, **_k: callback())
    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=completion))
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "test-qwen")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "offline-qwen-secret")
    monkeypatch.setenv("MARKET_SCAN_DEEPSEEK_MODEL", "test-deepseek")
    monkeypatch.setenv("LLM_DEEPSEEK_API_KEY", "offline-deepseek-secret")
    monkeypatch.delenv("LLM_DASHSCOPE_MODELS", raising=False)
    monkeypatch.delenv("LLM_DEEPSEEK_MODELS", raising=False)
    monkeypatch.setattr(market_scan.time, "sleep", lambda _seconds: None)


def _review_response(batch: Any, *, verdict: str = "pass") -> Any:
    return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({
        "reviews": [{
            "code": item["code"], "verdict": verdict, "confidence": 0.9,
            "hard_risk": verdict == "reject", "watch_reason_code": "passed",
            "numeric_facts": item.get("numeric_fact_contract", {}).get("values", {}),
        } for item in batch],
    })}}]}


@pytest.mark.parametrize("transient_status", [None, 429, 503])
def test_reviewer_small_batches_recover_same_model_and_keep_both_votes(
    monkeypatch: Any, transient_status: Any,
) -> None:
    calls = []
    candidates = [{"code": str(600001 + i), "evidence": {"source": "fixture"}} for i in range(12)]

    def completion(**kwargs):
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        calls.append((kwargs, batch))
        if len(calls) == 1:
            exc = TimeoutError("temporary outage") if transient_status is None else RuntimeError("busy")
            exc.status_code = transient_status
            raise exc
        return _review_response(batch, verdict="reject" if batch[0]["code"] == "600001" else "pass")

    _install_review_completion(monkeypatch, completion)
    qwen, deepseek = build_litellm_reviewer("qwen"), build_litellm_reviewer("deepseek")
    qwen_result, deepseek_result = qwen(candidates), deepseek(candidates)
    assert len(calls) == 7  # Three batches per model, plus one Qwen retry.
    assert [len(batch) for _, batch in calls] == [4] * 7
    assert all(kwargs["num_retries"] == 0 for kwargs, _ in calls)
    assert all(0 < kwargs["timeout"] <= 120 for kwargs, _ in calls)
    assert [kwargs["model"] for kwargs, _ in calls[:4]] == ["openai/test-qwen"] * 4
    assert [kwargs["model"] for kwargs, _ in calls[4:]] == ["deepseek/test-deepseek"] * 3
    for result in (qwen_result, deepseek_result):
        assert [item["code"] for item in result["reviews"]] == [item["code"] for item in candidates]
        assert result["reviews"][0]["verdict"] == "reject"
        assert result["reviews"][0]["hard_risk"] is True
    assert calls[0][1] == calls[1][1]
    assert [{k: v for k, v in item.items() if k != "numeric_fact_contract"} for item in calls[0][1]] == candidates[:4]
    assert qwen.diagnostics["request_count"] == 4
    assert qwen.diagnostics["completed_candidate_count"] == 12
    assert "offline-qwen-secret" not in json.dumps(qwen.diagnostics)


def test_reviewer_timeout_exhaustion_keeps_scan_failed_with_independent_sibling(
    monkeypatch: Any, tmp_path: Path,
) -> None:
    calls = []

    def completion(**kwargs):
        calls.append(kwargs["model"])
        if kwargs["model"] == "openai/test-qwen":
            raise TimeoutError("provider unavailable")
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        return _review_response(batch)

    _install_review_completion(monkeypatch, completion)
    result = _service(
        tmp_path, qwen=build_litellm_reviewer("qwen"),
        deepseek=build_litellm_reviewer("deepseek"),
        research_loader=lambda _candidate: {
            "status": "complete", "fundamentals": {"data": {"roe": 18.2}},
            "announcements_and_news": {"items": [{"title": "fixture news"}]},
            "announcements": {"items": [{"title": "fixture official report"}]},
            "errors": [],
        },
    ).run()
    assert calls.count("openai/test-qwen") == 2
    assert "deepseek/test-deepseek" in calls
    assert result["safe_to_push"] is False
    assert result["operational_status"] == "failed"
    assert result["review_errors"]["qwen"] == "qwen_review_failed:provider_timeout"
    assert not any(c["eligible_for_intraday_review"] for c in result["candidates"])
    assert not any(c["conditional_review"] for c in result["candidates"])
    assert result["diagnostics"]["reviewer_requests"]["qwen"]["request_count"] == 2
    assert result["diagnostics"]["buy_funnel"]["research_complete_count"] == len(result["candidates"])
    assert "research_evidence_provider_degraded" not in result["operational_warnings"]


def test_reviewer_does_not_return_partial_batches_or_retry_reject(monkeypatch: Any) -> None:
    calls = []

    def completion(**kwargs):
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        calls.append([item["code"] for item in batch])
        if len(calls) > 1:
            raise TimeoutError("second batch unavailable")
        return _review_response(batch, verdict="reject")

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")
    with pytest.raises(RuntimeError, match="provider_timeout"):
        reviewer([{"code": str(600001 + i)} for i in range(8)])
    assert len(calls) == 3
    assert calls[0] != calls[1] == calls[2]
    assert reviewer.diagnostics["status"] == "failed"
    assert reviewer.diagnostics["completed_candidate_count"] == 4


@pytest.mark.parametrize("status", [400, 401, 403])
def test_reviewer_fatal_api_errors_are_not_retried(monkeypatch: Any, status: int) -> None:
    def completion(**_kwargs):
        exc = RuntimeError("configuration or authorization failure")
        exc.status_code = status
        raise exc

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")
    with pytest.raises(RuntimeError):
        reviewer([{"code": "600001"}])
    assert reviewer.diagnostics["request_count"] == 1


@pytest.mark.parametrize("codes", [["600001"], ["600001", "600001"], ["600001", "600999"]])
def test_reviewer_missing_duplicate_or_foreign_codes_fail_closed(monkeypatch: Any, codes: list) -> None:
    _install_review_completion(monkeypatch, lambda **_kwargs: _review_response([{"code": c} for c in codes]))
    reviewer = build_litellm_reviewer("qwen")
    with pytest.raises(ValueError, match="response_code_mismatch"):
        reviewer([{"code": "600001"}, {"code": "600002"}])
    assert reviewer.diagnostics["request_count"] == 2
    assert reviewer.diagnostics["error_code"] == "response_code_mismatch"
    assert reviewer.diagnostics["batches"][0]["status"] == "failed"


def test_reviewer_total_deadline_rejects_late_valid_response(monkeypatch: Any) -> None:
    clock = [0.0]
    timeouts = []

    def completion(**kwargs):
        timeouts.append(kwargs["timeout"])
        clock[0] += 3
        if len(timeouts) == 1:
            raise TimeoutError("temporary timeout")
        return _review_response([{"code": "600001"}])

    _install_review_completion(monkeypatch, completion)
    monkeypatch.setattr(market_scan.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(market_scan.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(market_scan, "REVIEW_TOTAL_TIMEOUT_SECONDS", 6)
    reviewer = build_litellm_reviewer("qwen")
    with pytest.raises(RuntimeError, match="total_budget_exhausted"):
        reviewer([{"code": "600001"}])
    assert timeouts == [6, 1]
    assert reviewer.diagnostics["status"] == "failed"
    assert reviewer.diagnostics["error_code"] == "total_budget_exhausted"
    assert reviewer.diagnostics["completed_candidate_count"] == 0


def test_reviewer_retries_only_failed_qwen_batches_for_timeout_and_value_error(
    monkeypatch: Any,
) -> None:
    candidates = [{"code": str(600001 + index)} for index in range(12)]
    calls: list[list[str]] = []

    def completion(**kwargs: Any) -> Any:
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        codes = [item["code"] for item in batch]
        calls.append(codes)
        if len(calls) == 1:
            raise TimeoutError("temporary transport timeout")
        if codes == [item["code"] for item in candidates[4:8]] and calls.count(codes) == 1:
            raise ValueError("provider response conversion failed")
        return _review_response(batch)

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")
    result = reviewer(candidates)

    assert [item["code"] for item in result["reviews"]] == [
        item["code"] for item in candidates
    ]
    assert calls == [
        [item["code"] for item in candidates[:4]],
        [item["code"] for item in candidates[:4]],
        [item["code"] for item in candidates[4:8]],
        [item["code"] for item in candidates[4:8]],
        [item["code"] for item in candidates[8:]],
    ]
    failed = [item for item in reviewer.diagnostics["requests"] if item["status"] == "failed"]
    assert [item["error_code"] for item in failed] == [
        "provider_timeout", "provider_value_error",
    ]
    assert reviewer.diagnostics["status"] == "completed"
    assert reviewer.diagnostics["completed_candidate_count"] == 12


def test_reviewer_retries_invalid_json_then_completes_batch(monkeypatch: Any) -> None:
    calls = 0

    def completion(**kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return {
                "choices": [{
                    "finish_reason": "stop",
                    "message": {"content": '{"reviews":[}'},
                }]
            }
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        return _review_response(batch)

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")

    assert reviewer([{"code": "600001"}])["reviews"][0]["code"] == "600001"
    assert calls == 2
    assert reviewer.diagnostics["requests"][0]["error_code"] == "response_json_invalid"


def test_reviewer_persistent_invalid_json_remains_failed_closed(monkeypatch: Any) -> None:
    def completion(**_kwargs: Any) -> Any:
        return {
            "choices": [{
                "finish_reason": "stop",
                "message": {"content": '{"reviews":[}'},
            }]
        }

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")

    with pytest.raises(ValueError, match="response_json_invalid"):
        reviewer([{"code": "600001"}])
    assert reviewer.diagnostics["request_count"] == 2
    assert reviewer.diagnostics["error_code"] == "response_json_invalid"
    assert reviewer.diagnostics["completed_candidate_count"] == 0


@pytest.mark.parametrize("count,invalid_first", [(11, False), (12, True)])
def test_qwen_close_timeout_preserves_budget_for_later_batches(
    monkeypatch: Any, count: int, invalid_first: bool,
) -> None:
    models: list[str] = []
    elapsed = [0.0]

    def completion(**kwargs: Any) -> Any:
        models.append(kwargs["model"])
        if kwargs["model"] == "openai/test-qwen":
            if invalid_first and len(models) == 1:
                elapsed[0] += 36
                return _review_response([{"code": "wrong"}])
            elapsed[0] += kwargs["timeout"]
            raise TimeoutError("primary temporarily unavailable")
        elapsed[0] += 32
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        return _review_response(batch)

    _install_review_completion(monkeypatch, completion)
    monkeypatch.setenv(
        "LLM_DASHSCOPE_MODELS", "test-qwen,test-qwen-fallback,unused-qwen",
    )
    reviewer = build_litellm_reviewer("qwen")
    monkeypatch.setattr(market_scan.time, "monotonic", lambda: elapsed[0])
    candidates = [{"code": str(600001 + i)} for i in range(count)]
    result = reviewer(candidates)

    assert [r["code"] for r in result["reviews"]] == [c["code"] for c in candidates]
    assert elapsed[0] < 480
    assert models == ["openai/test-qwen"] * (2 if invalid_first else 1) + ["openai/test-qwen-fallback"] * 3
    assert reviewer.diagnostics["configured_models"] == [
        "openai/test-qwen", "openai/test-qwen-fallback",
    ]
    assert reviewer.diagnostics["batches"][0]["fallback_used"] is True
    assert reviewer.diagnostics["batches"][0]["model"] == "openai/test-qwen-fallback"


def test_numeric_retry_feedback_keeps_source_conflict_on_watch_and_sibling_independent(monkeypatch, tmp_path):
    calls = []

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        calls.append((kwargs["model"], body))
        result = _review_response(body["candidates"])
        payload = json.loads(result["choices"][0]["message"]["content"])
        for review in payload["reviews"]:
            if kwargs["model"] == "openai/test-qwen" and review["code"] == "600001":
                review.update(verdict="watch", watch_reason_code="material_fundamental_or_event_risk",
                              entry_timing_only=False, hard_risk=False,
                              risks=["公告估值偏高且与快照存在差异，保留观察等待核实。"
                                     if body.get("retry_feedback") else "昨日公告市盈率100.24倍"])
        result["choices"][0]["message"]["content"] = json.dumps(payload, ensure_ascii=False)
        return result

    _install_review_completion(monkeypatch, completion)
    evidence = {"status": "partial", "announcements": {"items": [{
        "published_date": "2026-07-27", "excerpt": "公司最新市盈率为100.24，估值偏高。",
    }]}}
    result = _service(tmp_path, qwen=build_litellm_reviewer("qwen"),
                      deepseek=build_litellm_reviewer("deepseek"), research_loader=lambda _c: evidence).run()
    candidate = next(c for c in result["candidates"] if c["code"] == "600001")
    assert result["review_complete"] is True
    assert candidate["qwen_review"]["verdict"] == "watch"
    assert candidate["qwen_review"]["numeric_consistency"]["status"] == "checked"
    assert candidate["eligible_for_intraday_review"] is False
    assert candidate["entry_timing_override_used"] is False
    assert candidate["research_evidence"]["announcements"] == evidence["announcements"]
    qwen_calls = [body for model, body in calls if model == "openai/test-qwen"]
    sibling_calls = [body for model, body in calls if model == "deepseek/test-deepseek"]
    assert qwen_calls[1]["candidates"] == [item for item in qwen_calls[0]["candidates"] if item["code"] == "600001"]
    assert qwen_calls[1]["retry_feedback"]["numeric_errors"]["600001"][0]["expected"] == 20
    assert all("retry_feedback" not in body for body in sibling_calls)


def test_default_a_snapshot_rejects_nonempty_fallback_without_l1_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    complete = pd.DataFrame(_a_snapshot()["records"])
    incomplete = complete.drop(columns=["成交额"])
    calls: list[str] = []
    fake_akshare = SimpleNamespace(
        stock_zh_a_spot_em=lambda: complete,
        stock_zh_a_spot_tx=lambda: incomplete,
        stock_zh_a_spot=lambda: complete,
    )

    def bounded_call(callback, **kwargs):
        provider = str(kwargs["provider"])
        calls.append(provider)
        if provider.endswith("stock_zh_a_spot_em"):
            raise MarketScanDeadlineExceeded(
                stage_name="a_share_snapshot_provider",
                item_or_symbol=MARKET_A,
                provider=provider,
                timeout_budget=0.01,
                scope="call",
            )
        return callback()

    monkeypatch.setitem(sys.modules, "akshare", fake_akshare)
    monkeypatch.setattr(
        market_scan_service_module, "_call_with_hard_timeout", bounded_call
    )

    payload = default_a_snapshot_loader()

    assert payload["source"] == "akshare.stock_zh_a_spot"
    assert calls == [
        "akshare.stock_zh_a_spot_em",
        "akshare.stock_zh_a_spot_tx",
        "akshare.stock_zh_a_spot",
    ]
    assert any("snapshot_contract_failed" in item for item in payload["provider_errors"])
    assert payload["capability_contract"]["usable_for_l1"] is True


def test_injected_nonempty_a_snapshot_without_amount_fails_closed(
    tmp_path: Path,
) -> None:
    incomplete = dict(_a_snapshot())
    incomplete["records"] = [
        {key: value for key, value in row.items() if key != "成交额"}
        for row in incomplete["records"]
    ]

    result = _service(
        tmp_path,
        qwen=ReviewRecorder(),
        deepseek=ReviewRecorder(),
        a_loader=lambda: incomplete,
        config_overrides={
            "enabled_markets": (MARKET_A,),
            "snapshot_retries": 1,
        },
    ).run()

    assert result["market_operational_status"][MARKET_A] == "blocked"
    assert result["operational_status"] == "failed"
    assert result["safe_to_push"] is False
    assert result["diagnostics"][MARKET_A]["eligible_count"] == 0
    assert any(
        "snapshot_contract_failed" in item
        for item in result["diagnostics"]["a_snapshot_provider_errors"]
    )


def test_reviewer_prompt_does_not_duplicate_intraday_entry_zone_gate() -> None:
    assert "当前快照价格高于或低于程序买入区，本身不是 watch/reject 理由" in (
        MARKET_SCAN_REVIEW_SYSTEM_PROMPT
    )
    assert "必须留给后续带新鲜时间戳的" in MARKET_SCAN_REVIEW_SYSTEM_PROMPT
    assert "intraday gate 判断" in MARKET_SCAN_REVIEW_SYSTEM_PROMPT


def _timing_only_review(**overrides: Any) -> dict[str, Any]:
    review = {
        "verdict": "watch",
        "verdict_schema_valid": True,
        "confidence": 0.82,
        "hard_risk": False,
        "entry_timing_only": True,
        "watch_reason_code": "trend_or_entry_uncertain",
        "thesis": "当前价高于买入区，等待回落至区间后再由盘中门判断。",
        "risks": [],
        "invalidators": [],
        "facts": [],
        "inferences": [],
        "view": "",
    }
    review.update(overrides)
    return review


def _timing_only_candidate() -> dict[str, Any]:
    return {
        "code": "600001",
        "price": 105.0,
        "plan": {
            "entry_low": 99.0,
            "entry_high": 101.0,
            "entry_mid": 100.0,
            "stop_loss": 95.0,
            "take_profit_1": 112.0,
            "take_profit_2": 118.0,
            "net_rr": 2.0,
        },
    }


def test_entry_timing_only_watch_is_effectively_passed_without_mutating_raw() -> None:
    raw = _timing_only_review()
    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            raw, _timing_only_candidate()
        )
    )

    assert overridden is True
    assert raw["verdict"] == "watch"
    assert raw["watch_reason_code"] == "trend_or_entry_uncertain"
    assert effective["verdict"] == "pass"
    assert effective["watch_reason_code"] == "passed"
    assert effective["entry_timing_override"] is True


def test_entry_timing_watch_with_substantive_risk_is_never_overridden() -> None:
    raw = _timing_only_review(
        thesis="当前价高于买入区，但同时存在基本面事件风险。",
        risks=["基本面和公告风险仍需核验"],
    )
    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            raw, _timing_only_candidate()
        )
    )

    assert overridden is False
    assert effective["verdict"] == "watch"
    assert effective["watch_reason_code"] == "trend_or_entry_uncertain"
    assert effective["entry_timing_override"] is False


def test_entry_timing_override_requires_price_actually_outside_zone() -> None:
    candidate = _timing_only_candidate()
    candidate["price"] = 100.0
    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            _timing_only_review(), candidate
        )
    )

    assert overridden is False
    assert effective["verdict"] == "watch"


def test_timing_only_model_watch_reaches_intraday_candidate_with_raw_audit(
    tmp_path: Path,
) -> None:
    class TimingOnlyReviewer:
        def __call__(self, candidates: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
            return {
                "reviews": [
                    {
                        "code": candidate["code"],
                        "verdict": "watch",
                        "confidence": 0.82,
                        "hard_risk": False,
                        "entry_timing_only": True,
                        "watch_reason_code": "trend_or_entry_uncertain",
                        "thesis": "当前价高于买入区，等待回落至区间后再由盘中门判断。",
                        "risks": [],
                        "invalidators": [],
                        "facts": [],
                        "inferences": [],
                        "view": "",
                    }
                    for candidate in candidates
                ]
            }

    result = _service(
        tmp_path,
        qwen=TimingOnlyReviewer(),
        deepseek=ReviewRecorder("pass"),
        config_overrides={
            "enabled_markets": (MARKET_A,),
            "top_a_history": 1,
            "final_top_n": 1,
            "snapshot_retries": 1,
        },
        research_loader=lambda _candidate: {
            "attempted": True,
            "status": "partial",
            "fundamentals": {"status": "unavailable", "data": {}},
            "announcements_and_news": {"status": "unavailable", "items": []},
            "errors": [],
        },
    ).run()

    candidate = result["candidates"][0]
    assert candidate["qwen_review_raw"]["verdict"] == "watch"
    assert candidate["qwen_review"]["verdict"] == "pass"
    assert candidate["entry_timing_overrides"]["qwen"] is True
    assert candidate["entry_timing_override_used"] is True
    assert candidate["entry_timing_override_sizing_cap"] == "standard"
    assert candidate["eligible_for_intraday_review"] is True
    assert candidate["action"] == "conditional_buy"
    assert candidate["opportunity_tier"] == "standard"
    assert candidate["initial_position_fraction"] == 0.025
    assert candidate["max_single_position_ratio"] == 0.15


def test_timing_override_never_upgrades_to_strong_or_exceptional_sizing(
    tmp_path: Path,
) -> None:
    class HighConfidenceTimingReviewer:
        def __call__(self, candidates: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
            return {
                "reviews": [
                    {
                        "code": candidate["code"],
                        "verdict": "watch",
                        "confidence": 0.99,
                        "hard_risk": False,
                        "entry_timing_only": True,
                        "watch_reason_code": "trend_or_entry_uncertain",
                        "thesis": "当前价高于买入区，唯一问题是等待回落入区。",
                        "risks": [],
                        "invalidators": [],
                        "facts": [],
                        "inferences": [],
                        "view": "",
                    }
                    for candidate in candidates
                ]
            }

    result = _service(
        tmp_path,
        qwen=HighConfidenceTimingReviewer(),
        deepseek=ReviewRecorder("pass", confidence=0.99),
        config_overrides={
            "enabled_markets": (MARKET_A,),
            "top_a_history": 1,
            "final_top_n": 1,
            "snapshot_retries": 1,
        },
        research_loader=lambda _candidate: {
            "attempted": True,
            "status": "available",
            "fundamentals": {"status": "available", "data": {"ok": True}},
            "announcements_and_news": {"status": "available", "items": [{"ok": True}]},
            "errors": [],
        },
    ).run()

    candidate = result["candidates"][0]
    assert candidate["entry_timing_override_used"] is True
    assert candidate["opportunity_tier"] == "standard"
    assert candidate["initial_position_fraction"] == 0.025
    assert candidate["add_position_fraction"] == 0.025


def test_program_infers_timing_only_watch_even_when_model_flag_is_false() -> None:
    raw = _timing_only_review(entry_timing_only=False)
    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            raw, _timing_only_candidate()
        )
    )

    assert overridden is True
    assert raw["entry_timing_only"] is False
    assert effective["verdict"] == "pass"
    assert (
        effective["entry_timing_override_basis"]
        == "program_inferred_from_timing_only_review"
    )


def test_program_does_not_infer_timing_only_when_trend_is_also_uncertain() -> None:
    raw = _timing_only_review(
        entry_timing_only=False,
        thesis="当前价高于买入区，同时趋势尚未确认，需要继续观察。",
    )
    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            raw, _timing_only_candidate()
        )
    )

    assert overridden is False
    assert effective["verdict"] == "watch"
    assert effective["entry_timing_override_basis"] == ""


def test_hk02269_production_review_resistance_and_downside_risk_is_not_timing_only() -> None:
    raw = _timing_only_review(
        entry_timing_only=False,
        confidence=0.45,
        thesis=(
            "快照价53.2已明显高于买入区上限52.84，且接近阻力位54.15，"
            "上行空间受限而下行风险未充分覆盖。"
        ),
    )
    candidate = _timing_only_candidate()
    candidate["code"] = "HK02269"
    candidate["price"] = 53.2
    candidate["plan"].update({"entry_low": 51.76, "entry_high": 52.84})

    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(raw, candidate)
    )

    assert overridden is False
    assert effective["verdict"] == "watch"
    assert effective["watch_reason_code"] == "trend_or_entry_uncertain"
    assert effective["entry_timing_override"] is False


@pytest.mark.parametrize(
    ("field", "text"),
    [
        ("view", "当前位置赔率恶化，风险收益比不再理想。"),
        ("inferences", ["接近压力位，上行空间有限且下行风险增加。"]),
        ("thesis", "当前价高于买入区，同时风险回报恶化。"),
    ],
)
def test_substantive_risk_outside_risks_array_is_never_overridden(
    field: str,
    text: Any,
) -> None:
    overrides = {"entry_timing_only": True, field: text}
    raw = _timing_only_review(**overrides)

    effective, overridden = (
        market_scan_service_module._effective_review_for_consensus(
            raw, _timing_only_candidate()
        )
    )

    assert overridden is False
    assert effective["verdict"] == "watch"
    assert effective["entry_timing_override"] is False


def test_generic_a_snapshot_uses_larger_but_bounded_provider_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    complete = pd.DataFrame(_a_snapshot()["records"])
    incomplete = complete.drop(columns=["成交额"])
    fake_akshare = SimpleNamespace(
        stock_zh_a_spot_em=lambda: complete,
        stock_zh_a_spot_tx=lambda: incomplete,
        stock_zh_a_spot=lambda: complete,
    )
    budgets: list[tuple[str, float]] = []

    def bounded_call(callback, **kwargs):
        provider = str(kwargs["provider"])
        budget = float(kwargs["timeout_seconds"])
        budgets.append((provider, budget))
        if provider.endswith("stock_zh_a_spot_em"):
            raise ConnectionError("production-like primary failure")
        return callback()

    monkeypatch.setitem(sys.modules, "akshare", fake_akshare)
    monkeypatch.setattr(
        market_scan_service_module, "_call_with_hard_timeout", bounded_call
    )

    payload = default_a_snapshot_loader()

    assert payload["source"] == "akshare.stock_zh_a_spot"
    assert budgets == [
        ("akshare.stock_zh_a_spot_em", 45.0),
        ("akshare.stock_zh_a_spot_tx", 45.0),
        ("akshare.stock_zh_a_spot", 100.0),
    ]
    assert payload["capability_contract"]["usable_for_l1"] is True
    assert any("snapshot_contract_failed" in item for item in payload["provider_errors"])
    assert budgets[-1][1] < 150.0


def test_partial_connect_fallback_degrades_and_keeps_a_share_actionable(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    available, missing = _hk_snapshot(include_non_connect=False)["records"]
    broken = lambda: (_ for _ in ()).throw(TimeoutError("connect endpoint unavailable"))
    service = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(), hk_loader=broken,
        hk_all_loader=lambda: {"is_full_hk_universe": True, "records": [available]},
        config_overrides={"min_net_rr": 0.1},
    )
    result = service.run()

    assert result["operational_status"] == "degraded"
    assert result["market_operational_status"] == {MARKET_A: "healthy", MARKET_HK: "degraded"}
    assert "hk_connect_snapshot_incomplete" in result["operational_failures"]
    coverage = result["diagnostics"]["hk_snapshot_coverage"]
    assert coverage["covered_count"] == 1
    assert coverage["expected_count"] == 2
    assert coverage["missing_codes"] == ["HK" + missing["代码"]]
    assert result["diagnostics"]["buy_funnel"]["actionable_by_market"][MARKET_A] > 0
    hk, = (candidate for candidate in result["candidates"] if candidate["market"] == MARKET_HK)
    assert hk["action"] == "watch"
    assert "覆盖=1/2" in render_market_scan_markdown(result)

    # A later fallback to the saved partial snapshot must keep the coverage gap.
    cached = _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(), hk_loader=broken).run()
    assert cached["diagnostics"]["hk_snapshot_coverage"]["missing_codes"] == ["HK00981"]
    assert cached["market_operational_status"][MARKET_HK] == "degraded"


@pytest.mark.parametrize(
    "day_offset,amount,expected_status,outcome",
    [(0, 650_000_000, "healthy", "recovered"),
     (-1, 650_000_000, "degraded", "no_unique_same_day_bar"),
     (1, 650_000_000, "degraded", "no_unique_same_day_bar"),
     (0, float("inf"), "degraded", "invalid_close_fields")],
)
def test_hk_close_backfill_requires_dated_usable_bar(tmp_path, day_offset, amount, expected_status, outcome):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    available = dict(_hk_snapshot(include_non_connect=False)["records"][0],
                     provider_timestamp=NOW.replace(hour=16, minute=8).isoformat())
    close_time = NOW.replace(hour=19)

    def daily(code, trade_date):
        assert code == "HK00981"
        assert trade_date == close_time.date()
        return pd.DataFrame([{
            "日期": trade_date + timedelta(days=day_offset), "收盘": 100,
            "涨跌幅": 3, "成交量": 900_000, "成交额": amount,
        }])

    service = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
        hk_loader=lambda: (_ for _ in ()).throw(TimeoutError("connect endpoint unavailable")),
        hk_all_loader=lambda: {"is_full_hk_universe": True, "records": [available]},
        clock=lambda: close_time,
    )
    service.hk_close_daily_loader = daily
    result = service.run()
    coverage = result["diagnostics"]["hk_snapshot_coverage"]
    recovery = result["diagnostics"]["hk_close_daily_recovery"]
    assert result["operational_status"] == expected_status
    assert recovery["initial_covered_count"] == 1
    assert recovery["attempts"] == {"HK00981": outcome}
    assert coverage["covered_count"] == (2 if outcome == "recovered" else 1)
    cached = json.loads(service.config.hk_cache_path.read_text(encoding="utf-8"))
    assert [item["code"] for item in cached["records"]] == ["HK00700"]
    assert result["as_of"][MARKET_HK] == ""


@pytest.mark.parametrize(
    ("api_name", "outcome"),
    [
        ("stock_hk_hist_em", "recovered"),
        ("stock_hk_hist", "recovered"),
        (None, "AkshareAPIUnavailable"),
    ],
)
def test_hk_daily_provider_is_close_only_and_requests_unadjusted_session(
    tmp_path, monkeypatch, api_name, outcome
):
    def fake_hist(**kwargs):
        assert kwargs == {
            "symbol": "00981", "period": "daily", "start_date": "20260728",
            "end_date": "20260728", "adjust": "",
        }
        return pd.DataFrame([{
            "日期": NOW.date(), "收盘": 100, "涨跌幅": 3,
            "成交量": 900_000, "成交额": 650_000_000,
        }])

    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(**({api_name: fake_hist} if api_name else {})))
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    available = dict(_hk_snapshot(include_non_connect=False)["records"][0],
                     provider_timestamp=NOW.replace(hour=16, minute=8).isoformat())
    service = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
        hk_loader=lambda: (_ for _ in ()).throw(TimeoutError("connect endpoint unavailable")),
        hk_all_loader=lambda: {"is_full_hk_universe": True, "records": [available]},
    )
    service.hk_close_daily_loader = market_scan_service_module.default_hk_close_daily_loader
    assert service.run_l1().diagnostics["hk_close_daily_recovery"] == {}
    service.clock = lambda: NOW.replace(hour=19)
    recovery = service.run_l1().diagnostics["hk_close_daily_recovery"]
    assert recovery["attempts"] == {"HK00981": outcome}
    assert recovery["stop_reason"] == ("completed" if api_name else outcome)


def test_hk_daily_recovery_respects_budget_and_reaps_hung_request(tmp_path, monkeypatch):
    import multiprocessing

    monkeypatch.setattr(market_scan_service_module, "HK_CLOSE_DAILY_BUDGET_SECONDS", 0.15)
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    available = dict(_hk_snapshot(include_non_connect=False)["records"][0],
                     provider_timestamp=NOW.replace(hour=16, minute=8).isoformat())
    service = _service(
        tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
        hk_loader=lambda: (_ for _ in ()).throw(TimeoutError("connect endpoint unavailable")),
        hk_all_loader=lambda: {"is_full_hk_universe": True, "records": [available]},
        clock=lambda: NOW.replace(hour=19),
    )
    service.hk_close_daily_loader = lambda *_: time.sleep(4)
    started = time.monotonic()
    result = service.run_l1()
    assert time.monotonic() - started < 2.0
    assert result.diagnostics["hk_close_daily_recovery"]["attempts"] == {"HK00981": "TimeoutError"}
    assert result.diagnostics["hk_snapshot_coverage"]["missing_codes"] == ["HK00981"]
    assert not multiprocessing.active_children()


def test_unavailable_exchange_close_uses_confirmed_batch_before_individual_daily_bars(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()

    def unavailable():
        raise TimeoutError("connect endpoint unavailable")

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       clock=lambda: NOW.replace(hour=20))
    service.hk_close_bulk_loader = lambda *_: None
    service.hk_close_daily_loader = lambda *_: pytest.fail("no per-stock recovery required")

    def confirmed(day, codes):
        assert day == NOW.date()
        assert codes == {"HK00700", "HK00981"}
        rows = {code: {"code": code, "name": code, "price": 100, "change_pct": 0,
                       "volume": 0, "amount": 0, "trade_date": day.isoformat()}
                for code in codes}
        return {"rows": rows, "tencent_count": 2, "sina_count": 2, "provider_errors": []}

    service.hk_close_confirmation_loader = confirmed
    diag = service.run_l1().diagnostics
    coverage = diag["hk_snapshot_coverage"]
    assert coverage["covered_count"] == 2 and coverage["suspended_codes"] == []
    diag = diag["hk_close_daily_recovery"]
    assert diag["source"] == "tencent+sina.hk_closing_snapshots"
    assert diag["closing_snapshot_confirmation"]["recovered_count"] == 2
    assert diag["attempts"] == {}


@pytest.mark.parametrize("stamped", [False, True])
def test_complete_afternoon_hk_cache_requires_same_day_closes(tmp_path, stamped):
    afternoon = NOW.replace(hour=14, minute=27)
    rows = _hk_snapshot(include_non_connect=False)["records"]
    rows[0].update({"代码": "06166", "名称": "剑桥科技", "最新价": 54.75})
    if stamped:
        for record in rows:
            record["provider_timestamp"] = afternoon.isoformat()
    seed = _service(tmp_path, qwen=None, deepseek=None, clock=lambda: afternoon,
                    hk_loader=lambda: {"is_connect_universe": True, "records": rows})
    assert seed.run_l1().diagnostics["hk_snapshot_coverage"]["covered_count"] == 2

    def unavailable():
        raise TimeoutError("quote feed unavailable")

    close = _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
                     clock=lambda: afternoon.replace(hour=19), hk_loader=unavailable)
    blocked = close.run()
    assert blocked["diagnostics"]["hk_snapshot_coverage"]["covered_count"] == 0
    assert blocked["market_operational_status"][MARKET_HK] != "healthy"
    assert not any(c["market"] == MARKET_HK for c in blocked["candidates"])

    def daily(code, day):
        return pd.DataFrame([{"日期": day, "收盘": 53.85 if code == "HK06166" else 100,
                              "涨跌幅": 2, "成交量": 900_000, "成交额": 650_000_000}])
    close.hk_close_daily_loader = daily
    l1 = close.run_l1()
    assert l1.diagnostics["hk_snapshot_coverage"]["covered_count"] == 2
    recovered = l1.diagnostics["hk_close_daily_recovery"]["recovered"]["HK06166"]
    assert (recovered["price"], recovered["name"]) == (53.85, "剑桥科技")


def test_close_quote_row_times_cannot_be_replaced_by_batch_fetch_time():
    close = NOW.replace(hour=19)
    timestamps = ["2026-07-28T16:08:04+08:00", "2026-07-28T14:27:38+08:00",
                  None, "2026-07-27T16:10:00+08:00", "2026-07-29T16:10:00+08:00"]
    rows = pd.DataFrame({"provider_timestamp": timestamps})
    eligible = market_scan_service_module._hk_rows_for_session(rows, close, close.isoformat())
    assert eligible.index.tolist() == [0]
    assert market_scan_service_module._hk_rows_for_session(rows, close, NOW.isoformat()).empty


def test_hkex_close_bulk_recovery_filters_session_identity_and_currency(tmp_path):
    from src.services.hkex_daily_quotes import parse_daily_quotes

    def quotes(trade_date, codes):
        data = b'''DATE: 28 JUL 2026 (TUESDAY)
<a name = "quotations">QUOTATIONS</a>
 CODE  NAME OF STOCK    CUR PRV.CLO./    ASK/    HIGH/      SHARES TRADED/
                            CLOSING      BID     LOW        TURNOVER ($)
*  981 SMIC             HKD   49.12    48.74    49.56           95,478,871
</font></pre><pre><font size='1'>                              48.74    48.72    46.62        4,596,191,521
   700 TENCENT          CNY  100.00    99.00   100.00            1,000,000
                              99.00    98.00    98.00           99,000,000
    10 HANG LUNG GROUP  HKD TRADING SUSPENDED
<a name = "sales_all">'''
        with pytest.raises(ValueError):
            parse_daily_quotes(data, trade_date - timedelta(days=1), codes)
        with pytest.raises(ValueError):
            parse_daily_quotes(data[:-24], trade_date, codes)
        return parse_daily_quotes(data, trade_date, codes)

    seed = _service(tmp_path, qwen=None, deepseek=None)
    seed.run_l1()
    def unavailable():
        raise TimeoutError("connect down")
    service = _service(tmp_path, qwen=None, deepseek=None, clock=lambda: NOW.replace(hour=19),
                       hk_loader=unavailable)
    service.hk_close_bulk_loader = quotes
    def limited(code, day):
        from src.services.research_execution import ResearchCallError
        raise ResearchCallError("Push2RateLimitError")
    service.hk_close_daily_loader = limited
    diag = service.run_l1().diagnostics
    result = diag["hk_close_daily_recovery"]
    row = result["recovered"]["HK00981"]
    assert row["price"] == 48.74 and row["amount"] == 4596191521 and row["volume"] == 95478871
    assert row["change_pct"] == pytest.approx((48.74 / 49.12 - 1) * 100)
    assert diag["hk_snapshot_source"] == "hkex.daily_quotations"
    assert diag["hk_snapshot_coverage"]["covered_count"] == 1
    assert result["stop_reason"] == "Push2RateLimitError"
    parsed = quotes(NOW.date(), {"HK00010", "HK00700"})
    assert parsed == {"rows": {}, "suspended": ["HK00010"]}


@pytest.mark.parametrize("unresolved", [False, True])
def test_close_official_roster_and_suspensions_control_coverage(tmp_path, unresolved):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()

    def unavailable(*args):
        raise TimeoutError("offline")

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       clock=lambda: NOW.replace(hour=20, minute=5))
    members = {"HK00981", "HK00010"} | ({"HK12345"} if unresolved else set())
    service.hk_close_membership_loader = lambda day: members
    service.hk_close_daily_loader = unavailable

    def official(day, codes):
        assert codes == members
        return {"rows": {"HK00981": dict(code="HK00981", name="SMIC", price=48.74,
                    change_pct=1, volume=3000000, amount=146220000, is_connect=True)},
                "suspended": ["HK00010"]}

    service.hk_close_bulk_loader = official
    result = service.run_l1()
    diag = result.diagnostics
    coverage = diag["hk_snapshot_coverage"]
    assert diag["hk_connect_strict"] is (not unresolved)
    assert coverage["covered_count"] == 1
    assert coverage["expected_count"] == len(members) - 1
    assert coverage["universe_count"] == len(members)
    assert coverage["suspended_codes"] == ["HK00010"]
    assert coverage["missing_codes"] == (["HK12345"] if unresolved else [])
    assert set(diag["hk_close_daily_recovery"]["attempts"]) == set(coverage["missing_codes"])
    saved = json.loads(service.config.hk_membership_cache_path.read_text())
    assert set(saved["membership_codes"]) == members
    assert saved["membership_source"] == diag["hk_membership_source"] == "sse.szse.eligible_stocks"
    assert all(row["code"] == "HK00981" for row in result.hk_candidates)


def test_bad_official_roster_keeps_prior_membership_and_expiry(tmp_path):
    seed = _service(tmp_path, qwen=None, deepseek=None)
    seed.run_l1()
    previous = seed.config.hk_membership_cache_path.read_bytes()

    def unavailable(*args):
        raise ValueError("date mismatch")

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       clock=lambda: NOW.replace(hour=20))
    service.hk_close_membership_loader = unavailable
    diag = service.run_l1().diagnostics
    assert any("official_membership:" in error for error in diag["hk_snapshot_provider_errors"])
    assert service.config.hk_membership_cache_path.read_bytes() == previous
    assert diag["hk_snapshot_coverage"]["expected_count"] == 2



def test_close_suspension_without_recovered_prices_and_http_failure(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    def unavailable(*args):
        raise TimeoutError("offline")
    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       clock=lambda: NOW.replace(hour=20))
    service.hk_close_daily_loader = unavailable
    service.hk_close_bulk_loader = lambda *_: {"rows": {}, "suspended": ["HK00981"]}
    diag = service.run_l1().diagnostics
    cover = diag["hk_snapshot_coverage"]
    assert (cover["covered_count"], cover["expected_count"], cover["missing_codes"]) == (0, 1, ["HK00700"])
    assert "成分共2只，港交所确认停牌1只" in render_market_scan_markdown({"diagnostics": diag})

    def http_failure(*args):
        from requests import HTTPError
        raise HTTPError("404 Client Error: Not Found")
    service.hk_close_bulk_loader = http_failure
    service.sleeper = lambda _: None
    diag = service.run_l1().diagnostics
    assert diag["hk_snapshot_coverage"]["expected_count"] == 2
    assert diag["hk_close_daily_recovery"]["hkex_http_status"] == 404


@pytest.mark.parametrize(
    ("responses", "total_budget", "expected_statuses", "expected_delays"),
    [([404, 404, 200], 300, [404, 404, 200], [30.0, 60.0]),
     ([404, 404, 404], 300, [404, 404, 404], [30.0, 60.0]),
     ([403], 300, [403], []),
     ([404, 200], 65, [404], [])],
)
def test_close_hkex_retries_dated_table_and_preserves_fallback_budget(
    tmp_path, monkeypatch, responses, total_budget, expected_statuses, expected_delays,
):
    from io import BytesIO
    from requests import Response
    from src.services import hkex_daily_quotes

    official_table = b'''DATE: 28 JUL 2026 (TUESDAY)
<a name = "quotations">QUOTATIONS</a>
 CODE  NAME OF STOCK    CUR PRV.CLO./    ASK/    HIGH/      SHARES TRADED/
                            CLOSING      BID     LOW        TURNOVER ($)
*  981 SMIC             HKD   49.12    48.74    49.56           95,478,871
                              48.74    48.72    46.62        4,596,191,521
   700 TENCENT          HKD TRADING SUSPENDED
<a name = "sales_all">'''
    requests_log = tmp_path / "hkex-requests.txt"

    def request(url, *, headers, stream, timeout):
        assert url.endswith("/d260728e.htm") and headers == {"Cache-Control": "no-cache"}
        assert stream and timeout == (8, 12)
        attempts = requests_log.read_text().splitlines() if requests_log.exists() else []
        response = Response()
        response.url = url
        response.status_code = responses[len(attempts)]
        response.raw = BytesIO(official_table if response.status_code == 200 else b"")
        requests_log.write_text("\n".join([*attempts, str(response.status_code)]))
        return response

    monkeypatch.setattr(hkex_daily_quotes.requests, "get", request)
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    close_time = NOW.replace(hour=20, minute=5)
    delays = []

    def sleep(seconds):
        delays.append(seconds)

    def no_connect():
        raise TimeoutError("connect unavailable")

    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=no_connect,
                       clock=lambda: close_time + timedelta(seconds=sum(delays)),
                       config_overrides={"snapshot_retry_backoff_seconds": 0, "total_timeout_seconds": total_budget})
    service.sleeper = sleep
    service.monotonic = lambda: 1.0 + sum(delays)
    service.hk_close_membership_loader = lambda day: {"HK00981", "HK00700"}
    service.hk_close_bulk_loader = hkex_daily_quotes.load_daily_quotes
    service.hk_close_daily_loader = lambda code, day: pd.DataFrame([{
        "日期": day, "收盘": 50, "涨跌幅": 2, "成交量": 200000, "成交额": 10000000,
    }])

    diagnostics = service.run_l1().diagnostics
    recovery = diagnostics["hk_close_daily_recovery"]
    assert requests_log.read_text().splitlines() == [str(status) for status in expected_statuses]
    assert delays == expected_delays
    assert [attempt["http_status"] for attempt in recovery["hkex_attempts"]] == expected_statuses
    for attempt, offset in zip(recovery["hkex_attempts"], (0, 30, 90)):
        at = (close_time + timedelta(seconds=offset)).isoformat()
        assert attempt["started_at"] == attempt["finished_at"] == at
        assert attempt["error"] == ("" if attempt["http_status"] == 200 else "HTTPError")
    if expected_statuses[-1] == 200:
        assert recovery["recovered"]["HK00981"]["price"] == 48.74
        assert recovery["attempts"] == {}
        assert "hkex_error" not in recovery
        assert diagnostics["hk_snapshot_coverage"]["suspended_codes"] == ["HK00700"]
    else:
        assert recovery["attempts"] == {"HK00700": "recovered", "HK00981": "recovered"}
        assert diagnostics["hk_snapshot_coverage"]["covered_count"] == 2


@pytest.mark.parametrize("peer_price,stamp,currency,control_age,expected", [
    ("100", "20260728140500", "HKD", 5, True),
    ("101", "20260728140500", "HKD", 5, False),
    ("100", "20260727140500", "HKD", 5, False),
    ("100", "20260728140500", "USD", 5, False),
    ("100", "20260728140500", "HKD", 900, False),
    ("100", "20260728143100", "HKD", 5, False),
])
def test_invalid_stale_response_requires_current_independent_agreement(
    tmp_path, peer_price, stamp, currency, control_age, expected,
):
    import io

    def tencent(codes):
        fields = [""] * 76
        fields[2], fields[3], fields[6] = "00981", peer_price, "0"
        fields[30], fields[32], fields[37], fields[75] = stamp, "0", "0", currency
        body = (_tencent_quote_line("hk00700", timestamp="20260728142955")
                + 'v_r_hk00981="' + "~".join(fields) + '";')
        return load_fresh_hk_membership_snapshot(
            codes, now=NOW, opener=lambda *a, **kw: io.BytesIO(body.encode("gbk")), allow_empty=True)

    def batch(symbols):
        return intraday_session.parse_longbridge_batch([
            {"symbol": "700.HK", "last_done": 100, "prev_close": 99, "volume": 10, "turnover": 1000,
             "timestamp": NOW - timedelta(seconds=control_age)},
            {"symbol": "981.HK", "last_done": 100, "prev_close": 100, "volume": 0, "turnover": None,
             "timestamp": NOW - timedelta(seconds=1500)},
        ], symbols, fetched_at=NOW, realtime_entitled=True)

    service = _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(), hk_membership_loader=tencent)
    service.hk_gap_snapshot_loader = lambda _: {"is_connect_universe": True, "records": []}
    service.hk_independent_gap_loader = market_scan.ScanLongbridgeQuotes(
        SimpleNamespace(fetch=batch, realtime_entitled=True))
    result = service.run()
    diag = result["diagnostics"]
    independent = diag["hk_quote_gap_recovery"]["independent"]
    assert ("HK00981" in independent.get("stale_check_failures", {})) == (not expected)
    assert independent["invalid_value_fields"]["HK00981"] == {"volume": "zero", "amount": "not_finite_or_missing"}
    coverage = diag["hk_snapshot_coverage"]
    assert coverage["missing_codes"] == ["HK00981"]
    assert coverage["intraday"]["unverified_codes"] == ([] if expected else ["HK00981"])
    assert ("hk_connect_snapshot_incomplete" in result["operational_failures"]) == (not expected)
    assert all(row["code"] != "HK00981" for row in result["candidates"])
    assert [r["code"] for r in json.loads(service.config.hk_cache_path.read_text())["records"]] == ["HK00700"]


@pytest.mark.parametrize("offset", [91, -1])
def test_corroboration_rejects_old_or_future_tencent_receipt(offset):
    independent = {"fresh_at_receipt": {"HK00700": {}}, "invalid_stale_prices": {"HK00981": 10.0}}
    evidence = {"HK00981": {"price": 10.0, "received_at": (NOW - timedelta(seconds=offset)).isoformat(),
                            "price_at": (NOW - timedelta(minutes=10)).isoformat()}}
    market_scan_service_module._corroborate_hk_stale({"independent": independent}, evidence, NOW)
    assert independent["stale_check_failures"] == {"HK00981": "invalid_evidence_time"}
    assert "corroborated_stale" not in independent


def test_historical_excerpts_are_reviewable_but_never_fill_recent_coverage(tmp_path):
    def research(_candidate):
        return {"status": "partial", "missing_fields": ["announcement_body"],
                "fundamentals": {"data": {"growth": {"data": {"revenue_yoy": 0, "net_profit_yoy": -5}}}},
                "announcements": {"status": "no_results", "items": [], "coverage_reason": "empty_index"},
                "historical_announcements": {
                    "evidence_type": "historical_context_only", "rejected_rows": [{"title": "rejected"}],
                    "items": [{"published_date": "2026-07-20", "excerpt": "历史披露", "body_excerpt_available": True,
                               "body_diagnostics": {"header_excerpt": "rejected"}}],
                }}

    reviewers = [ReviewRecorder(), ReviewRecorder()]
    result = _service(tmp_path, qwen=reviewers[0], deepseek=reviewers[1], research_loader=research).run()
    funnel = result["diagnostics"]["buy_funnel"]
    fields = funnel["research_field_coverage"]
    total = funnel["research_attempted_count"]
    assert funnel["announcement_coverage_reasons"] == {"empty_index": total}
    assert total > 0 and fields["revenue_yoy"] == fields["net_profit_yoy"] == total
    assert fields["historical_announcement_index"] == fields["historical_announcement_excerpt"] == total
    assert fields["announcement_body_excerpt"] == funnel["research_block_coverage"]["announcements"] == 0
    assert funnel["research_complete_count"] == 0
    for reviewer in reviewers:
        candidate = reviewer.calls[0][0]
        block = market_scan._review_input(candidate)["research_evidence"]["historical_announcements"]
        assert block["items"][0]["excerpt"] == "历史披露" and "rejected" not in json.dumps(block)
        assert candidate["facts"]["official_announcements"]["items"] == []


@pytest.mark.parametrize("problem,expected", [
    ("omitted", "response_json_not_object"), ("scalar", "response_json_not_object"),
    ("duplicate", "response_code_mismatch"), ("wrong", "response_code_mismatch"),
    ("numeric", "response_numeric_fact_mismatch"), ("truncated", "response_json_invalid"),
    ("verdict", "response_verdict_invalid"),
])
def test_review_array_never_bypasses_batch_guards(monkeypatch, problem, expected):
    def completion(**kwargs):
        data = json.loads(kwargs["messages"][1]["content"])
        if "retry_feedback" in data and expected == "response_json_not_object":
            assert "reviews" in data["retry_feedback"]["required_root"]
        row = dict(code="600103", verdict="watch", hard_risk=False, entry_timing_only=False,
                   watch_reason_code="other", confidence=0.7, numeric_facts={"price": 3.5, "currency": "CNY"},
                   facts=[], risks=[], inferences=[], invalidators=[], view="观察", thesis="观察")
        if problem == "omitted":
            del row["risks"]
        if problem == "wrong":
            row["code"] = "600104"
        if problem == "numeric":
            row["numeric_facts"]["price"] = 9
        if problem == "verdict":
            row["verdict"] = "unknown"
        content = json.dumps([row, row] if problem == "duplicate" else [row])
        if problem == "scalar":
            content = json.dumps("sensitive-text")
        if problem == "truncated":
            content = content[:-1]
        return {"choices": [{"finish_reason": "stop", "message": {"content": content}}]}

    _install_review_completion(monkeypatch, completion)
    reviewer = build_litellm_reviewer("qwen")
    with pytest.raises(ValueError, match=expected):
        reviewer([{"code": "600103", "price": 3.5}])
    assert reviewer.diagnostics["status"] == "failed"
    assert "sensitive-text" not in str(reviewer.diagnostics)
    if problem == "scalar":
        assert reviewer.diagnostics["requests"][0]["json_root_type"] == "str"


@pytest.mark.parametrize("content", [
    '{"reviews":[{"verdict":"reject","verdict":"pass"}]}',
    '[{"numeric_facts":{"amount":100,"amount":200}}]',
    '[{"reviews":[]}',
])
def test_review_parser_rejects_ambiguous_or_incomplete_envelopes(content):
    with pytest.raises(ValueError, match="response_json_invalid"):
        market_scan._json_object_from_text(content)


@pytest.mark.parametrize("bad", ["numeric", "verdict", "fields"])
def test_isolated_stock_has_no_vote_or_plan_and_peers_keep_rank(monkeypatch, tmp_path, bad):
    calls = []

    def completion(**kwargs):
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        calls.append([row["code"] for row in batch])
        response = _review_response(batch)
        message = response["choices"][0]["message"]
        payload = json.loads(message["content"])
        for row in payload["reviews"]:
            if row["code"] == calls[0][0]:
                if bad == "numeric":
                    row["numeric_facts"]["amount"] *= 1000
                elif bad == "fields":
                    row["risks"] = 42
                else:
                    row["verdict"] = "unknown"
        message["content"] = json.dumps(payload)
        return response

    _install_review_completion(monkeypatch, completion)
    monkeypatch.setattr(market_scan, "REVIEW_BATCH_SIZE", 2)
    result = _service(tmp_path, qwen=ReviewRecorder(), deepseek=build_litellm_reviewer("deepseek")).run()
    code = calls[0][0]
    assert calls == [[code, "600002"], [code]]
    assert result["safe_to_push"] and result["review_complete"]
    assert "isolated_review_failure" in result["operational_warnings"]
    diag = result["diagnostics"]
    assert diag["isolated_review_codes"] == [code]
    assert diag["reviewer_requests"]["deepseek"]["status"] == "partial"
    assert diag["buy_funnel"]["dual_model_reviewed_count"] == diag["llm_candidate_count"] - 1
    assert result["candidates"][0]["rank"] == 2
    assert all(c["code"] != code and c["review_complete"] for c in result["candidates"])
    assert "已排除 " + code in render_market_scan_markdown(result)
    artifact = tmp_path / "latest.json"
    artifact.write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")
    assert [row["code"] for row in load_candidate_plans(artifact, now=NOW)] == ["600002"]


def test_disjoint_reviews_cannot_form_a_trusted_scan(monkeypatch, tmp_path):
    def reviewer(index):
        def review(batch):
            payload = ReviewRecorder()(batch)
            payload["isolated_codes"] = [payload["reviews"].pop(index)["code"]]
            return payload
        return review

    result = _service(tmp_path, qwen=reviewer(0), deepseek=reviewer(1),
                      config_overrides={"final_top_n": 2}).run()
    assert not result["safe_to_push"] and not result["review_complete"]
    assert result["operational_status"] == "failed" and not result["candidates"]
