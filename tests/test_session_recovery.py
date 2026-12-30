"""Regression cases from the two failed sessions and evening review on 2026-12-30."""
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pytest

from data_provider.fundamental_adapter import AkshareFundamentalAdapter
from scripts import intraday_health as health
from scripts.intraday_session import _normalise_candidate_plan_payload
from src.services import research_evidence as evidence
from tests.test_market_scan_service import ReviewRecorder, _service
from tests.test_review_buyback_prices import check


def test_no_site_packages_monitor():
    subprocess.run([sys.executable, "-S", "-c", """
from datetime import datetime, timedelta, timezone
import json, tempfile
from pathlib import Path
from scripts.intraday_session import _check_overnight_membership as check, run_session, RealtimeQuote
now = datetime.now(timezone.utc)
a, hk = {"code": "300308"}, {"code": "HK00939"}
assert check([a, hk], now, now) == [a, hk]
assert check([a, hk], now - timedelta(days=1), now) == [a]

class Fetcher:
    min_interval_seconds = 0

    def fetch(self, symbols, *, now):
        assert "300308" in symbols and "HK00981" in symbols and "HK00939" not in symbols
        return {s: RealtimeQuote(symbol=s, name=s, price=50, change_pct=0.2, provider_timestamp=now.isoformat(),
                                 fetched_at=now.isoformat(), stale_seconds=0, is_stale=False, source="fake")
                for s in symbols}

with tempfile.TemporaryDirectory() as folder:
    d = Path(folder)
    now = datetime(2026, 12, 30, 9, 31, tzinfo=timezone(timedelta(hours=8)))
    hk.update(scope="watchlist", review_complete=True, action="conditional_buy",
              eligible_for_intraday_review=True, research_status="actionable")
    (d/"latest").write_text(json.dumps(dict(generated_at=(now-timedelta(hours=14)).isoformat(), review_complete=True,
        human_confirmation_required=True, safe_to_push=True, auto_order_enabled=False, simulation_only=True,
        candidates=[hk])))
    res = run_session(stocks="300308,HK00981", end_at=now+timedelta(minutes=4), database_path=d/"db",
                      state_path=d/"state", report_path=d/"report", candidate_plans_path=d/"latest",
                      fetcher=Fetcher(), phase_resolver=lambda *a: "intraday", clock=lambda: now,
                      notification_sender=lambda **kw: True, max_cycles=1)
    assert res.quote_cycles == 1 and res.report_path.exists()
    assert json.loads(res.state_path.read_text())["updated_at"] == now.isoformat()
"""], cwd=Path(__file__).resolve().parents[1], check=True)


def test_stale_restore_is_not_heartbeat(tmp_path):
    now = datetime(2026, 12, 30, 9, 22, tzinfo=timezone(timedelta(hours=8)))
    path, marker = tmp_path / "state", tmp_path / "marker"
    marker.touch()
    os.utime(marker, (now.timestamp() - 60,) * 2)
    for start, expected in [(now, True), (now - timedelta(days=1), False),
                            (now - timedelta(minutes=10), False)]:
        path.write_text(json.dumps({"updated_at": now.isoformat(), "provider": {
            "integration_verification": {"started_at": start.isoformat()}}}))
        os.utime(path, (now.timestamp(),) * 2)
        assert health.fresh_heartbeat(path, marker, now, 300) is expected
        assert not health.fresh_heartbeat(path, marker, now + timedelta(minutes=6), 300)


def test_monitor_alert_precedes_wait_and_does_not_expose_token(monkeypatch):
    workflow = Path(".github/workflows/01-intraday-session.yml").read_text()
    assert workflow.index("intraday_health exit") < workflow.index('wait "$WATCHDOG_PID"')
    assert "openpyxl" in workflow and "intraday_health verify" in workflow
    sent = []
    monkeypatch.setattr(health, "send_pushplus", lambda **kw: sent.append(kw) or True)
    monkeypatch.setattr(sys, "argv", ["health", "exit", "23"])
    for key, value in {"PUSHPLUS_TOKEN": "mock-secret", "SESSION": "morning", "GITHUB_RUN_ID": "54321"}.items():
        monkeypatch.setenv(key, value)
    assert health.main("exit") == 0
    message, = sent
    assert "23" in message["title"] and "54321" in message["content"]
    assert "mock-secret" not in message["content"]


def test_abnormal_window_does_not_replace_single_day_return():
    news = {"title": "兰石重装603169龙虎榜数据12-29", "published_date": "2026-12-29",
            "snippet": "交易所2026年12月29日公布的交易公开信息显示，兰石重装上榜。"
                       "兰石重装当日收报6.91元，涨跌幅10.03%，换手率11.27%，成交额10.10亿。"
                       "异常期间12月28日至12月29日，期间涨幅21.02%，累计偏离值"}
    stock = {"code": "603169", "name": "兰石重装", "change_pct": 5, "price": 7, "amount": 1e9,
             "facts": {"snapshot_fetched_at": "2026-12-30T20:05:00+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [news]}}}
    sentence = "2026-12-29东方财富Choice龙虎榜显示当日收6.91元、涨跌幅10.03%、成交额10.10亿，异常期间12月28日至29日涨幅21.02%"
    assert not check(stock, sentence)
    assert not check(stock, sentence.replace("至29日", "至12月29日，期间"))
    for old, new in [("28日", "27日"), ("至29", "至30"), ("21.02", "10.03"),
                     ("10.03", "21.02"), ("涨幅21", "跌幅21"), ("10.10", "10.59")]:
        assert check(stock, sentence.replace(old, new))
    news["snippet"] = news["snippet"].replace("。异常", "。其他公司。异常")
    assert check(stock, sentence)


@pytest.mark.parametrize("prefix", [{"message": "unavailable"}, TimeoutError()])
def test_hkex_active_issuer_list(monkeypatch, prefix):
    import requests

    phases = []
    monkeypatch.setattr(evidence, "record_isolated_phase", phases.append)

    def exchange(url, params, *args, **kwargs):
        if url.endswith("prefix.do"):
            if isinstance(prefix, Exception):
                raise requests.ReadTimeout()
            return prefix
        if url.endswith(".json"):
            return [{"stockCode": "939", "stockId": 42}]
        assert params["stockId"] == "42"
        return {"recordCnt": "0", "result": "[]"}
    monkeypatch.setattr(evidence, "_exchange_json", exchange)
    index = evidence.exchange_announcement_index("HK00939", datetime(2026, 12, 30, 20), 3)
    assert index["query"]["total_announcements"] == 0
    assert phases[0] == "hkex_prefix" and phases[-2:] == ["hkex_active_list", "hkex_title_search"]
    from src.services.research_execution import _OFFICIAL_PHASES
    assert set(phases) <= _OFFICIAL_PHASES
    for rows in [[{"c": "00939", "i": 1}, {"c": "00939", "i": 2}], [{"c": "00938", "i": 42}],
                 [{"c": "00939", "stockCode": "00938", "i": 42}], [{"c": "00939"}]]:
        with pytest.raises(evidence.AnnouncementEvidenceError):
            evidence._hkex_stock_id(rows, "00939")


def test_hk_official_lookup_failure_blocks_new_and_imported_entries(tmp_path):
    failed = {"attempted": True, "status": "partial",
              "announcements": {"status": "unavailable", "coverage_reason": "lookup_failed"}}
    scan = _service(tmp_path, qwen=ReviewRecorder(), deepseek=ReviewRecorder(),
                    research_loader=lambda candidate: failed, config_overrides={"min_net_rr": 0.1}).run()
    assert scan["diagnostics"]["buy_funnel"]["candidate_rejection_reasons"]["hk_announcement_lookup_failed"]
    assert any(row["action"] == "conditional_buy" for row in scan["candidates"])
    assert all(row["action"] == "watch" for row in scan["candidates"] if row["code"].startswith("HK"))
    now = datetime.now(timezone.utc)
    item = dict(code="HK00939", review_complete=True, action="conditional_buy", scope="watchlist",
                eligible_for_intraday_review=True, research_status="actionable", research_evidence=failed)
    artifact = dict(simulation_only=True, auto_order_enabled=False, human_confirmation_required=True,
                    safe_to_push=True, review_complete=True, generated_at=now.isoformat(), candidates=[item])
    assert not _normalise_candidate_plan_payload(artifact, now=now)[0]
    failed["announcements"] = {"status": "no_results", "coverage_reason": "empty_index"}
    assert _normalise_candidate_plan_payload(artifact, now=now)[0]


def test_late_holdings_only_use_exact_cached_period(monkeypatch):
    adapter = AkshareFundamentalAdapter()
    calls = []

    def request(options):
        calls.append(options)
        frame = pd.DataFrame({"证券代码": [26.0, "000026.7", "000026.SH", "600001", "600001"],
                              "机构数": [5, 6, 7, 8, 9]})
        return frame, "fixture", []
    monkeypatch.setattr(adapter, "_call_df_candidates", request)
    assert not adapter.cached_institution("000026", "2026-09-30")["institution"]
    adapter._quarter_holdings("20263")
    assert adapter.cached_institution("000026", "2026-09-30")["institution"]["institution_count"] == 5
    assert not adapter.cached_institution("600001", "2026-09-30")["institution"]
    assert not adapter.cached_institution("000026", "2026-06-30")["institution"]
    assert len(calls) == 1
