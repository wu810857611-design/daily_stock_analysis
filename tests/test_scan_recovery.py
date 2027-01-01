"""Cross-session regressions for the December scan and close pipelines."""
from datetime import datetime, timedelta, timezone
import json

import pandas as pd
import pytest

from data_provider.fundamental_adapter import AkshareFundamentalAdapter
from scripts.intraday_session import _check_overnight_membership
from src.services import research_evidence as evidence
from src.services.decision_signal_service import DecisionSignalService
from src.services.review_fact_consistency import numeric_facts, validate_review_facts
from tests.test_market_scan_service import NOW, _service
from tests.test_review_buyback_prices import candidate, check


def test_intraday_refresh_changes_members_before_fetch(tmp_path):
    _service(tmp_path, qwen=None, deepseek=None).run_l1()
    requested = []

    def unavailable():
        raise TimeoutError()

    def fetch(codes):
        requested.extend(codes)
        return {"source": "tencent.hk_membership_batch", "as_of": NOW.isoformat(),
                "is_connect_universe": True, "requested_count": 2, "fresh_count": 1,
                "records": [dict(code="HK00700", name="腾讯控股", price=101,
                                 change_pct=1, volume=1000, amount=1000)]}
    service = _service(tmp_path, qwen=None, deepseek=None, hk_loader=unavailable,
                       hk_membership_loader=fetch, clock=lambda: NOW.replace(hour=10))
    service.hk_close_membership_loader = lambda day: {"HK00700", "HK01288"}
    diag = service.run_l1().diagnostics
    assert set(requested) == {"HK00700", "HK01288"}
    assert diag["hk_snapshot_coverage"]["missing_codes"] == ["HK01288"]


def test_overnight_membership_is_checked_without_disabling_mainland(monkeypatch):
    from src.services import hk_connect_membership as hk
    from src.services import research_execution as execution

    plans = [{"code": code} for code in ["000001", "HK01288", "HK02963"]]
    day = datetime(2026, 12, 29, 9, 20, tzinfo=timezone(timedelta(hours=8)))
    previous = day - timedelta(hours=13)
    monkeypatch.setattr(execution, "run_isolated", lambda f, *a, **k: f())
    monkeypatch.setattr(hk, "load_membership", lambda date: {"HK01288"})
    assert _check_overnight_membership(plans, previous, day) == plans[:2]

    def offline(*args):
        raise execution.ResearchCallError("TimeoutError")
    monkeypatch.setattr(hk, "load_membership", offline)
    assert _check_overnight_membership(plans, previous, day) == plans[:1]
    assert _check_overnight_membership(plans, day, day) == plans


def test_only_hk_history_reference_bridges_closed_days():
    base = datetime(2026, 12, 24, 12)
    expire = DecisionSignalService._history_bound_expires_at
    assert expire(created_at=base, horizon="3d", market="hk", metadata={}) == datetime(2026, 12, 28, 8)
    assert expire(created_at=base, horizon="3d", market="cn", metadata={}) == base + timedelta(days=3)
    assert expire(created_at=base, horizon="intraday", market="hk", metadata={}) < base + timedelta(days=1)


def test_quarterly_report_reuses_only_exact_rows_for_same_quarter(monkeypatch):
    calls = []
    adapter = AkshareFundamentalAdapter()

    def report(options):
        calls.append(options[0][1]["symbol"])
        return pd.DataFrame({"证券代码": ["300308", "300502"], "机构数": [12, 57]}), "fixture", []
    monkeypatch.setattr(adapter, "_call_df_candidates", report)
    for period in ["2026-09-30", "2026-06-30"]:
        for symbol, count in [("300308", 12), ("300502", 57)]:
            result = adapter.get_supplement(symbol, "institution", period)
            assert result["institution"] == {"report_date": period, "institution_count": count}
    assert calls == ["20263", "20262"]


def test_hk_wire_replay_keeps_prices_and_minutes_separate():
    wire = {"source": "财中社", "published_at": "2026-12-29T10:05:00+08:00", "published_date": "2026-12-29",
            "title": "药明生物(02269)早盘涨超4%",
            "snippet": "12月29日，药明生物早盘涨超4%，截至发稿，涨4.04%，报52.85港元，成交额2.54亿港元。"}
    stock = {"code": "HK02269", "name": "药明生物", "amount": 1843252237.55,
             "facts": {"snapshot_fetched_at": "2026-12-29T20:05:00+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [wire]}}}
    sentence = "财中社2026-12-29 10:05新闻记录盘中涨4.04%报52.85港元、成交额2.54亿港元，为盘中快照非收盘数据"
    assert not check(stock, sentence)
    for old, new in [("10:05", "11:05"), ("财中社", "另一家"), ("52.85", "52.86"),
                     ("2.54", "18.43"), ("4.04", "4.05"), ("为盘中快照非收盘数据", "为收盘数据")]:
        assert check(stock, sentence.replace(old, new))
    assert check(stock, "收盘成交额2.54亿港元")


def test_close_not_rounded_to_last_sessions_integer():
    stock = {"code": "600571", "price": 12.29, "facts": {"snapshot_fetched_at": "2026-12-29T20:05:00+08:00"}}
    for value in ("12", "12.00", "12.29"):
        review = {"numeric_facts": numeric_facts(stock), "facts": [f"2026-12-29收盘价{value}元"]}
        assert bool(validate_review_facts(review, stock, require_echo=True)) == (value != "12.29")


def test_buyback_distinguishes_dateline_and_execution_day():
    news = {"title": "小米集团-W：回购股份", "published_date": "2026-12-28",
            "snippet": "12月28日，小米集团-W（01810.HK）12月24日回购股份，每股价格介乎31.04至31.8港元。"}
    stock = candidate([news])
    assert not check(stock, "12月24日回购，成交价区间31.04–31.8 HKD")
    for day, low in [(28, "31.04"), (24, "31.05")]:
        assert check(stock, f"12月{day}日回购，成交价区间{low}–31.8 HKD")


@pytest.mark.parametrize("hk", [True, False])
def test_exchange_fallback_uses_exact_symbol_and_official_path(monkeypatch, hk):
    now = datetime(2026, 12, 29, 20)
    if hk:
        code = "HK00939"
        row = {"STOCK_CODE": "00939", "TITLE": "公告", "DATE_TIME": "29/12/2026 18:01",
               "FILE_LINK": "/listedco/listconews/sehk/2026/1229/2026122901234.pdf"}
        def exchange(url, params, *a, **kw):
            if url.endswith("prefix.do"):
                return {"stockInfo": [{"c": "00939", "i": 31}]}
            assert params["stockId"] == "31"
            return {"recordCnt": 1, "result": json.dumps([row])}
    else:
        code = "600571"
        row = {"SECURITY_CODE": code, "SSEDATE": "2026-12-29", "TITLE": "公告",
               "URL": "/disclosure/listedinfo/announcement/c/new/2026-12-29/abc.pdf"}
        def exchange(url, params, *a, **kw):
            return {"pageHelp": {"total": 1}, "result": [row]}
    monkeypatch.setattr(evidence, "_exchange_json", exchange)
    assert evidence.exchange_announcement_index(code, now, 3)["rows"][0]["代码"] == code.removeprefix("HK")
    row["STOCK_CODE" if hk else "SECURITY_CODE"] = "00002"
    with pytest.raises(evidence.AnnouncementEvidenceError):
        evidence.exchange_announcement_index(code, now, 3)


def test_holdings_busy_report_does_not_launch_another_download():
    adapter = AkshareFundamentalAdapter()
    with adapter._holdings_lock:
        result = adapter.get_supplement("300308", "institution", "2026-09-30")
    assert result["institution"] == {}
    assert "institution:report_pending" in result["errors"]


def test_hk_membership_recovers_when_query_and_xlsx_both_disconnect(monkeypatch):
    from src.services import hk_connect_membership as hk

    day = datetime(2026, 12, 29).date()

    def fetch(url, params, referer, *, binary=False):
        if "query.sse" in url or params.get("SHOWTYPE") == "xlsx":
            raise hk.requests.ConnectionError("connection reset")
        if "star.sse" in url:
            return """更新日期：2026-12-29<table>
            <tr><th>证券代码</th><th>英文简称</th><th>中文简称(参考)</th><th>品种</th></tr>
            <tr><td>01440</td><td>SH</td><td>公司</td><td>股票</td></tr></table>""".encode()
        return [{"data": [{"zqdm": "01440"}], "metadata": {
            "tabkey": "tab1", "catalogid": "SGT_GGTBDQD", "subname": day.isoformat(), "recordcount": 1}}]

    monkeypatch.setattr(hk, "_fetch", fetch)
    assert hk.load_membership(day) == {"HK01440"}


def test_historical_wire_requires_same_source_quote_currency_and_intraday_label():
    wire = {"source": "财中社", "published_at": "2026-12-29T10:05:00+08:00", "published_date": "2026-12-29",
            "title": "药明生物(02269)早盘涨超4%",
            "snippet": "12月29日，药明生物早盘涨超4%，截至发稿，涨4.04%，报52.85港元，成交额2.54亿港元。"}
    stock = {"code": "HK02269", "name": "药明生物", "amount": 1843252237.55, "momentum20": 0.2008,
             "facts": {"snapshot_fetched_at": "2026-12-31T10:27:20+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [wire]}}}
    claim = "2026-12-29财中社新闻：当日早盘涨4.04%报52.85港元、成交额2.54亿港元（盘中快照，非收盘数据）；20日涨幅约20.08%"
    assert not check(stock, claim)
    for old, new in [("29", "30"), ("财中社", "其他"), ("早盘", "午后"), ("4.04", "4.05"), ("52.85", "52.86"),
                     ("2.54", "18.43"), ("亿港元", "亿元"), ("非收盘数据", "收盘数据")]:
        assert check(stock, claim.replace(old, new))
    stock["research_evidence"]["announcements_and_news"]["items"].append(
        {**wire, "snippet": wire["snippet"].replace("2.54", "2.56")})
    assert check(stock, claim)


def test_listing_turnover_threshold_is_separate_from_actual_turnover():
    news = {"title": "日发精机002520龙虎榜数据(12-30)", "published_date": "2026-12-30",
            "snippet": "交易所2026年12月30日公布的交易公开信息显示，日发精机因成为日换手率达到20%的前5只证券上榜。"
                       "日发精机当日收报8.28元，涨跌幅-5.05%，偏离值34.91%，换手率34.91%，成交额21.39亿。"}
    stock = {"code": "002520", "name": "日发精机", "amount": 1843252237.55, "turnover_rate": 16.0,
             "facts": {"snapshot_fetched_at": "2026-12-31T10:27:20+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [news]}}}
    claim = "2026-12-30东方财富Choice数据新闻：当日收报8.28元、涨跌幅-5.05%、换手率34.91%、成交额21.39亿，因日换手率达20%上榜"
    assert not check(stock, claim)
    assert not check(stock, claim.replace("率达", "率达到"))
    for old, new in [("达20%", "达34.91%"), ("34.91%", "20%"), ("12-30", "12-29"), ("21.39", "18.43")]:
        assert check(stock, claim.replace(old, new))


def test_b_listing_quote_does_not_enter_a_share_news():
    from datetime import date
    from types import SimpleNamespace
    from src.services.scan_news_fallbacks import listing_news

    day = date(2026, 12, 30)
    for title, snippet in [("飞亚达B(200026)龙虎榜数据(12-30)", "收报6.5港元"),
                           ("飞亚达龙虎榜数据", "飞亚达Ｂ（２０００２６）当日收报6.5港元")]:
        assert listing_news(SimpleNamespace(title=title, snippet=snippet), "000026", "飞亚达",
                            day, day)[0] is None
    item = SimpleNamespace(title="飞亚达(000026)龙虎榜数据", snippet="当日收报12元")
    assert listing_news(item, "000026", "飞亚达", day, day)[0] is item
    item.title = "飞亚达11月18日龙虎榜数据"
    assert listing_news(item, "000026", "飞亚达", day, day) == (None, "outside_event_window")
