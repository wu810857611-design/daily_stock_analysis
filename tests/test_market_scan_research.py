import multiprocessing
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from src.search_service import SearchResponse, SearchResult, SearchService, SearXNGSearchProvider
from src.services.market_scan_research import ResearchBudget, ScanResearchCollector, meaningful
from src.services.research_execution import ResearchCallError


def hanging(*args, **kwargs):
    while True:
        time.sleep(0.05)


def financial(**kwargs):
    return pd.DataFrame([{"报告期": "2026-06-30", "净资产收益率": 18.2,
                          "营业收入同比": 10.0, "归母净利润": 123.0}])


def announcements(**kwargs):
    return pd.DataFrame([{"代码": "603259", "公告标题": "药明康德半年度报告",
                          "公告时间": datetime.now(timezone.utc).isoformat(),
                          "公告链接": "https://static.cninfo.com.cn/finalpage/fixture.pdf"}])


class Provider:
    is_available = True
    def __init__(self, name, callback):
        self.name, self.callback = name, callback
    def search(self, *args, **kwargs):
        return self.callback()


def no_news():
    return SearchResponse("fixture", [], "Fixture", success=True)


def news_error():
    return SearchResponse("fixture", [], "Fixture", success=False, error_message="provider unavailable")


@pytest.fixture
def configured(monkeypatch):
    import akshare as ak
    import src.services.alphasift_service as alpha
    monkeypatch.setattr("src.services.scan_news_fallbacks.rss_headlines", lambda *_: [])
    service = SearchService(searxng_public_instances_enabled=False)
    service._providers = [Provider("Fixture", no_news)]
    monkeypatch.setattr(alpha, "_get_dsa_search_service", lambda: service)
    monkeypatch.setattr("src.config.get_config", lambda: SimpleNamespace(
        fundamental_cache_ttl_seconds=20, fundamental_stage_timeout_seconds=0.5,
        fundamental_fetch_timeout_seconds=0.2, fundamental_retry_max=1,
        news_max_age_days=3, enable_fundamental_pipeline=True,
    ))
    monkeypatch.setattr(ak, "stock_financial_abstract", financial)
    monkeypatch.setattr(ak, "stock_financial_hk_analysis_indicator_em", lambda **kwargs: pd.DataFrame())
    monkeypatch.setattr(ak, "stock_financial_hk_report_em", lambda **kwargs: pd.DataFrame())
    monkeypatch.setattr(ak, "stock_financial_analysis_indicator", financial)
    # Optional fallback; the adapter also supports releases without this entry point.
    monkeypatch.setattr(ak, "stock_financial_abstract_ths", lambda **kwargs: pd.DataFrame(), raising=False)
    for name in ("stock_value_em", "stock_zh_valuation_baidu", "stock_hk_valuation_baidu", "stock_news_em"):
        monkeypatch.setattr(ak, name, lambda **kwargs: pd.DataFrame())
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt",
                        lambda *args: {"body_excerpt_available": False})
    monkeypatch.setattr("src.services.market_scan_research.szse_announcement_index", lambda *_: {"rows": []})
    monkeypatch.setattr(ak, "stock_zh_a_disclosure_report_cninfo", announcements)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", lambda code: "fixture")
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuers",
                        lambda offshore: {"00700" if offshore else "603259": "fixture"})
    def index(code, org_id, now, max_age_days):
        frame = ak.stock_zh_a_disclosure_report_cninfo(
            symbol=code[2:] if code.startswith("HK") else code,
            market="港股" if code.startswith("HK") else "沪深京", keyword="",
        )
        return {"rows": [{**row, "orgId": org_id} for row in frame.to_dict("records")],
                "query": {"symbol": code, "coverage": "latest_page_sample"}}
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", index)
    return ak, service


@pytest.fixture
def isolated_sources(configured, monkeypatch):
    """Allow for fork and cleanup across several real isolated calls on loaded runners.

    These cases verify recovered evidence. The deadline and process cleanup tests
    continue to exercise the original short budgets.
    """
    from src.config import get_config

    config = get_config()
    config.fundamental_stage_timeout_seconds = 2.0
    config.fundamental_fetch_timeout_seconds = 0.5
    monkeypatch.setattr("src.config.get_config", lambda: config)
    return configured


CANDIDATE = {"code": "603259", "name": "药明康德", "pe": 12,
             "_research_snapshot_source": "fixture_snapshot", "_research_snapshot_fetched_at": "2026-09-30T14:00:00+08:00"}


def test_first_fundamental_source_hangs_then_fallback_succeeds(configured, monkeypatch):
    ak, _ = configured
    monkeypatch.setattr(ak, "stock_financial_abstract", hanging)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["fundamentals"]["data"]["growth"]["data"]["roe"] == 18.2
    assert result["fundamentals"]["data"]["valuation"]["data"]["pe_ratio"] == 12
    assert any(event["error_class"] == "TimeoutError" for event in result["diagnostics"])
    assert any(event["result"] == "success" and "financial" in event["provider"] for event in result["diagnostics"])
    assert not multiprocessing.active_children()
    assert result["simulation_only"] and result["auto_order_enabled"] is False


def test_hanging_news_provider_advances_to_next_with_existing_news_filters(configured, monkeypatch):
    _, service = configured
    # The half-stage reserved for SearXNG must fit timeout, process-group
    # cleanup, and a second isolated call even on a busy CI runner. Budget
    # exhaustion has its own test; production settings are unchanged.
    from src.config import get_config
    config = get_config()
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 0.5
    monkeypatch.setattr("src.config.get_config", lambda: config)
    service._providers = [Provider("Hung", hanging), Provider("EmptySuccess", no_news)]
    result = ScanResearchCollector(5)(CANDIDATE)
    assert result["announcements_and_news"]["status"] == "no_results"
    assert not any(error == "news:provider_error" for error in result["errors"])
    assert any(event["provider"] == "Hung" and event["error_class"] == "TimeoutError" for event in result["diagnostics"])
    assert any(event["provider"] == "EmptySuccess" and event["result"] == "success" for event in result["diagnostics"])


def test_news_zero_results_differs_from_provider_failure(configured):
    _, service = configured
    assert ScanResearchCollector(2)(CANDIDATE)["announcements_and_news"]["status"] == "no_results"
    service._providers = [Provider("Failed", news_error)]
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements_and_news"]["status"] == "provider_error"
    assert "news:provider_error" in result["errors"]


def test_searxng_hanging_instance_does_not_block_next_instance(configured, monkeypatch):
    _, service = configured
    # Exercise failover, with time for the timed-out process to be reaped
    # before starting the second instance. Total-budget exhaustion is covered
    # separately; this fixture does not change production timeout settings.
    from src.config import get_config
    config = get_config()
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 0.5
    monkeypatch.setattr("src.config.get_config", lambda: config)
    provider = SearXNGSearchProvider(["https://hung.invalid", "https://working.invalid"])
    def instance(query, base_url, *args, **kwargs):
        if "hung" in base_url:
            hanging()
        return no_news()
    monkeypatch.setattr(provider, "_do_search", instance)
    service._providers = [provider]
    result = ScanResearchCollector(5)(CANDIDATE)
    assert result["announcements_and_news"]["status"] == "no_results"
    assert any(e["provider"] == "SearXNG:hung.invalid" and e["error_class"] == "TimeoutError"
               for e in result["diagnostics"])
    assert any(e["provider"] == "SearXNG:working.invalid" and e.get("fallback_result") == "recovered"
               for e in result["diagnostics"])


def test_bounded_searxng_discovery_retains_actual_cache_time(configured, monkeypatch):
    _, service = configured
    # This checks cache provenance, not deadline exhaustion. Leave enough time
    # for the real fork boundary on a busy runner; production budgets are not
    # changed, and timeout/fallback behavior has separate regressions.
    from src.config import get_config
    config = get_config()
    config.fundamental_stage_timeout_seconds = 2.0
    config.fundamental_fetch_timeout_seconds = 0.5
    monkeypatch.setattr("src.config.get_config", lambda: config)
    provider = SearXNGSearchProvider(use_public_instances=True)
    saved_at = time.time() - 4000
    def discover(cls):
        cls._public_instances_cache = (saved_at, ["https://fixture.invalid"])
        cls._public_instances_stale_retry_after = time.time() + 60
        return cls._public_instances_cache[1]
    monkeypatch.setattr(SearXNGSearchProvider, "_get_public_instances", classmethod(discover))
    monkeypatch.setattr(SearXNGSearchProvider, "_public_instances_cache", None)
    monkeypatch.setattr(SearXNGSearchProvider, "_public_instances_stale_retry_after", 0)
    monkeypatch.setattr(provider, "_do_search", lambda *args, **kwargs: no_news())
    service._providers = [provider]
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements_and_news"]["status"] == "no_results"
    assert SearXNGSearchProvider._public_instances_cache[0] == saved_at
    assert SearXNGSearchProvider._public_instances_stale_retry_after > time.time()


@pytest.mark.parametrize("change", [
    {"代码": "000001"}, {"公告链接": "https://static.cninfo.com.cn.evil.invalid/fixture.pdf"},
    {"公告时间": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()},
    {"公告时间": "unknown"}, {"公告时间": (datetime.now(timezone.utc) - timedelta(days=10)).isoformat()},
])
def test_announcement_identity_source_and_publication_time_are_checked(configured, monkeypatch, change):
    ak, _ = configured
    def invalid(**kwargs):
        frame = announcements()
        for key, value in change.items():
            frame[key] = value
        return frame
    monkeypatch.setattr(ak, "stock_zh_a_disclosure_report_cninfo", invalid)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements"]["items"] == []
    assert result["announcements_and_news"]["evidence_type"] != "official_announcement_index"


def test_official_index_is_preserved_without_claiming_document_review(configured):
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements"]["items"][0]["source"] == "cninfo"
    assert result["announcements"]["content_reviewed"] is False
    assert result["status"] == "partial"


@pytest.mark.parametrize(("code", "published", "expected"), [
    ("000100", "2026-11-14T00:00:00+08:00", "date"),
    ("000100", "2026-11-14T12:00:00+08:00", None),
    ("000100", "2026-11-13T00:00:00+08:00", None),
    ("000100", "2026-11-18T00:00:00+08:00", None),
    ("000100", "2026-11-17T18:00:00+08:00", None),
    ("HK00939", "2026-11-14T00:00:00+08:00", None),
])
def test_official_index_uses_calendar_boundary_only_for_mainland_date_markers(
    configured, monkeypatch, code, published, expected,
):
    from src.config import get_config
    from src.services.research_evidence import cninfo_announcement_index

    # This test exercises announcement dates, including worker result handoff.
    # Keep unrelated Yahoo requests and sub-second scheduling out of the fixture.
    config = get_config()
    config.enable_fundamental_pipeline = False
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 1.0
    monkeypatch.setattr("src.config.get_config", lambda: config)
    as_of = datetime.fromisoformat("2026-11-17T14:45:00+08:00")

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return as_of.astimezone(tz)

    def index_response(_url, query):
        assert query["seDate"] == "2026-11-14~2026-11-17"
        assert query["stock"] == f"{code.removeprefix('HK')},fixture"
        return {"totalAnnouncement": 1, "announcements": [{
            "secCode": code.removeprefix("HK"), "orgId": "fixture",
            "announcementTime": int(datetime.fromisoformat(published).timestamp() * 1000),
            "announcementTitle": "关于认购配套资金的公告", "announcementId": "1225672077",
        }]}

    def excerpt(url, candidate_code, _name):
        assert candidate_code == "000100"
        assert url == "https://static.cninfo.com.cn/finalpage/2026-11-14/1225672077.PDF"
        return {"body_excerpt_available": True, "excerpt": "证券代码 000100",
                "content_reviewed": False}

    monkeypatch.setattr("src.services.market_scan_research.datetime", FrozenDatetime)
    monkeypatch.setattr("src.services.research_evidence._cninfo_json", index_response)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", cninfo_announcement_index)
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", excerpt)
    result = ScanResearchCollector(5)({"code": code, "name": "测试公司"})["announcements"]
    assert result["query"]["returned_rows"] == 1
    if expected is None:
        assert result["status"] == "invalid_payload"
        assert result["rejected_rows"][0]["published_date"] == published
        assert result["items"] == []
    else:
        assert result["status"] == "partial"
        assert result["body_excerpt_count"] == 1
        assert result["items"][0]["publication_precision"] == expected
        assert result["items"][0]["content_reviewed"] is False


def test_dated_valuation_fallback_and_field_provenance(configured, monkeypatch):
    ak, _ = configured
    monkeypatch.setattr(ak, "stock_value_em", lambda **kwargs: pd.DataFrame([
        {"数据日期": (datetime.now() - timedelta(days=1)).date(), "PE(TTM)": 12.5, "市净率": 1.2},
        {"数据日期": (datetime.now() - timedelta(days=2)).date(), "PE(TTM)": 99, "市净率": 99},
    ]))
    result = ScanResearchCollector(2)({"code": "603259", "name": "药明康德"})
    block = result["fundamentals"]["data"]["valuation"]
    assert block["data"] == {"pe_ratio": 12.5, "pb_ratio": 1.2}
    assert block["field_provenance"]["pe_ratio"]["as_of"]
    assert "pe_ratio" not in result["missing_fields"]
    assert result["status"] == "partial"  # Ratios do not imply complete research.


def test_fresh_cache_age_cannot_revive_stale_valuation_data(configured, monkeypatch):
    ak, _ = configured
    monkeypatch.setattr(ak, "stock_value_em", lambda **kwargs: pd.DataFrame([
        {"数据日期": datetime.now().date(), "PE(TTM)": 12.5, "市净率": 1.2}
    ]))
    collector = ScanResearchCollector(2)
    candidate = {"code": "603259", "name": "药明康德"}
    collector(candidate)
    for key, (saved, fetched, value) in list(collector._cache.items()):
        if "stock_value_em" in key:
            collector._cache[key] = (saved, fetched, {"as_of": "2020-01-01", "data": {"pe_ratio": 999}})
    result = collector(candidate)
    assert result["fundamentals"]["data"]["valuation"]["data"]["pe_ratio"] == 12.5
    assert not any(e["result"] == "cache_hit" and "stock_value_em" in e["provider"] for e in result["diagnostics"])


def test_hk_info_timeout_does_not_discard_available_financial_statements(isolated_sources, monkeypatch):
    ticker = SimpleNamespace(get_info=hanging,
        quarterly_income_stmt=pd.DataFrame({pd.Timestamp("2026-06-30"): {"Total Revenue": 100, "Net Income": 20}}),
        quarterly_cashflow=pd.DataFrame({pd.Timestamp("2026-03-31"): {"Operating Cash Flow": 30}}))
    monkeypatch.setattr("yfinance.Ticker", lambda code: ticker)
    result = ScanResearchCollector(2)({"code": "HK00700", "name": "腾讯控股"})
    report = result["fundamentals"]["data"]["earnings"]["data"]["financial_report"]
    assert report["revenue"] == 100
    assert report["field_periods"]["revenue"] == "2026-06-30"
    assert report["field_periods"]["operating_cash_flow"] == "2026-03-31"
    assert any(e["provider"] == "yfinance:info:HK00700" and e["error_class"] == "TimeoutError"
               for e in result["diagnostics"])
    assert not multiprocessing.active_children()


def test_hk_scanner_does_not_invent_profit_from_quarterly_revenue_and_ttm_margin(monkeypatch):
    from data_provider.yfinance_fundamental_adapter import YfinanceFundamentalAdapter
    ticker = SimpleNamespace(get_info=lambda: {"profitMargins": .3, "currency": "HKD"},
        quarterly_income_stmt=pd.DataFrame({pd.Timestamp("2026-06-30"): {"Total Revenue": 100}}),
        quarterly_cashflow=pd.DataFrame())
    monkeypatch.setattr("yfinance.Ticker", lambda code: ticker)
    report = YfinanceFundamentalAdapter().get_fundamental_bundle("HK00700", financial_only=True)["earnings"]["financial_report"]
    assert report["net_profit_parent"] is None


def test_stale_valuation_advances_to_baidu_and_rejects_future_records(isolated_sources, monkeypatch):
    ak, _ = isolated_sources
    instant = datetime(2026, 11, 13, 0, 30, tzinfo=ZoneInfo("Asia/Shanghai"))

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz is not None else instant.replace(tzinfo=None)

    monkeypatch.setattr("src.services.market_scan_research.datetime", FixedDateTime)
    trade_date = instant.date()
    monkeypatch.setattr(ak, "stock_value_em", lambda **kwargs: pd.DataFrame([
        {"数据日期": trade_date - timedelta(days=10), "PE(TTM)": 50, "市净率": 8},
        {"数据日期": trade_date + timedelta(days=1), "PE(TTM)": 60, "市净率": 9},
    ]))
    monkeypatch.setattr(ak, "stock_zh_valuation_baidu", lambda **kwargs: pd.DataFrame([
        {"date": trade_date, "value": 12 if kwargs["indicator"] == "市盈率(TTM)" else 2}
    ]))
    collector = ScanResearchCollector(6)
    result = collector({"code": "603259", "name": "药明康德"})
    assert result["fundamentals"]["data"]["valuation"]["data"] == {"pe_ratio": 12, "pb_ratio": 2}
    assert any("stock_value_em:InvalidPayload" in error for error in result["errors"])
    assert not any("stock_value_em" in key for key in collector._cache)


def test_news_fallback_uses_identity_date_and_existing_admission_filters(configured, monkeypatch):
    ak, service = configured
    service._providers = [Provider("Failed", news_error)]
    def news(**kwargs):
        assert kwargs == {"symbol": "603259"}
        return pd.DataFrame([
            {"新闻标题": "药明康德发布研发业务更新", "新闻内容": "药明康德603259发布研发业务更新",
             "新闻链接": "https://finance.eastmoney.com/a/fixture.html", "文章来源": "东方财富",
             "发布时间": (datetime.now(ZoneInfo("Asia/Shanghai")) - timedelta(minutes=1)).isoformat()},
            {"新闻标题": "其他公司发布业务更新", "新闻内容": "与药明康德无关",
             "新闻链接": "https://finance.eastmoney.com/a/old.html", "发布时间": "2020-01-01"},
        ])
    monkeypatch.setattr(ak, "stock_news_em", news)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements_and_news"]["status"] == "partial"
    assert len(result["announcements_and_news"]["items"]) == 1
    assert result["announcements_and_news"]["provider"] == "Eastmoney"
    assert "news:provider_error" in result["errors"]  # Do not hide the primary fault.


def test_official_body_excerpt_does_not_claim_full_review(configured, monkeypatch):
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", lambda *args: {
        "excerpt": "药明康德公告内容摘录", "body_excerpt_available": True, "content_reviewed": False,
    })
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements"]["body_excerpt_count"] == 1
    assert result["announcements"]["content_reviewed"] is False
    assert result["announcements"]["items"][0]["fetched_at"]
    assert "announcement_body" not in result["missing_fields"]


@pytest.mark.parametrize("news_category,missing", [
    ("direct_company_news", None),
    ("eastmoney_after_failure", None),
    ("eastmoney_after_sector_news", None),
    ("eastmoney_without_direct_news", "news"),
    (None, "news"),
    ("sector_related_news", "news"),
    ("direct_company_news", "financial_report.roe"),
    ("direct_company_news", "announcement_body"),
])
def test_scan_research_cns1_excerpt_reaches_reviewers_with_truthful_coverage(
    configured, monkeypatch, tmp_path, news_category, missing,
):
    from data_provider.yfinance_fundamental_adapter import YfinanceFundamentalAdapter
    from src.config import get_config
    from src.services.market_scan_service import MARKET_HK
    from src.services.research_evidence import announcement_excerpt
    from tests.test_market_scan_service import ReviewRecorder, _history, _hk_snapshot, _service
    from tests.test_official_announcement_cid import cid_pdf, serve

    ak, service = configured
    config = get_config()
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 1.0
    monkeypatch.setattr("src.config.get_config", lambda: config)
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", announcement_excerpt)
    report = {"report_date": "2026-06-30", "revenue": 100.0, "net_profit_parent": 15.0,
              "operating_cash_flow": 17.0, "roe": 12.0}
    if missing == "financial_report.roe":
        report["roe"] = float("nan")
    monkeypatch.setattr(YfinanceFundamentalAdapter, "get_fundamental_bundle", lambda *_args, **_kwargs: {
        "growth": {"revenue_yoy": 10.0, "net_profit_yoy": 5.0}, "earnings": {"financial_report": report},
    })
    digit = 13673 if missing == "announcement_body" else 13672
    serve(monkeypatch, cid_pdf(ordering="CNS1", codes=(13667, 13673, 13672, digit)))

    def index(code, org_id, now, _max_age):
        date = now.date().isoformat()
        link = (f"https://www.cninfo.com.cn/new/disclosure/detail?stockCode=03988"
                f"&announcementId=1225663847&orgId={org_id}&announcementTime={date}")
        return {"rows": [{"代码": "03988", "orgId": org_id, "公告时间": now.isoformat(),
                          "公告标题": "股东会回执", "公告链接": link}],
                "query": {"symbol": code, "coverage": "latest_page_sample"}}

    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", index)
    news_from_fallback = bool(news_category and news_category.startswith("eastmoney_"))
    primary_category = {
        "eastmoney_after_failure": None,
        "eastmoney_after_sector_news": "sector_related_news",
        "eastmoney_without_direct_news": "sector_related_news",
    }.get(news_category, news_category)
    news = [SearchResult("原搜索结果", "公司经营动态", "https://example.com/news", "fixture",
                         published_date="2026-11-09", relevance_category=primary_category)] if primary_category else []
    monkeypatch.setattr(service, "search_stock_news", lambda *_args, **_kwargs: SearchResponse(
        "中国银行", news, "Fixture", success=bool(news),
    ))
    if news_from_fallback:
        today = datetime.now().date()
        valid_url = "https://finance.eastmoney.com/a/direct.html"

        def eastmoney_news(symbol):
            assert symbol == "中国银行"
            rows = [
                ("另一家银行发布业绩", today, "https://finance.eastmoney.com/a/other.html"),
                ("中国银行发布旧业绩", today - timedelta(days=8), "https://finance.eastmoney.com/a/old.html"),
                ("中国银行未来财报", today + timedelta(days=2), "https://finance.eastmoney.com/a/future.html"),
            ]
            if missing != "news":
                rows.append(("中国银行(03988.HK)发布三季报", today, valid_url))
            return pd.DataFrame([
                {"新闻标题": title, "发布时间": stamp.isoformat(), "新闻链接": url, "文章来源": "测试媒体"}
                for title, stamp, url in rows
            ])

        monkeypatch.setattr(ak, "stock_news_em", eastmoney_news)
    snapshot = _hk_snapshot(include_non_connect=False)
    snapshot["records"] = [{**snapshot["records"][0], "代码": "03988",
                            "名称": "中国银行-W" if news_from_fallback else "中国银行",
                            "市盈率-动态": 6.0, "市净率": 0.6}]
    history, history_source = _history("HK03988", 90)
    history["high"] = history["close"] * 1.02
    history["low"] = history["close"] * 0.98
    qwen, deepseek = ReviewRecorder("watch"), ReviewRecorder("watch")
    result = _service(tmp_path, qwen=qwen, deepseek=deepseek, hk_loader=lambda: snapshot,
                      history_loader=lambda *_args: (history, history_source),
                      config_overrides={"enabled_markets": (MARKET_HK,), "final_top_n": 1},
                      research_loader=ScanResearchCollector(6)).run()

    candidate, = result["candidates"]
    research = candidate["research_evidence"]
    body_available = missing != "announcement_body"
    assert research["status"] == ("complete" if missing is None else "partial")
    assert research["missing_fields"] == ([missing] if missing else [])
    assert research["announcements"]["body_excerpt_count"] == int(body_available)
    assert result["diagnostics"]["buy_funnel"]["research_complete_count"] == int(missing is None)
    if news_from_fallback:
        news_evidence = research["announcements_and_news"]
        if missing == "news":
            assert news_evidence["fallback_status"] == "no_results"
            assert news_evidence["provider"] == "Fixture"
        else:
            assert news_evidence["provider"] == "Eastmoney"
            assert [item["url"] for item in news_evidence["items"]] == [valid_url]
            if not news:
                assert "news:provider_error" in research["errors"]
    elif primary_category == "direct_company_news":
        assert "fallback_status" not in research["announcements_and_news"]
    for reviewer in (qwen, deepseek):
        payload, = reviewer.calls[0]
        official = payload["facts"]["official_announcements"]
        assert official["content_reviewed"] is False
        item, = official["items"]
        assert "body_diagnostics" not in item
        if body_available:
            assert "股份代號：3988" in item["excerpt"]
            assert payload["data_availability"]["announcements"] == "partial"
        else:
            assert item["body_status"] == "announcement_document_identity_mismatch"
            assert "excerpt" not in item
    if not news and not news_from_fallback:
        assert candidate["data_quality"] == 0.85


def test_terminal_document_uses_remaining_stage_without_reserving_unused_fallback(configured, monkeypatch):
    ak, _ = configured
    from src.config import get_config
    config = get_config()
    config.enable_fundamental_pipeline = False
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 2.0
    monkeypatch.setattr("src.config.get_config", lambda: config)
    def slow_index(**kwargs):
        time.sleep(1.0)
        return announcements(**kwargs)
    def slow_body(*args):
        time.sleep(1.2)
        return {"body_excerpt_available": True, "content_reviewed": False, "excerpt": "正式公告摘录"}
    monkeypatch.setattr(ak, "stock_zh_a_disclosure_report_cninfo", slow_index)
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", slow_body)
    result = ScanResearchCollector(5)(CANDIDATE)
    assert result["announcements"]["body_excerpt_count"] == 1
    events = [e for e in result["diagnostics"] if e["stage"] == "announcements"]
    body = events[-1]
    assert body["provider"].startswith("official_document:") and body["result"] == "success"
    assert 1.2 < body["timeout_budget"] <= 2.0
    assert sum(e["elapsed"] for e in events) < 3.0
    assert result["announcements"]["content_reviewed"] is False
    assert not multiprocessing.active_children()


def test_terminal_call_still_obeys_original_request_cap_and_kills_hung_worker():
    events = []
    budget = ResearchBudget(1.0, "603259", "announcements", events, request_timeout=0.15)
    with pytest.raises(ResearchCallError, match="TimeoutError"):
        budget.call(hanging, "official_document:fixture", reserve_for_fallback=False)
    assert events[-1]["timeout_budget"] == 0.15
    assert not multiprocessing.active_children()


def test_collector_passes_verified_index_as_https_pdf_and_keeps_both_sources(configured, monkeypatch):
    ak, _ = configured
    date = datetime.now().strftime("%Y-%m-%d")
    index = ("http://www.cninfo.com.cn/new/disclosure/detail?stockCode=603259"
             f"&announcementId=1225599531&orgId=fixture&announcementTime={date}")
    expected = f"https://static.cninfo.com.cn/finalpage/{date}/1225599531.PDF"
    monkeypatch.setattr(ak, "stock_zh_a_disclosure_report_cninfo", lambda **kwargs: pd.DataFrame([{
        "代码": "603259", "公告标题": "药明康德公告", "公告时间": date, "公告链接": index,
    }]))
    def excerpt(url, code, name):
        assert url == expected and code == "603259" and name == "药明康德"
        return {"document_source": url, "excerpt": "药明康德公告摘录",
                "body_excerpt_available": True, "content_reviewed": False}
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", excerpt)
    result = ScanResearchCollector(2)(CANDIDATE)
    item = result["announcements"]["items"][0]
    assert item["url"] == index and item["document_source"] == expected
    assert result["announcements"]["body_excerpt_count"] == 1
    assert result["announcements"]["content_reviewed"] is False
    assert "announcement_body" not in result["missing_fields"]
    assert result["status"] == "partial"


def test_successful_cache_retains_fetch_time_and_expires(configured):
    collector = ScanResearchCollector(2)
    collector(CANDIDATE)
    again = collector(CANDIDATE)
    assert any(event["result"] == "cache_hit" and event["fetched_at"] for event in again["diagnostics"])
    collector._cache = {key: (saved - 25, fetched, value) for key, (saved, fetched, value) in collector._cache.items()}
    after_expiry = collector(CANDIDATE)
    assert not any(event["result"] == "cache_hit" for event in after_expiry["diagnostics"])


def test_symbol_total_budget_stops_before_later_sources_and_next_symbol_continues(configured, monkeypatch):
    ak, _ = configured
    monkeypatch.setattr(ak, "stock_financial_abstract", hanging)
    monkeypatch.setattr(ak, "stock_financial_analysis_indicator", hanging)
    start = time.monotonic()
    first = ScanResearchCollector(2)({**CANDIDATE, "_research_timeout_seconds": 0.7})
    assert time.monotonic() - start < 1.2
    assert first["fundamentals"]["data"]["growth"]["status"] == "unavailable"
    assert first["announcements"]["items"] == []
    monkeypatch.setattr(ak, "stock_financial_abstract", financial)
    second = ScanResearchCollector(2)(CANDIDATE)
    assert second["fundamentals"]["data"]["growth"]["data"]["roe"] == 18.2


def test_hard_timeout_does_not_consume_shared_manager_pool(configured, monkeypatch):
    ak, _ = configured
    monkeypatch.setattr(ak, "stock_financial_abstract", hanging)
    collector = ScanResearchCollector(2)
    for _ in range(10):
        result = collector(CANDIDATE)
        assert not any("worker pool exhausted" in str(event) for event in result["diagnostics"])
        assert meaningful(result["fundamentals"]["data"]["growth"]["data"])
    assert not multiprocessing.active_children()


def test_retry_is_bounded_and_diagnostic(configured):
    events = []
    budget = ResearchBudget(0.7, "603259", "news", events, retry_max=99, request_timeout=0.2)
    def transient():
        return SearchResponse("fixture", [], "RateLimited", success=False, error_message="429 rate limited")
    with pytest.raises(ResearchCallError, match="TransientProviderError"):
        budget.call(transient, "RateLimited")
    assert [event["attempt"] for event in events] == [1, 2]


def test_metadata_and_null_fields_do_not_count_as_research():
    assert not meaningful({"valuation": {"status": "partial", "data": {"pe": None, "pb": None}}})
    assert not meaningful({"currency": "CNY", "field_sources": {"roe": "fixture"}, "units": {"roe": "%"}})
    assert meaningful({"data": {"roe": 0}})


def test_financial_abstract_date_columns_become_a_dated_report(configured, monkeypatch):
    ak, _ = configured
    def vertical(**kwargs):
        return pd.DataFrame({"指标": ["营业收入同比", "净资产收益率", "归母净利润"],
                             "2026-06-30": [12.3, 18.2, 123.0], "2025-12-31": [8.0, 15.0, 100.0]})
    monkeypatch.setattr(ak, "stock_financial_abstract", vertical)
    result = ScanResearchCollector(2)(CANDIDATE)
    data = result["fundamentals"]["data"]
    assert data["growth"]["data"]["roe"] == 18.2
    assert data["earnings"]["data"]["financial_report"]["report_date"] == "2026-06-30"


def test_nonempty_but_useless_financial_table_advances_to_fallback(configured, monkeypatch):
    ak, _ = configured
    def invalid(**kwargs):
        return pd.DataFrame([{"报告期": "2026-06-30", "净资产收益率": None}])
    monkeypatch.setattr(ak, "stock_financial_abstract", invalid)
    collector = ScanResearchCollector(2)
    result = collector(CANDIDATE)
    assert result["fundamentals"]["data"]["growth"]["data"]["roe"] == 18.2
    assert "fundamentals:stock_financial_abstract:InvalidPayload" in result["errors"]
    assert not any(":invalid:" in key for key in collector._cache)
    assert any(event["error_class"] == "InvalidPayload" for event in result["diagnostics"])
    assert any(event.get("fallback_result") == "recovered" for event in result["diagnostics"])


def test_hk_announcement_query_is_issuer_scoped_and_exact_code_checked(configured, monkeypatch):
    ak, _ = configured
    def hk(**kwargs):
        assert kwargs["symbol"] == "00700"
        assert kwargs["market"] == "港股" and kwargs["keyword"] == ""
        frame = announcements()
        frame["代码"] = "00700"
        frame["公告链接"] = "https://www.hkexnews.hk/listedco/fixture.pdf"
        return frame
    monkeypatch.setattr(ak, "stock_zh_a_disclosure_report_cninfo", hk)
    monkeypatch.setattr("data_provider.yfinance_fundamental_adapter.YfinanceFundamentalAdapter.get_fundamental_bundle",
                        lambda self, code, **kwargs: {"growth": {"roe": 18.2}})
    result = ScanResearchCollector(2)({"code": "HK00700", "name": "腾讯控股"})
    assert result["announcements"]["items"][0]["url"].startswith("https://www.hkexnews.hk/")


def test_exact_issuer_is_cached_in_parent_across_isolated_candidates(configured):
    collector = ScanResearchCollector(2)
    collector(CANDIDATE)
    again = collector(CANDIDATE)
    assert any(e["provider"] == "cninfo:issuer_lookup:603259" and e["result"] == "cache_hit"
               for e in again["diagnostics"])


def test_missing_issuer_never_falls_back_to_an_unscoped_company_search(configured, monkeypatch):
    from src.services.research_evidence import AnnouncementEvidenceError
    def missing(code):
        raise AnnouncementEvidenceError("announcement_issuer_lookup_no_exact_match")
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", missing)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuers", lambda offshore: {})
    def forbidden(*args):
        raise AssertionError("An unknown issuer must not query announcements")
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", forbidden)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert "announcements:announcement_issuer_not_found" in result["errors"]
    assert result["announcements"]["status"] == "unavailable"


def test_rejected_index_row_keeps_identity_and_original_fields(configured, monkeypatch):
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", lambda *args: {
        "rows": [{**announcements().to_dict("records")[0], "代码": "603259", "orgId": "wrong"}],
        "query": {"coverage": "latest_page_sample"},
    })
    result = ScanResearchCollector(2)(CANDIDATE)
    block = result["announcements"]
    assert block["status"] == "invalid_payload" and not block["items"]
    assert block["rejected_rows"][0]["reason"] == "identity_mismatch"
    assert block["rejected_rows"][0]["title"] == "药明康德半年度报告"


def test_rejected_pdf_diagnostics_reach_candidate_artifact(configured, monkeypatch):
    from src.config import get_config
    from src.services.research_evidence import AnnouncementEvidenceError

    config = get_config()
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 1.0
    monkeypatch.setattr("src.config.get_config", lambda: config)
    evidence = {"document_source": "https://static.cninfo.com.cn/finalpage/fixture.pdf",
                "document_sha256": "a" * 64, "document_bytes": 123,
                "extracted_characters": 100, "header_excerpt": "另一家公司的正文"}
    def rejected(*args):
        raise AnnouncementEvidenceError("announcement_document_identity_mismatch", evidence)
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", rejected)
    result = ScanResearchCollector(5)(CANDIDATE)
    item = result["announcements"]["items"][0]
    assert item["body_status"] == "announcement_document_identity_mismatch"
    assert item["body_diagnostics"] == evidence
    assert "announcement_body" in result["missing_fields"]
    assert result["status"] == "partial"
    assert any(e.get("evidence_diagnostics") == evidence for e in result["diagnostics"])


def test_actual_https_index_transport_integrates_with_parent_cache(configured, monkeypatch, tmp_path):
    from contextlib import nullcontext
    import json
    from src.config import get_config
    from src.services import research_evidence

    # This test verifies successful subprocess transport and parent-cache reuse;
    # the isolated timeout test below covers a hung upstream separately.
    config = get_config()
    config.fundamental_stage_timeout_seconds = 3.0
    config.fundamental_fetch_timeout_seconds = 1.0
    monkeypatch.setattr("src.config.get_config", lambda: config)

    calls = tmp_path / "http_calls.jsonl"
    def response(payload):
        return nullcontext(SimpleNamespace(status_code=200, raise_for_status=lambda: None,
            iter_content=lambda size: [json.dumps(payload).encode()]))
    def record(kind, value):
        with calls.open("a") as handle:
            handle.write(json.dumps([kind, value]) + "\n")
    def get(url, **kwargs):
        raise AssertionError("Successful exact lookup must not download the bulk map")
    def post(url, **kwargs):
        if url.endswith("/topSearch/query"):
            code = kwargs["data"]["keyWord"]
            record("lookup", code)
            return response([{"code": code, "orgId": "fixture", "category": "A股"}])
        record("index", kwargs["data"]["stock"])
        return response({"totalAnnouncement": 1, "announcements": [{
            "secCode": kwargs["data"]["stock"].split(",")[0], "orgId": "fixture",
            "announcementId": "123456", "announcementTitle": "正式公告",
            "announcementTime": int((datetime.now(timezone.utc) - timedelta(hours=1)).timestamp() * 1000),
        }]})
    monkeypatch.setattr("requests.get", get)
    monkeypatch.setattr("requests.post", post)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", research_evidence.cninfo_issuer)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuers", research_evidence.cninfo_issuers)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", research_evidence.cninfo_announcement_index)
    collector = ScanResearchCollector(8)
    for code in ("603259", "603259", "300473"):
        result = collector({**CANDIDATE, "code": code})
        assert result["announcements"]["items"]
        assert result["announcements"]["query"]["symbol"] == code
        assert result["announcements"]["content_reviewed"] is False
    recorded = [json.loads(line) for line in calls.read_text().splitlines()]
    assert recorded == [["lookup", "603259"], ["index", "603259,fixture"],
                        ["lookup", "300473"], ["index", "300473,fixture"]]


def test_szse_official_index_reaches_verified_document_without_cninfo_lookup(configured, monkeypatch):
    import json
    from contextlib import nullcontext
    from src.services import research_evidence

    day = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    path = f"/disc/disk03/finalpage/{day}/3e4ddfd3-7c46-4525-bf9b-de88a0040960.PDF"

    def post(url, *, json, **kwargs):
        assert url == "https://www.szse.cn/api/disc/announcement/annList"
        assert json["stock"] == ["300085"] and not kwargs["allow_redirects"]
        return nullcontext(SimpleNamespace(status_code=200, raise_for_status=lambda: None,
            iter_content=lambda _: [payload]))

    payload = json.dumps({"announceCount": 2, "data": [
        {"secCode": ["000001"], "publishTime": day, "attachPath": path, "title": "其他公司"},
        {"secCode": ["300085"], "publishTime": day, "attachPath": path, "title": "银之杰：担保公告"},
    ]}).encode()
    monkeypatch.setattr("requests.post", post)
    monkeypatch.setattr("src.services.market_scan_research.szse_announcement_index",
                        research_evidence.szse_announcement_index)

    def excerpt(url, code, name):
        assert url == f"https://disc.static.szse.cn{path}"
        assert (code, name) == ("300085", "银之杰")
        return {"body_excerpt_available": True, "excerpt": "担保期限及金额见原文"}

    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", excerpt)
    result = ScanResearchCollector(5)({**CANDIDATE, "code": "300085", "name": "银之杰"})
    item, = result["announcements"]["items"]
    assert item["source"] == "szse" and item["body_excerpt_available"]
    assert result["announcements"]["body_excerpt_count"] == 1
    assert not any(event.get("provider", "").startswith("cninfo:") for event in result["diagnostics"])


def test_exact_issuer_timeout_uses_original_bounded_map_fallback(configured, monkeypatch):
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", hanging)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert result["announcements"]["items"]
    assert "announcement_issuer_lookup:TimeoutError" in result["errors"]
    issuer_calls = [event for event in result["diagnostics"]
                    if event["provider"] == f"cninfo:issuer_lookup:{CANDIDATE['code']}"]
    assert len(issuer_calls) == 1
    # The 0.5-second stage reserves two thirds for directory, index and PDF.
    assert 0 < issuer_calls[0]["timeout_budget"] <= round(0.5 / 3, 3)
    assert any(e["provider"] == "cninfo:issuers:szse" and e.get("fallback_result") == "recovered"
               for e in result["diagnostics"])
    assert not multiprocessing.active_children()


def test_conflicting_exact_issuer_is_not_bypassed_by_map_fallback(configured, monkeypatch):
    from src.services.research_evidence import AnnouncementEvidenceError
    def ambiguous(code):
        raise AnnouncementEvidenceError("announcement_issuer_identity_ambiguous")
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", ambiguous)
    result = ScanResearchCollector(2)(CANDIDATE)
    assert not result["announcements"]["items"]
    assert "announcements:announcement_issuer_identity_ambiguous" in result["errors"]
    assert not any(e["provider"].startswith("cninfo:issuers:") for e in result["diagnostics"])


@pytest.mark.parametrize("code,name,title,snippet,direct", [
    ("002376", "新北洋", "计算机设备概念盘中走强，板块三季度利润端业绩持续兑现",
     "相关成分股中，维宏股份（300508）上涨13.78%，新北洋（002376）上涨9.96%", False),
    ("003006", "百亚股份", "强势股追踪 主力资金连续5日净流入124股",
     "主力资金净流入个股排名 证券代码 证券简称 003006 百亚股份 39 36.28", False),
    ("003006", "百亚股份", "强势股追踪 主力资金连续5日净流入128股",
     "主力资金净流入个股排名 证券代码 证券简称 003006 百亚股份 40 37.98", False),
    ("003006", "百亚股份", "美容护理行业今日跌1.02%，主力资金净流入6924.78万元",
     "美容护理行业资金流向排名 003006 百亚股份 0.26 10.08 9861.10", False),
    ("003006", "百亚股份", "美容护理行业盘中走强，多家公司发布公告",
     "百亚股份（003006）上涨0.26%，其他公司宣布回购股份", False),
    ("003006", "百亚股份", "美容护理行业盘中走强，多家公司发布公告",
     "百亚股份（003006）宣布回购股份，其他公司上涨0.26%", True),
    ("HK00939", "建设银行", "建设银行将召开临时股东会",
     "建设银行公告称，公司将召开临时股东会", True),
    ("HK01810", "小米集团-W", "小米集团-W(01810.HK)回购股份",
     "小米集团-W公告显示，公司已回购165.5万股", True),
    ("HK09999", "网易", "“蔚小理”、百度、网易、美团、阿里、京东，集体下跌",
     "热门股中，蔚来、小鹏集团、理想汽车齐跌；百度集团、网易、哔哩哔哩、美团、京东集团等集体下跌。", False),
    ("HK09999", "网易", "港股收评：恒指、恒科集体收跌；网易、腾讯集体飘绿",
     "热门个股方面，智谱、中芯国际联想集体上涨；比亚迪股份、美团、网易、理想汽车、腾讯、小米集体飘绿。", False),
    ("HK09999", "网易", "港股收评：恒指收跌；网易发布财报",
     "网易（09999.HK）披露三季报，腾讯下跌。", True),
    ("002520", "日发精机", "人形机器人概念板块行情向好 锋龙股份斩获四连板",
     "日发精机（002520.SZ）、天安新材（603725.SH）均实现两连板。", False),
    ("002520", "日发精机", "11月11日人形机器人概念板块震荡上行 锋龙股份拿下三连板",
     "日发精机（002520.SZ）封上涨停，兆丰股份（300695.SZ）等个股纷纷跟涨。", False),
    ("300607", "拓斯达", "人形机器人板块走势持续上行 瑞迪智驱等个股涨停",
     "亿嘉和（603666.SH）、宁波东力（002164.SZ）、拓斯达（300607.SZ）等个股跟涨。", False),
    ("301551", "无线传媒", "AI漫剧概念走势活跃 文投控股录得4连板",
     "海看股份（301262.SZ）、无线传媒（301551.SZ）等个股跟涨。", False),
    ("300607", "拓斯达", "人形机器人板块走势持续上行，拓斯达披露季度财报",
     "拓斯达（300607.SZ）发布三季报，其他公司跟涨。", True),
    ("HK00857", "中国石油股份", "中国石油集团与中国大唐集团签署战略合作协议",
     "据中国石油报，中国石油集团董事长会见了中国大唐集团董事长。", False),
    ("HK00857", "中国石油股份", "中国石油集团召开碳达峰碳中和、新兴产业领导小组会议",
     "中国石油集团董事长主持会议并部署下一步工作。", False),
    ("HK00857", "中国石油股份", "中国石油集团（00857.HK）召开工作会议",
     "中国石油发布集团内部会议通知。", False),
    ("HK00857", "中国石油股份", "中国石油集团与中国大唐集团签署战略合作协议",
     "中国石油股份有限公司（00857.HK）披露本公司参与合作的具体安排。", True),
    ("HK00857", "中国石油股份", "中国石油集团召开工作会议",
     "中国石油（00857.HK）宣布本公司参与合作的具体安排。", True),
    ("HK00300", "美的集团", "午后A股消费龙头股持续上涨 美的集团股价创五年新高",
     "美的集团A股上涨超过3%，格力电器等个股走高。", False),
    ("HK00300", "美的集团", "港股科技股领涨，美的集团A股股价创五年新高",
     "美的集团A股股价上涨，港股科技指数同步走高。", False),
    ("000333", "美的集团", "午后A股消费龙头股持续上涨 美的集团股价创五年新高",
     "美的集团A股（000333.SZ）股价创五年新高。", True),
    ("600519", "贵州茅台", "港股市场回落，贵州茅台股价逆势上涨",
     "贵州茅台成交活跃。", True),
    ("HK00300", "美的集团", "A股家电龙头上涨，美的集团披露回购方案",
     "美的集团股份有限公司（00300.HK）披露回购方案。", True),
    ("HK00300", "美的集团", "汇丰控股在美的集团的H股好仓比例下降0.30%至9.04%",
     "香港交易所披露汇丰控股在美的集团的H股好仓比例下降。", True),
    ("HK02382", "舜宇光学科技", "腾讯，年内回购已耗资超320亿港元！港股龙头公司，回购潮！",
     "舜宇光学科技、瑞声科技、地平线机器人等陆续加入回购队伍。", False),
    ("HK02382", "舜宇光学科技", "港股评级汇总：兴业证券维持中国人民保险集团增持评级",
     "摩根大通维持舜宇光学科技（02382.HK）持有评级，目标价68港元。", True),
    # 2026-11-16 production archive cases, exercised through the Eastmoney fallback.
    ("HK00939", "建设银行", "银行板块逆势拉升 工商银行、建设银行等多股续创历史新高",
     "银行板块盘中逆势拉升，工商银行、建设银行、南京银行、成都银行创历史新高。", False),
    ("HK01398", "工商银行", "工商银行带头，“银伟达”屡创新高！行情要冲顶了吗？",
     "工商银行、南京银行、成都银行、杭州银行、青岛银行齐创历史新高。", False),
    ("301069", "凯盛新材", "【中证快报】11月15日中证投资资讯",
     "A股相关概念股有凯盛新材（301069）、金禾实业（002597）等。", False),
    ("HK02331", "李宁", "李宁、阿迪背后的代工厂龙行天下过会",
     "其中李宁长期为第一大客户，2025年销售收入占比约22.63%。", False),
    ("HK00939", "建设银行", "000533，5分钟由跌变涨停！建设银行，历史新高",
     "建设银行A股走强，盘中股价创出历史新高。", False),
    ("HK00939", "建设银行", "建设银行持续走强，股价再创新高",
     "建设银行股价再创历史新高，近一个月累计10个交易日刷新历史纪录。", False),
    ("HK01398", "工商银行", "A股午评：沪指跌0.39% 工商银行等多只银行股续创历史新高",
     "银行板块盘中逆势走强，工商银行、建设银行、南京银行创历史新高。", False),
    ("HK01398", "工商银行", "美的集团、长江电力、工商银行等集体历史新高！",
     "A股再次表现分化，工商银行、建设银行等创出历史新高。", False),
    ("600941", "中国移动", "通信行业资金流出榜：中际旭创等17股净流出资金超亿元",
     "通信行业资金流入榜 603118 共进股份 600941 中国移动 601728 中国电信。", False),
    ("HK00939", "建设银行", "建设银行乌鲁木齐一支行被罚30万元",
     "建设银行乌鲁木齐新华南路支行因信贷业务管理不到位被罚30万元。", True),
    ("HK02331", "李宁", "李宁回应BLG联名风衣售罄：已关注到旺盛需求",
     "李宁方面向媒体表示，公司关注到大家的旺盛需求。", True),
    ("HK02331", "李宁", "贝莱德在李宁H股的持股比例于11月11日从5.83%升至6.18%",
     "香港交易所披露李宁H股的持股比例变化。", True),
    ("002129", "TCL中环", "002129重大资产重组！下周3股解禁比例超50%（附股）",
     "TCL中环（002129）发布重大资产重组预案，拟收购中环领先65.80%股权。", True),
    ("HK00939", "建设银行", "建设银行H股（00939.HK）股价创历史新高",
     "建设银行H股盘中股价创新高。", True),
    ("HK00939", "建设银行", "建设银行A股创历史新高，建设银行披露业绩",
     "建设银行（00939.HK）披露三季度财报。", True),
    # Titles from 2026-11-17 production archives, with issuer/market facts retained.
    ("002843", "泰嘉股份", "逆市拉升！000521、002843双双涨停",
     "家电板块反复活跃，泰嘉股份直线拉涨停。消息面上，美的集团持续推进股份回购。", False),
    ("002843", "泰嘉股份", "泰嘉股份、长虹美菱双双涨停",
     "家电板块盘中异动，泰嘉股份和长虹美菱涨停。", False),
    ("002035", "华帝股份", "7000亿龙头，历史新高！000521、002035，直线涨停",
     "早盘家电板块异动，长虹美菱（000521）、华帝股份（002035）涨停打开。", False),
    ("002035", "华帝股份", "11月16日A股午间收盘：创业板指半日下挫超2% 多只银行股创历史新高",
     "家电板块异动拉升，长虹美菱（000521.SZ）、华帝股份（002035.SZ）冲高。", False),
    ("002843", "泰嘉股份", "SH600519、SZ002843触及涨停",
     "泰嘉股份（002843）公告称，公司新增一笔海外订单。", True),
    ("HK03808", "中国重汽", "港股午盘收盘：恒指上涨",
     "中国重汽（03808.HK）子公司在尼日利亚开业。", True),
    ("HK03808", "中国重汽", "中国重汽尼日利亚子公司正式开业",
     "中国重汽尼日利亚子公司在拉各斯开业。", True),
    ("000100", "TCL科技", "A股收盘：家电板块走强",
     "TCL中环拟收购中环领先，TCL科技（SZ000100，股价4.75元）承诺认购配套融资的20%到30%。", True),
    ("HK00939", "建设银行", "HK00939、01398.HK同步走强",
     "建设银行（00939.HK）股价上扬，北京银行公布年度分红。", False),
    ("HK00939", "建设银行", "HK00939（00939.HK）午后走强",
     "建设银行（00939.HK）股价上扬。", True),
    ("HK00939", "建设银行", "建设银行港股收盘股价上涨3%",
     "建设银行（00939.HK）股价上涨3%。", True),
    ("002889", "东方嘉盛", "东方嘉盛临近午盘直线涨停！芯片产业链异动拉升",
     "芯片产业链异动拉升，东方嘉盛002889直线涨停。电子板块多股涨停。", False),
    ("600619", "海立股份", "尾盘抄底资金进场，带动A股指数低位略有回弹",
     "九阳股份（002242）、海立股份（600619）、长虹美菱（000521）等涨停。", False),
    ("600408", "安泰集团", "今日19只股长线走稳 站上年线",
     "突破年线个股乖离率排名 证券代码 证券简称 今日涨跌幅 600408 安泰集团 10.03", False),
    ("002983", "芯瑞达", "今日54只个股突破半年线",
     "证券代码 证券简称 换手率 002226 江南化工 5.45 002983 芯瑞达 4.93", False),
    ("002983", "芯瑞达", "AI眼镜异动上行 瀛通通讯、芯瑞达涨停",
     "瀛通通讯（002861.SZ）、芯瑞达（002983.SZ）封上涨停板。", False),
    ("HK00857", "中国石油股份", "油煤双线走强，中国石油、陕西煤业涨超4%",
     "能源ETF标的指数成分股多数上涨：中国石油涨超4%，中国石化涨超3%。", False),
    ("600408", "安泰集团", "安泰集团{event_day}龙虎榜数据",
     "上交所披露，安泰集团600408因换手率达23.23%上榜，营业部净买入1.55亿元。", True),
    ("002535", "林州重机", "今日19只个股异动",
     "涨幅排名 证券代码 证券简称。林州重机（002535.SZ）公告称已收到行政处罚决定书。", True),
    ("002983", "芯瑞达", "芯瑞达（002983）涨停",
     "同行维信诺（002387）发布公告。芯瑞达（002983）午后涨停。", True),
])
def test_market_scan_roundup_mentions_do_not_fill_direct_news(
    isolated_sources, monkeypatch, code, name, title, snippet, direct,
):
    ak, service = isolated_sources
    service._providers = [Provider("Failed", news_error)]
    published = datetime.now(ZoneInfo("Asia/Shanghai")) - timedelta(minutes=1)
    title = title.format(event_day=published.strftime("%m月%d日"))
    monkeypatch.setattr(ak, "stock_news_em", lambda **kwargs: pd.DataFrame([{
        "新闻标题": title, "新闻内容": snippet, "新闻链接": "https://finance.eastmoney.com/a/test.html",
        "文章来源": "测试媒体", "发布时间": published.isoformat(),
    }]))
    result = ScanResearchCollector(6)({"code": code, "name": name})
    news = result["announcements_and_news"]
    assert news["fallback_diagnostics"]["Eastmoney"]["received"] == 1
    assert news["fallback_diagnostics"]["Eastmoney"]["admitted"] == int(direct)
    assert news["fallback_status"] == ("partial" if direct else "no_results")
    assert ("news" not in result["missing_fields"]) is direct
    assert bool(news["items"]) is direct


def test_secondary_issuer_headlines_after_empty_eastmoney(configured, monkeypatch):
    ak, service = configured
    service._providers = [Provider("Failed", news_error)]
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    monkeypatch.setattr(ak, "stock_news_em", lambda **_: pd.DataFrame([{
        "新闻标题": "其他公司事件", "新闻链接": "https://example.com/old",
        "发布时间": (now - timedelta(days=10)).isoformat(),
    }]))
    def feed(*_):
        def item(title, stamp, key):
            return SearchResult(title, "", "https://news.google.com/rss/articles/" + key, "测试媒体",
                                published_date=stamp.isoformat())
        return [
            item("药明康德发布季度业绩", now - timedelta(hours=1), "one"),
            item("药明康德公布分红计划", now + timedelta(minutes=10), "two"),
            item("其他公司发布季报", now - timedelta(hours=1), "three"),
        ]
    monkeypatch.setattr("src.services.scan_news_fallbacks.rss_headlines", feed)
    result = ScanResearchCollector(2)(CANDIDATE)
    news = result["announcements_and_news"]
    assert [item["title"] for item in news["items"]] == ["药明康德发布季度业绩"]
    assert news["items"][0]["headline_only"] and not news["items"][0]["snippet"]
    assert news["provider"] == "GoogleNewsRSS"
    assert news["fallback_diagnostics"]["Eastmoney"]["rejected"] == {"stale": 1}
    assert news["fallback_diagnostics"]["GoogleNewsRSS"] == {
        "received": 3, "admitted": 1, "rejected": {"future": 1, "no_issuer_headline": 1}}


def test_public_search_only_prefers_direct_news_and_tries_name_after_stale_code(configured, monkeypatch):
    ak, service = configured
    service._providers = [SearXNGSearchProvider(use_public_instances=True)]
    monkeypatch.setattr(service, "search_stock_news", lambda *a, **kw: pytest.fail("public search unnecessary"))

    def news(symbol):
        day = datetime.now(ZoneInfo("Asia/Shanghai")) - timedelta(days=10 if symbol == "603259" else 0)
        return pd.DataFrame([{"新闻标题": "药明康德发布季度业绩", "发布时间": day.date().isoformat(),
                              "新闻链接": "https://finance.eastmoney.com/a/one.html", "文章来源": "测试媒体"}])

    monkeypatch.setattr(ak, "stock_news_em", news)
    evidence = ScanResearchCollector(3)(CANDIDATE)
    block = evidence["announcements_and_news"]
    assert block["direct_news_available"] and block["provider"] == "EastmoneyName"
    assert block["fallback_diagnostics"]["Eastmoney"]["rejected"] == {"stale": 1}
    assert "news" not in evidence["missing_fields"]


def test_announcement_spare_budget_retains_news_stage(configured, monkeypatch):
    from src.config import get_config
    config = get_config()
    config.fundamental_stage_timeout_seconds = 8
    config.fundamental_fetch_timeout_seconds = 8
    monkeypatch.setattr("src.config.get_config", lambda: config)
    evidence = ScanResearchCollector(30)(CANDIDATE)
    lookup = next(e for e in evidence["diagnostics"] if e["provider"].startswith("cninfo:issuer_lookup:"))
    assert 3.9 <= lookup["timeout_budget"] <= 4
    assert any(e["stage"] == "news" for e in evidence["diagnostics"])


@pytest.mark.parametrize("case", ["valid", "wrong_issuer", "too_old", "overlap", "unavailable"])
def test_verified_empty_index_separates_older_context_from_current_coverage(configured, monkeypatch, case):
    from src.config import get_config
    config = get_config()
    config.enable_fundamental_pipeline = False
    config.fundamental_stage_timeout_seconds = 3
    config.fundamental_fetch_timeout_seconds = 1
    monkeypatch.setattr("src.config.get_config", lambda: config)
    now = datetime.now(ZoneInfo("Asia/Shanghai"))

    def index(code, org_id, end, days):
        if days == 3:
            return {"rows": [], "query": {"total_announcements": 0, "has_more": False}}
        assert days == 10 and end.date() == now.date() - timedelta(days=4)
        if case == "unavailable":
            raise ValueError("background lookup failed")
        age = {"too_old": 15, "overlap": 3}.get(case, 14)
        date = (now - timedelta(days=age)).date().isoformat()
        return {"rows": [{"代码": code, "orgId": "other" if case == "wrong_issuer" else org_id,
                          "公告时间": date, "公告标题": "历史公告",
                          "公告链接": "https://static.cninfo.com.cn/finalpage/fixture.pdf"}],
                "query": {"total_announcements": 1}}

    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", index)
    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt",
                        lambda *_: {"body_excerpt_available": True, "excerpt": "历史公告摘录"})
    evidence = ScanResearchCollector(6)(CANDIDATE)
    recent = evidence["announcements"]
    assert recent["status"] == "no_results" and recent["items"] == [] and not recent["body_excerpt_count"]
    assert "announcement_body" in evidence["missing_fields"] and evidence["status"] != "complete"
    older = evidence["historical_announcements"]
    assert older["content_reviewed"] is False and older["evidence_type"] == "historical_context_only"
    if case == "valid":
        assert older["body_excerpt_count"] == 1
    elif case == "unavailable":
        assert older["status"] == "unavailable" and any(
            error.startswith("historical_announcements:") for error in evidence["errors"])
    else:
        assert older["status"] == "invalid_payload" and not older["items"]


@pytest.mark.parametrize("case", ["valid", "wrong_code", "wrong_org", "wrong_period", "wrong_start",
                                  "future", "duplicate", "invalid_currency", "nonfinite"])
def test_hk_interim_fallback_requires_same_issuer_and_period(configured, monkeypatch, case):
    from src.services.research_evidence import hk_period_evidence

    ak, _ = configured
    indicator = dict(SECUCODE="02382.HK", SECURITY_CODE="02382", ORG_CODE="10080016", DATE_TYPE_CODE="002",
                     START_DATE="2026-01-01", REPORT_DATE="2026-06-30", CURRENCY="人民币",
                     OPERATE_INCOME=100, HOLDER_PROFIT=20, ROE_AVG=6, GROSS_PROFIT_RATIO=19.2,
                     OPERATE_INCOME_YOY=11.4, HOLDER_PROFIT_YOY=9.8)
    cash = {"证券代码": "02382.HK", "股票代码": "02382", "机构代码": "10080016", "报告期类型代码": "002",
            "报告期": "2026-06-30", "START_DATE": "2026-01-01", "项目代码": "003999", "项目名称": "经营业务现金净额", "金额": 30}
    cash.update({"wrong_code": {"股票代码": "02383"}, "wrong_org": {"机构代码": "888"},
                 "wrong_period": {"报告期": "2025-12-31"}, "wrong_start": {"START_DATE": "2026-03-01"},
                 "nonfinite": {"金额": float("inf")}}.get(case, {}))
    if case == "invalid_currency":
        indicator["CURRENCY"] = "unknown"
    monkeypatch.setattr(ak, "stock_financial_hk_analysis_indicator_em", lambda **kw: pd.DataFrame([indicator]))
    monkeypatch.setattr(ak, "stock_financial_hk_report_em",
                        lambda **kw: pd.DataFrame([cash] * (2 if case == "duplicate" else 1)))
    now = datetime(2026, 6 if case == "future" else 12, 16, tzinfo=ZoneInfo("Asia/Shanghai"))
    evidence = hk_period_evidence("HK02382", now)
    if case != "valid":
        assert not evidence
        return
    report = evidence["earnings"]["financial_report"]
    assert report["report_date"] == "2026-06-30" and report["net_profit_parent"] == 20
    assert report["currency"] == "CNY" and report["operating_cash_flow"] == 30
    assert report["period_basis"]["revenue"] == "interim_statement"
    assert evidence["growth"]["revenue_yoy"] == 11.4 and evidence["growth"]["gross_margin"] == 19.2


@pytest.mark.parametrize("recover", [True, False])
def test_hk_missing_statement_uses_verified_period_or_preserves_ttm(configured, monkeypatch, recover):
    ticker = SimpleNamespace(get_info=lambda: {"totalRevenue": 123, "netIncomeToCommon": 25},
                             quarterly_income_stmt=pd.DataFrame(), quarterly_cashflow=pd.DataFrame())
    monkeypatch.setattr("yfinance.Ticker", lambda code: ticker)
    def fallback(code, now):
        assert code == "HK00700"
        if not recover:
            raise TimeoutError()
        return {"earnings": {"financial_report": {"report_date": "2025-06-30", "revenue": 80}},
                "growth": {"revenue_yoy": 12}, "source_chain": ["dated_fixture"]}
    monkeypatch.setattr("src.services.market_scan_research.hk_period_evidence", fallback)
    data = ScanResearchCollector(4)({"code": "HK00700", "name": "腾讯控股", "pe": 10, "pb": 2})
    report = data["fundamentals"]["data"]["earnings"]["data"]["financial_report"]
    if recover:
        assert report["report_date"] == "2025-06-30" and report["revenue"] == 80
    else:
        assert report["report_date"] is None and report["revenue"] == 123
        assert "financial_report.report_date" in data["missing_fields"] and "hk_period:TimeoutError" in data["errors"]


@pytest.mark.parametrize("failure", ["index", "document", "other_document"])
def test_timeout_reuses_only_same_day_verified_background(configured, monkeypatch, failure):
    from src.config import get_config
    from src.services.market_scan_research import _previous_background

    config = get_config()
    config.enable_fundamental_pipeline = False
    config.fundamental_stage_timeout_seconds = 3
    config.fundamental_fetch_timeout_seconds = 1
    monkeypatch.setattr("src.config.get_config", lambda: config)
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    end = now - timedelta(days=4)
    day = end.date().isoformat()
    code = CANDIDATE["code"]
    query = {"symbol": code, "org_id": "fixture", "from": (now - timedelta(days=14)).date().isoformat(), "to": day}
    item = {"title": "历史公告", "published_date": end.isoformat(), "source": "cninfo",
            "url": f"https://www.cninfo.com.cn/new/disclosure/detail?stockCode={code}&announcementId=123&orgId=fixture&announcementTime={day}",
            "document_source": f"https://static.cninfo.com.cn/finalpage/{day}/123.PDF",
            "document_sha256": "a" * 64, "fetched_at": now.isoformat(),
            "body_excerpt_available": True, "excerpt": "历史公告摘录", "content_reviewed": False}
    block = {"evidence_type": "historical_context_only", "query": query, "items": [item]}
    previous = {"candidates": [{"code": code, "research_evidence": {"historical_announcements": block}}]}

    def index(code, org_id, end, days):
        if days == 3:
            return {"rows": [], "query": {"total_announcements": 0, "has_more": False}}
        if failure == "index":
            raise TimeoutError("historical index")
        url = item["url"] if failure == "document" else item["url"].replace("Id=123", "Id=456")
        return {"query": query, "rows": [{"代码": code, "orgId": org_id, "公告时间": day,
                                         "公告标题": item["title"], "公告链接": url}]}

    def timeout(*args):
        raise TimeoutError("PDF")

    monkeypatch.setattr("src.services.market_scan_research.announcement_excerpt", timeout)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_announcement_index", index)
    evidence = ScanResearchCollector(6, previous_scan=previous)(CANDIDATE)
    section = "historical_announcements" if failure == "index" else "historical_announcement_body"
    assert f"{section}:TimeoutError" in evidence["errors"]
    assert evidence["announcements"]["coverage_reason"] == "empty_index"
    if failure == "other_document":
        assert not evidence["historical_announcements"].get("reused_from_previous_scan")
        assert not evidence["historical_announcements"]["body_excerpt_count"]
        return
    assert evidence["historical_announcements"]["reused_from_previous_scan"]
    assert evidence["announcements"]["status"] == "no_results" and "announcement_body" in evidence["missing_fields"]
    for invalid in ({"url": item["url"].replace(code, "600001")}, {"source": "news"}, {"document_sha256": ""},
                    {"document_source": "https://example.org/a.pdf"}, {"published_date": now.isoformat()},
                    {"fetched_at": (now - timedelta(days=1)).isoformat()}, {"fetched_at": (now + timedelta(hours=1)).isoformat()}):
        assert _previous_background({**block, "items": [{**item, **invalid}]}, code, "fixture", now, end) is None
    assert _previous_background(block, code, "wrong", now, end) is None


@pytest.mark.parametrize("first_title,selected", [("董事会决议", 1), ("重大风险提示", 0)])
def test_szse_timeout_preserves_issuer_index_and_document_fallback(configured, monkeypatch, first_title, selected):
    from src.config import get_config
    from src.services import market_scan_research as research
    config = get_config()
    config.fundamental_stage_timeout_seconds = 2
    config.fundamental_fetch_timeout_seconds = 2
    monkeypatch.setattr("src.config.get_config", lambda: config)
    monkeypatch.setattr(research, "szse_announcement_index", hanging)
    day = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()

    def index(code, org, *_):
        assert (code, org) == ("300017", "fixture")
        rows = [{"代码": code, "orgId": org, "公告时间": day, "公告标题": title,
                 "公告链接": f"https://static.cninfo.com.cn/finalpage/{day}/{1000000000+n}.PDF"}
                for n, title in enumerate([first_title, "关于回购股份实施结果的公告"])]
        return {"rows": rows, "query": {"symbol": code}}

    def excerpt(url, code, name):
        assert str(1000000000 + selected) in url
        return {"body_excerpt_available": True, "excerpt": "本次回购已完成。"}

    monkeypatch.setattr(research, "cninfo_announcement_index", index)
    monkeypatch.setattr(research, "announcement_excerpt", excerpt)
    result = ScanResearchCollector(8)({**CANDIDATE, "code": "300017", "name": "网宿科技"})
    calls = [e for e in result["diagnostics"] if e["stage"] == "announcements"]
    assert calls[0]["timeout_budget"] <= 1 and calls[0]["error_class"] == "TimeoutError"
    assert result["announcements"]["body_excerpt_count"] == 1
    assert result["announcements"]["items"][0]["title"] == ("关于回购股份实施结果的公告" if selected else first_title)
    assert len([e for e in calls if e["provider"].startswith("official_document:")]) == 1
    assert any(e["stage"] == "news" for e in result["diagnostics"])


def test_pdf_full_title_requires_exact_official_heading():
    from src.services.research_evidence import _issuer_title_matches_header
    title = "天津百利特精电气股份有限公司2026年第一次临时股东会资料"
    header = "1\n天津百利特精电气股份有限公司\n2026 年第一次临时股东会资料\n二〇二六年十二月"
    assert _issuer_title_matches_header(title, header, "600468")
    for wrong in ("正文提到" + header, header.replace("第一次", "第二次"),
                  header.replace("特精", "其他"), header + "证券代码：600469"):
        assert not _issuer_title_matches_header(title, wrong, "600468")
    assert not _issuer_title_matches_header(title, header, "HK00468")


def test_prefer_matching_meeting_resolution_only(configured, monkeypatch):
    from src.services import market_scan_research as research
    day = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    titles = ["襄阳轴承：2026年第五次临时股东会法律意见", "襄阳轴承：2026年第四次临时股东会决议公告",
              "襄阳轴承：2026年第五次临时股东会决议公告"]

    def index(code, org, *_):
        return {"rows": [{"代码": code, "orgId": org, "公告时间": day, "公告标题": title,
                          "公告链接": f"https://static.cninfo.com.cn/finalpage/{day}/{1000000000+n}.PDF"}
                         for n, title in enumerate(titles)], "query": {"symbol": code}}

    monkeypatch.setattr(research, "cninfo_announcement_index", index)
    result = ScanResearchCollector(6)({**CANDIDATE, "code": "000678", "name": "襄阳轴承"})
    assert result["announcements"]["items"][0]["title"] == titles[2]


@pytest.mark.parametrize("same_day", [True, False])
def test_document_failure_can_use_only_a_separate_same_day_filing(isolated_sources, monkeypatch, same_day):
    from src.services import market_scan_research as research
    from src.services.research_evidence import AnnouncementEvidenceError

    def index(code, org, now, *_):
        rows = []
        for n in range(3):
            day = (now.date() - timedelta(days=int(not same_day and n > 0))).isoformat()
            rows.append({"代码": code, "orgId": org, "公告时间": day, "公告标题": f"公司公告{n}",
                         "公告链接": f"https://static.cninfo.com.cn/finalpage/{day}/{1000000000+n}.PDF"})
        return {"rows": rows, "query": {"symbol": code}}

    def excerpt(url, code, name):
        if url.endswith("1000000000.PDF"):
            raise AnnouncementEvidenceError("announcement_document_identity_mismatch")
        return {"body_excerpt_available": True, "excerpt": "第二份文件"}

    monkeypatch.setattr(research, "cninfo_announcement_index", index)
    monkeypatch.setattr(research, "announcement_excerpt", excerpt)
    result = ScanResearchCollector(6)(CANDIDATE)
    first, second, third = result["announcements"]["items"]
    assert first["body_status"] == "announcement_document_identity_mismatch" and "excerpt" not in first
    assert "document_source" not in third
    assert second.get("excerpt") == ("第二份文件" if same_day else None)
    assert result["announcements"]["body_excerpt_count"] == int(same_day)
    assert not result["announcements"]["content_reviewed"]


@pytest.mark.parametrize("case", ["valid", "wrong_code", "wrong_host"])
def test_szse_boundary_filing_is_never_recent(configured, monkeypatch, case):
    from src.services import market_scan_research as research

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat("2026-12-21T20:05:01+08:00").astimezone(tz)

    url = "https://disc.static.szse.cn/disc/disk03/finalpage/2026-12-18/2a3533d5-f699-434a-857b-99e642d64d01.PDF"
    row = {"代码": "301529" if case != "wrong_code" else "301528", "公告标题": "公告",
           "公告时间": "2026-12-18T18:24:27+08:00",
           "公告链接": url if case != "wrong_host" else "https://example.org/other.pdf"}
    monkeypatch.setattr(research, "datetime", FrozenDatetime)
    monkeypatch.setattr(research, "szse_announcement_index", lambda *_: {"rows": [row], "query": {}})
    monkeypatch.setattr(research, "announcement_excerpt",
                        lambda *_: {"body_excerpt_available": True, "excerpt": "历史公告摘录"})
    evidence = ScanResearchCollector(6)({"code": "301529", "name": "福赛科技"})
    recent = evidence["announcements"]
    assert recent["status"] == "invalid_payload" and not recent["items"]
    assert "announcement_body" in evidence["missing_fields"] and recent["rejected_rows"]
    if case == "valid":
        assert recent["coverage_reason"] == "outside_window"
        assert evidence["historical_announcements"]["body_excerpt_count"] == 1
        assert evidence["historical_announcements"]["evidence_type"] == "historical_context_only"
    else:
        assert recent["coverage_reason"] == "index_rejected"
        assert "historical_announcements" not in evidence


def test_close_issuer_headlines_reject_market_pages_stale_events_and_cross_listings():
    from src.services.scan_news_fallbacks import admit_news, issuer_news_sources
    now = datetime(2026, 12, 23, 18, tzinfo=ZoneInfo("Asia/Shanghai"))
    titles = ["三环集团(06951)股票股价_股价行情_讨论_资讯_财报_数据报告",
              "三环集团(06951)股价下跌5%，现价港币53.8", "10月27日，三环集团下跌4.28%",
              "三环集团发布季度业绩", "三环集团发布季度业绩"]
    rows = [SearchResult(title, "", "https://news.google.com/rss/articles/" + str(i), "媒体",
                         published_date=now.isoformat()) for i, title in enumerate(titles)]
    items, stats = admit_news(rows, "GoogleNewsRSS", "300408", "三环集团", now, 3)
    assert [i["title"] for i in items] == ["三环集团发布季度业绩"]
    assert items[0]["headline_only"]
    assert stats["rejected"] == {"quote_page": 1, "other_listing_quote": 1,
                                 "outside_event_window": 1, "duplicate_title": 1}
    assert [s[0] for s in issuer_news_sources("300408", "三环集团", now, 3)] == [
        "Eastmoney", "EastmoneyName", "GoogleNewsRSS"]


def test_third_same_day_filing_preserves_two_document_failures(isolated_sources, monkeypatch):
    from src.services import market_scan_research as research

    def index(code, org, now, *_):
        day = now.date().isoformat()
        return {"rows": [{"代码": code, "orgId": org, "公告时间": day, "公告标题": f"公告{n}",
                          "公告链接": f"https://static.cninfo.com.cn/finalpage/{day}/{1000000000+n}.PDF"}
                         for n in range(3)], "query": {"symbol": code}}

    def excerpt(url, code, name):
        ok = url.endswith("1000000002.PDF")
        return {"body_excerpt_available": ok, "excerpt": "有效的第三份" if ok else ""}

    monkeypatch.setattr(research, "cninfo_announcement_index", index)
    monkeypatch.setattr(research, "announcement_excerpt", excerpt)
    batch = ScanResearchCollector(6)(CANDIDATE)["announcements"]
    assert batch["body_excerpt_count"] == 1
    first, second, third = batch["items"]
    assert first["body_status"] == second["body_status"] == "empty_excerpt"
    assert third["excerpt"] == "有效的第三份"


def test_previous_identity_is_only_a_hint_after_timeout(isolated_sources, monkeypatch):
    from src.services.market_scan_research import _previous_issuer
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    start = now - timedelta(days=3)
    code = CANDIDATE["code"]
    query = {"symbol": code, "org_id": "fixture", "from": start.date().isoformat(),
             "source": "https://www.cninfo.com.cn/new/hisAnnouncement/query", "to": now.date().isoformat()}
    block = {"status": "no_results", "evidence_type": "official_announcement_index", "query": query}
    for key, value in [("symbol", "000678"), ("source", "other"), ("to", start.date().isoformat()),
                       ("from", now.date().isoformat()), ("org_id", "id,1")]:
        assert not _previous_issuer({**block, "query": {**query, key: value}}, code, start, now)
    previous = {"candidates": [{"code": code, "research_evidence": {"announcements": block}}]}
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuer", hanging)
    monkeypatch.setattr("src.services.market_scan_research.cninfo_issuers", hanging)
    result = ScanResearchCollector(5, previous_scan=previous)(CANDIDATE)
    assert result["announcements"]["issuer_id_source"] == "same_day_cninfo_query"
    assert result["announcements"]["items"]
    assert not any(e["provider"].startswith("cninfo:issuers:") for e in result["diagnostics"])


def test_cross_listing_intraday_headlines_do_not_leak_into_a_shares():
    from src.services.scan_news_fallbacks import _headline_issue
    day = datetime(2026, 12, 24).date()
    for title in ("江波龙(09976)午后跌超6%", "江波龙（09976.HK）涨近5.2％", "江波龙09976.HK涨3%"):
        assert _headline_issue(title, "301308", day, day) == "other_listing_quote"
        assert not _headline_issue(title, "HK09976", day, day)
    assert not _headline_issue("江波龙(09976)发布业绩公告", "301308", day, day)


def test_cross_listing_preserves_a_separable_issuer_event_once():
    from src.services.scan_news_fallbacks import filter_close_listings, admit_news
    from src.search_service import SearchResponse
    now = datetime(2026, 12, 24, 18, tzinfo=ZoneInfo("Asia/Shanghai"))
    row = SearchResult("为香港子公司9亿元授信提供最高额保证担保 江波龙(09976)午后跌超6%",
                       "江波龙披露为子公司提供担保的进展公告。", "https://news.example.com/1", "媒体", now.isoformat())
    items, _ = admit_news([row], "EastmoneyName", "301308", "江波龙", now, 3)
    assert len(items) == 1 and "9亿元" in items[0]["title"] and "跌超" not in items[0]["title"]
    results = {key: SearchResponse("", [row], "primary") for key in ("news", "risk")}
    filtered = filter_close_listings(results, "301308", "江波龙", now, 3)
    assert list(filtered) == ["news"] and "跌超" not in filtered["news"].results[0].title
    assert "跌超" in row.title


@pytest.mark.parametrize("different", ["", "title", "hash", "time", "issuer"])
def test_recent_document_timeout_requires_same_reconfirmed_index(configured, monkeypatch, different):
    import src.services.market_scan_research as research
    code = CANDIDATE["code"]
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    day = now.date().isoformat()
    query = {"symbol": code, "org_id": "fixture", "from": (now - timedelta(days=3)).date().isoformat(),
             "source": "https://www.cninfo.com.cn/new/hisAnnouncement/query", "to": day}
    url = (f"https://www.cninfo.com.cn/new/disclosure/detail?stockCode={code}&announcementId=1000000000"
           f"&orgId=fixture&announcementTime={day}")
    row = {"代码": code, "orgId": "fixture", "公告标题": "药明康德公告", "公告时间": now.isoformat(), "公告链接": url}
    monkeypatch.setattr(research, "cninfo_announcement_index", lambda *_: {"rows": [row], "query": query})
    monkeypatch.setattr(research, "announcement_excerpt", lambda *_: {
        "body_excerpt_available": True, "excerpt": "正文", "document_sha256": "a" * 64,
    })
    first = ScanResearchCollector(5)(CANDIDATE)
    previous = {"candidates": [{"code": code, "research_evidence": first}]}
    old = first["announcements"]["items"][0]
    if different == "title":
        row["公告标题"] += "更新"
    if different == "hash":
        del old["document_sha256"]
    if different == "time":
        old["fetched_at"] = (now - timedelta(days=1)).isoformat()
    if different == "issuer":
        first["announcements"]["query"]["org_id"] = "another"
    monkeypatch.setattr(research, "announcement_excerpt", hanging)
    result = ScanResearchCollector(5, previous_scan=previous)(CANDIDATE)["announcements"]
    assert result["body_excerpt_count"] == int(not different)
    if not different:
        item = result["items"][0]
        assert item["document_sha256"] == "a" * 64
        assert item["reused_from_previous_scan"] and item["fetch_error"] == "TimeoutError"
        assert item["fetched_at"] == first["announcements"]["items"][0]["fetched_at"]
    else:
        assert "excerpt" not in result["items"][0]


def test_stalled_issuer_leaves_time_for_verified_document_and_news(configured, monkeypatch):
    import src.services.market_scan_research as research
    from src.config import get_config

    config = get_config()
    config.fundamental_stage_timeout_seconds = config.fundamental_fetch_timeout_seconds = 8
    config.enable_fundamental_pipeline = False
    monkeypatch.setattr("src.config.get_config", lambda: config)
    elapsed = [0.0]

    def advance(seconds):
        elapsed[0] += seconds

    monkeypatch.setattr(research, "time", SimpleNamespace(monotonic=lambda: elapsed[0], sleep=advance))
    # Reproduce the sequence of slow exchange, identity, directory, index
    # and PDF requests without sleeping or contacting an exchange.
    durations = iter([5, 4, 2.1, 1.1, 3])

    def isolated(callback, seconds, **kwargs):
        if "network_timeout_seconds" in kwargs:
            delay = next(durations)
            advance(min(delay, seconds))
            if delay > seconds:
                raise ResearchCallError("TimeoutError")
        return callback()

    monkeypatch.setattr(research, "run_isolated", isolated)
    monkeypatch.setattr(research, "cninfo_issuers", lambda *_: {"300017": "fixture"})
    day = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
    row = {"代码": "300017", "orgId": "fixture", "公告标题": "网宿科技公告", "公告时间": day,
           "公告链接": f"https://static.cninfo.com.cn/finalpage/{day}/1000000000.PDF"}
    monkeypatch.setattr(research, "cninfo_announcement_index", lambda *_: {"rows": [row], "query": {}})
    monkeypatch.setattr(research, "announcement_excerpt", lambda *_: {"body_excerpt_available": True, "excerpt": "正文"})
    result = ScanResearchCollector(30)({**CANDIDATE, "code": "300017", "name": "网宿科技"})
    assert result["announcements"]["body_excerpt_count"] == 1
    assert 12 < elapsed[0] <= 16
    assert any(event["stage"] == "news" for event in result["diagnostics"])


def test_cninfo_555_uses_direct_exchange_and_suppresses_duplicate_requests(isolated_sources, monkeypatch):
    import requests
    from src.services import market_scan_research as research
    from src.services.research_execution import record_isolated_phase

    def blocked(code):
        record_isolated_phase("official_http_status_555")
        raise requests.HTTPError("555")

    def alternative(code, now, days):
        return {"query": {"symbol": code}, "rows": [
            {"代码": code, "公告时间": now.date().isoformat(), "公告标题": "公司公告",
             "公告链接": f"https://www.sse.com.cn/disclosure/listedinfo/announcement/c/new/{now.date()}/abc.pdf"}
        ]}

    monkeypatch.setattr(research, "cninfo_issuer", blocked)
    monkeypatch.setattr(research, "exchange_announcement_index", alternative)
    monkeypatch.setattr(research, "announcement_excerpt",
                        lambda *args: {"body_excerpt_available": True, "excerpt": "发行人正文摘录"})
    collector = ScanResearchCollector(10)
    for code in ["603259", "600571"]:
        result = collector({**CANDIDATE, "code": code})
        assert result["announcements"]["body_excerpt_count"] == 1
        assert result["announcements"]["items"][0]["source"] == "sse"
        attempts = [d["provider"] for d in result["diagnostics"] if d["provider"].startswith("cninfo:")]
        assert attempts == (["cninfo:issuer_lookup:603259"] if code == "603259" else [])


def test_hk_directory_reused_across_symbols_and_chinese_pdfs(isolated_sources, monkeypatch):
    from src.services import market_scan_research as research, research_evidence as evidence

    day = datetime.now(ZoneInfo("Asia/Shanghai")) - timedelta(minutes=1)

    def exchange(url, params, referer):
        if "activestock_sehk_c" in url:
            return [{"c": "981", "i": 31}, {"c": "02269", "i": 32}]
        assert "titleSearchServlet.do" in url
        ticker = {"31": "00981", "32": "02269"}[str(params["stockId"])]
        return {"recordCnt": 1, "result": [
            {"STOCK_CODE": ticker, "TITLE": "公告", "DATE_TIME": day.strftime("%d/%m/%Y %H:%M"),
             "FILE_LINK": f"/listedco/listconews/sehk/{day:%Y/%m%d}/{day:%Y%m%d}00757_c.pdf"}]}

    monkeypatch.setattr(evidence, "_exchange_json", exchange)
    monkeypatch.setattr(research, "announcement_excerpt",
                        lambda *args, **kw: {"body_excerpt_available": True, "excerpt": "发行人正文摘录"})
    collector = ScanResearchCollector(10)
    collector._cninfo_retry_at = float("inf")
    for code in ["HK00981", "HK02269"]:
        result = collector({**CANDIDATE, "code": code})
        assert result["announcements"]["body_excerpt_count"] == 1, result["announcements"]
        assert result["announcements"]["items"][0]["source"] == "hkex"
        if code == "HK02269":
            assert any(d["provider"].startswith("hkex:active:") and d["result"] == "cache_hit"
                       for d in result["diagnostics"])
