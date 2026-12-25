"""Regressions for daily buyback roles in the normal scan review gate."""
import json

import pytest

from scripts.market_scan import ReviewResponseError, _review_input, _review_retry_feedback, build_litellm_reviewer
from src.services.review_fact_consistency import fact_contract, numeric_facts, validate_review_facts
from tests.test_market_scan_service import _install_review_completion, _review_response, _service

NEWS = {
    "title": "小米集团-W：11月18日斥资4986.74万港元回购168万股",
    "snippet": "21财经11月18日电，小米集团-W（01810.HK）发布翌日披露报表，11月18日，公司回购168万股，"
               "每股回购最高价为29.7港元，最低价为29.62港元，回购总代价为4986.74万港元，回购股份拟注销。",
    "published_date": "2026-11-18",
}


def candidate(news=(), announcements=()):
    return {"code": "HK01810", "name": "小米集团-W", "price": 29.95, "research_evidence": {
        "announcements_and_news": {"items": list(news)}, "announcements": {"items": list(announcements)},
    }}


def check(stock, text, field="facts"):
    return validate_review_facts({"numeric_facts": numeric_facts(stock), field: [text]}, stock, require_echo=True)


def test_actual_close_claims_distinguish_extremes_from_weighted_mean():
    stock = candidate([NEWS])
    contract = fact_contract(stock)
    row, = contract["buyback_prices"]
    assert row == {"date": "2026-11-18", "currency": "HKD", "low": 29.62, "high": 29.7,
                   "average": pytest.approx(4986.74 / 168)}
    assert contract["values"] == numeric_facts(stock)
    assert check(stock, "已验证交易所翌日披露报表显示11月18日回购168万股拟注销，每股均价约29.68HKD") == []
    error, = check(stock, "官方翌日披露报表显示11月18日回购168万股，价格区间29.62–29.68HKD")
    assert (error["field"], error["error"], error["expected"], error["observed"]) == (
        "buyback_high", "buyback_price_mismatch", 29.70, 29.68)


@pytest.mark.parametrize("text", [
    "11月18日回购每股价格区间29.62至29.70港元",
    "11月18日以29.62–29.70HKD的价格购回股票",
    "11月18日实际回购168万股，最高回购价约为29.70港币，最低价29.62HKD，均价约29.68港元",
    "11月18日回购168万股。每股均价约29.68港元",
    "11月18日回购後，股票当日最高价36港元，最低价30港元",
    "拟以每股最高价35港元回购股份", "历次回购价格区间（23.00-30.00港元）",
])
def test_correct_prices_or_independent_price_contexts(text):
    assert check(candidate([NEWS]), text) == []


@pytest.mark.parametrize("text,role", [
    ("11月18日回购，价格区间29.70–29.62HKD", "buyback_low"),
    ("11月18日回购，平均成交价29.70港元", "buyback_average"),
    ("11月18日购回，最高价29.70美元", "buyback_high"),
    ("11月17日回购，价格上限29.70港元", "buyback_high"),
    ("11月18日回购，最高价29.70万港元", "buyback_high"),
    ("11月18日回购，最高价29.70%", "buyback_high"),
    ("11月18日回购，最高价29.7e2港元", "buyback_high"),
    ("11月18日回购，最高价29.7日元", "buyback_high"),
])
def test_incorrect_bounds_role_date_currency_and_scale(text, role):
    assert role in {e["field"] for e in check(candidate([NEWS]), text, "risks")}


def test_later_proposed_purchase_does_not_hide_an_earlier_completed_price():
    errors = check(candidate([NEWS]), "11月18日实际回购，最高价29.68港元，未来拟回购更多股份。")
    assert [(e["field"], e["expected"]) for e in errors] == [("buyback_high", 29.70)]


def test_relative_trade_date_uses_frozen_snapshot_and_never_borrows_another_day():
    stock = {**candidate([NEWS]), "facts": {"snapshot_fetched_at": "2026-11-19T10:29:33+08:00"}}
    assert check(stock, "昨日回购最高价29.70港元") == []
    assert check(stock, "今日回购最高价29.70港元")[0]["error"] == "unsupported_buyback_price"
    assert check(candidate([NEWS]), "昨日回购最高价29.70港元")[0]["error"] == "unsupported_buyback_price"


def test_only_derived_mean_cannot_supply_range_or_stock_quote():
    stock = candidate([{**NEWS, "snippet": ""}])
    row, = fact_contract(stock)["buyback_prices"]
    assert set(row) == {"date", "currency", "average"}
    assert check(stock, "11月18日回购，均价约29.68港元") == []
    errors = check(stock, "11月18日回购，价格区间29.62–29.68港元，现价8港元")
    assert [(e["field"], e["error"]) for e in errors[:2]] == [
        ("buyback_low", "unsupported_buyback_price"), ("buyback_high", "unsupported_buyback_price")]
    assert errors[2]["field"] == "price"


def test_dates_in_same_sentence_bind_to_their_own_price():
    yesterday = {k: v.replace("11月18", "11月17").replace("29.7港元", "31港元") for k, v in NEWS.items()}
    stock = candidate([yesterday, NEWS])
    assert check(stock, "11月17日回购最高价31港元，11月18日回购最高价29.70港元") == []
    errors = check(stock, "11月17日回购最高价29.70港元，11月18日回购最高价31港元")
    assert [(e["date"], e["expected"]) for e in errors] == [("2026-11-17", 31), ("2026-11-18", 29.7)]
    assert check(stock, "公司回购最高价29.70港元")[0]["error"] == "unsupported_buyback_price"


def test_formal_excerpt_overrides_conflicting_news_only_for_labelled_roles():
    conflicts = {**NEWS, "snippet": NEWS["snippet"].replace("29.7港元", "29.8港元")}
    stock = candidate([NEWS, conflicts])
    assert check(stock, "11月18日回购最高价29.70港元")[0]["error"] == "unsupported_buyback_price"
    pdf = {"title": "翌日披露报表", "published_date": "2026-11-18", "body_excerpt_available": True,
           "content_reviewed": False, "excerpt": "11月18日，本公司購回股份，最高成交價29.70港元。"}
    assert check(candidate([NEWS, conflicts], [pdf]), "11月18日回购最高价29.70港元") == []
    listing = {**pdf, "body_excerpt_available": False}
    unlabeled_table = {**pdf, "excerpt": "11月17日回购股份\n11月18日回购股份\nHKD\n29.68\n29.70"}
    assert "buyback_prices" not in fact_contract(candidate([], [listing, unlabeled_table]))


def test_cumulative_buyback_prices_are_kept_out_of_daily_contract_and_review_prompt():
    pdf = {
        "title": "网宿科技：关于回购公司股份的进展公告",
        "published_date": "2026-12-01",
        "body_excerpt_available": True,
        "excerpt": "2026年11月，公司未实施股份回购。截至2026年11月30日，公司通过股份回\n"
                   "购专用证券账户回购公司股份12,215,100股，最高成交价为15.146元/股，\n"
                   "最低成交价为14.67元/股，成交总金额为182,903,125.45元。",
    }
    stock = {**candidate(announcements=[pdf]), "code": "300017", "name": "网宿科技",
             "facts": {"official_announcements": {"items": [pdf]}}}
    assert "buyback_prices" not in fact_contract(stock)
    assert check(stock, "11月30日公司回购，成交价区间14.67–15.146元")[0]["error"] == "unsupported_buyback_price"
    assert check(stock, "公司公告显示11月未实施回购。") == []
    sent = _review_input(stock)
    for item in (sent["research_evidence"]["announcements"]["items"][0], sent["facts"]["official_announcements"]["items"][0]):
        assert "未实施股份回购" in item["excerpt"]
        assert "15.146" not in item["excerpt"] and "14.67" not in item["excerpt"]
    assert "15.146" in pdf["excerpt"]


FF305 = """翌日披露報表
FF305
B. 贖回/購回股份 (擬註銷但截至期終結存日期尚未註銷) (註5及6)
%
0
1,823,127,541
第 1 頁 共 7 頁
v
1.3.0
\f
1). 股份於2026年11月30日購回但尚未註銷
變動日期
2026年11月30日
2). 股份於2026年12月1日購回但尚未註銷
變動日期
2026年12月1日
FF305
80,500
0.0044 %
HKD
140.2301
97,000
0.0053 %
HKD
141.6842
第 2 頁 共 7 頁
v
1.3.0
\f"""


def test_ff305_disclosed_average_overrides_news_derived_average_for_the_same_trade_date():
    pdf = {"title": "翌日披露报表", "published_date": "2026-12-01", "body_excerpt_available": True, "excerpt": FF305}
    news = {
        "title": "创科实业：11月30日斥资1128.85万港元回购80500股",
        "published_date": "2026-12-01",
    }
    stock = {**candidate([news], [pdf]), "code": "HK00669", "name": "创科实业"}
    assert fact_contract(stock)["buyback_prices"] == [
        {"date": "2026-11-30", "currency": "HKD", "average": 140.2301},
        {"date": "2026-12-01", "currency": "HKD", "average": 141.6842},
    ]
    assert check(stock, "11月30日回购均价140.2301港元，12月1日回购均价141.6842港元") == []
    assert check(stock, "11月30日回购均价141.6842港元")[0]["error"] == "buyback_price_mismatch"
    assert check(stock, "12月1日回购最高价141.6842港元")[0]["error"] == "unsupported_buyback_price"
    assert check(stock, "12月1日回购均价141.6842美元")[0]["error"] == "unsupported_buyback_price"


def test_hk_monthly_return_keeps_historical_event_but_omits_unverified_daily_price():
    excerpt = """每月證券變動確認
月報表 - 2026年11月
擬註銷但尚未註銷的贖回/購回股份
已購回作註銷但尚未註
銷的股份 2026年10月22日 10,000,000 4.9778 HKD 0.054%
已購回作註銷但尚未註
銷的股份 2026年10月14日 8,000,000 5.1654 HKD 0.043%
足夠公眾持股量的確認"""
    monthly = {"title": "股份发行人证券变动的月报表", "published_date": "2026-12-02",
               "body_excerpt_available": True, "excerpt": excerpt}
    stock = {**candidate(announcements=[monthly]), "code": "HK01177", "name": "中国生物制药",
             "facts": {"official_announcements": {"items": [monthly]}}}
    sent = _review_input(stock)
    for block in (sent["research_evidence"]["announcements"], sent["facts"]["official_announcements"]):
        projected = block["items"][0]["excerpt"]
        assert "2026年10月22日 10,000,000" in projected
        assert "4.9778" not in projected and "5.1654" not in projected
    assert "4.9778" in monthly["excerpt"]
    assert "buyback_prices" not in fact_contract(stock)
    assert check(stock, "10月22日回购均价4.9778港元")[0]["error"] == "unsupported_buyback_price"


@pytest.mark.parametrize("body", [
    FF305.replace("HKD\n140.2301", "140.2301"),
    FF305.replace("2026年12月1日\nFF305", "2026年12月2日\nFF305"),
    FF305.replace("2).", "3)."),
    FF305.split("第 2 頁")[0],
])
def test_incomplete_or_misaligned_ff305_columns_supply_no_verifiable_average(body):
    pdf = {"title": "翌日披露报表", "published_date": "2026-12-01", "body_excerpt_available": True, "excerpt": body}
    stock = {**candidate(announcements=[pdf]), "code": "HK00669", "name": "创科实业"}
    assert "buyback_prices" not in fact_contract(stock)


@pytest.mark.parametrize("headline", ["乙公司：11月18日回购168万股", "小米集团供应商乙公司11月18日回购",
                                     "小米集团-W：乙公司回购168万股", "小米集团-W（01234.HK）回购168万股"])
def test_a_different_issuer_cannot_supply_the_subjects_evidence(headline):
    assert "buyback_prices" not in fact_contract(candidate([{**NEWS, "title": headline}]))


def test_mixed_issuers_plan_and_future_date_do_not_supply_endpoints():
    bad_snippets = [
        "另一家乙公司（01234.HK）11月18日回购，每股最高价为29.70港元。",
        "乙公司11月18日回购，每股最高价为29.70港元。",
        "公司11月18日拟以每股最高价为29.70港元回购。",
    ]
    for snippet in bad_snippets:
        assert check(candidate([{**NEWS, "snippet": snippet}]), "11月18日回购最高价29.70港元")[0]["expected"] is None
    later = {k: v.replace("11月18", "11月19") for k, v in NEWS.items()}
    assert "buyback_prices" not in fact_contract(candidate([later]))


def test_retry_feedback_uses_only_fields_derived_from_input_evidence():
    stock = candidate([NEWS])
    exc = ReviewResponseError("response_numeric_fact_mismatch", numeric_errors={"HK01810": [
        {"field": "buyback_high", "error": "buyback_price_mismatch", "date": "2026-11-18",
         "currency": "HKD", "expected": "untrusted", "claim": "private"},
        {"field": "buyback_low", "error": "unsupported_buyback_price", "date": "private",
         "currency": "untrusted", "expected": "private"},
    ]})
    feedback = _review_retry_feedback(exc, [stock])
    assert feedback["numeric_errors"]["HK01810"] == [
        {"field": "buyback_high", "error": "buyback_price_mismatch", "date": "2026-11-18",
         "currency": "HKD", "expected": 29.7},
        {"field": "buyback_low", "error": "unsupported_buyback_price", "date": None,
         "currency": None, "expected": None},
    ]


@pytest.mark.parametrize("correct_on_retry", [True, False])
def test_buyback_mismatch_retries_only_affected_channel_and_preserves_dual_gate(monkeypatch, tmp_path, correct_on_retry):
    calls = []
    news = {"title": "甲公司：7月28日回购100股", "snippet": "公司7月28日回购100股，价格区间8.1至8.4元，均价8.2元。",
            "published_date": "2026-07-28"}
    research = candidate([news])["research_evidence"]

    def completion(**kwargs):
        request = json.loads(kwargs["messages"][1]["content"])
        model = kwargs["model"]
        calls.append((model, request))
        response = _review_response(request["candidates"])
        payload = json.loads(response["choices"][0]["message"]["content"])
        for review in payload["reviews"]:
            if review["code"] == "600001":
                if model == "deepseek/test-deepseek":
                    high = 8.4 if correct_on_retry and "retry_feedback" in request else 8.2
                    review["facts"] = [f"7月28日回购，价格区间8.1–{high}元"]
                else:
                    review["facts"] = ["7月28日回购，均价8.2元"]
        response["choices"][0]["message"]["content"] = json.dumps(payload)
        return response

    _install_review_completion(monkeypatch, completion)
    result = _service(tmp_path, qwen=build_litellm_reviewer("qwen"), deepseek=build_litellm_reviewer("deepseek"),
                      research_loader=lambda _: research).run()
    by_code = {c["code"]: c for c in result["candidates"]}
    assert result["review_complete"] and result["safe_to_push"]
    assert by_code["600002"]["review_complete"] is True
    assert all("retry_feedback" not in b for m, b in calls if m == "openai/test-qwen")
    attempts = [b for m, b in calls if m == "deepseek/test-deepseek" and any(
        c["code"] == "600001" for c in b["candidates"])]
    assert len(attempts) == 2
    assert attempts[1]["candidates"] == [item for item in attempts[0]["candidates"] if item["code"] == "600001"]
    assert attempts[1]["retry_feedback"]["numeric_errors"] == {"600001": [{
        "field": "buyback_high", "error": "buyback_price_mismatch", "date": "2026-07-28",
        "currency": "CNY", "expected": 8.4}]}
    if correct_on_retry:
        assert by_code["600001"]["deepseek_review"]["numeric_consistency"]["status"] == "checked"
        assert not result["diagnostics"]["isolated_review_codes"]
    else:
        assert "600001" not in by_code
        assert result["diagnostics"]["isolated_review_codes"] == ["600001"]
        assert result["diagnostics"]["buy_funnel"]["dual_model_reviewed_count"] == len(by_code)
        assert "isolated_review_failure" in result["operational_warnings"]


def test_completed_buyback_range_is_not_a_trade_on_the_publication_day():
    item = {"title": "网宿科技已完成回购1882万股，金额3亿元", "published_date": "2026-12-15",
            "snippet": "12月15日，网宿科技（300017）已完成股份回购。此次回购价格区间在14.67元/股至17.8元/股。"
                       "二级市场股价区间18至19元。"}
    stock = {**candidate([item]), "code": "300017", "name": "网宿科技",
             "facts": {"announcements_and_news": {"items": [item]}}}
    sent = _review_input(stock)
    for parent in ("facts", "research_evidence"):
        news = sent[parent]["announcements_and_news"]["items"][0]
        assert "14.67" not in news["snippet"] and "17.8" not in news["snippet"]
        assert "已完成股份回购" in news["snippet"] and "18至19元" in news["snippet"]
    assert "14.67" in item["snippet"]
    assert "buyback_prices" not in sent["numeric_fact_contract"]
    assert len(check(stock, "12月15日回购价区间14.67至17.8CNY")) == 2
    assert not check(stock, "12月15日报道公司已完成回购，具体单日价格缺乏证据。")


def test_daily_per_share_range_is_checked_without_losing_currency_or_endpoints():
    pdf = {"title": "股份回购", "published_date": "2026-12-15", "body_excerpt_available": True,
           "excerpt": "12月15日，公司回购价格区间在14.67元/股至17.8元/股。"}
    stock = {**candidate(announcements=[pdf]), "code": "300017", "name": "网宿科技"}
    assert not check(stock, "12月15日回购价格区间14.67至17.8CNY")
    for wrong in ("14.66元/股至17.8元/股", "14.67至18元", "14.67至17.8港元", "17.8至14.67元"):
        assert check(stock, "12月15日回购价格区间" + wrong)
    assert check(stock, "12月14日回购价格区间14.67至17.8元")


def _historical_example():
    item = {
        "title": "关于首次回购公司股份的公告", "source": "cninfo", "published_date": "2026-12-15T00:00:00+08:00",
        "url": "https://www.cninfo.com.cn/new/disclosure/detail?stockCode=300346&orgId=org&announcementId=123&announcementTime=2026-12-15",
        "document_source": "https://static.cninfo.com.cn/finalpage/2026-12-15/123.PDF",
        "document_sha256": "a" * 64, "body_excerpt_available": True,
        "excerpt": "12月1日通过回购方案。2026年12月14日，公司首次回购公司股份20,000股，最高成交价为人民币44.12 元/股，"
                   "最低成交价为人民币44.06元/股，成交总金额为人民币881,789元（不含交易费用）。",
    }
    return {"code": "300346", "name": "南大光电", "price": 47.45, "facts": {"as_of": "2026-12-23"},
            "research_evidence": {"historical_announcements": {
                "query": {"symbol": "300346", "org_id": "org", "from": "2026-12-09", "to": "2026-12-19"},
                "evidence_type": "historical_context_only", "items": [item]}}}


def test_historical_execution_is_only_evidence_for_dated_buyback():
    stock = _historical_example()
    row, = fact_contract(stock)["buyback_prices"]
    assert row == {"date": "2026-12-14", "currency": "CNY", "average": pytest.approx(44.08945),
                   "low": 44.06, "high": 44.12, "requires_date": True}
    assert not check(stock, "12月14日回购均价44.09元，最高成交价为人民币44.12元，最低成交价44.06元")
    for claim in ("12月15日回购均价44.09元", "回购均价44.09元", "12月14日回购均价44.09港元",
                  "12月14日回购最高价人民币44.06元", "12月14日回购最低价44.12元", "当前股价44.09元"):
        assert check(stock, claim), claim


@pytest.mark.parametrize("case", ["code", "date", "org", "document", "plan", "cumulative", "future", "other"])
def test_unverified_historical_fills_rejected(case):
    stock = _historical_example()
    item = stock["research_evidence"]["historical_announcements"]["items"][0]
    if case == "future":
        stock["facts"]["as_of"] = "2026-12-13"
    elif case == "document":
        item["document_source"] += "x"
    elif case in ("code", "date", "org"):
        key = {"code": "stockCode", "date": "announcementTime", "org": "orgId"}[case]
        item["url"] = item["url"].replace(key + "=", key + "=x")
    else:
        item["excerpt"] = item["excerpt"].replace("公司首次", {"plan": "拟", "cumulative": "累计", "other": "子公司"}[case])
    assert not fact_contract(stock).get("buyback_prices")


def test_first_execution_pdf_with_plan_and_signature_dates():
    item = {"published_date": "2026-12-25", "title": "高伟达：关于首次回购公司股份的公告",
            "body_excerpt_available": True,
            "excerpt": "2026年2月9日审议通过回购方案，价格上限30.64元。2026年12月24日，公司首次通过专用账户以集中竞价方\n"
                       "式回购公司股份677,600股，最高成交价为10.85\n元/股，最低成交价为10.60元/股。董事会2026年12月25日"}
    stock = {"code": "300465", "name": "高伟达", "research_evidence": {"announcements": {"items": [item]}}}
    start = "2026-12-25公告披露：2026-12-24首次回购677600股，"
    for claim in ["成交价最低10.60元/股、最高10.85元/股", "最高成交价10.85元，最低成交价10.60元",
                  "成交价10.60–10.85元/股", "成交价最高10.85元、最低10.60元"]:
        assert not check(stock, start + claim)
        assert check(stock, start + claim.replace("10.60", "10.01"))
        assert check(stock, start + claim.replace("10.85", "30.64"))
        assert check(stock, start.replace("12-24", "12-25") + claim)
    item["excerpt"] = item["excerpt"].replace("公司首次", "公司拟")
    assert check(stock, start + "成交价最低10.60元/股、最高10.85元/股")
