import json
import sys
from types import SimpleNamespace

import pytest

from scripts.market_scan import build_litellm_reviewer
from src.services.review_fact_consistency import fact_contract, numeric_facts, validate_review_facts
from tests.test_market_scan_service import _service

CANDIDATE = {'code': 'HK01548', 'price': 43.02, 'change_pct': 0.27972, 'amount': 1649000000}


@pytest.mark.parametrize('claim,amount', [
    ('成交额1,199,779,572HKD', 1199779572.0),
    ('成交额2,732,004,233元', 2732004233.0),
    ('成交额1,199.779572万港元', 11997795.72),
    ('成交额1,199.779572e6港元', 1199779572.0),
])
def test_grouped_amount_is_parsed_in_full_before_unit_and_precision_checks(claim, amount):
    candidate = {**CANDIDATE, 'amount': amount}
    if claim.endswith('元') and not claim.endswith('港元'):
        candidate['code'] = '300903'
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'facts': [claim]},
                                 candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    '成交额1,199,779,572人民币', '成交额1,199,779,572万港元',
    '成交额1,190,779,572港元', '成交额1,19,779,572港元',
])
def test_grouping_does_not_relax_currency_scale_value_or_format(claim):
    candidate = {**CANDIDATE, 'amount': 1199779572.0}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'facts': [claim]},
                                 candidate, require_echo=True)


def test_known_close_errors_still_fail_and_retain_original_date_context():
    candidate = {**CANDIDATE, 'code': 'HK02020', 'price': 77.95, 'amount': 1199779572.0, 'pe': 756.96238168}
    for claim in ['成交额11.9998亿HKD', '现价约8', '2026年10月13日的历史PE 756倍，不是今日估值']:
        errors = validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                       candidate, require_echo=True)
        assert errors
        assert errors[0]['text_field'] == 'risks' and errors[0]['claim_context'] == claim
    # Recording historical context is diagnostic only: do not bypass a
    # conflict or claim we can automatically establish historical truth.
    assert validate_review_facts({'numeric_facts': {**numeric_facts(candidate), 'amount': 1199980000}},
                                 candidate, require_echo=True)


def test_percent_is_percentage_points_and_rounding_is_allowed():
    review = {'numeric_facts': numeric_facts(CANDIDATE),
              'facts': ['快照价43.02港元，日涨0.28%，成交额16.49亿港元']}
    assert validate_review_facts(review, CANDIDATE, require_echo=True) == []
    assert fact_contract(CANDIDATE)['units']['change_pct'] == 'percentage_points'
    assert '0.27972%' in fact_contract(CANDIDATE)['rendered']


@pytest.mark.parametrize('text_field', ['thesis', 'view', 'facts', 'risks', 'inferences', 'invalidators'])
@pytest.mark.parametrize('claim', [
    '年化波动率89.07%，ATR占比7.71%，止损距现价约9.4%，在极高波动下极易被扫损',
    'ATR占比7.7%而止损距现价约9.4%，在如此高波动下止损极易被日内噪音触发',
])
def test_stop_distance_percentage_is_not_an_absolute_snapshot_price(text_field, claim):
    candidate = {'code': '300244', 'price': 20.8}
    review = {'numeric_facts': numeric_facts(candidate),
              text_field: claim if text_field in {'thesis', 'view'} else [claim]}
    assert validate_review_facts(review, candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    '止损价距离当前价 9.4 ％', '止损位距最新价约9.4%', '止损 距离 快照价9.4%',
])
def test_explicit_stop_distance_variants_keep_the_percentage_unit(claim):
    candidate = {'code': '300244', 'price': 20.8}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    '现价约9.4%', '现价9.4元', '止损距现价约9.4', '止损距现价约9.4CNY%',
    '止损距现价约1,19,4%', '止损距现价约9.4%，当前价9.4元',
    '止损距现价约9.4%，成交额9.4元', '止损距现价约9.4%，PE9.4倍',
])
def test_stop_distance_does_not_exempt_absolute_malformed_or_other_claims(claim):
    candidate = {'code': '300244', 'price': 20.8, 'amount': 1000000, 'pe': 40}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True)


def test_stop_distance_keeps_structured_price_checks_and_original_risk():
    candidate = {'code': '300244', 'price': 20.8}
    risk = '止损距现价约9.4%，在极高波动下极易被扫损'
    review = {'numeric_facts': {**numeric_facts(candidate), 'price': 9.4}, 'risks': [risk]}
    assert validate_review_facts(review, candidate, require_echo=True) == [{
        'field': 'price', 'expected': 20.8, 'observed': 9.4, 'error': 'structured_mismatch',
    }]
    assert review['risks'] == [risk]


@pytest.mark.parametrize('text_field', ['thesis', 'view', 'facts', 'risks', 'inferences', 'invalidators'])
@pytest.mark.parametrize('claim', [
    '年化波动率76.36%、ATR占比8.4%，止损7.1471距现价约15%，单笔潜在亏损过大',
    '止损价为7.1471元距离当前价15％，保持观察',
    '止损位 7.1471e0 CNY 距最新价约15%，不追高',
])
def test_explicit_plan_stop_keeps_relative_distance_and_original_text(text_field, claim):
    candidate = {'code': '002354', 'price': 8.42, 'plan': {'stop_loss': 7.1471}}
    review = {'numeric_facts': numeric_facts(candidate),
              text_field: claim if text_field in {'thesis', 'view'} else [claim]}
    original = json.dumps(review, ensure_ascii=False, sort_keys=True)
    assert validate_review_facts(review, candidate, require_echo=True) == []
    assert json.dumps(review, ensure_ascii=False, sort_keys=True) == original


@pytest.mark.parametrize('claim', [
    '止损7.1471距现价约15元', '止损7.1471距现价约15',
    '止损7.1471距现价约15CNY%', '止损7.1471距现价约1,5%',
    '止损7.1471港元距现价约15%', '止损7.9距现价约15%',
    '止损7,14.71距现价约15%', '止损1e999距现价约15%',
    '止损7.1471距现价约15%，当前价15元',
    '止损7.1471距现价约15%，成交额15元',
    '止损7.1471距现价约15%，PE15倍',
])
def test_explicit_stop_distance_does_not_exempt_conflicts_or_invalid_units(claim):
    candidate = {'code': '002354', 'price': 8.42, 'amount': 1000000, 'pe': 40,
                 'plan': {'stop_loss': 7.1471}}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True)


@pytest.mark.parametrize('plan', [None, {}, {'stop_loss': None}, {'stop_loss': True},
                                  {'stop_loss': float('nan')}, {'stop_loss': -7.1471}])
def test_explicit_stop_requires_a_trusted_plan_anchor(plan):
    candidate = {'code': '002354', 'price': 8.42, 'plan': plan}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate),
                                 'risks': ['止损7.1471距现价约15%']}, candidate, require_echo=True)


def test_explicit_stop_distance_keeps_structured_echo_and_hk_currency_checks():
    candidate = {'code': 'HK00254', 'price': 8.42, 'plan': {'stop_loss': 7.1471}}
    risk = '止损7.1471港元距现价约15%，保持观察'
    review = {'numeric_facts': numeric_facts(candidate), 'risks': [risk]}
    assert validate_review_facts(review, candidate, require_echo=True) == []
    review['numeric_facts']['price'] = 15
    assert validate_review_facts(review, candidate, require_echo=True) == [{
        'field': 'price', 'expected': 8.42, 'observed': 15, 'error': 'structured_mismatch',
    }]
    assert review['risks'] == [risk]


@pytest.mark.parametrize('text_field', ['thesis', 'view', 'facts', 'risks', 'inferences', 'invalidators'])
@pytest.mark.parametrize('claim', [
    '连续四日涨幅37.79%后换手率高达16.46%，投机情绪过热',
    '连续4个交易日涨跌幅37.79%，仍应观察',
    '连续两日跌幅12.5%，保留回撤风险',
    '新闻称12月3日收盘90.33港元跌1.58%、主力净流出2.17亿、近5日跌3.93%（未验证检索），与快照101.1HKD口径不同需谨慎',
    '过去 5 个交易日涨3.93%，提示波动风险',
])
def test_explicit_multiday_window_is_not_a_snapshot_daily_return(text_field, claim):
    candidate = {'code': '603598', 'change_pct': 1.25}
    review = {'numeric_facts': numeric_facts(candidate),
              text_field: claim if text_field in {'thesis', 'view'} else [claim]}
    original = json.dumps(review, ensure_ascii=False, sort_keys=True)
    assert validate_review_facts(review, candidate, require_echo=True) == []
    assert json.dumps(review, ensure_ascii=False, sort_keys=True) == original


@pytest.mark.parametrize('claim', [
    '11月4日涨幅37.79%', '连续一日涨幅37.79%', '连续1日涨幅37.79%',
    '连续01日涨幅37.79%', '连续四日每日涨幅37.79%',
    '连续四日涨幅37.79%，当日涨幅37.79%',
    '连续四日涨幅37.79%，日涨跌幅37.79%',
    '连续四日涨幅37.79%，当前价37.79元',
    '连续四日涨幅37.79%，PE305.57倍',
    '连续四日涨幅3,7.79%',
    '近5日跌3.93%，当日跌幅3.93%',
    '近1日跌3.93%',
    '近5日跌3,93%',
])
def test_multiday_window_does_not_exempt_dates_daily_or_other_numeric_conflicts(claim):
    candidate = {'code': '603598', 'change_pct': 1.25, 'price': 47.66, 'pe': 309.38}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True)


def test_multiday_risk_keeps_structured_daily_return_validation():
    candidate = {'code': '603598', 'change_pct': 1.25}
    risk = '连续四日涨幅37.79%，投机情绪过热'
    review = {'numeric_facts': {**numeric_facts(candidate), 'change_pct': 37.79}, 'risks': [risk]}
    assert validate_review_facts(review, candidate, require_echo=True) == [{
        'field': 'change_pct', 'expected': 1.25, 'observed': 37.79, 'error': 'structured_mismatch',
    }]
    assert review['risks'] == [risk]


@pytest.mark.parametrize('text_field', ['thesis', 'view', 'facts', 'risks', 'inferences', 'invalidators'])
@pytest.mark.parametrize('claim', [
    'PE/PB为2026-11-02研究口径，与快照非同一时点',
    'PE为2026-11-02估值时点，与快照非同一时点',
])
def test_valuation_research_date_is_not_a_multiple(text_field, claim):
    candidate = {'code': 'HK00027', 'price': 34.52, 'pe': 13.6, 'pb': 1.72}
    review = {'numeric_facts': numeric_facts(candidate),
              text_field: claim if text_field in {'thesis', 'view'} else [claim]}
    assert validate_review_facts(review, candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    'PB为2026-11-02 研究口径', '市净率为2026-11-02估值日期',
    '市盈率2024-02-29研究日期',
])
def test_explicit_valuation_date_variants_are_calendar_dates(claim):
    candidate = {'code': 'HK00027', 'pe': 13.6, 'pb': 1.72}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    'PB为2026', 'PB为2026-11-02', 'PB为2026-11-02倍研究口径',
    'PB为2026-13-02研究口径', 'PB为2026-02-30研究口径', 'PB为2026-11-2研究口径',
    'PB为2026.0-11-02研究口径', 'PB为2,026-11-02研究口径',
    'PE/PB为2026-11-02研究口径，PB9.4倍',
    'PE/PB为2026-11-02研究口径，PE100倍',
    'PE/PB为2026-11-02研究口径，现价34.52人民币',
    '2026-11-02的历史PB100倍，与当日研究口径不同',
])
def test_valuation_date_does_not_bypass_unmarked_invalid_or_numeric_claims(claim):
    candidate = {'code': 'HK00027', 'price': 34.52, 'pe': 13.6, 'pb': 1.72}
    assert validate_review_facts({'numeric_facts': numeric_facts(candidate), 'risks': [claim]},
                                 candidate, require_echo=True)


@pytest.mark.parametrize('field', ['pe', 'pb'])
def test_valuation_date_keeps_structured_multiple_checks_and_risk(field):
    candidate = {'code': 'HK00027', 'pe': 13.6, 'pb': 1.72}
    risk = 'PE/PB为2026-11-02研究口径，与快照非同一时点'
    review = {'numeric_facts': {**numeric_facts(candidate), field: 2026}, 'risks': [risk]}
    assert validate_review_facts(review, candidate, require_echo=True) == [{
        'field': field, 'expected': candidate[field], 'observed': 2026, 'error': 'structured_mismatch',
    }]
    assert review['risks'] == [risk]


@pytest.mark.parametrize('text_field', ['thesis', 'view', 'facts', 'risks', 'inferences', 'invalidators'])
@pytest.mark.parametrize('claim', [
    '2026-10-26新闻显示龙虎榜净卖出3.7亿元，占成交额6.29%，大资金流出明显',
    '净卖出占当日成交额 6.29 ％，需关注流动性',
    '净卖出佔總成交额6.29%，成交额58.7763亿元',
])
def test_turnover_share_is_not_a_snapshot_currency_amount(text_field, claim):
    candidate = {'code': '002354', 'amount': 5877630000.0}
    text = claim if text_field in {'thesis', 'view'} else [claim]
    review = {'numeric_facts': numeric_facts(candidate), text_field: text}
    assert validate_review_facts(review, candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', [
    '成交额6.29元', '成交额6.29%', '占成交额6.29亿元',
    '占成交额6.29%，成交额5.87763亿元',
    '占成交额6.29%，当前价629元',
    '占成交额1,19,779%',
])
def test_turnover_share_does_not_bypass_absolute_amount_or_other_claims(claim):
    candidate = {'code': '002354', 'amount': 5877630000.0, 'price': 6.29}
    review = {'numeric_facts': numeric_facts(candidate), 'risks': [claim]}
    assert validate_review_facts(review, candidate, require_echo=True)


def test_turnover_share_does_not_bypass_structured_amount_or_pe_precision():
    candidate = {'code': '002009', 'amount': 5877630000.0, 'pe': 160.63}
    review = {'numeric_facts': {**numeric_facts(candidate), 'amount': 6.29},
              'risks': ['占成交额6.29%，PE160倍']}
    errors = validate_review_facts(review, candidate, require_echo=True)
    assert {(error['field'], error['error']) for error in errors} == {
        ('amount', 'structured_mismatch'), ('pe', 'snapshot_claim_mismatch')}


def test_dated_research_valuation_is_checked_without_replacing_entry_quote():
    candidate = {**CANDIDATE, "research_evidence": {"fundamentals": {"data": {
        "valuation": {"data": {"pe_ratio": 12.5, "pb_ratio": 1.2}, "status": "partial"}
    }}}}
    values = numeric_facts(candidate)
    assert values["price"] == CANDIDATE["price"] and values["pe"] == 12.5
    assert validate_review_facts({"numeric_facts": values, "facts": ["PE 125倍"]}, candidate)


@pytest.mark.parametrize('facts,field', [
    ('日涨27.97%', 'change_pct'), ('快照价43.02人民币', 'price'),
    ('成交额16.49万港元', 'amount'), ('当前价4302港元', 'price'),
])
def test_contradictions_are_detected_in_facts_and_risk_reasoning(facts, field):
    review = {'numeric_facts': numeric_facts(CANDIDATE), 'risks': [facts]}
    errors = validate_review_facts(review, CANDIDATE, require_echo=True)
    assert any(x['field'] == field for x in errors)


def test_missing_echo_and_missing_source_are_not_default_pass():
    assert validate_review_facts({}, CANDIDATE, require_echo=True)
    assert validate_review_facts({'numeric_facts': {'price': 3}}, {'code': '600000', 'amount': 1}, require_echo=True)
    negative = {**CANDIDATE, 'change_pct': -0.27972}
    assert not validate_review_facts({'facts': ['日跌0.28%']}, negative)


@pytest.mark.parametrize('change', [1.05769, 1.30612, 3.103, 3.717, 2.069, 2.954, 2.412, 2.37515, -1.05769])
@pytest.mark.parametrize('label', ['日涨跌幅', '日内涨跌幅', '日涨跌'])
def test_neutral_change_labels_preserve_actual_sign(change, label):
    candidate = {**CANDIDATE, 'change_pct': change}
    review = {'numeric_facts': numeric_facts(candidate), 'facts': [f'{label}{change}%']}
    assert validate_review_facts(review, candidate, require_echo=True) == []


@pytest.mark.parametrize('claim,change', [
    ('日跌0.28%', -0.27972), ('日内跌幅0.28%', -0.27972),
    ('当日跌幅0.28%', -0.27972), ('日涨幅0.28%', 0.27972),
])
def test_explicit_direction_remains_checked(claim, change):
    candidate = {**CANDIDATE, 'change_pct': change}
    assert validate_review_facts({'facts': [claim]}, candidate) == []
    assert validate_review_facts({'facts': [claim]}, {**candidate, 'change_pct': -change})


@pytest.mark.parametrize('claim', ['日涨-0.28%', '日跌0%', '日跌+0.28%'])
def test_explicit_downward_or_contradictory_direction_cannot_pass_positive_input(claim):
    assert validate_review_facts({'facts': [claim]}, CANDIDATE)


def test_rounding_does_not_allow_opposite_neutral_direction():
    candidate = {**CANDIDATE, 'change_pct': 0.2}
    assert validate_review_facts({'facts': ['日涨跌幅-0.1%']}, candidate)


@pytest.mark.parametrize('candidate', [
    {**CANDIDATE, 'amount': 339629533.0, 'change_pct': 1.05769, 'pe': 47.90730029},
    {**CANDIDATE, 'amount': 522609577.0, 'change_pct': 1.30612},
    {**CANDIDATE, 'amount': 716082323.0, 'change_pct': 3.103},
    {**CANDIDATE, 'amount': 703023966.0, 'change_pct': 3.717},
])
def test_program_rendered_contract_can_be_repeated_without_false_mismatch(candidate):
    contract = fact_contract(candidate)
    assert validate_review_facts({'numeric_facts': contract['values'], 'facts': [contract['rendered']]},
                                 candidate, require_echo=True) == []


@pytest.mark.parametrize('claim', ['成交额3.3963e8港元', '成交额3.3963E+8HKD', '成交额3.3963亿港元'])
def test_scientific_amount_and_printed_precision_are_converted_before_checking(claim):
    candidate = {**CANDIDATE, 'amount': 339629533.0}
    assert validate_review_facts({'facts': [claim]}, candidate) == []


def test_one_decimal_pe_sentence_does_not_relax_structured_echo():
    candidate = {**CANDIDATE, 'pe': 47.90730029}
    correct = numeric_facts(candidate)
    assert validate_review_facts({'numeric_facts': correct, 'facts': ['PE 47.9倍']}, candidate,
                                 require_echo=True) == []
    errors = validate_review_facts({'numeric_facts': {**correct, 'pe': 47.9}}, candidate, require_echo=True)
    assert any(item['error'] == 'structured_mismatch' for item in errors)
    assert validate_review_facts({'numeric_facts': correct, 'facts': ['PE 479倍']}, candidate, require_echo=True)


@pytest.mark.parametrize('field', ['pe', 'pb'])
def test_only_missing_optional_valuation_may_be_echoed_as_null(field):
    contract = fact_contract(CANDIDATE)
    assert field in contract['nullable_missing_fields']
    assert validate_review_facts({'numeric_facts': {**contract['values'], field: None}}, CANDIDATE,
                                 require_echo=True) == []
    for fabricated in [0, 1.2, 'null']:
        errors = validate_review_facts({'numeric_facts': {**contract['values'], field: fabricated}},
                                       CANDIDATE, require_echo=True)
        assert any(item['error'] == 'unsupported_numeric_fact' and item['observed'] == fabricated
                   for item in errors)
    assert validate_review_facts({'numeric_facts': contract['values'], 'facts': [f'{field.upper()} 1.2倍']},
                                 CANDIDATE, require_echo=True)


def test_null_does_not_replace_known_valuation_or_add_unknown_fields():
    candidate = {**CANDIDATE, 'pb': 1.2}
    assert validate_review_facts({'numeric_facts': {**numeric_facts(candidate), 'pb': None}}, candidate,
                                 require_echo=True)
    assert validate_review_facts({'numeric_facts': {**numeric_facts(CANDIDATE), 'invented': None}},
                                 CANDIDATE, require_echo=True)


@pytest.mark.parametrize('claim', ['成交额0e9999亿港元', '当前价1e999港元', '日涨跌幅1e999%', '成交额3.3963e6港元'])
def test_nonfinite_or_wrong_scale_claims_fail_without_crashing(claim):
    assert validate_review_facts({'facts': [claim]}, CANDIDATE)


@pytest.mark.parametrize('claim', ['成交额0e308港元', '当前价0e308港元', '日涨跌幅0e308%'])
def test_coarse_zero_cannot_erase_nonzero_source_facts(claim):
    assert validate_review_facts({'numeric_facts': numeric_facts(CANDIDATE), 'facts': [claim]},
                                 CANDIDATE, require_echo=True)


@pytest.mark.parametrize('label', ['qwen', 'deepseek'])
def test_actual_review_batches_accept_neutral_scientific_and_nullable_contracts(monkeypatch, label):
    # Keep scripted SDK counters in-process; the actual isolated numeric-error
    # transport and recovery are covered by test_market_scan_review_deadline.
    monkeypatch.setattr('scripts.market_scan.run_isolated', lambda callback, *_a, **_k: callback())
    calls = []
    monkeypatch.setenv('MARKET_SCAN_QWEN_MODEL', 'fixture')
    monkeypatch.setenv('MARKET_SCAN_DEEPSEEK_MODEL', 'fixture')
    monkeypatch.setenv('LLM_DASHSCOPE_API_KEY', 'offline-fixture')
    monkeypatch.setenv('LLM_DEEPSEEK_API_KEY', 'offline-fixture')
    monkeypatch.delenv('LLM_DASHSCOPE_MODELS', raising=False)
    monkeypatch.delenv('LLM_DEEPSEEK_MODELS', raising=False)
    candidates = [{**CANDIDATE, 'code': f'HK{index:05}', 'amount': 339629533.0, 'change_pct': 1.05769}
                  for index in range(12)]
    def completion(**kwargs):
        calls.append(kwargs)
        batch = json.loads(kwargs['messages'][1]['content'])['candidates']
        reviews = [{'code': item['code'], 'verdict': 'pass',
                    'numeric_facts': {**item['numeric_fact_contract']['values'], 'pb': None},
                    'risks': ['新闻净卖出占成交额6.29%'],
                    'facts': [item['numeric_fact_contract']['rendered'],
                              f"成交额{item['numeric_fact_contract']['values']['amount']:,.0f}HKD"]}
                   for item in batch]
        return {'choices': [{'finish_reason': 'stop', 'message': {'content': json.dumps({'reviews': reviews})}}]}
    monkeypatch.setitem(sys.modules, 'litellm', SimpleNamespace(completion=completion))
    reviewer = build_litellm_reviewer(label)
    assert len(reviewer(candidates)['reviews']) == 12
    assert reviewer.diagnostics['completed_candidate_count'] == 12
    assert reviewer.diagnostics['status'] == 'completed'
    assert all(request['status'] == 'completed' for request in reviewer.diagnostics['requests'])
    assert len(calls) == len(reviewer.diagnostics['batches'])


@pytest.mark.parametrize('recovers', [True, False])
def test_numeric_misread_retries_within_existing_budget(monkeypatch, recovers):
    monkeypatch.setattr('scripts.market_scan.run_isolated', lambda callback, *_a, **_k: callback())
    calls = []
    monkeypatch.setenv('MARKET_SCAN_QWEN_MODEL', 'fixture')
    monkeypatch.setenv('LLM_DASHSCOPE_API_KEY', 'offline-fixture')
    monkeypatch.delenv('LLM_DASHSCOPE_MODELS', raising=False)
    monkeypatch.setattr('scripts.market_scan.time.sleep', lambda _: None)
    def completion(**kwargs):
        calls.append(kwargs)
        batch = json.loads(kwargs['messages'][1]['content'])['candidates']
        assert batch[0]['numeric_fact_contract']['values']['change_pct'] == 0.27972
        fact = '日涨0.28%' if recovers and len(calls) > 1 else '日涨27.97%'
        return {'choices': [{'finish_reason': 'stop', 'message': {'content': json.dumps({'reviews': [
            {'code': 'HK01548', 'verdict': 'pass', 'numeric_facts': numeric_facts(CANDIDATE), 'facts': [fact]}
        ]})}}]}
    monkeypatch.setitem(sys.modules, 'litellm', SimpleNamespace(completion=completion))
    reviewer = build_litellm_reviewer('qwen')
    if recovers:
        assert reviewer([CANDIDATE])['reviews'][0]['facts'] == ['日涨0.28%']
        assert reviewer.diagnostics['status'] == 'completed'
    else:
        with pytest.raises(ValueError, match='response_numeric_fact_mismatch'):
            reviewer([CANDIDATE])
        assert reviewer.diagnostics['completed_candidate_count'] == 0
    assert len(calls) == 2
    failed = reviewer.diagnostics['requests'][0]
    assert failed['numeric_errors']['HK01548'][0]['field'] == 'change_pct'
    assert failed['model'] == 'openai/fixture'


def test_injected_review_with_contradictory_vote_cannot_enter_conditional_consensus(tmp_path):
    def review(candidates):
        return {'reviews': [{'code': item['code'], 'verdict': 'pass', 'confidence': .9,
                             'hard_risk': False, 'facts': ['当前价10000元']} for item in candidates]}
    result = _service(tmp_path, qwen=review, deepseek=review).run()
    assert result['review_complete'] is True  # Calls completed; fact integrity failed.
    assert not any(item.get('eligible_for_intraday_review') for item in result['candidates'])
    assert all(item['qwen_review']['numeric_consistency']['status'] == 'inconsistent' for item in result['candidates'])


def test_service_keeps_explicit_stop_distance_risk_without_upgrade(tmp_path):
    def review(candidates):
        return {'reviews': [{'code': item['code'], 'verdict': 'watch', 'confidence': .9,
                             'hard_risk': True, 'numeric_facts': numeric_facts(item),
                             'risks': [f"止损{item['plan']['stop_loss']}距现价约15%，保持观察"]}
                            for item in candidates]}
    result = _service(tmp_path, qwen=review, deepseek=review).run()
    assert result['review_complete'] is True and result['candidates']
    assert not any(item.get('eligible_for_intraday_review') for item in result['candidates'])
    for item in result['candidates']:
        for label in ['qwen', 'deepseek']:
            checked = item[f'{label}_review']
            assert checked['numeric_consistency']['status'] == 'checked'
            assert checked['verdict'] == 'watch' and checked['hard_risk'] is True
            assert checked['risks'] == [f"止损{item['plan']['stop_loss']}距现价约15%，保持观察"]


def test_service_keeps_multiday_risk_without_upgrading_consensus(tmp_path):
    risk = '连续四日涨幅37.79%，投机情绪过热'
    def review(candidates):
        return {'reviews': [{'code': item['code'], 'verdict': 'watch', 'hard_risk': True,
                             'numeric_facts': numeric_facts(item), 'risks': [risk]}
                            for item in candidates]}
    result = _service(tmp_path, qwen=review, deepseek=review).run()
    assert result['review_complete'] and result['candidates']
    assert not any(item['eligible_for_intraday_review'] for item in result['candidates'])
    for item in result['candidates']:
        for label in ['qwen', 'deepseek']:
            checked = item[f'{label}_review']
            assert checked['numeric_consistency']['status'] == 'checked'
            assert checked['verdict'] == 'watch' and checked['hard_risk']
            assert checked['risks'] == [risk]


def test_dated_announcement_pe_checks_the_issuer_value_and_today_separately():
    item = {"source": "cninfo", "body_excerpt_available": True, "published_date": "2026-11-17",
            "excerpt": "证券代码：000819 证券简称：岳阳兴长。公司股票价格短期波动较大，动态市盈率处于184.53倍的较高水平。"}
    candidate = {"code": "000819", "name": "岳阳兴长", "pe": 6852.95,
                 "facts": {"snapshot_fetched_at": "2026-11-19T14:26:31+08:00"},
                 "research_evidence": {"announcements": {"items": [item]}}}
    quote = "公司2026-11-17异常波动公告明确提示动态市盈率184.53倍，与快照PE 6852.95倍口径不同"
    def errors(text):
        return validate_review_facts({"facts": [text], "numeric_facts": numeric_facts(candidate)}, candidate)
    assert not errors(quote)
    assert errors(quote.replace("184.53", "6852.95"))[0]["expected"] == 184.53
    assert errors(quote.replace("快照PE 6852.95", "快照PE 184.53"))
    assert errors(quote.replace("11-17", "11-16"))
    assert errors(quote.replace("动态市盈率", "同行动态市盈率"))
    item["excerpt"] = item["excerpt"].replace("000819", "000820")
    assert errors(quote)


def test_dated_trade_disclosure_checks_turnover_for_that_session():
    item = {"published_date": "2026-11-18", "title": "安泰集团600408龙虎榜数据(11-18",
            "snippet": "交易所2026年11月18日公布的交易公开信息显示，安泰集团上榜。安泰集团当日收报3.71元，成交额8.78亿。"}
    candidate = {"code": "600408", "name": "安泰集团", "amount": 701220000,
                 "facts": {"snapshot_fetched_at": "2026-11-20T10:27:21+08:00"},
                 "research_evidence": {"announcements_and_news": {"items": [item]}}}
    quote = "11月18日因高换手登龙虎榜，当日换手率23.23%、成交额8.78亿"
    def errors(text):
        return validate_review_facts({"risks": [text]}, candidate)
    assert not errors(quote)
    assert errors(quote.replace("8.78亿", "7.0122亿"))[0]["error"] == "dated_claim_mismatch"
    assert errors(quote + "，今天成交额8.78亿")
    assert errors(quote.replace("8.78亿", "8.78亿港元"))
    assert errors(quote.replace("18日", "17日"))
    item["title"] = "多股龙虎榜排名"
    assert errors(quote)


def test_valuation_source_label_cannot_hide_a_wrong_snapshot_multiple():
    risk = "PE/PB为2026-11-19百度口径研究估值，与快照非同一时点"
    candidate = {"code": "HK06690", "pb": 1.45}
    assert not validate_review_facts({"risks": [risk]}, candidate)
    assert validate_review_facts({"risks": [risk + "，当前PB为2026倍"]}, candidate)


def test_issuer_news_return_is_checked_for_its_date_without_replacing_current_return():
    item = {"published_date": "2026-11-30", "title": "11月30日模塑科技涨9.97%，基金重仓该股"}
    candidate = {"code": "000700", "name": "模塑科技", "change_pct": 1.55, "pe": 873.54,
                 "facts": {"snapshot_fetched_at": "2026-12-02T20:05:25+08:00"},
                 "research_evidence": {"announcements_and_news": {"items": [item]}}}
    news = "新闻检索非交易所公告，11月30日涨9.97%的报道未经正式公告核实"

    def errors(text):
        return validate_review_facts({"risks": [text], "numeric_facts": numeric_facts(candidate)}, candidate,
                                     require_echo=True)

    assert not errors(news + "，今日涨幅1.55%，PE 873.54倍")
    assert errors(news.replace("9.97", "1.55"))[0]["error"] == "dated_claim_mismatch"
    assert errors(news.replace("11月30", "12月1"))[0]["error"] == "unsupported_dated_claim"
    assert errors("11月30日涨9.97%")[0]["error"] == "unsupported_dated_claim"
    assert errors(news + "，今日涨幅9.97%")[0]["error"] == "snapshot_claim_mismatch"
    assert errors("PE 873倍")[0]["error"] == "snapshot_claim_mismatch"
    item["title"] = item["title"].replace("模塑科技", "其他公司")
    assert errors(news)[0]["error"] == "unsupported_dated_claim"


def test_scanner_returns_use_their_own_horizon_and_keep_daily_checks():
    candidate = {"code": "000026", "change_pct": 3.2, "momentum20": 0.22706422, "momentum60": -0.121}
    review = {"numeric_facts": numeric_facts(candidate), "risks": ["20日涨约22.7%，60个交易日跌12.1%，当日涨3.2%"]}
    assert not validate_review_facts(review, candidate, require_echo=True)
    for claim in ("20日涨3.2%", "20日跌22.7%", "60日涨12.1%", "20日涨22.7%，今日涨22.7%",
                  "12月20日涨22.7%", "2026-12-20日涨22.7%", "120日涨22.7%", "1日涨22.7%",
                  "20日涨2,2.7%", "第20日涨22.7%", "20日涨幅22.7%，当日跌3.2%"):
        assert validate_review_facts({"facts": [claim]}, candidate), claim
    assert validate_review_facts(review, {**candidate, "momentum20": None})
    assert validate_review_facts({**review, "numeric_facts": {"change_pct": 22.7}}, candidate, require_echo=True)


def test_dated_news_same_day_is_bound_to_issuer_date_and_explicit_report():
    news = {"published_date": "2026-12-14", "title": "午后，直线拉升！600408，涨停炸板",
            "snippet": "12月14日午后，煤炭走强。截至发稿，安泰集团股价报3.87元/股，日涨幅达8.4%，换手率17.78%"}
    candidate = {"code": "600408", "name": "安泰集团", "change_pct": 0,
                 "facts": {"snapshot_fetched_at": "2026-12-15T10:26:57+08:00"},
                 "research_evidence": {"announcements_and_news": {"items": [news]}}}
    claim = "12月14日新闻显示该股午后直线拉升涨停后反复炸板，当日涨幅8.4%"

    def errors(text):
        return validate_review_facts({"facts": [text]}, candidate)

    assert not errors(claim)
    assert errors(claim.replace("8.4", "0"))
    assert errors(claim.replace("14日", "13日"))
    assert errors(claim.replace("当日", "今日"))
    assert errors(claim + "，当日涨幅8.4%")
    assert errors(claim.replace("新闻", "快照"))
    assert errors(claim.replace("午后", "收盘"))
    assert errors("12月14日新闻显示该股午后拉升，当日涨幅8.4%，今日涨8.4%")
    news["snippet"] = news["snippet"].replace("安泰集团", "其他公司")
    assert errors(claim)
    news.update(title="12月14日安泰集团涨6.68%，基金重仓该股", snippet="")
    assert not errors("12月14日新闻报道山西证券一个月前给出买入评级，当日涨6.68%")
    assert errors("12月14日新闻报道，当日跌6.68%")


def test_momentum_retry_points_to_ratio_instead_of_daily_snapshot():
    from scripts.market_scan import ReviewResponseError, _review_retry_feedback

    candidate = {"code": "000026", "change_pct": 3.2, "momentum20": 0.22706422}
    errors = validate_review_facts({"facts": ["20日涨3.2%"]}, candidate)
    exc = ReviewResponseError("response_numeric_fact_mismatch", numeric_errors={"000026": errors})
    feedback = _review_retry_feedback(exc, [candidate])
    assert feedback["numeric_errors"]["000026"] == [{"field": "momentum20", "expected_ratio": 0.22706422}]


def test_hk_intraday_wire_binds_one_issuer_to_one_historical_move():
    item = {"published_date": "2026-12-14", "published_at": "2026-12-14T13:41:00+08:00",
            "snippet": "截至发稿，小米集团-W(01810.HK)涨3.32%，舜宇光学科技(02382.HK)涨2.09%，高伟电子(01415.HK)涨1.89%。"}
    candidate = {"code": "HK02382", "name": "舜宇光学科技", "change_pct": 2.73,
                 "facts": {"snapshot_fetched_at": "2026-12-16T14:26:49+08:00"},
                 "research_evidence": {"announcements_and_news": {"items": [item]}}}
    claim = "索引2026-12-15两条公告；财联社12-14报道当日涨2.09%"

    def errors(text):
        return validate_review_facts({"facts": [text]}, candidate)

    assert not errors(claim + "，今日涨2.73%")
    for other in ("3.32", "1.89", "2.73"):
        assert errors(claim.replace("2.09", other))
    for before, after in (("涨", "跌"), ("当日", "今日"), ("12-14", "12-13"),
                          ("报道", "收盘报道"), ("报道", ""), ("12-14", "")):
        assert errors(claim.replace(before, after))
    assert errors(claim + "，今日涨2.09%")
    item["snippet"] = item["snippet"].replace("02382", "02383")
    assert errors(claim)
    item["snippet"] = "截至发稿，舜宇光学科技(02382.HK)涨2.09%，舜宇光学科技(02382.HK)涨2.19%。"
    assert errors(claim)[0]["error"] == "unsupported_dated_claim"


def test_reported_turnover_needs_matching_disclosure_and_cannot_override_snapshot():
    item = {"published_date": "2026-12-15", "title": "大港股份002077龙虎榜数据(12-15)",
            "snippet": "交易所2026年12月15日公布的交易公开信息显示，大港股份上榜。大港股份当日收报14.07元，涨跌幅10.01%，换手率10.26%，成交额8.12亿。"}
    candidate = {"code": "002077", "name": "大港股份", "amount": 1410210000,
                 "facts": {"snapshot_fetched_at": "2026-12-16T20:05:29+08:00"},
                 "research_evidence": {"announcements_and_news": {"items": [item]}}}
    claim = "东方财富Choice 2026-12-15报道龙虎榜：当日收14.07元、涨跌幅10.01%、换手10.26%、成交额8.12亿(新闻非公告)"

    def errors(text):
        return validate_review_facts({"facts": [text]}, candidate)

    assert not errors(claim + "，今日成交额14.1021亿")
    assert errors(claim + "，今日成交额8.12亿")
    for before, after in (("12-15", "12-14"), ("8.12亿", "8.12万"), ("8.12亿", "14.1021亿"),
                          ("当日", "今日"), ("当日", "当日其他公司"), ("2026-12-15", ""), ("8.12亿", "8.12亿港元")):
        assert errors(claim.replace(before, after))
    item["title"] = item["title"].replace("002077", "002078")
    assert errors(claim)


@pytest.mark.parametrize("lead", [
    "2026-12-16东方财富Choice数据龙虎榜报道：当日",
    "12月16日龙虎榜显示该股", "昨日龙虎榜显示", "2026年12月16日新闻检索显示当日",
    "新闻检索显示12月16日该股涨停、炸板、再涨停，",
])
def test_session_amount_stays_bound_to_one_report(lead):
    item = {"published_date": "2026-12-16", "title": "青山纸业600103龙虎榜数据12-16",
            "snippet": "交易所2026年12月16日公布的交易公开信息显示，青山纸业当日收报3.5元，成交额12.33亿。"}
    stock = {"code": "600103", "name": "青山纸业", "amount": 1181150000,
             "facts": {"snapshot_fetched_at": "2026-12-17T10:26:40+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [item]}}}
    claim = lead + "收报3.5元、涨跌幅10.06%、换手率16.39%、成交额12.33亿"

    def errors(text):
        return validate_review_facts({"facts": [text]}, stock)

    assert not errors(claim + "，今日成交额11.8115亿")
    assert errors(claim.replace("12.33", "11.8115"))
    assert errors(claim.replace("成交额", "其他公司成交额"))
    assert errors(claim + "，今日成交额12.33亿")
    assert errors("天奇股份002009 " + claim)
    assert errors("其他公司" + claim)
    assert errors("龙虎榜显示成交额12.33亿")
    assert errors("12月15日龙虎榜显示成交额12.33亿")
    assert errors("昨日龙虎榜显示成交额12.33亿港元")
    stock["facts"]["snapshot_fetched_at"] = "2026-12-18"
    assert errors("昨日龙虎榜显示成交额12.33亿")
    item["title"] = item["title"].replace("600103", "600104")
    assert errors(claim)


def test_session_summary_validates_all_metrics_and_switches_back_to_snapshot():
    item = {"published_date": "2026-12-17", "title": "襄阳轴承000678龙虎榜数据(12-17)",
            "snippet": "交易所2026年12月17日公布的交易公开信息显示，襄阳轴承上榜。"
                       "襄阳轴承当日收报18.46元，涨跌幅10.01%，偏离值9.86%，换手率20.73%，成交额16.83亿。"}
    stock = {"code": "000678", "name": "襄阳轴承", "amount": 1382180000, "price": 18.75,
             "change_pct": 1.57, "turnover_rate": 15.6, "facts": {"snapshot_fetched_at": "2026-12-18"},
             "research_evidence": {"announcements_and_news": {"items": [item]}}}

    def errors(text):
        return validate_review_facts({"facts": [text], "numeric_facts": numeric_facts(stock)}, stock, require_echo=True)

    quote = "2026-12-17东方财富Choice数据称当日收报18.46元、涨跌幅10.01%、换手率20.73%、成交额16.83亿并上龙虎榜"
    assert not errors(quote + "，今日涨幅1.57%，现价18.75元，成交额13.8218亿")
    assert not errors("2026-12-17新闻检索（非交易所公告）：收报18.46元、涨跌幅10.01%、换手率20.73%、成交额16.83亿")
    assert not errors("2026-12-17龙虎榜显示当日涨跌幅10.01%，换手率20.73%，成交额16.83亿")
    assert not errors("新闻检索（非交易所公告）：12-17收18.46元、涨10.01%、成交额16.83亿、换手20.73%")
    assert not errors("龙虎榜昨日涨幅10.01%，今日涨幅1.57%")
    for actual, wrong in (("18.46", "18.75"), ("10.01", "1.57"), ("20.73", "15.6"), ("16.83", "13.8218"),
                          ("10.01", "-10.01"), ("16.83亿", "16.83万"), ("12-17", "12-16"),
                          ("12-17", "12-19"), ("12-17", "02-30"), ("18.46元", "18.46港元")):
        assert errors(quote.replace(actual, wrong)), wrong
    for text in ("今日成交额16.83亿", "今日涨幅10.01%", "现价18.46元", "今日换手率20.73%"):
        assert errors(quote + "，" + text)
    assert errors("600468 " + quote)
    assert errors("2026-12-17龙虎榜当日涨跌幅1.57%")
    assert errors("2026-12-16龙虎榜显示当日成交额13.8218亿")
    item["snippet"] += "襄阳轴承当日收报18.46元，涨跌幅9.01%，成交额16.93亿。"
    assert errors(quote)[0]["error"] == "unsupported_dated_claim"


def test_dated_summary_does_not_absorb_other_issuer_or_a_different_year():
    item = {"published_date": "2026-12-31", "title": "甲公司600001龙虎榜数据",
            "snippet": "交易所2026年12月31日公布，甲公司当日收报5元，涨跌幅-3%，成交额2亿。"}
    stock = {"code": "600001", "name": "甲公司", "amount": 123, "change_pct": 1,
             "facts": {"snapshot_fetched_at": "2027-01-04"},
             "research_evidence": {"announcements_and_news": {"items": [item]}}}

    def errors(text):
        return validate_review_facts({"facts": [text]}, stock)

    assert not errors("12月31日龙虎榜：当日跌幅3%，成交额2亿")
    assert errors("昨日龙虎榜：当日跌幅3%，成交额2亿")
    assert errors("2025-12-31龙虎榜：当日跌幅3%，成交额2亿")
    item["snippet"] = item["snippet"].replace("成交额", "乙公司收报6元，成交额")
    assert errors("12月31日龙虎榜显示成交额2亿")


@pytest.mark.parametrize("suffix", ["2-7%", "2%至7%", "2.0 ～ 7.5％", "2–7%"])
def test_entry_distance_range_is_not_an_absolute_price(suffix):
    stock = {"code": "000700", "price": 18.34}
    text = "入场区17.10-18.03距当前价约" + suffix + "回调空间"
    assert not validate_review_facts({"inferences": [text]}, stock)
    assert validate_review_facts({"inferences": [text + "，当前价2元"]}, stock)
    assert validate_review_facts({"view": text, "numeric_facts": {"price": 2, "currency": "CNY"}}, stock)


@pytest.mark.parametrize("text", ["当前价约2-7%", "距当前价2元-7%", "距当前价2至7元", "距当前价7-2%",
                                  "止损7.9距现价2-7%", "距当前价2-7%港元", "距当前价2-7%人民币"])
def test_relative_range_requires_unambiguous_percent_context(text):
    assert validate_review_facts({"facts": [text]}, {"code": "000700", "price": 18.34})


def test_same_day_wire_turnover_is_scoped_to_issuer_source_and_minute():
    item = {"source": "财中社", "published_date": "2026-12-21", "published_at": "2026-12-21T14:21:00+08:00",
            "title": "药明康德(02359)盘中涨超4%",
            "snippet": "12月21日，药明康德盘中涨超4%，截至发稿，涨3.55%，报198.10港元，成交额6.65亿港元。其他消息"}
    wire = {"items": [item]}
    stock = {"code": "HK02359", "name": "药明康德", "amount": 951718864.9,
             "facts": {"snapshot_fetched_at": "2026-12-21T20:09:10+08:00"},
             "research_evidence": {"announcements_and_news": wire}}
    text = "新闻（财中社2026-12-21T14:21）：盘中涨超4%，截至发稿涨3.55%报198.10港元，成交额6.65亿港元"
    def check(t):
        return validate_review_facts({"facts": [t]}, stock)

    assert not check(text + "，快照收盘成交额9.52亿HKD")
    assert check(text + "，快照收盘成交额6.65亿港元")
    for before, after in [("亿港元", "亿人民币"), ("14:21", "14:20"), ("财中社", "其他来源"),
                          ("3.55", "5.55"), ("198.10", "918.10"), ("2026-12-21", "2026-12-20"),
                          ("6.65", "9.52"), ("6.65", "6650"), ("截至发稿", "截至收盘")]:
        assert check(text.replace(before, after))
    for change in ({"headline_only": True}, {"title": "药明康德(02358)盘中涨超4%"},
                   {"snippet": item["snippet"].replace("药明康德", "其他公司")},
                   {"published_at": "2026-12-21T14:21"}, {"published_date": "2026-12-20"}):
        wire["items"] = [{**item, **change}]
        assert check(text)
    wire["items"] = [item, {**item, "snippet": item["snippet"].replace("6.65", "6.66")}]
    assert check(text)
    wire["items"] = [item]
    stock["facts"]["snapshot_fetched_at"] = "2026-12-21T14:20:59+08:00"
    assert check(text)


def test_announcement_pb_must_match_issuer_date_and_subject_separately():
    item = {"source": "cninfo", "published_date": "2026-12-23", "body_excerpt_available": True,
            "excerpt": "证券代码：603955 证券简称：灵动股份。根据中证指数有限公司发布的市净率（中上协行业分类），"
                       "公司所处行业最新市净率为0.47。公司最新市净率为2.79，明显高于行业平均水平。"}
    candidate = {"code": "603955", "name": "灵动股份", "pb": 2.63,
                 "facts": {"snapshot_fetched_at": "2026-12-24T10:00:00+08:00"},
                 "research_evidence": {"announcements": {"items": [item]}}}
    def errors(text):
        return validate_review_facts({"risks": [text], "numeric_facts": numeric_facts(candidate)}, candidate)
    assert fact_contract(candidate)["announcement_pb"] == [
        {"date": "2026-12-23", "subject": "industry", "pb": 0.47},
        {"date": "2026-12-23", "subject": "issuer", "pb": 2.79}]
    claim = "2026年12月23日公告披露公司PB 2.79，行业PB 0.47。今日快照PB 2.63"
    assert not errors(claim)
    assert not errors("2026-12-23公告披露公司最新市净率为2.79。2026-12-23公告披露行业市净率为0.47")
    for old, new in [("2.79", "2.63"), ("0.47", "2.79"), ("2.63", "2.79"), ("公司", "其他公司"),
                     ("23日", "22日"), ("23日", "24日"), ("2.79", "2.79%"), ("2026年", "")]:
        assert errors(claim.replace(old, new))
    assert errors("公告披露公司PB 2.79") and errors("当前PB 2.79")
    item["excerpt"] += "公司最新市净率为3.50。"
    assert errors(claim)
    item["excerpt"] = item["excerpt"].split("明显")[0].replace("603955", "603956")
    assert errors(claim) and "announcement_pb" not in fact_contract(candidate)


@pytest.mark.parametrize("stamp", ["2026-12-25", "2026年12月25日", "12月25日", "2026/12/25", "今日"])
def test_explicit_session_labels_and_listing_threshold(stamp):
    news = {"published_date": "2026-12-24", "title": "恒工精密301261龙虎榜数据12-24)",
            "snippet": "交易所2026年12月24日公布的交易公开信息显示，恒工精密因成为日涨幅达到15%的前5只证券上榜。"
                       "恒工精密当日收报88.2元，涨跌幅20.00%，成交额7.42亿。"}
    stock = {"code": "301261", "name": "恒工精密", "price": 86.66, "change_pct": -1.75, "amount": 993720000,
             "facts": {"snapshot_fetched_at": "2026-12-25T19:11:26+08:00"},
             "research_evidence": {"announcements_and_news": {"items": [news]}}}

    def check(text):
        return validate_review_facts({"facts": [text], "numeric_facts": numeric_facts(stock)}, stock, require_echo=True)

    for label, correct, wrong in [("涨跌幅", "-1.75%", "15%"), ("收盘价", "86.66元", "125元"),
                                  ("成交额", "9.9372亿元", "7.42亿元")]:
        assert not check(stamp + label + correct)
        assert check(stamp + label + wrong)
    text = "新闻检索显示2026-12-24该股因日涨幅达15%登龙虎榜，当日收报88.2元、涨跌幅20.00%。"
    assert not check(text)
    assert check(text.replace("15%", "12%"))
    assert check(text.replace("20.00%", "15%"))
    assert check(text.replace("12-24", "12-23"))
    assert not check("2026-12-24涨跌幅20.00%，" + stamp + "涨跌幅-1.75%")
    assert check("2026-12-24涨跌幅20.00%，" + stamp + "涨跌幅15%")
    assert check("2026-12-24收盘价86.66元")
    assert not check("2026-12-24收盘价88.2元")
    assert check("昨日收盘价86.66元")
    assert not check("昨日收盘价88.2元")
    stock["facts"]["snapshot_fetched_at"] = "2026-12-25T10:11:26+08:00"
    assert check(stamp + "收盘价86.66元")
