"""Request the provider's live HK namespace without changing quote admission."""
from datetime import datetime, timedelta
from threading import Barrier
from zoneinfo import ZoneInfo

import pytest
from io import BytesIO

from scripts.intraday_session import TencentBatchQuoteFetcher, parse_tencent_batch, to_tencent_symbol
from src.services.tencent_market_snapshot import _parse_payload, load_fresh_hk_membership_snapshot
from src.services import tencent_market_snapshot as snapshot

NOW = datetime(2026, 11, 4, 9, 32, tzinfo=ZoneInfo('Asia/Shanghai'))


def record(key='r_hk00981', *, age=5, price='42.560', code='00981', currency='HKD'):
    fields = [''] * 78
    fields[1:7] = ['中芯国际', code, price, '43.4', '42.8', '1000']
    fields[30] = (NOW - timedelta(seconds=age)).strftime('%Y/%m/%d %H:%M:%S') if age is not None else ''
    fields[32], fields[37], fields[75] = '-0.14', '76580520.000', currency
    return f'v_{key}="{"~".join(fields)}";'


class Response:
    def __init__(self, body): self.body = body.encode('gbk')
    def __enter__(self): return self
    def __exit__(self, *_args): pass
    def read(self): return self.body


@pytest.mark.parametrize('age,price,fresh', [(5, '42.560', True), (90, '42.560', True),
    (91, '42.560', False), (-31, '42.560', False), (None, '42.560', False), (5, '', False)])
def test_live_key_runs_through_both_real_parsers_with_original_time_and_price_gates(age, price, fresh):
    payload = record(age=age, price=price)
    intraday = parse_tencent_batch(payload, ['HK00981'], fetched_at=NOW)['HK00981']
    scan = _parse_payload(payload, ['HK00981'], now=NOW, freshness_seconds=90)
    assert (not intraday.is_stale) is fresh
    assert ('HK00981' in scan) is fresh
    if fresh:
        assert intraday.price == 42.56
        assert intraday.stale_seconds == age
        assert intraday.provider_timestamp != intraday.fetched_at
        assert scan['HK00981']['amount'] == 76_580_520


def test_scan_rejects_even_a_one_second_future_quote():
    assert not _parse_payload(record(age=-1), ['HK00981'], now=NOW, freshness_seconds=90)


def test_tencent_membership_uses_each_response_clock_and_discards_quotes_aged_during_fetch(monkeypatch):
    end = NOW + timedelta(seconds=97)
    clocks = iter((NOW, end, end))

    class ResponseClock(datetime):
        @classmethod
        def now(cls, _tz):
            return next(clocks)

    monkeypatch.setattr(snapshot, "datetime", ResponseClock)
    monkeypatch.setattr(snapshot, "_HK_BATCH_WORKERS", 1)
    replies = iter((record(age=0), record("r_hk00982", code="00982", age=-95)))
    result = load_fresh_hk_membership_snapshot(
        ["HK00981", "HK00982"], endpoints=("https://example.test/q=",), chunk_size=1,
        opener=lambda *_args, **_kwargs: Response(next(replies)),
    )
    assert [row["code"] for row in result["records"]] == ["HK00982"]
    assert result["expired_during_batch_count"] == 1
    assert result["fetched_at"] == end.isoformat()


def test_independent_tencent_batches_overlap_and_reject_stale_rows():
    running = Barrier(2)

    def opener(req, **_kwargs):
        running.wait(timeout=2)
        code = req.full_url[-5:]
        return Response(record(f"r_hk{code}", code=code, age=91 if code == "00982" else 90))

    result = load_fresh_hk_membership_snapshot(
        ["HK00981", "HK00982"], now=NOW, chunk_size=1,
        endpoints=(snapshot.PRIMARY_ENDPOINT,), opener=opener,
    )
    assert [row["code"] for row in result["records"]] == ["HK00981"]
    assert result["route_stats"][1]["rejection_counts"] == {"stale_timestamp": 1}


@pytest.mark.parametrize('key,code', [('r_hk00981', '01347'), ('r_hk00981', ''),
                                    ('r_sh00981', '00981'), ('x_r_hk00981', '00981')])
def test_new_namespace_requires_matching_full_provider_code_and_hk_market(key, code):
    payload = record(key, code=code)
    assert parse_tencent_batch(payload, ['HK00981'], fetched_at=NOW)['HK00981'].is_stale
    assert not _parse_payload(payload, ['HK00981'], now=NOW, freshness_seconds=90)


@pytest.mark.parametrize('alternate', [False, True])
def test_existing_routes_request_live_key_without_additional_calls(alternate):
    calls = []
    def opener(request, *, timeout):
        calls.append(request.full_url)
        assert timeout == 8
        assert request.full_url.endswith('q=r_hk00981')
        if alternate and len(calls) == 1:
            raise TimeoutError('primary unavailable')
        return Response(record())
    fetcher = TencentBatchQuoteFetcher(opener=opener, retry_backoff_seconds=0)
    quote = fetcher.fetch(['HK00981'], now=NOW)['HK00981']
    assert not quote.is_stale and quote.price == 42.56
    assert len(calls) == (2 if alternate else 1)
    assert fetcher.last_diagnostics['route_stats'][-1]['requested_keys'] == ['r_hk00981']
    calls.clear()
    snapshot = load_fresh_hk_membership_snapshot(['HK00981'], now=NOW, opener=opener)
    assert snapshot['fresh_count'] == 1
    assert len(calls) == (2 if alternate else 1)
    assert snapshot['route_stats'][-1]['requested_keys'] == ['r_hk00981']


def test_mixed_batch_keeps_a_share_key_and_accepts_legacy_hk_response():
    assert to_tencent_symbol('HK00981') == 'r_hk00981'
    assert to_tencent_symbol('601318') == 'sh601318'
    assert to_tencent_symbol('300408') == 'sz300408'
    payload = record('hk00981')
    assert not parse_tencent_batch(payload, ['HK00981'], fetched_at=NOW)['HK00981'].is_stale
    assert 'HK00981' in _parse_payload(payload, ['HK00981'], now=NOW, freshness_seconds=90)


@pytest.mark.parametrize('key', ['hk00981', 'r_hk00981'])
def test_hk_raw_turnover_is_hkd_and_is_not_multiplied_as_a_share_ten_thousands(key):
    quote = _parse_payload(record(key), ['HK00981'], now=NOW, freshness_seconds=90)['HK00981']
    assert quote['amount'] == 76_580_520


@pytest.mark.parametrize('currency', ['', 'USD', 'CNY'])
def test_live_hk_key_does_not_admit_an_unknown_or_different_currency(currency):
    payload = record(currency=currency)
    assert parse_tencent_batch(payload, ['HK00981'], fetched_at=NOW)['HK00981'].is_stale
    assert not _parse_payload(payload, ['HK00981'], now=NOW, freshness_seconds=90)
    fetcher = TencentBatchQuoteFetcher(opener=lambda *_args, **_kwargs: Response(payload),
                                       retry_backoff_seconds=0)
    assert fetcher.fetch(['HK00981'], now=NOW)['HK00981'].is_stale
    reason = 'unsupported_currency' if currency else 'missing_currency'
    assert fetcher.last_diagnostics['route_rejections'] == {reason: 2}


@pytest.mark.parametrize("age", [90, 91, -1])
def test_targeted_sina_rejects_old_or_future_quotes(age):
    stamp = NOW - timedelta(seconds=age)
    fields = [""] * 19
    fields[1], fields[6], fields[8], fields[11], fields[12] = "中芯国际", "42.56", "0.2", "42560", "1000"
    fields[17], fields[18] = stamp.strftime("%Y/%m/%d %H:%M:%S").split()
    raw = f'var hq_str_rt_hk00981="{",".join(fields)}";'.encode("gb18030")
    result = snapshot.load_sina_hk_membership_snapshot(
        ["HK00981"], now=NOW, opener=lambda *_args, **_kwargs: BytesIO(raw),
    )
    assert bool(result["records"]) is (age == 90)


@pytest.mark.parametrize(("seconds", "price", "confirmed"), [(1, 42.56, True), (3, 42.56, False), (1, 42.57, False)])
def test_confirmed_close_requires_agreeing_prices_and_nearby_timestamps(monkeypatch, seconds, price, confirmed):
    fetched = NOW.replace(hour=20)
    stamp = NOW.replace(hour=16, minute=8)

    class FixedTime(datetime):
        @classmethod
        def now(cls, *_):
            return fetched

    def payload(stamp, price):
        return {"records": [{"code": "HK00981", "name": "中芯国际", "price": price, "change_pct": 1.2,
                             "provider_timestamp": stamp.isoformat(), "volume": 1000, "amount": 42560}],
                "provider_errors": []}

    monkeypatch.setattr(snapshot, "datetime", FixedTime)
    monkeypatch.setattr(snapshot, "load_fresh_hk_membership_snapshot", lambda *_a, **_kw: payload(stamp, 42.56))
    monkeypatch.setattr(snapshot, "load_sina_hk_membership_snapshot",
                        lambda *_a, **_kw: payload(stamp + timedelta(seconds=seconds), price))
    assert bool(snapshot.load_confirmed_hk_closes(NOW.date(), {"HK00981"})["rows"]) is confirmed


def test_conflicting_stale_routes_cannot_supply_price_evidence():
    responses = iter([record(age=180, price="42.56"), record(age=160, price="42.57")])
    result = load_fresh_hk_membership_snapshot(
        ["HK00981"], now=NOW, opener=lambda *a, **kw: Response(next(responses)), allow_empty=True)
    assert result["records"] == []
    assert result["stale_evidence"]["HK00981"] == {"conflict": True}
