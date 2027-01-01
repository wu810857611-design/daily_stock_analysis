"""Use installed calendars and the production gates, including dates between sessions."""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from scripts.intraday_session import active_symbols_at
from scripts.market_scan_calendar import evaluate_market_sessions
from src.core.trading_calendar import get_effective_trading_date, infer_market_phase, market_session_close
from src.services.close_analysis_context import close_open_markets


def local(day, hour=10, minute=25):
    return datetime(2027, *day, hour, minute, tzinfo=ZoneInfo("Asia/Shanghai"))


def test_all_mainland_and_southbound_sessions():
    # Independent weekday exceptions from the two 2026-12-23 exchange notices.
    closed = {"0101", "0205", "0208", "0209", "0210", "0211", "0212", "0405", "0503",
              "0504", "0505", "0609", "0915", "1001", "1004", "1005", "1006", "1007"}
    extra = {"0326", "0329", "0513", "0701", "0916", "1008", "1227"}
    for offset in range(365):
        now = local((1, 1)) + timedelta(days=offset)
        day = now.strftime("%m%d")
        mainland = now.weekday() < 5 and day not in closed
        for hour in (10, 14):
            gate = evaluate_market_sessions(now.replace(hour=hour))
            southbound = mainland and day not in extra and not (hour == 14 and day in {"1224", "1231"})
            assert not gate["calendar_degraded"], now
            assert ("cn" in gate["active_markets"]) == mainland, now
            assert ("hk" in gate["active_markets"]) == southbound, now
        assert ("cn" in close_open_markets(now.date().isoformat())) == mainland, now


def test_rollover_sessions():
    stocks = ["300308", "HK00981"]
    assert not close_open_markets("2027-01-01")
    assert close_open_markets("2027-01-04") == {"cn", "hk"}
    assert not active_symbols_at(stocks, local((1, 1)))
    assert active_symbols_at(stocks, local((1, 4))) == stocks
    assert not active_symbols_at(stocks, local((1, 4), 12, 30))
    assert active_symbols_at(stocks, local((1, 4), 13, 1)) == stocks
    assert get_effective_trading_date("cn", local((1, 4), 9, 20)) == date(2026, 12, 31)
    assert get_effective_trading_date("cn", local((1, 4), 15, 0)) == date(2027, 1, 4)
    assert get_effective_trading_date("cn", local((2, 15))) == date(2027, 2, 4)
    assert market_session_close("cn", local((1, 4))) == local((1, 4), 15, 0)


@pytest.mark.parametrize("hm,phase", [
    ((9, 20), "premarket"), ((9, 30), "intraday"), ((11, 30), "lunch_break"),
    ((13, 0), "intraday"), ((14, 57), "closing_auction"), ((15, 0), "postmarket"),
])
def test_first_day_phases(hm, phase):
    assert infer_market_phase("cn", current_time=local((1, 4), *hm)).value == phase


@pytest.mark.parametrize("age,sent", [(89, 1), (89.9, 0)])
def test_dispatch_rechecks_age_and_updates_restored_ledger(monkeypatch, age, sent):
    import json
    from types import SimpleNamespace
    from scripts import intraday_session as monitor

    now = local((1, 4))
    state = monitor._empty_state(now)
    event = {"symbol": "HK00981", "event_id": "quote", "condition": "risk", "payload": {
        "kind": "trade_decision", "action_code": next(iter(monitor._DECISION_ACTION_LABELS)),
        "quote_time": (now - timedelta(seconds=age)).isoformat(),
        "valid_until": local((1, 4), 16, 0).isoformat()}}
    state.update(outbox=[event], event_ledger=[event])
    state = json.loads(json.dumps(state))
    clock = iter([0, 0.2, 0.5])
    monkeypatch.setattr(monitor, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    monkeypatch.setattr(monitor, "render_outbox", lambda *a, **kw: "test")
    deliveries = []
    assert monitor.flush_outbox(state, now=now, sender=lambda **kw: deliveries.append(kw) or True) == sent
    assert len(deliveries) == sent
    assert not state["outbox"]
    if sent:
        audit = state["event_ledger"][0]["last_dispatch"]
        assert audit["quote_age_seconds"] == 89.2
        assert audit["sender_accepted"] and audit["returned_at"] > audit["started_at"]
    else:
        assert "last_dispatch" not in state["event_ledger"][0]
