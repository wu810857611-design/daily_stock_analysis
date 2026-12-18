"""Real worker boundary regressions for the 2026-10-15 blocked SDK request."""
import json
import multiprocessing
import sys
import threading
import time
from types import SimpleNamespace

import pytest
import requests  # noqa: F401 - pre-import the worker's transport dependency.

from scripts import market_scan
from src.services.research_execution import run_isolated


def configure(monkeypatch, completion, *, request_timeout=0.25):
    monkeypatch.setitem(sys.modules, "litellm", SimpleNamespace(completion=completion))
    monkeypatch.setenv("MARKET_SCAN_DEEPSEEK_MODEL", "offline-primary")
    monkeypatch.setenv("LLM_DEEPSEEK_API_KEY", "never-send-offline-secret")
    monkeypatch.setenv("LLM_DEEPSEEK_MODELS", "offline-primary,offline-fallback")
    monkeypatch.setattr(market_scan, "REVIEW_REQUEST_TIMEOUT_SECONDS", request_timeout)
    monkeypatch.setattr(market_scan, "REVIEW_TOTAL_TIMEOUT_SECONDS", 5.0)
    monkeypatch.setattr(market_scan, "REVIEW_RETRY_BACKOFF_SECONDS", 0.01)


def response(kwargs):
    batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
    return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({
        "reviews": [{"code": c["code"], "verdict": "watch", "numeric_facts": {}}
                    for c in batch],
    })}}]}


@pytest.mark.parametrize("label", ["qwen", "deepseek"])
@pytest.mark.parametrize("risk,price,stop", [
    ("ATR占比7.7%而止损距现价约9.4%，在如此高波动下止损极易被日内噪音触发", 20.8, None),
    ("年化波动率76.36%、ATR占比8.4%，止损7.1471距现价约15%，单笔潜在亏损过大", 8.42, 7.1471),
])
def test_real_worker_keeps_relative_stop_risk_without_retry_or_verdict_upgrade(monkeypatch, tmp_path, label, risk, price, stop):
    captured = tmp_path / "stop_distance_requests.jsonl"

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        with captured.open("a") as handle:
            handle.write(json.dumps(body, ensure_ascii=False) + "\n")
        reviews = [{"code": item["code"], "verdict": verdict, "hard_risk": hard_risk,
                    "numeric_facts": item["numeric_fact_contract"]["values"], "risks": [risk]}
                   for item, verdict, hard_risk in zip(body["candidates"], ["watch", "reject"], [False, True])]
        return {"choices": [{"finish_reason": "stop", "message": {
            "content": json.dumps({"reviews": reviews}, ensure_ascii=False)}}]}

    configure(monkeypatch, completion, request_timeout=1.0)
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "offline-primary")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "never-send-offline-secret")
    monkeypatch.setenv("LLM_DASHSCOPE_MODELS", "offline-primary,offline-fallback")
    reviewer = market_scan.build_litellm_reviewer(label)
    result = reviewer([{"code": code, "price": price, "plan": {"stop_loss": stop}}
                       for code in ["002354", "600002"]])
    assert [(r["verdict"], r["hard_risk"]) for r in result["reviews"]] == [("watch", False), ("reject", True)]
    assert all(r["risks"] == [risk] for r in result["reviews"])
    assert len(captured.read_text().splitlines()) == len(reviewer.diagnostics["requests"]) == 1
    assert reviewer.diagnostics["status"] == "completed"
    assert reviewer.diagnostics["completed_candidate_count"] == 2
    assert reviewer.diagnostics["requests"][0]["model_role"] == "primary"
    assert not multiprocessing.active_children()


@pytest.mark.parametrize("label", ["qwen", "deepseek"])
def test_real_worker_keeps_multiday_risk_without_retry_or_upgrade(monkeypatch, tmp_path, label):
    captured = tmp_path / "multiday_requests.jsonl"
    risk = "连续四日涨幅37.79%后换手率高达16.46%，投机情绪过热"
    def completion(**kwargs):
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        with captured.open("a") as handle:
            handle.write(json.dumps(batch) + "\n")
        reviews = [{"code": item["code"], "verdict": verdict, "hard_risk": hard_risk,
                    "numeric_facts": item["numeric_fact_contract"]["values"], "risks": [risk]}
                   for item, verdict, hard_risk in zip(batch, ["watch", "reject"], [False, True])]
        return {"choices": [{"finish_reason": "stop", "message": {
            "content": json.dumps({"reviews": reviews}, ensure_ascii=False)}}]}
    configure(monkeypatch, completion, request_timeout=1.0)
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "offline-primary")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "never-send-offline-secret")
    monkeypatch.setenv("LLM_DASHSCOPE_MODELS", "offline-primary,offline-fallback")
    reviewer = market_scan.build_litellm_reviewer(label)
    result = reviewer([{"code": code, "change_pct": 1.25} for code in ["603598", "600002"]])
    assert [(r["verdict"], r["hard_risk"]) for r in result["reviews"]] == [("watch", False), ("reject", True)]
    assert all(r["risks"] == [risk] for r in result["reviews"])
    assert len(captured.read_text().splitlines()) == len(reviewer.diagnostics["requests"]) == 1
    assert reviewer.diagnostics["status"] == "completed"
    assert reviewer.diagnostics["completed_candidate_count"] == 2
    assert not multiprocessing.active_children()


@pytest.mark.parametrize("label", ["qwen", "deepseek"])
def test_real_worker_keeps_valuation_date_risk_without_retry_or_verdict_upgrade(monkeypatch, tmp_path, label):
    captured = tmp_path / "valuation_date_requests.jsonl"
    risk = "PE/PB为2026-11-02研究口径，与快照非同一时点"

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        with captured.open("a") as handle:
            handle.write(json.dumps(body, ensure_ascii=False) + "\n")
        reviews = [{"code": item["code"], "verdict": verdict, "hard_risk": hard_risk,
                    "numeric_facts": item["numeric_fact_contract"]["values"], "risks": [risk]}
                   for item, verdict, hard_risk in zip(body["candidates"], ["watch", "reject"], [False, True])]
        return {"choices": [{"finish_reason": "stop", "message": {
            "content": json.dumps({"reviews": reviews}, ensure_ascii=False)}}]}

    configure(monkeypatch, completion, request_timeout=1.0)
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "offline-primary")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "never-send-offline-secret")
    monkeypatch.setenv("LLM_DASHSCOPE_MODELS", "offline-primary,offline-fallback")
    reviewer = market_scan.build_litellm_reviewer(label)
    result = reviewer([{"code": "HK00027", "pe": 13.6, "pb": 1.72},
                       {"code": "HK00669", "pe": 17.2, "pb": 2.22}])
    assert [(r["verdict"], r["hard_risk"]) for r in result["reviews"]] == [("watch", False), ("reject", True)]
    assert all(r["risks"] == [risk] for r in result["reviews"])
    assert len(captured.read_text().splitlines()) == len(reviewer.diagnostics["requests"]) == 1
    assert reviewer.diagnostics["status"] == "completed"
    assert reviewer.diagnostics["completed_candidate_count"] == 2
    assert reviewer.diagnostics["requests"][0]["model_role"] == "primary"
    assert not multiprocessing.active_children()


def test_sdk_ignoring_timeout_is_reaped_then_configured_fallback_completes_all_batches(monkeypatch, tmp_path):
    attempts = tmp_path / "attempts"
    def completion(**kwargs):
        with attempts.open("a") as f:
            f.write(kwargs["model"] + "\n")
        if kwargs["model"].endswith("offline-primary"):
            threading.Event().wait()  # Ignores the SDK timeout argument entirely.
        return response(kwargs)
    configure(monkeypatch, completion)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    candidates = [{"code": str(600001 + i)} for i in range(12)]
    # Production invokes reviewers from a daemon thread, not the main thread.
    result = []
    worker = threading.Thread(target=lambda: result.append(reviewer(candidates)), daemon=True)
    started = time.monotonic()
    worker.start()
    worker.join(5)
    assert not worker.is_alive()
    assert len(result[0]["reviews"]) == 12
    assert time.monotonic() - started < 5
    assert attempts.read_text().splitlines() == [
        item for _ in range(3) for item in [
            "deepseek/offline-primary", "deepseek/offline-primary", "deepseek/offline-fallback",
        ]
    ]
    assert reviewer.diagnostics["completed_candidate_count"] == 12
    assert all(b["fallback_used"] for b in reviewer.diagnostics["batches"])
    assert all(r["status"] != "running" for r in reviewer.diagnostics["requests"])
    assert {r.get("error_code") for r in reviewer.diagnostics["requests"] if r["status"] == "failed"} == {"provider_timeout"}
    assert "never-send-offline-secret" not in json.dumps(reviewer.diagnostics)
    assert not multiprocessing.active_children()


def test_all_hanging_models_remain_failed_closed_with_terminal_diagnostics(monkeypatch):
    configure(monkeypatch, lambda **kwargs: threading.Event().wait())
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    with pytest.raises(RuntimeError, match="provider_timeout"):
        reviewer([{"code": "600001"}])
    assert reviewer.diagnostics["status"] == "failed"
    assert reviewer.diagnostics["completed_candidate_count"] == 0
    assert reviewer.diagnostics["request_count"] == 3
    assert all(r["status"] == "failed" for r in reviewer.diagnostics["requests"])
    assert not multiprocessing.active_children()


def test_isolation_preserves_fatal_provider_status_without_retry_or_secret(monkeypatch):
    def completion(**kwargs):
        exc = RuntimeError("never-send-offline-secret")
        exc.status_code = 401
        raise exc
    configure(monkeypatch, completion)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    with pytest.raises(RuntimeError, match="provider_http_401"):
        reviewer([{"code": "600001"}])
    assert reviewer.diagnostics["request_count"] == 1
    assert reviewer.diagnostics["requests"][0]["status_code"] == 401
    assert "never-send-offline-secret" not in json.dumps(reviewer.diagnostics)


def test_review_network_cap_is_not_replaced_by_research_four_second_default(monkeypatch):
    import socket
    assert run_isolated(lambda: socket.getdefaulttimeout(), 10) == 4
    assert run_isolated(lambda: socket.getdefaulttimeout(), 1, network_timeout_seconds=20) == 1
    assert run_isolated(lambda: socket.getdefaulttimeout(), 10, network_timeout_seconds=8) == 8
    monkeypatch.setattr(requests.sessions.Session, "request", lambda self, *args, **kwargs: kwargs["timeout"])
    assert run_isolated(lambda: requests.get("https://offline.invalid"), 10) == (3, 4)
    assert run_isolated(lambda: requests.get("https://offline.invalid"), 10,
                        network_timeout_seconds=8) == (8, 8)


@pytest.mark.parametrize("recovers", [True, False])
def test_real_worker_preserves_numeric_rejection_and_retries_without_relaxing_validation(monkeypatch, tmp_path, recovers):
    calls = tmp_path / "numeric_attempts"
    def completion(**kwargs):
        count = int(calls.read_text()) + 1 if calls.exists() else 1
        calls.write_text(str(count))
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        item = batch[0]
        return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({
            "reviews": [{"code": item["code"], "verdict": "pass",
                         "numeric_facts": item["numeric_fact_contract"]["values"],
                         "facts": ["日涨0.28%" if recovers and count > 1 else "日涨27.97%"]}],
        })}}]}
    # This checks numeric rejection/recovery, not a 250 ms scheduling deadline.
    # Keep the real worker while giving validation and result transport time.
    configure(monkeypatch, completion, request_timeout=1.0)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    candidate = {"code": "HK01548", "price": 43.02, "change_pct": 0.27972, "amount": 1649000000}
    if recovers:
        assert reviewer([candidate])["reviews"][0]["facts"] == ["日涨0.28%"]
        assert calls.read_text() == "2"
    else:
        with pytest.raises(ValueError, match="response_numeric_fact_mismatch"):
            reviewer([candidate])
        assert reviewer.diagnostics["completed_candidate_count"] == 0
    first = reviewer.diagnostics["requests"][0]
    assert first["error_code"] == "response_numeric_fact_mismatch", first
    error = first["numeric_errors"]["HK01548"][0]
    assert error["field"] == "change_pct" and error["expected"] == 0.27972
    assert error["text_field"] == "facts" and error["claim_context"] == "日涨27.97%"
    assert all(request["retry_feedback"]["numeric_errors"]["HK01548"][0]["expected"] == 0.27972
               for request in reviewer.diagnostics["requests"][1:])
    if not recovers:
        assert calls.read_text() == "3"
        assert reviewer.diagnostics["requests"][-1]["model_role"] == "fallback"
    assert not multiprocessing.active_children()


@pytest.mark.parametrize("error_count", [1, 12])
def test_numeric_retry_gets_safe_feedback_without_changing_evidence_or_later_batches(monkeypatch, tmp_path, error_count):
    """The real worker must receive the failure it is being asked to correct."""
    captured = tmp_path / "requests.jsonl"

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        with captured.open("a") as handle:
            handle.write(json.dumps(body, ensure_ascii=False) + "\n")
        reviews = []
        for item in body["candidates"]:
            review = {"code": item["code"], "verdict": "watch", "hard_risk": False,
                      "numeric_facts": item["numeric_fact_contract"]["values"]}
            if item["code"] == "600865":
                review["risks"] = (["公告提示估值偏高，与当前快照存在差异，需核实后继续观察。"]
                                   if body.get("retry_feedback") else
                                   ["2026-10-28公告市盈率100.24倍；UNTRUSTED_RESPONSE_TEXT"] * error_count)
            if item["code"] == "600002":
                review.update(verdict="reject", hard_risk=True)
            reviews.append(review)
        return {"choices": [{"finish_reason": "stop", "message": {
            "content": json.dumps({"reviews": reviews}, ensure_ascii=False)}}]}

    configure(monkeypatch, completion, request_timeout=1.0)
    candidates = [{"code": "600865", "pe": 218.41, "price": 12.3,
                   "research_evidence": {"announcements": {"items": [{
                       "published_date": "2026-10-28", "excerpt": "公司最新市盈率为100.24"
                   }]}}}] + [{"code": str(600001 + i)} for i in range(1, 8)]
    original = json.dumps(candidates, ensure_ascii=False, sort_keys=True)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    result = reviewer(candidates)
    assert len(result["reviews"]) == len(candidates)
    assert result["reviews"][0]["verdict"] == "watch"
    assert result["reviews"][1]["verdict"] == "reject"
    assert result["reviews"][1]["hard_risk"] is True
    assert json.dumps(candidates, ensure_ascii=False, sort_keys=True) == original
    bodies = [json.loads(line) for line in captured.read_text().splitlines()]
    assert len(bodies) == 3  # Failed batch, corrected retry, independent next batch.
    assert bodies[1]["candidates"] == [bodies[0]["candidates"][0]]
    assert "retry_feedback" not in bodies[0] and "retry_feedback" not in bodies[2]
    feedback = bodies[1]["retry_feedback"]
    assert feedback["error_code"] == "response_numeric_fact_mismatch"
    assert feedback["expected_codes"] == ["600865"]
    assert feedback["numeric_errors"]["600865"] == [{
        "field": "pe", "error": "snapshot_claim_mismatch", "expected": 218.41,
    }] * min(error_count, 8)
    assert "UNTRUSTED_RESPONSE_TEXT" not in json.dumps(feedback)
    requests = reviewer.diagnostics["requests"]
    assert requests[0]["accepted_candidate_count"] == 3
    assert "accepted_reviews" not in requests[0]
    assert len(requests[0]["numeric_errors"]["600865"]) == error_count
    assert requests[0]["numeric_errors"]["600865"][0]["observed"] == 100.24
    assert "UNTRUSTED_RESPONSE_TEXT" in requests[0]["numeric_errors"]["600865"][0]["claim_context"]
    assert requests[1]["retry_feedback"] == feedback
    assert "retry_feedback" not in requests[2]
    assert not multiprocessing.active_children()


def test_validation_feedback_survives_transport_failure_to_same_channel_fallback(monkeypatch, tmp_path):
    calls = tmp_path / "fallback_requests.jsonl"

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        with calls.open("a") as handle:
            handle.write(json.dumps({"model": kwargs["model"], "body": body}) + "\n")
        attempt = len(calls.read_text().splitlines())
        if attempt == 2:
            raise TimeoutError("never-send-offline-secret")
        item = body["candidates"][0]
        return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({
            "reviews": [{"code": item["code"], "verdict": "watch",
                         "numeric_facts": item["numeric_fact_contract"]["values"],
                         "facts": ["现价8" if attempt == 1 else "现价12.3"]}],
        })}}]}

    configure(monkeypatch, completion, request_timeout=1.0)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    assert reviewer([{"code": "600865", "price": 12.3}])["reviews"][0]["verdict"] == "watch"
    requests = [json.loads(line) for line in calls.read_text().splitlines()]
    assert [item["model"] for item in requests] == [
        "deepseek/offline-primary", "deepseek/offline-primary", "deepseek/offline-fallback",
    ]
    assert requests[1]["body"]["retry_feedback"] == requests[2]["body"]["retry_feedback"]
    assert requests[2]["body"]["retry_feedback"]["numeric_errors"]["600865"][0]["expected"] == 12.3
    assert reviewer.diagnostics["requests"][1]["error_code"] == "provider_timeout"
    assert reviewer.diagnostics["batches"][0]["fallback_used"] is True
    assert "never-send-offline-secret" not in json.dumps(reviewer.diagnostics)
    assert not multiprocessing.active_children()


@pytest.mark.parametrize("failure", ["response_code_mismatch", "response_json_invalid"])
def test_shape_retry_uses_expected_codes_without_echoing_invalid_model_output(monkeypatch, tmp_path, failure):
    captured = tmp_path / "shape_requests.jsonl"

    def completion(**kwargs):
        body = json.loads(kwargs["messages"][1]["content"])
        with captured.open("a") as handle:
            handle.write(json.dumps(body) + "\n")
        if "retry_feedback" not in body:
            content = ('{"reviews":[{"code":"UNTRUSTED_MODEL_CODE","verdict":"watch"}]}'
                       if failure == "response_code_mismatch" else '{"reviews":[}')
            return {"choices": [{"finish_reason": "stop", "message": {"content": content}}]}
        return response(kwargs)

    configure(monkeypatch, completion, request_timeout=1.0)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    assert [item["code"] for item in reviewer([{"code": "600001"}, {"code": "600002"}])["reviews"]] == [
        "600001", "600002",
    ]
    requests = [json.loads(line) for line in captured.read_text().splitlines()]
    assert len(requests) == 2
    assert requests[1]["retry_feedback"] == {"error_code": failure, "expected_codes": ["600001", "600002"]}
    assert "UNTRUSTED_MODEL_CODE" not in json.dumps(requests[1])
    assert not multiprocessing.active_children()


def test_qwen_single_array_envelope_goes_through_real_worker_and_checks(monkeypatch):
    def completion(**kwargs):
        data = json.loads(kwargs["messages"][1]["content"])
        assert "reviews" in data["output_format"]
        rows = [{"code": c["code"], "verdict": "reject", "hard_risk": True, "confidence": 0.9,
                 "entry_timing_only": False, "watch_reason_code": "hard_risk",
                 "risks": ["重大风险"], "invalidators": [], "thesis": "拒绝", "view": "拒绝",
                 "facts": [], "inferences": [], "numeric_facts": c["numeric_fact_contract"]["values"]}
                for c in data["candidates"]]
        return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(rows)}}]}

    configure(monkeypatch, completion, request_timeout=1.5)
    monkeypatch.setenv("MARKET_SCAN_QWEN_MODEL", "offline-primary")
    monkeypatch.setenv("LLM_DASHSCOPE_API_KEY", "offline-test")
    reviewer = market_scan.build_litellm_reviewer("qwen")
    reviews = reviewer([{"code": "600103", "price": 3.5}, {"code": "002009", "price": 17.42}])["reviews"]
    assert [r["code"] for r in reviews] == ["600103", "002009"]
    assert all(r["hard_risk"] and r["verdict"] == "reject" and r["risks"] == ["重大风险"] for r in reviews)
    request, = reviewer.diagnostics["requests"]
    assert "review_array_wrapped" in [p["phase"] for p in request["execution"]["phases"]]


def test_real_worker_quarantines_only_bad_symbol_after_fallback(monkeypatch, tmp_path):
    path = tmp_path / "calls"
    codes = [str(600000 + i) for i in range(7)]

    def completion(**kwargs):
        batch = json.loads(kwargs["messages"][1]["content"])["candidates"]
        with path.open("a") as handle:
            handle.write(json.dumps([row["code"] for row in batch]) + "\n")
        rows = [{"code": row["code"], "verdict": "reject" if row["code"] == codes[1] else "pass",
                 "numeric_facts": row["numeric_fact_contract"]["values"]} for row in batch]
        for row in rows:
            if row["code"] == codes[0]:
                row["numeric_facts"]["amount"] *= 1000
        return {"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"reviews": rows})}}]}

    configure(monkeypatch, completion, request_timeout=1)
    reviewer = market_scan.build_litellm_reviewer("deepseek")
    result = reviewer([{"code": c, "amount": 1318250000} for c in codes])
    assert [json.loads(line) for line in path.read_text().splitlines()] == [codes[:4], codes[:1], codes[:1], codes[4:]]
    assert result["isolated_codes"] == codes[:1]
    assert [row["code"] for row in result["reviews"]] == codes[1:]
    assert result["reviews"][0]["verdict"] == "reject"
    assert reviewer.diagnostics["completed_candidate_count"] == 6
