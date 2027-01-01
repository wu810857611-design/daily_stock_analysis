"""Evidence enrichment for scan finalists; no trading or model decisions.

Reuse the existing adapters and news admission filters, while each external
endpoint gets an independent killable boundary and a shared remaining budget.
"""
from __future__ import annotations

import copy
import json
import math
import re
import time
from datetime import datetime, time as wall_time, timedelta, timezone
from typing import Any, Callable, Mapping
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

from src.services.scan_news_fallbacks import admit_news, issuer_news_sources, listing_news
from src.services.research_execution import ResearchCallError, run_isolated
from src.services.research_evidence import (
    announcement_document_url, announcement_excerpt, cninfo_issuer, cninfo_announcement_index, cninfo_issuers, recent_valuation,
    SZSE_ANNOUNCEMENT_HOST, exchange_announcement_index, hkex_active_directory, hk_period_evidence, szse_announcement_index, szse_stock_code,
)


# Only when the current window was explicitly empty. Keep this separate
# from evidence used for freshness, completeness and trading decisions.
_BACKGROUND_DAYS = 14


def meaningful(value: Any) -> bool:
    """Metadata and containers containing only nulls are not research evidence."""
    if isinstance(value, Mapping):
        return any(meaningful(v) for k, v in value.items() if k not in {
            "status", "source", "provider", "fetched_at", "as_of", "report_date",
            "published_at", "error", "errors", "coverage", "market", "source_chain", "cache_age_seconds",
            "currency", "field_sources", "field_periods", "period_basis", "units", "provenance", "field_provenance", "missing_fields",
        })
    if isinstance(value, (list, tuple)):
        return any(meaningful(v) for v in value)
    if isinstance(value, float):
        return math.isfinite(value)
    return value is not None and value != "" and not isinstance(value, bool)


def has_announcement_excerpt(item: Any) -> bool:
    if not isinstance(item, Mapping) or item.get("body_excerpt_available") is not True:
        return False
    excerpt = item.get("excerpt")
    return isinstance(excerpt, str) and bool(excerpt.strip())


def _finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


class ResearchBudget:
    def __init__(self, seconds: float, symbol: str, stage: str, events: list[dict],
                 retry_max: int = 2, request_timeout: float = 4.0) -> None:
        self.deadline = time.monotonic() + max(0.0, seconds)
        self.symbol, self.stage, self.events = symbol, stage, events
        self.retry_max = min(2, max(1, retry_max))
        self.request_timeout = max(0.001, request_timeout)

    def call(self, callback: Callable[[], Any], provider: str, *, reserve_for_fallback: bool = True) -> Any:
        last_error = ResearchCallError("BudgetExhausted")
        for attempt in range(1, self.retry_max + 1):
            remaining = self.deadline - time.monotonic()
            # Reserve half for subsequent sources; the final document has no
            # fallback and may use the remainder within the same request cap.
            budget = min(self.request_timeout, max(0.0, remaining / (2 if reserve_for_fallback else 1)))
            if budget < 0.05:
                raise ResearchCallError("BudgetExhausted", self.stage)
            started = time.monotonic()
            event = {"stage": self.stage, "symbol": self.symbol, "provider": provider,
                     "started_at": datetime.now(timezone.utc).isoformat(), "attempt": attempt,
                     "timeout_budget": round(budget, 3), "elapsed": 0.0,
                     "result": "started", "error_class": ""}
            print(json.dumps({"event": "research_provider", **event}), flush=True)
            try:
                # Keep official download/parse phases even when the worker is
                # killed; they stay in artifact diagnostics, outside model evidence.
                if self.stage == "announcements":
                    result = run_isolated(callback, budget, network_timeout_seconds=budget,
                                          execution_diagnostics=event.setdefault("execution", {}))
                else:
                    result = run_isolated(callback, budget)
                if getattr(result, "success", True) is False:
                    detail = str(getattr(result, "error_message", "") or "")
                    if any(term in detail.lower() for term in ("429", "rate limit", "限流", "503", "502")):
                        raise ResearchCallError("TransientProviderError", "retryable provider response")
                    raise ResearchCallError("ProviderResponseError", "provider returned failure")
                event.update(result="success", elapsed=round(time.monotonic() - started, 3),
                             fetched_at=datetime.now(timezone.utc).isoformat(),
                             fallback_result="recovered" if any(
                                 item.get("stage") == self.stage and item.get("result") == "failed"
                                 for item in self.events
                             ) else "primary_success")
                self.events.append(event)
                print(json.dumps({"event": "research_provider", **event}), flush=True)
                return result
            except ResearchCallError as exc:
                last_error = exc
                event.update(result="failed", error_class=exc.error_class,
                             elapsed=round(time.monotonic() - started, 3))
                if exc.evidence_diagnostics:
                    event["evidence_diagnostics"] = exc.evidence_diagnostics
                self.events.append(event)
                print(json.dumps({"event": "research_provider", **event}), flush=True)
                if exc.error_class not in {"TimeoutError", "ConnectionError", "ConnectTimeout",
                                           "ReadTimeout", "RemoteDisconnected", "TransientProviderError"}:
                    break
                # Do not spend the entire source-stage budget retrying one
                # timeout. It already used its allocation; advance fallback.
                if exc.error_class == "TimeoutError":
                    break
                delay = min(0.1 * attempt, max(0.0, self.deadline - time.monotonic()))
                time.sleep(delay)
        raise last_error


def _previous_background(block: Any, code: str, org_id: str, now: datetime, end: datetime) -> dict | None:
    """Reuse only a same-day, issuer-bound historical PDF on transient lookup failure."""
    if not isinstance(block, Mapping) or block.get("evidence_type") != "historical_context_only":
        return None
    start = (now - timedelta(days=_BACKGROUND_DAYS)).date()
    try:
        query = block["query"]
        if (query["symbol"], query["org_id"], query["from"], query["to"]) != (
                code, org_id, start.isoformat(), end.date().isoformat()):
            return None
        item = block["items"][0]
        if not has_announcement_excerpt(item) or item.get("body_status") or item["source"] != "cninfo":
            return None
        stamp = datetime.fromisoformat(item["fetched_at"])
        published = datetime.fromisoformat(item["published_date"])
        if (not stamp.tzinfo or not published.tzinfo or stamp > now or stamp.astimezone(now.tzinfo).date() != now.date()
                or not start <= published.astimezone(now.tzinfo).date() <= end.date()):
            return None
        url = urlparse(item["url"])
        if (url.hostname != "www.cninfo.com.cn" or url.path != "/new/disclosure/detail"
                or parse_qs(url.query).get("orgId") != [org_id]
                or announcement_document_url(item["url"], code, item["published_date"]) != item["document_source"]
                or not re.fullmatch(r"[a-f0-9]{64}", item["document_sha256"])):
            return None
    except (KeyError, TypeError, ValueError, IndexError, AttributeError):
        return None
    return {"status": "partial", "evidence_type": "historical_context_only", "content_reviewed": False,
            "query": query, "items": [item], "body_excerpt_count": 1, "reused_from_previous_scan": True}


def _same_filing_excerpt(previous: Any, item: dict, code: str, org_id: str,
                         start: datetime, now: datetime) -> dict | None:
    """Recover a timed-out PDF only after a new index confirms the exact filing."""
    if not org_id or _previous_issuer(previous, code, start, now) != org_id:
        return None
    prior = previous.get("items")
    if not isinstance(prior, list):
        return None
    for entry in prior:
        if not has_announcement_excerpt(entry) or entry.get("body_status") or entry.get("source") != "cninfo":
            continue
        if not all(entry.get(k) == item.get(k) for k in ("url", "title", "published_date", "document_source")):
            continue
        parsed = urlparse(item["url"])
        if (parsed.hostname != "www.cninfo.com.cn" or parsed.path != "/new/disclosure/detail"
                or parse_qs(parsed.query).get("orgId") != [org_id]
                or not re.fullmatch(r"[a-f0-9]{64}", str(entry.get("document_sha256", "")))):
            continue
        try:
            stamp = datetime.fromisoformat(entry["fetched_at"])
            if stamp.tzinfo and stamp <= now and stamp.astimezone(now.tzinfo).date() == now.date():
                saved = {key: entry[key] for key in ("excerpt", "document_sha256", "fetched_at",
                         "extraction", "text_extractor", "document_bytes") if key in entry}
                return {**saved, "body_excerpt_available": True, "content_reviewed": False,
                        "reused_from_previous_scan": True}
        except (ValueError, KeyError, TypeError):
            continue
    return None


def _previous_issuer(block: Any, code: str, start: datetime, now: datetime) -> str | None:
    """Recover only the routing ID. Always query a fresh index and verify its rows."""
    if (not isinstance(block, Mapping) or block.get("status") not in ("partial", "no_results")
            or block.get("evidence_type") != "official_announcement_index" or block.get("rejected_rows")):
        return None
    query = block.get("query")
    if (not isinstance(query, Mapping) or query.get("symbol") != code
            or query.get("source") != "https://www.cninfo.com.cn/new/hisAnnouncement/query"
            or query.get("from") != start.date().isoformat() or query.get("to") != now.date().isoformat()):
        return None
    org = query.get("org_id")
    return org if isinstance(org, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,80}", org) else None


class ScanResearchCollector:
    def __init__(self, timeout_seconds: float = 30.0, *, previous_scan: Mapping | None = None) -> None:
        self.timeout_seconds = timeout_seconds
        self._cninfo_retry_at = 0.0
        rows = (previous_scan or {}).get("candidates")
        self._previous = {
            row["code"]: row["research_evidence"]
            for row in (rows if isinstance(rows, list) else [])
            if isinstance(row, Mapping) and isinstance(row.get("code"), str)
            and isinstance(row.get("research_evidence"), Mapping)
        }
        self._cache: dict[str, tuple[float, str, Any]] = {}

    def __call__(self, candidate: Mapping[str, Any]) -> dict:
        from src.config import get_config
        config = get_config()
        code = str(candidate.get("code") or "")
        now = datetime.now(ZoneInfo("Asia/Shanghai"))
        total_budget = min(self.timeout_seconds, float(candidate.get("_research_timeout_seconds", self.timeout_seconds)))
        deadline = time.monotonic() + max(0.0, total_budget - 0.5)
        events: list[dict] = []
        errors: list[str] = []
        ttl = max(0, config.fundamental_cache_ttl_seconds)
        stage_limit = max(0.0, config.fundamental_stage_timeout_seconds)

        def stage(name: str, seconds: float = stage_limit) -> ResearchBudget:
            return ResearchBudget(min(seconds, max(0.0, deadline - time.monotonic())),
                                  code, name, events, config.fundamental_retry_max,
                                  min(config.fundamental_fetch_timeout_seconds, seconds / 2))

        def cached_call(budget: ResearchBudget, callback: Callable[[], Any], key: str,
                        cache_validator: Callable[[Any], bool] | None = None, *,
                        reserve_for_fallback: bool = True) -> Any:
            cached = self._cache.get(key)
            if cached and ttl > 0 and 0 <= time.monotonic() - cached[0] < ttl and (
                cache_validator is None or cache_validator(cached[2])
            ):
                events.append({"stage": budget.stage, "symbol": code, "provider": key,
                               "result": "cache_hit", "fetched_at": cached[1],
                               "cache_age_seconds": round(time.monotonic() - cached[0], 3)})
                return copy.deepcopy(cached[2])
            def checked_callback():
                result = callback()
                if cache_validator is not None and not cache_validator(result):
                    raise ResearchCallError("InvalidPayload", "no valid symbol financial fields")
                return result
            result = budget.call(checked_callback, key, reserve_for_fallback=reserve_for_fallback)
            cacheable = not result.empty if hasattr(result, "empty") else meaningful(result)
            if cacheable and cache_validator is not None:
                cacheable = cache_validator(result)
            if ttl > 0 and cacheable:
                self._cache[key] = (time.monotonic(), datetime.now(timezone.utc).isoformat(), copy.deepcopy(result))
            return result

        # Already acquired snapshot fields are research valuation evidence,
        # never a substitute for a fresh entry quote. No full-market re-fetch.
        valuation = {key: candidate.get(source) for key, source in
                     (("pe_ratio", "pe"), ("pb_ratio", "pb"), ("total_mv", "total_mv"))}
        valuation = {key: value for key, value in valuation.items() if _finite_number(value)}
        fundamental = {"valuation": {"status": "partial" if valuation else "unavailable", "data": valuation,
                                     "source": candidate.get("_research_snapshot_source", ""),
                                     "fetched_at": candidate.get("_research_snapshot_fetched_at", "")}}
        budget = stage("fundamentals")
        try:
            if not config.enable_fundamental_pipeline:
                raise ResearchCallError("NotConfigured", "fundamental pipeline disabled")
            if code.startswith("HK"):
                from data_provider.yfinance_fundamental_adapter import YfinanceFundamentalAdapter
                bundle = YfinanceFundamentalAdapter().get_fundamental_bundle(
                    code, financial_only=True, call_runner=lambda callback, endpoint:
                    cached_call(budget, callback, f"yfinance:{endpoint}:{code}")
                )
                if not (bundle.get("earnings", {}).get("financial_report") or {}).get("report_date"):
                    try:
                        dated = cached_call(budget, lambda: hk_period_evidence(code, now),
                                            f"akshare:hk_period:{code}:{now.date()}",
                                            cache_validator=bool, reserve_for_fallback=False)
                        bundle.update(dated)
                    except ResearchCallError as exc:
                        errors.append(f"hk_period:{exc.error_class}")
            else:
                from data_provider.fundamental_adapter import AkshareFundamentalAdapter
                def adapter_call(fn: Callable[..., Any], kwargs: dict, validator=None) -> Any:
                    key = f"akshare:{fn.__name__}:{json.dumps(kwargs, sort_keys=True)}"
                    return cached_call(budget, lambda: fn(**kwargs), key, cache_validator=validator)
                bundle = AkshareFundamentalAdapter(call_runner=adapter_call).get_fundamental_bundle(code, financial_only=True)
            for block in ("growth", "earnings", "institution"):
                data = bundle.get(block) or {}
                provenance = next((item for item in reversed(events)
                                   if item.get("stage") == "fundamentals"
                                   and item.get("result") in {"success", "cache_hit"}), {})
                fundamental[block] = {"status": "partial" if meaningful(data) else "unavailable", "data": data,
                                      "source_chain": bundle.get("source_chain") or [],
                                      "fetched_at": provenance.get("fetched_at", ""),
                                      "cache_age_seconds": provenance.get("cache_age_seconds", 0)}
            errors.extend(f"fundamentals:{item}" for item in bundle.get("errors", []))
        except Exception as exc:
            errors.append(f"fundamentals:{getattr(exc, 'error_class', type(exc).__name__)}")
        for block in ("growth", "earnings", "institution"):
            fundamental.setdefault(block, {"status": "unavailable", "data": {}})
        # Per-symbol public valuation sources cover missing snapshot ratios.
        # They retain the provider's trading date and never become entry quotes.
        valuation_block = fundamental["valuation"]
        valuation_block["field_provenance"] = {
            field: {"source": valuation_block["source"], "fetched_at": valuation_block["fetched_at"],
                    "basis": "scan_snapshot"} for field in valuation
        }
        if config.enable_fundamental_pipeline and any(field not in valuation for field in ("pe_ratio", "pb_ratio")):
            budget = stage("fundamental_valuation")
            def valuation_call(fn_name: str, kwargs: dict, fields: dict) -> None:
                import akshare as ak
                key = f"akshare:{fn_name}:{json.dumps(kwargs, sort_keys=True)}"
                def fetch():
                    return recent_valuation(getattr(ak, fn_name)(**kwargs), now, config.news_max_age_days, fields)
                def valid(item):
                    try:
                        date = datetime.fromisoformat(item["as_of"]).date()
                        return bool(item.get("data")) and (now - timedelta(days=config.news_max_age_days)).date() <= date <= now.date()
                    except (KeyError, TypeError, ValueError):
                        return False
                try:
                    parsed = cached_call(budget, fetch, key, cache_validator=valid)
                    provenance = next((e for e in reversed(events) if e.get("provider") == key), {})
                    for field, value in parsed["data"].items():
                        if field not in valuation:
                            valuation[field] = value
                            valuation_block["field_provenance"][field] = {
                                "source": key, "as_of": parsed["as_of"], "basis": "dated_research_valuation",
                                "fetched_at": provenance.get("fetched_at", ""),
                                "cache_age_seconds": provenance.get("cache_age_seconds", 0),
                            }
                except Exception as exc:
                    errors.append(f"valuation:{fn_name}:{getattr(exc, 'error_class', type(exc).__name__)}")
            if not code.startswith("HK"):
                valuation_call("stock_value_em", {"symbol": code}, {"pe_ratio": "PE(TTM)", "pb_ratio": "市净率"})
            for field, indicator in (("pe_ratio", "市盈率(TTM)"), ("pb_ratio", "市净率")):
                if field not in valuation:
                    valuation_call("stock_hk_valuation_baidu" if code.startswith("HK") else "stock_zh_valuation_baidu",
                                   {"symbol": code[2:] if code.startswith("HK") else code,
                                    "indicator": indicator, "period": "近一年"}, {field: "value"})
        valuation_block.update(data=valuation, status="partial" if valuation else "unavailable",
                               units={"pe_ratio": "multiple", "pb_ratio": "multiple"})
        fundamental["coverage"] = {key: value["status"] for key, value in fundamental.items()
                                    if isinstance(value, Mapping) and "status" in value}
        fundamentals = {"status": "partial" if any(meaningful(v.get("data")) for v in fundamental.values()
                                                     if isinstance(v, Mapping)) else "unavailable", "data": fundamental}

        announcements = {"status": "unavailable", "evidence_type": "official_announcement_index",
                         "content_reviewed": False, "items": [], "rejected_rows": []}
        recent = announcements
        background = {}
        prior_background = self._previous.get(code, {}).get("historical_announcements")
        earliest = now - timedelta(days=config.news_max_age_days)
        previous_end = earliest - timedelta(days=1)
        shenzhen = szse_stock_code(code)
        # Give the issuer, directory, index and PDF separate room when the
        # candidate has spare time. Never borrow the normal news allocation.
        spare = max(0.0, deadline - time.monotonic() - stage_limit)
        announcement_seconds = stage_limit
        if shenzhen or config.fundamental_fetch_timeout_seconds > stage_limit / 2:
            announcement_seconds = max(stage_limit, min(stage_limit * 1.5, 12.0, spare))
        budget = stage("announcements", announcement_seconds)
        # Give the fallback directory, index and document the unused time.
        # Do not extend the first identity probe or consume the news slot.
        document_deadline = min(deadline - stage_limit, time.monotonic() + 2 * stage_limit)

        try:
            offshore = code.startswith("HK")
            target = code[2:] if offshore else code
            org_id = None
            index = None
            source = "cninfo"
            exchange_index = None
            if shenzhen:
                exchange_key = f"szse:announcements:{code}:{now.date()}"
                # Bound the exchange attempt even on a stalled socket. Leave
                # two thirds for the independent issuer, index and PDF path.
                exchange_budget = ResearchBudget(
                    max(0, budget.deadline - time.monotonic()) / 3, code, "announcements", events,
                    retry_max=1, request_timeout=config.fundamental_fetch_timeout_seconds,
                )
                try:
                    exchange_index = cached_call(exchange_budget, lambda: szse_announcement_index(
                        code, now, config.news_max_age_days), exchange_key, reserve_for_fallback=False)
                    if exchange_index["rows"]:
                        index, source, announcement_key = exchange_index, "szse", exchange_key
                    else:
                        self._cache.pop(exchange_key, None)
                except ResearchCallError as exc:
                    errors.append(f"szse_announcements:{exc.error_class}")
            if index is None:
                try:
                    if time.monotonic() < self._cninfo_retry_at:
                        raise ResearchCallError("cninfo_555_cooldown")
                    # Reserve time for the directory and document if issuer lookup stalls.
                    try:
                        identity_budget = ResearchBudget(
                            max(0, budget.deadline - time.monotonic()) / 3, code, "announcements", events,
                            retry_max=1, request_timeout=budget.request_timeout,
                        )
                        org_id = cached_call(identity_budget, lambda: cninfo_issuer(code),
                                             f"cninfo:issuer_lookup:{code}", reserve_for_fallback=False)
                    except ResearchCallError as exc:
                        if exc.error_class == "announcement_issuer_identity_ambiguous":
                            raise
                        errors.append(f"announcement_issuer_lookup:{exc.error_class}")
                        if any(phase.get("phase") == "official_http_status_555"
                               for phase in (events[-1] if events else {}).get("execution", {}).get("phases", [])):
                            raise
                        if exc.error_class in {"TimeoutError", "ReadTimeout", "ConnectTimeout"} and not offshore:
                            org_id = _previous_issuer(self._previous.get(code, {}).get("announcements"), code, earliest, now)
                            if org_id:
                                recent["issuer_id_source"] = "same_day_cninfo_query"
                    if not offshore:
                        budget.deadline = max(budget.deadline, document_deadline)
                    if org_id is None:
                        issuers = cached_call(budget, lambda: cninfo_issuers(offshore),
                                              f"cninfo:issuers:{'hke' if offshore else 'szse'}")
                        org_id = issuers.get(target)
                    if not org_id:
                        raise ResearchCallError("announcement_issuer_not_found")
                    announcement_key = f"cninfo:announcements:{code}:{now.date()}"
                    index = cached_call(budget, lambda: cninfo_announcement_index(
                        code, org_id, now, config.news_max_age_days), announcement_key)
                    # Query one *disjoint* older page only for a verified empty
                    # response. Never mask a failed lookup or rejected current row.
                    older_days = _BACKGROUND_DAYS - config.news_max_age_days - 1
                    if (older_days >= 0 and not index["rows"] and index["query"].get("total_announcements") == 0
                            and not index["query"].get("has_more")):
                        recent.update(status="no_results", query=index["query"], body_excerpt_count=0)
                        self._cache.pop(announcement_key, None)
                        announcements = {"status": "unavailable", "evidence_type": "historical_context_only",
                                         "content_reviewed": False, "items": [], "rejected_rows": []}
                        background["historical_announcements"] = announcements
                        announcement_key = f"cninfo:background:{code}:{previous_end.date()}:{older_days}"
                        index = cached_call(budget, lambda: cninfo_announcement_index(
                            code, org_id, previous_end, older_days), announcement_key)
                except ResearchCallError as exc:
                    if background or exc.error_class not in {
                        "cninfo_555_cooldown", "TimeoutError", "ReadTimeout", "ConnectTimeout",
                        "ConnectionError", "HTTPError", "RemoteDisconnected", "TransientProviderError",
                    }:
                        raise
                    errors.append(f"cninfo_index:{exc.error_class}")
                    if any(phase.get("phase") == "official_http_status_555"
                           for event in events if event["provider"].startswith("cninfo:")
                           for phase in event.get("execution", {}).get("phases", [])):
                        self._cninfo_retry_at = time.monotonic() + 120
                    if shenzhen:
                        if not exchange_index or exchange_index.get("query", {}).get("total_announcements") != 0:
                            raise
                        index, source, announcement_key = exchange_index, "szse", exchange_key
                    elif offshore or re.fullmatch(r"6[0-9]{5}", code):
                        source = "hkex" if offshore else "sse"
                        announcement_key = f"{source}:announcements:{code}:{now.date()}"
                        budget.deadline = max(budget.deadline, document_deadline)
                        exchange_args = {}
                        if offshore:
                            # Share the issuer lookup, leave time for the title and PDF.
                            directory_budget = ResearchBudget(
                                max(0, budget.deadline - time.monotonic()) / 3, code, "announcements", events,
                                retry_max=1, request_timeout=budget.request_timeout,
                            )
                            try:
                                directory = cached_call(directory_budget, hkex_active_directory,
                                                        f"hkex:active:{now.date()}", reserve_for_fallback=False)
                            except ResearchCallError as directory_error:
                                errors.append(f"hkex_directory:{directory_error.error_class}")
                                directory = {}
                            exchange_args["hk_directory"] = {target: directory[target]} if target in directory else {}
                        index = cached_call(budget, lambda: exchange_announcement_index(
                            code, now, config.news_max_age_days, **exchange_args), announcement_key)
                    else:
                        raise
            hosts = {"szse": {SZSE_ANNOUNCEMENT_HOST}, "sse": {"www.sse.com.cn"},
                     "hkex": {"www.hkexnews.hk"},
                     "cninfo": {"www.cninfo.com.cn", "static.cninfo.com.cn", "www.hkexnews.hk"}}[source]
            announcements["query"] = index["query"]
            items = []
            boundary_items = []
            invalid_rows = 0
            for row in index["rows"]:
                url = str(row.get("公告链接") or "")
                host = (urlparse(url).hostname or "").lower()
                date = str(row.get("公告时间") or "")
                try:
                    published = datetime.fromisoformat(date.replace("Z", "+00:00")) if date else None
                except ValueError:
                    published = None
                date_only = False
                in_window = False
                if published is not None:
                    published = (published.replace(tzinfo=now.tzinfo) if published.tzinfo is None
                                 else published.astimezone(now.tzinfo))
                    # Mainland CNINFO indices use local midnight for date-only
                    # rows. Match the calendar-date range sent to the index.
                    date_only = not offshore and published.time() == wall_time.min
                    if background:
                        in_window = now.date() - timedelta(days=_BACKGROUND_DAYS) <= published.date() < earliest.date()
                    elif date_only:
                        in_window = earliest.date() <= published.date() <= now.date()
                    else:
                        in_window = earliest <= published <= datetime.now(now.tzinfo)
                identity = str(row.get("代码") or "").strip().zfill(5 if code.startswith("HK") else 6)
                # Date-filtered indexes can include releases earlier than the
                # rolling cutoff on its first day. Keep these out of fresh evidence.
                on_boundary = (not background and not offshore and published is not None
                               and now.date() - timedelta(days=_BACKGROUND_DAYS) <= published.date() == earliest.date()
                               and published < earliest and not in_window)
                reason = ""
                if identity != target or (source == "cninfo" and str(row.get("orgId") or "") != org_id):
                    reason = "identity_mismatch"
                elif (not row.get("公告标题")
                        or host not in hosts
                        or urlparse(url).scheme not in {"http", "https"}):
                    reason = "invalid_title_source_or_date"
                elif not in_window:
                    reason = "outside_window" if on_boundary else "invalid_title_source_or_date"
                    if on_boundary:
                        boundary_items.append({"title": str(row["公告标题"]), "url": url,
                                               "published_date": published.isoformat(), "source": source})
                if reason:
                    invalid_rows += 1
                    if len(announcements["rejected_rows"]) < 10:
                        announcements["rejected_rows"].append({"reason": reason, "code": identity,
                            "title": str(row.get("公告标题") or "")[:300], "url": url[:1000], "published_date": date[:100]})
                    continue
                item = {"title": str(row["公告标题"]), "url": url,
                        "published_date": published.isoformat(), "source": source}
                if date_only:
                    item["publication_precision"] = "date"
                items.append(item)
            if boundary_items and not items and len(boundary_items) == invalid_rows:
                self._cache.pop(announcement_key, None)
                recent.update(status="invalid_payload", body_excerpt_count=0, coverage_reason="outside_window")
                announcements = {"evidence_type": "historical_context_only", "content_reviewed": False,
                                 "query": index["query"], "rejected_rows": []}
                background["historical_announcements"] = announcements
                items = sorted(boundary_items, key=lambda row: row["published_date"], reverse=True)
            # Prefer an implementation result over routine meeting minutes
            # when the one-document budget cannot cover the whole index.
            if not background and items and re.search(r"(?:董事会|监事会).*决议", items[0]["title"]):
                for position, row in enumerate(items[1:3], 1):
                    if (row["published_date"][:10] == items[0]["published_date"][:10]
                            and re.search(r"回购.*(?:实施结果|实施完成|完成公告)", row["title"])):
                        items.insert(0, items.pop(position))
                        break
            if not background and items and "法律意见" in items[0]["title"]:
                meeting = items[0]["title"].split("法律意见")[0]
                for position, row in enumerate(items[1:3], 1):
                    if (meeting.endswith(("股东会", "股东大会"))
                            and row["published_date"][:10] == items[0]["published_date"][:10]
                            and row["title"].startswith(meeting + "决议")):
                        items.insert(0, items.pop(position))
                        break
            announcements.update(status="partial" if items else "no_results", items=items[:3])
            # One successful excerpt. If the first document fails, a
            # different same-day filing may use the remaining stage budget.
            documents = announcements["items"][:1]
            if documents:
                first = documents[0]
                seen_urls = {first["url"]}
                for row in announcements["items"][1:]:
                    if (row["url"] not in seen_urls
                            and row["published_date"][:10] == first["published_date"][:10]):
                        documents.append(row)
                        seen_urls.add(row["url"])
            for position, item in enumerate(documents):
                if position and budget.deadline - time.monotonic() < 0.05:
                    break
                if source == "szse":
                    budget.deadline = max(budget.deadline, document_deadline)
                try:
                    document_url = announcement_document_url(item["url"], code, item["published_date"])
                    item["document_source"] = document_url
                    title_args = ({"index_title": item["title"]} if source == "cninfo" and not offshore
                                  and "股份有限公司" in item["title"] else {})
                    document = cached_call(
                        budget, lambda: announcement_excerpt(document_url, code, str(candidate.get("name") or ""),
                                                             **title_args),
                        f"official_document:{item['url']}:{code}", reserve_for_fallback=position + 1 < len(documents),
                    )
                    if not has_announcement_excerpt(document):
                        item["body_status"] = "empty_excerpt"
                        continue
                    item.update(document)
                    item["fetched_at"] = next((e.get("fetched_at", "") for e in reversed(events)
                                                if e.get("provider") == f"official_document:{item['url']}:{code}"), "")
                    break
                except Exception as exc:
                    item["body_status"] = getattr(exc, "error_class", type(exc).__name__)
                    if getattr(exc, "evidence_diagnostics", None):
                        item["body_diagnostics"] = exc.evidence_diagnostics
                    section = "historical_announcement_body" if background else "announcement_body"
                    errors.append(f"{section}:{item['body_status']}")
                    if (not background and source == "cninfo" and not offshore and not invalid_rows
                            and item["body_status"] in {"TimeoutError", "ReadTimeout", "ConnectTimeout", "ConnectionError"}):
                        prior = _same_filing_excerpt(self._previous.get(code, {}).get("announcements"),
                                                      item, code, org_id, earliest, now)
                        if prior:
                            item["fetch_error"] = item.pop("body_status")
                            item.update(prior)
                            break
            announcements["body_excerpt_count"] = sum(has_announcement_excerpt(item) for item in announcements["items"])
            if (background and items and not announcements["body_excerpt_count"] and source == "cninfo"
                    and items[0].get("body_status") in {"TimeoutError", "ConnectionError", "ReadTimeout", "BudgetExhausted"}):
                prior = _previous_background(prior_background, code, org_id, now, previous_end)
                if prior and prior["items"][0]["url"] == items[0]["url"]:
                    background["historical_announcements"] = prior
            if not items:
                self._cache.pop(announcement_key, None)
            if invalid_rows and not items:
                announcements["status"] = "invalid_payload"
                section = "historical_announcements" if background else "announcements"
                errors.append(f"{section}:invalid_identity_source_or_date")
        except Exception as exc:
            section = "historical_announcements" if background else "announcements"
            reason = getattr(exc, "error_class", type(exc).__name__)
            errors.append(f"{section}:{reason}")
            if background and reason in {"TimeoutError", "ConnectionError", "ReadTimeout", "BudgetExhausted"}:
                prior = _previous_background(prior_background, code, org_id, now, previous_end)
                if prior:
                    background["historical_announcements"] = prior

        if "coverage_reason" not in recent:
            if recent.get("body_excerpt_count"):
                recent["coverage_reason"] = "excerpt_available"
            elif recent["items"]:
                recent["coverage_reason"] = "excerpt_unavailable"
            elif recent["status"] == "invalid_payload":
                recent["coverage_reason"] = "index_rejected"
            elif recent["status"] == "no_results":
                recent["coverage_reason"] = "empty_index"
            else:
                recent["coverage_reason"] = "lookup_failed"

        news = {"status": "unavailable", "evidence_type": "news_search_not_verified_exchange_announcements",
                "items": []}
        has_company_news = False
        budget = stage("news")
        from src.search_service import SearchService
        service = None
        try:
            from src.services.alphasift_service import _get_dsa_search_service
            service = _get_dsa_search_service()
            if not service.is_available:
                raise ResearchCallError("NotConfigured", "no available news provider")
        except Exception as exc:
            errors.append(f"news:{getattr(exc, 'error_class', type(exc).__name__)}")
            service = None

        def search_news():
            nonlocal has_company_news
            search_budget = ResearchBudget(min(stage_limit / 2, max(0, budget.deadline - time.monotonic()) / 2),
                                           code, "news", events, config.fundamental_retry_max,
                                           config.fundamental_fetch_timeout_seconds)
            response = service.search_stock_news(
                code, str(candidate.get("name") or code), max_results=3,
                request_runner=lambda callback, provider: search_budget.call(callback, provider),
            )
            first_date = now.date() - timedelta(days=max(config.news_max_age_days, 1) - 1)
            admitted = []
            for item in response.results[:3] if response.success else []:
                clean, issue = listing_news(item, code, str(candidate.get("name") or ""), first_date, now.date())
                if clean:
                    admitted.append(clean)
                elif issue:
                    errors.append(f"news:{issue}")
            items = [{"title": item.title, "snippet": item.snippet[:500], "url": item.url,
                      "source": item.source, "published_date": item.published_date}
                     for item in admitted]
            has_company_news = any(item.relevance_category == SearchService._DIRECT_NEWS_CATEGORY
                                   for item in admitted)
            news.update(status="partial" if response.success and items else
                        "no_results" if response.success else "provider_error",
                        provider=response.provider, items=items)
            if not response.success:
                errors.append("news:provider_error")

        def issuer_news(source_budget):
            nonlocal has_company_news
            stock_name = str(candidate.get("name") or code)
            news["fallback_diagnostics"] = {}
            sources = issuer_news_sources(code, stock_name, now, config.news_max_age_days)
            for provider, key, fetch in sources:
                try:
                    rows = cached_call(source_budget, fetch, key, reserve_for_fallback=provider != sources[-1][0])
                    admitted, counts = admit_news(rows, "Eastmoney" if provider == "EastmoneyName" else provider,
                                                  code, stock_name, now,
                                                  config.news_max_age_days)
                    news["fallback_diagnostics"][provider] = counts
                    if admitted:
                        has_company_news = True
                        news.update(status="partial", provider=provider, items=admitted,
                                    fallback_status="partial")
                        break
                    news["fallback_status"] = "no_results"
                except Exception as exc:
                    reason = getattr(exc, "error_class", type(exc).__name__)
                    news["fallback_diagnostics"][provider] = {"error": reason}
                    news.setdefault("fallback_status", "provider_error")
                    errors.append(f"news_fallback:{reason}")

        # Public instances can all reject a query. Prefer issuer sources
        # in that case, retaining time for search if neither has direct news.
        issuer_first = getattr(service, "public_searxng_only", False)
        if issuer_first:
            direct = ResearchBudget(max(0, budget.deadline - time.monotonic()) * 2 / 3,
                                    code, "news", events, budget.retry_max, budget.request_timeout)
            issuer_news(direct)
        if service is not None and not has_company_news:
            try:
                search_news()
            except Exception as exc:
                errors.append(f"news:{getattr(exc, 'error_class', type(exc).__name__)}")
        if not issuer_first and not has_company_news:
            issuer_news(budget)
        news["direct_news_available"] = has_company_news

        report = fundamental["earnings"]["data"].get("financial_report") or {}
        missing = [f"valuation.{field}" for field in ("pe_ratio", "pb_ratio") if field not in valuation]
        try:
            report_date = datetime.fromisoformat(str(report.get("report_date") or "")).date()
        except ValueError:
            report_date = None
        if report_date is None or report_date > now.date():
            missing.append("financial_report.report_date")
        missing += [f"financial_report.{field}" for field in ("revenue", "net_profit_parent", "operating_cash_flow", "roe")
                    if not _finite_number(report.get(field))]
        missing += [f"growth.{field}" for field in ("revenue_yoy", "net_profit_yoy")
                    if not _finite_number(fundamental["growth"]["data"].get(field))]
        if not has_company_news:
            missing.append("news")
        if not recent.get("body_excerpt_count"):
            missing.append("announcement_body")

        has_data = meaningful(fundamentals.get("data")) or bool(news["items"] or recent["items"])
        status = "complete" if not missing else "partial" if has_data else "unavailable"
        return {"attempted": True, "status": status,
                "fetched_at": datetime.now(timezone.utc).isoformat(), "fundamentals": fundamentals,
                "announcements_and_news": news, "announcements": recent, **background,
                "diagnostics": events, "errors": errors,
                "missing_fields": missing,
                "simulation_only": True, "auto_order_enabled": False}
