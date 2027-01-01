#!/usr/bin/env python3
"""Adaptive, simulation-only A/H-share intraday monitoring session.

This module deliberately stays separate from the close-analysis workflow.  It
keeps one GitHub Actions job alive during a market session, fetches basic
quotes in batches, evaluates deterministic risk conditions, and sends only
state-transition alerts.  It never imports a broker or places an order.

Normal sampling is every 60 seconds.  A symbol near a configured threshold
temporarily switches the session to 30-second sampling, subject to the quote
provider's minimum interval.  Repeated quote failures degrade to a slower
cadence instead of terminating the whole session.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, replace
from datetime import datetime, time as datetime_time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, MutableMapping, Optional, Sequence
from urllib import request
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.intraday_monitor import (  # noqa: E402
    QuoteSnapshot,
    ReferenceLevels,
    RiskAlert,
    evaluate_quote,
    send_pushplus,
    _symbol_aliases,
    _history_reference_blocked,
)
from scripts.adaptive_signal_policy import (  # noqa: E402
    CONSIDER_ENTRY,
    RISK_EXIT_REVIEW,
    evaluate_adaptive_signal,
    input_from_mapping as adaptive_input_from_mapping,
)
from scripts.account_watchlists import (  # noqa: E402
    PRIMARY_SYMBOLS,
    PRIMARY_LIVE_HOLDINGS,
    all_quote_symbols as account_quote_symbols,
    load_private_watch_config,
    watch_contexts_by_symbol,
)
from scripts.level2_adapter import (  # noqa: E402
    LEVEL2_AVAILABLE,
    LEVEL2_PROVIDER_ERROR,
    Level2Assessment,
    Level2DataAdapter,
)
from scripts.generate_longbridge_oauth_token import (  # noqa: E402
    _has_hk_realtime_package,
    _package_rows,
)
from scripts.normalize_stock_list import canonical_symbol, normalize_stock_list  # noqa: E402
from src.services.announcement_gate import hk_announcement_lookup_failed  # noqa: E402
from src.services.position_sizing_policy import (  # noqa: E402
    DEFAULT_OPPORTUNITY_TIER,
    POSITION_STEP_FRACTION,
    SUPPORTED_TRANCHE_FRACTIONS,
    OpportunityPolicy,
    opportunity_policy,
)
from scripts.shadow_ab_experiment import (  # noqa: E402
    BASELINE_DATE as SHADOW_BASELINE_DATE,
    DEFAULT_COSTS as SHADOW_DEFAULT_COSTS,
    HKD_CNY_BASELINE_FX as SHADOW_HKD_CNY_BASELINE_FX,
    ExperimentInputError as ShadowExperimentError,
    execute_pending as execute_shadow_pending,
    initial_symbols as shadow_initial_symbols,
    load_or_initialize as load_or_initialize_shadow,
    record_daily_nav as record_shadow_daily_nav,
    record_signal as record_shadow_signal,
    record_status as record_shadow_status,
    render_scorecard as render_shadow_scorecard,
    save_state as save_shadow_state,
    strategy_cash as shadow_strategy_cash,
    strategy_nav as shadow_strategy_nav,
    strategy_quantity as shadow_strategy_quantity,
    update_latest_quotes as update_shadow_latest_quotes,
)


SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
STATE_SCHEMA_VERSION = 2
DEFAULT_NORMAL_INTERVAL_SECONDS = 60.0
DEFAULT_FAST_INTERVAL_SECONDS = 30.0
DEFAULT_DEGRADED_INTERVAL_SECONDS = 120.0
DEFAULT_FRESHNESS_SECONDS = 90.0
DEFAULT_LONGBRIDGE_CHUNK_SIZE = 20
DEFAULT_MIN_QUOTE_COVERAGE = 0.8
DEFAULT_NEAR_LEVEL_PCT = 0.75
DEFAULT_NEAR_CHANGE_POINTS = 0.5
DEFAULT_FAST_HOLD_SECONDS = 300.0
DEFAULT_COOLDOWN_SECONDS = 900.0
DEFAULT_DETERIORATION_PCT = 1.0
DEFAULT_LOW_COVERAGE_LIMIT = 3
DEFAULT_REFERENCE_SIGNAL_MAX_AGE_DAYS = 7
DEFAULT_CANDIDATE_PLAN_MAX_AGE_DAYS = 1
DEFAULT_EXPECTED_HOLDING_DAYS = 20.0
DEFAULT_TARGET_CASH_MIN_RATIO = 0.15
DEFAULT_TARGET_CASH_MAX_RATIO = 0.25
MAX_EXTRA_CANDIDATE_SYMBOLS = 12
CONDITIONAL_CONSENSUS_MODE = "conditional_one_pass_one_noncritical_watch"
TENCENT_BATCH_ENDPOINT = "https://qt.gtimg.cn/q="
TENCENT_BATCH_FALLBACK_ENDPOINT = "https://web.sqt.gtimg.cn/q="
_TENCENT_RECORD = re.compile(r'v_((?:r_)?[A-Za-z0-9]+)="([^"]*)"')
_SEVERITY_RANK = {"info": 0, "warning": 1, "high": 2, "critical": 3}
_OPEN_PHASES = {"intraday", "closing_auction"}
_SYSTEM_PUSH_CONDITIONS = {
    "data_quality",
    "reference_data_quality",
    "schedule_late",
}


class SessionError(RuntimeError):
    """Raised for invalid configuration or irrecoverable local state."""


def _redact_provider_message(raw_message: str) -> str:
    credential_name = (
        r"access[_ -]?token|refresh[_ -]?token|authorization|"
        r"app[_ -]?secret|client[_ -]?secret|api[_ -]?key|cookie"
    )
    message = re.sub(
        r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+\-/=]+",
        r"\1 <redacted>",
        str(raw_message or "").strip(),
    )
    message = re.sub(
        rf"(?i)([\"']?(?:{credential_name})[\"']?\s*[:=]\s*)"
        r"[\"']?[^\"'\s,;}&]+[\"']?",
        r"\1<redacted>",
        message,
    )
    return message


def _provider_error_code(exc: Exception) -> str:
    code = ""
    for attribute in ("status_code", "status", "code", "errno"):
        value = getattr(exc, attribute, None)
        if value is not None and str(value).strip():
            code = f"{attribute}={str(value).strip()[:80]}"
            break
    return code


def _safe_provider_error(exc: Exception) -> Dict[str, str]:
    """Return root-cause provider diagnostics without exposing credentials."""

    chain: List[Exception] = []
    current: Optional[BaseException] = exc
    seen: set[int] = set()
    while isinstance(current, Exception) and id(current) not in seen and len(chain) < 6:
        chain.append(current)
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    root = chain[-1] if chain else exc
    return {
        "error_type": type(exc).__name__,
        "error_code": _provider_error_code(exc),
        "message": _redact_provider_message(str(exc))[:240],
        "root_error_type": type(root).__name__,
        "root_error_code": _provider_error_code(root),
        "root_message": _redact_provider_message(str(root))[:240],
        "error_chain": " -> ".join(type(item).__name__ for item in chain),
    }


def _fatal_longbridge_auth_error(diagnostic: Mapping[str, Any]) -> bool:
    combined = " ".join(
        str(diagnostic.get(key) or "")
        for key in ("message", "root_message", "error_chain")
    ).lower()
    return any(
        marker in combined
        for marker in (
            "oauth 无交互认证失败",
            "oauth 缓存需要重新授权",
            "token 缓存已失效",
            "token cache has expired",
            "不支持打开授权页面",
            "未找到可用 oauth token 缓存",
        )
    )


@dataclass(frozen=True)
class RealtimeQuote:
    symbol: str
    name: str = ""
    price: Optional[float] = None
    change_pct: Optional[float] = None
    volume: Optional[float] = None
    provider_timestamp: Optional[str] = None
    fetched_at: Optional[str] = None
    stale_seconds: Optional[float] = None
    provider_snapshot_fresh: bool = False
    is_stale: bool = True
    source: str = ""
    amount: Optional[float] = None


@dataclass(frozen=True)
class CycleResult:
    checked_at: str
    active_symbols: List[str]
    quotes: List[RealtimeQuote]
    valid_quote_count: int
    coverage: float
    new_event_count: int
    pending_event_count: int
    notified_event_count: int
    next_interval_seconds: float
    degraded: bool
    level2_assessments: List[Level2Assessment]


@dataclass(frozen=True)
class SessionResult:
    started_at: str
    ended_at: str
    cycles: int
    quote_cycles: int
    events_created: int
    events_notified: int
    final_pending_events: int
    termination_reason: str
    state_path: Path
    report_path: Path


@dataclass(frozen=True)
class CandidateSizingDecision:
    action: Optional[str]
    reason: str
    policy: OpportunityPolicy
    current_position_ratio: float
    projected_position_ratio: float
    projected_cash_ratio: float
    tranche_fraction: float


def _finite_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _positive_float(value: Any) -> Optional[float]:
    number = _finite_float(value)
    return number if number is not None and number > 0 else None


def _nonnegative_float(value: Any) -> Optional[float]:
    number = _finite_float(value)
    return number if number is not None and number >= 0 else None


def _percentage_text(value: float) -> str:
    return f"{value * 100:g}%"


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=SHANGHAI_TZ)
    return value.astimezone(SHANGHAI_TZ).isoformat(timespec="seconds")


def _parse_iso(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=SHANGHAI_TZ)
    return parsed.astimezone(SHANGHAI_TZ)


def _signal_time_at_or_after_quote(now: datetime, quote_time: Any) -> datetime:
    """Keep signal ordering valid when a provider timestamp leads cycle start.

    ``run_cycle`` intentionally freezes ``now`` before network I/O for
    deterministic state transitions.  A quote received a few seconds later
    can therefore carry a valid provider timestamp after that frozen value.
    The signal was observed no earlier than the quote, so persist the later of
    the two without changing or fabricating the provider timestamp.
    """

    observed_at = now
    if observed_at.tzinfo is None:
        observed_at = observed_at.replace(tzinfo=SHANGHAI_TZ)
    observed_at = observed_at.astimezone(SHANGHAI_TZ)
    parsed_quote_time = _parse_iso(quote_time)
    return max(observed_at, parsed_quote_time or observed_at)


def _is_user_push_allowed(event: Mapping[str, Any]) -> bool:
    return bool(
        _is_actionable_trade_decision(event)
        or (
            event.get("symbol") == "SYSTEM"
            and event.get("condition") in _SYSTEM_PUSH_CONDITIONS
        )
    )


def _is_actionable_trade_decision(event: Mapping[str, Any]) -> bool:
    payload = event.get("payload") or {}
    return bool(
        payload.get("kind") == "trade_decision"
        and str(payload.get("action_code") or "") in _DECISION_ACTION_LABELS
    )


def _initialize_pushplus_session(
    state: MutableMapping[str, Any], *, now: datetime
) -> MutableMapping[str, Any]:
    session: MutableMapping[str, Any] = {
        "started_at": _iso(now),
        "configured": bool(os.getenv("PUSHPLUS_TOKEN", "").strip()),
        "status": "no_action_no_send",
        "actionable_sent": 0,
        "system_sent": 0,
        "failed_attempts": 0,
        "suppressed_no_action": 0,
        "pending_actionable": 0,
        "pending_system": 0,
        "last_failure": None,
    }
    state.setdefault("provider", {})["pushplus_session"] = session
    return session


def _refresh_pushplus_session(
    state: MutableMapping[str, Any],
) -> Optional[MutableMapping[str, Any]]:
    session = state.setdefault("provider", {}).get("pushplus_session")
    if not isinstance(session, MutableMapping):
        return None
    outbox = [
        event
        for event in state.get("outbox", [])
        if isinstance(event, Mapping) and _is_user_push_allowed(event)
    ]
    session["pending_actionable"] = sum(
        1 for event in outbox if _is_actionable_trade_decision(event)
    )
    session["pending_system"] = len(outbox) - int(
        session["pending_actionable"]
    )
    if not session.get("configured"):
        session["status"] = "not_configured"
    elif session["pending_actionable"] or session["pending_system"]:
        session["status"] = (
            "send_failed"
            if int(session.get("failed_attempts") or 0) > 0
            else "pending_retry"
        )
    elif int(session.get("actionable_sent") or 0) > 0:
        session["status"] = "actionable_sent"
    else:
        session["status"] = "no_action_no_send"
    return session


def _suppress_legacy_raw_outbox(
    state: MutableMapping[str, Any], *, now: datetime
) -> int:
    """Move pre-upgrade raw alerts out of delivery without deleting audit data."""

    kept = []
    suppressed = []
    for event in state.get("outbox", []):
        if _is_user_push_allowed(event):
            kept.append(event)
        else:
            suppressed.append(
                {
                    **event,
                    "cancelled_at": _iso(now),
                    "cancel_reason": (
                        "no_effective_trade_action"
                        if (event.get("payload") or {}).get("kind")
                        == "trade_decision"
                        else "legacy_raw_event_requires_decision_gate"
                    ),
                }
            )
    if not suppressed:
        _refresh_pushplus_session(state)
        return 0
    state["outbox"] = kept
    session = state.setdefault("provider", {}).get("pushplus_session")
    if isinstance(session, MutableMapping):
        session["suppressed_no_action"] = int(
            session.get("suppressed_no_action") or 0
        ) + sum(
            1
            for event in suppressed
            if (event.get("payload") or {}).get("kind") == "trade_decision"
        )
    state.setdefault("cancelled_events", []).extend(suppressed)
    ledger = state.setdefault("event_ledger", [])
    ledger_ids = {str(item.get("event_id") or "") for item in ledger}
    for event in suppressed:
        if str(event.get("event_id") or "") not in ledger_ids:
            event["decision_result"] = "suppressed_legacy_raw_push"
            ledger.append(event)
    _refresh_pushplus_session(state)
    return len(suppressed)


def market_for_symbol(symbol: str) -> str:
    return "hk" if canonical_symbol(symbol).startswith("HK") else "cn"


def _a_share_exchange(code: str) -> str:
    if code.startswith(("4", "8")) or code.startswith("92"):
        return "bj"
    if code.startswith(("5", "6", "9")):
        return "sh"
    return "sz"


def to_tencent_symbol(symbol: str) -> str:
    canonical = canonical_symbol(symbol)
    if canonical.startswith("HK") and canonical[2:].isdigit():
        return f"r_hk{canonical[2:].zfill(5)}"
    if canonical.isdigit() and len(canonical) == 6:
        return f"{_a_share_exchange(canonical)}{canonical}"
    raise SessionError(f"腾讯批量行情不支持股票代码: {symbol}")


def from_tencent_symbol(provider_symbol: str) -> Optional[str]:
    token = (provider_symbol or "").strip().lower()
    if token.startswith("r_hk"):
        token = token[2:]
    if token.startswith("hk") and token[2:].isdigit():
        return f"HK{token[2:].zfill(5)}"
    if token[:2] in {"sh", "sz", "bj"} and token[2:].isdigit():
        return token[2:].zfill(6)
    return None


def parse_tencent_timestamp(raw: Any) -> Optional[datetime]:
    digits = re.sub(r"\D", "", str(raw or ""))
    if len(digits) < 14:
        return None
    try:
        return datetime.strptime(digits[:14], "%Y%m%d%H%M%S").replace(
            tzinfo=SHANGHAI_TZ
        )
    except ValueError:
        return None


def _hk_price_in_window(timestamp: datetime, observed: datetime, limit: float) -> bool:
    local = observed.astimezone(SHANGHAI_TZ)
    return (timestamp.date() == local.date()
            and 0 <= (local - timestamp).total_seconds() <= min(DEFAULT_FRESHNESS_SECONDS, limit))


def _guard_hk_trade(quote: RealtimeQuote, observed: datetime, limit: float) -> RealtimeQuote:
    """Recheck the price at each decision boundary without upgrading a stale snapshot."""
    if not quote.symbol.startswith("HK"):
        return quote
    stamp = _parse_iso(quote.provider_timestamp)
    received = _parse_iso(quote.fetched_at)
    if (stamp is None or stamp > observed or stamp.date() != observed.astimezone(SHANGHAI_TZ).date()
            or (received is not None and (stamp > received or received > observed))):
        return replace(quote, is_stale=True, provider_snapshot_fresh=False)
    if not quote.is_stale and not _hk_price_in_window(stamp, observed, limit):
        return replace(quote, is_stale=True, stale_seconds=(observed - stamp).total_seconds())
    return quote


def parse_tencent_batch(
    payload: str,
    requested_symbols: Sequence[str],
    *,
    fetched_at: datetime,
    freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
    source: str = "tencent_batch",
    validation_rejections: Optional[Dict[str, str]] = None,
) -> Dict[str, RealtimeQuote]:
    """Parse one Tencent multi-symbol response into basic, freshness-checked quotes."""

    requested = {canonical_symbol(symbol) for symbol in requested_symbols}
    parsed: Dict[str, RealtimeQuote] = {}
    for provider_symbol, raw_fields in _TENCENT_RECORD.findall(payload or ""):
        symbol = from_tencent_symbol(provider_symbol)
        if symbol is None or symbol not in requested:
            continue
        fields = raw_fields.split("~")
        if provider_symbol.lower().startswith("r_hk"):
            reason = ("invalid_payload" if len(fields) < 76 else
                      "provider_code_mismatch" if fields[2] != symbol[2:] else
                      "missing_currency" if not fields[75] else
                      "unsupported_currency" if fields[75] != "HKD" else "")
            if reason:
                if validation_rejections is not None:
                    validation_rejections[symbol] = reason
                continue
        price = _positive_float(fields[3] if len(fields) > 3 else None)
        previous_close = _positive_float(fields[4] if len(fields) > 4 else None)
        volume = _nonnegative_float(fields[6] if len(fields) > 6 else None)
        change_pct = _finite_float(fields[32] if len(fields) > 32 else None)
        if change_pct is None and price is not None and previous_close:
            change_pct = (price - previous_close) / previous_close * 100
        provider_time = parse_tencent_timestamp(fields[30] if len(fields) > 30 else None)
        age_seconds: Optional[float] = None
        fresh = False
        if provider_time is not None:
            age_seconds = (fetched_at.astimezone(SHANGHAI_TZ) - provider_time).total_seconds()
            fresh = (_hk_price_in_window(provider_time, fetched_at, freshness_seconds)
                     if symbol.startswith("HK") else -30.0 <= age_seconds <= freshness_seconds)
        parsed[symbol] = RealtimeQuote(
            symbol=symbol,
            name=str(fields[1] if len(fields) > 1 else "").strip(),
            price=price,
            change_pct=change_pct,
            volume=volume,
            provider_timestamp=_iso(provider_time) if provider_time else None,
            fetched_at=_iso(fetched_at),
            stale_seconds=max(0.0, age_seconds) if age_seconds is not None else None,
            is_stale=not fresh or price is None,
            source=source,
        )

    for symbol in requested:
        parsed.setdefault(
            symbol,
            RealtimeQuote(
                symbol=symbol,
                fetched_at=_iso(fetched_at),
                is_stale=True,
                source=source,
            ),
        )
    return parsed


class TencentBatchQuoteFetcher:
    """Fresh basic quotes with a bounded alternate Tencent route."""

    min_interval_seconds = 30.0

    def __init__(
        self,
        *,
        endpoint: str = TENCENT_BATCH_ENDPOINT,
        fallback_endpoint: str = TENCENT_BATCH_FALLBACK_ENDPOINT,
        timeout_seconds: float = 8.0,
        chunk_size: int = 50,
        opener: Callable[..., Any] = request.urlopen,
        freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
        retry_backoff_seconds: float = 0.5,
        sleeper: Callable[[float], None] = time.sleep,
    ):
        self.endpoint = endpoint
        self.fallback_endpoint = fallback_endpoint
        self.timeout_seconds = timeout_seconds
        self.chunk_size = max(1, int(chunk_size))
        self.opener = opener
        self.freshness_seconds = freshness_seconds
        self.retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self.sleeper = sleeper
        self.last_diagnostics: Dict[str, Any] = {}

    def fetch(
        self, symbols: Sequence[str], *, now: Optional[datetime] = None
    ) -> Dict[str, RealtimeQuote]:
        started = time.monotonic()
        fetched_at = now or datetime.now(SHANGHAI_TZ)
        canonical = list(dict.fromkeys(canonical_symbol(symbol) for symbol in symbols))
        results: Dict[str, RealtimeQuote] = {}
        provider_errors: List[Dict[str, str]] = []
        fallback_requested = 0
        fallback_covered = 0
        route_stats: List[Dict[str, Any]] = []
        for offset in range(0, len(canonical), self.chunk_size):
            chunk = canonical[offset : offset + self.chunk_size]
            unresolved = list(chunk)
            best_effort: Dict[str, RealtimeQuote] = {}
            endpoints = [self.endpoint]
            if self.fallback_endpoint and self.fallback_endpoint != self.endpoint:
                endpoints.append(self.fallback_endpoint)
            for route_index, endpoint in enumerate(endpoints):
                if not unresolved:
                    break
                route_name = "primary" if route_index == 0 else "alternate"
                route_requested = len(unresolved)
                if route_index:
                    fallback_requested += len(unresolved)
                    if self.retry_backoff_seconds > 0:
                        self.sleeper(self.retry_backoff_seconds)
                query = ",".join(
                    to_tencent_symbol(symbol) for symbol in unresolved
                )
                outgoing = request.Request(
                    f"{endpoint}{query}",
                    headers={
                        "Referer": "https://finance.qq.com/",
                        "User-Agent": "daily-stock-analysis/intraday-session",
                    },
                    method="GET",
                )
                try:
                    with self.opener(
                        outgoing, timeout=self.timeout_seconds
                    ) as response:
                        body = response.read()
                    payload = body.decode("gbk", errors="replace")
                    source = (
                        "tencent_batch"
                        if route_index == 0
                        else "tencent_batch_fallback"
                    )
                    validation_rejections: Dict[str, str] = {}
                    received_at = fetched_at + timedelta(seconds=time.monotonic() - started)
                    parsed = parse_tencent_batch(
                        payload,
                        unresolved,
                        fetched_at=received_at,
                        freshness_seconds=self.freshness_seconds,
                        source=source,
                        validation_rejections=validation_rejections,
                    )
                except Exception as exc:
                    diagnostic = {
                        "route": route_name,
                        **_safe_provider_error(exc),
                    }
                    provider_errors.append(diagnostic)
                    route_stats.append(
                        {
                            "route": route_name,
                            "requested_keys": query.split(","),
                            "requested": route_requested,
                            "price_returned": 0,
                            "provider_timestamped": 0,
                            "fresh_covered": 0,
                            "stale_or_untradeable": 0,
                            "missing": route_requested,
                            "failed": True,
                            "rejections": {"request_failed": route_requested},
                            "rejected_quotes": [],
                        }
                    )
                    print(
                        "腾讯批量行情路由失败"
                        f"（{diagnostic['route']}，{','.join(unresolved)}）："
                        f"{diagnostic['error_type']} "
                        f"{diagnostic['error_code']} {diagnostic['message']}",
                        file=sys.stderr,
                    )
                    continue
                rejections: Dict[str, int] = {}
                rejected_quotes = []
                for symbol in unresolved:
                    quote = parsed[symbol]
                    if _quote_has_live_snapshot(quote):
                        continue
                    timestamp = _parse_iso(quote.provider_timestamp)
                    age = (received_at - timestamp).total_seconds() if timestamp is not None else None
                    reason = validation_rejections.get(symbol) or (
                        "missing_price" if quote.price is None else
                        "missing_provider_timestamp" if timestamp is None else
                        "future_provider_timestamp" if age < (0 if symbol.startswith("HK") else -30) else
                        "stale_provider_timestamp" if quote.is_stale else
                        "untradeable_quote"
                    )
                    rejections[reason] = rejections.get(reason, 0) + 1
                    rejected_quotes.append({"symbol": symbol, "reason": reason,
                        "provider_timestamp": quote.provider_timestamp, "fetched_at": quote.fetched_at,
                        "age_seconds": round(age, 3) if age is not None else None})
                route_stats.append(
                    {
                        "route": route_name,
                        "requested_keys": query.split(","),
                        "requested": route_requested,
                        "price_returned": sum(
                            1
                            for symbol in unresolved
                            if parsed[symbol].price is not None
                        ),
                        "provider_timestamped": sum(
                            1
                            for symbol in unresolved
                            if parsed[symbol].provider_timestamp
                        ),
                        "fresh_covered": sum(
                            1
                            for symbol in unresolved
                            if _quote_has_live_snapshot(parsed[symbol])
                        ),
                        "stale_or_untradeable": sum(
                            1
                            for symbol in unresolved
                            if parsed[symbol].price is not None
                            and not _quote_has_live_snapshot(parsed[symbol])
                        ),
                        "missing": sum(
                            1
                            for symbol in unresolved
                            if parsed[symbol].price is None
                        ),
                        "failed": False,
                        "rejections": rejections,
                        "rejected_quotes": rejected_quotes,
                    }
                )
                next_unresolved: List[str] = []
                for symbol in unresolved:
                    candidate = parsed[symbol]
                    previous = best_effort.get(symbol)
                    if candidate.price is not None and (
                        previous is None or previous.price is None
                    ):
                        best_effort[symbol] = candidate
                    if _quote_has_live_snapshot(candidate):
                        results[symbol] = candidate
                        if route_index:
                            fallback_covered += 1
                    else:
                        next_unresolved.append(symbol)
                unresolved = next_unresolved
            for symbol in unresolved:
                results[symbol] = best_effort.get(symbol) or RealtimeQuote(
                    symbol=symbol,
                    fetched_at=_iso(fetched_at),
                    is_stale=True,
                    source="tencent_batch_error",
                )
        self.last_diagnostics = {
            "requested": len(canonical),
            "live_covered": sum(
                1 for symbol in canonical if _quote_has_live_snapshot(results[symbol])
            ),
            "fallback_requested": fallback_requested,
            "fallback_covered": fallback_covered,
            "fallback_active": fallback_requested > 0,
            "provider_errors": provider_errors,
            "route_stats": route_stats,
            "route_price_returned": sum(
                int(item["price_returned"]) for item in route_stats
            ),
            "route_provider_timestamped": sum(
                int(item["provider_timestamped"]) for item in route_stats
            ),
            "route_fresh_covered": sum(
                int(item["fresh_covered"]) for item in route_stats
            ),
            "route_stale_or_untradeable": sum(
                int(item["stale_or_untradeable"]) for item in route_stats
            ),
            "route_missing": sum(int(item["missing"]) for item in route_stats),
            "route_rejections": {
                reason: sum(item["rejections"].get(reason, 0) for item in route_stats)
                for reason in sorted({reason for item in route_stats for reason in item["rejections"]})
            },
        }
        return results


def to_longbridge_symbol(symbol: str) -> str:
    canonical = canonical_symbol(symbol)
    if canonical.startswith("HK") and canonical[2:].isdigit():
        digits = canonical[2:].lstrip("0") or "0"
        return f"{digits}.HK"
    raise SessionError(f"Longbridge 盘中行情仅接收港股代码: {symbol}")


def from_longbridge_symbol(provider_symbol: str) -> Optional[str]:
    token = str(provider_symbol or "").strip().upper()
    if not token.endswith(".HK"):
        return None
    digits = token[:-3]
    if not digits.isdigit():
        return None
    return f"HK{digits.zfill(5)}"


def parse_longbridge_timestamp(raw: Any) -> Optional[datetime]:
    """Normalise SDK datetime or Unix timestamps to the market timezone.

    The Longbridge Python SDK builds naive ``datetime`` values with
    ``datetime.fromtimestamp(..., tz=None)``.  Such values represent the
    runner's local wall clock, not an Asia/Shanghai wall clock.  Interpret a
    naive SDK value in the host timezone before converting it; GitHub-hosted
    runners use UTC while a developer Mac may already use Asia/Shanghai.
    """

    if isinstance(raw, datetime):
        parsed = raw
    else:
        number = _finite_float(raw)
        if number is None:
            return None
        # Be tolerant of millisecond timestamps while rejecting impossible
        # magnitudes rather than interpreting them as a far-future quote.
        if number > 10_000_000_000:
            number /= 1000.0
        try:
            parsed = datetime.fromtimestamp(number, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    if parsed.tzinfo is None:
        parsed = parsed.astimezone()
    return parsed.astimezone(SHANGHAI_TZ)


def _provider_field(value: Any, name: str) -> Any:
    if isinstance(value, Mapping):
        return value.get(name)
    return getattr(value, name, None)


def parse_longbridge_batch(
    records: Sequence[Any],
    requested_symbols: Sequence[str],
    *,
    fetched_at: datetime,
    freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
    realtime_entitled: bool = False,
) -> Dict[str, RealtimeQuote]:
    """Convert one authenticated Longbridge batch into fail-closed quotes.

    Longbridge documents ``timestamp`` as the time of the latest price, not
    the time at which the snapshot response was generated.  A real-time
    entitled pull can therefore be a live snapshot even when an illiquid
    security has not traded within the decision freshness window.  Preserve
    that distinction: ``provider_snapshot_fresh`` proves the live data path,
    while ``is_stale`` continues to block decisions on an old last trade.
    """

    requested = {canonical_symbol(symbol) for symbol in requested_symbols}
    parsed: Dict[str, RealtimeQuote] = {}
    for record in records or ():
        symbol = from_longbridge_symbol(str(_provider_field(record, "symbol") or ""))
        if symbol is None or symbol not in requested:
            continue
        price = _positive_float(_provider_field(record, "last_done"))
        previous_close = _positive_float(_provider_field(record, "prev_close"))
        change_pct = (
            (price - previous_close) / previous_close * 100
            if price is not None and previous_close is not None
            else None
        )
        volume = _nonnegative_float(_provider_field(record, "volume"))
        provider_time = parse_longbridge_timestamp(
            _provider_field(record, "timestamp")
        )
        age_seconds: Optional[float] = None
        price_time_fresh = False
        provider_snapshot_fresh = False
        if provider_time is not None:
            age_seconds = (
                fetched_at.astimezone(SHANGHAI_TZ) - provider_time
            ).total_seconds()
            price_time_fresh = _hk_price_in_window(provider_time, fetched_at, freshness_seconds)
            provider_snapshot_fresh = bool(
                realtime_entitled and price is not None and age_seconds >= 0
                and provider_time.date() == fetched_at.astimezone(SHANGHAI_TZ).date()
            )
        parsed[symbol] = RealtimeQuote(
            symbol=symbol,
            price=price,
            change_pct=change_pct,
            volume=volume,
            provider_timestamp=provider_time.isoformat() if provider_time else None,
            fetched_at=fetched_at.astimezone(SHANGHAI_TZ).isoformat(),
            stale_seconds=max(0.0, age_seconds) if age_seconds is not None else None,
            provider_snapshot_fresh=provider_snapshot_fresh,
            is_stale=not price_time_fresh or price is None,
            source="longbridge_batch",
            amount=_nonnegative_float(_provider_field(record, "turnover")),
        )

    for symbol in requested:
        parsed.setdefault(
            symbol,
            RealtimeQuote(
                symbol=symbol,
                fetched_at=_iso(fetched_at),
                is_stale=True,
                source="longbridge_batch_missing",
            ),
        )
    return parsed


def _longbridge_oauth_client_id() -> str:
    explicit = os.getenv("LONGBRIDGE_OAUTH_CLIENT_ID", "").strip()
    if explicit:
        return explicit
    # The application already supports APP_KEY as the OAuth client-id alias
    # when no Legacy access token is configured.
    if not os.getenv("LONGBRIDGE_ACCESS_TOKEN", "").strip():
        return os.getenv("LONGBRIDGE_APP_KEY", "").strip()
    return ""


def _longbridge_oauth_cache_path(client_id: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,160}", client_id):
        raise SessionError("Longbridge OAuth client_id 格式不安全")
    return Path.home() / ".longbridge" / "openapi" / "tokens" / client_id


def _valid_longbridge_oauth_cache(payload: bytes) -> bool:
    try:
        cache_data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False
    return isinstance(cache_data, dict) and bool(cache_data)


def _restore_longbridge_oauth_cache(client_id: str) -> Path:
    path = _longbridge_oauth_cache_path(client_id)
    # The workflow may have restored a newer, SDK-refreshed cache from the
    # encrypted state artifact.  Never overwrite a valid local cache with the
    # static bootstrap secret on every context rebuild.
    if path.is_file():
        try:
            if _valid_longbridge_oauth_cache(path.read_bytes()):
                return path
        except OSError:
            pass
    encoded = "".join(
        os.getenv("LONGBRIDGE_OAUTH_TOKEN_CACHE_B64", "").split()
    )
    if not encoded:
        return path
    try:
        payload = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise SessionError("Longbridge OAuth token cache 不是有效 base64") from exc
    if not payload:
        raise SessionError("Longbridge OAuth token cache 为空")
    if not _valid_longbridge_oauth_cache(payload):
        raise SessionError("Longbridge OAuth token cache 结构无效")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", dir=str(path.parent)
    )
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.close(descriptor)
        except OSError:
            pass
        try:
            os.unlink(temporary_name)
        except OSError:
            pass
        raise
    return path


def longbridge_intraday_configured() -> bool:
    legacy = all(
        os.getenv(name, "").strip()
        for name in (
            "LONGBRIDGE_APP_KEY",
            "LONGBRIDGE_APP_SECRET",
            "LONGBRIDGE_ACCESS_TOKEN",
        )
    )
    client_id = _longbridge_oauth_client_id()
    if not client_id:
        return legacy
    try:
        cache_exists = _longbridge_oauth_cache_path(client_id).is_file()
    except SessionError:
        cache_exists = False
    return bool(
        legacy
        or os.getenv("LONGBRIDGE_OAUTH_TOKEN_CACHE_B64", "").strip()
        or cache_exists
    )


def _noninteractive_longbridge_context() -> Any:
    """Create an authenticated quote context without ever opening a login UI."""

    from longbridge.openapi import Config, QuoteContext

    for key in (
        "LONGBRIDGE_HTTP_URL",
        "LONGBRIDGE_QUOTE_WS_URL",
        "LONGBRIDGE_TRADE_WS_URL",
        "LONGBRIDGE_REGION",
    ):
        if key in os.environ and not os.environ[key].strip():
            del os.environ[key]
    region = os.getenv("LONGBRIDGE_REGION", "").strip()
    if region and not os.getenv("LONGPORT_REGION", "").strip():
        os.environ["LONGPORT_REGION"] = region
    os.environ.setdefault("LONGBRIDGE_PRINT_QUOTE_PACKAGES", "false")

    client_id = _longbridge_oauth_client_id()
    config = None
    oauth_error: Optional[Exception] = None
    if client_id:
        try:
            cache_path = _restore_longbridge_oauth_cache(client_id)
            if cache_path.is_file():
                from longbridge.openapi import OAuthBuilder

                def reject_interactive_refresh(_url: str) -> None:
                    raise SessionError(
                        "Longbridge OAuth 缓存需要重新授权；盘中任务禁止交互登录"
                    )

                oauth = OAuthBuilder(client_id).build(reject_interactive_refresh)
                from_oauth = getattr(Config, "from_oauth", None)
                if from_oauth is not None:
                    config = from_oauth(oauth)
                else:
                    raise AttributeError("Config.from_oauth")
        except Exception as exc:
            # A complete Legacy triplet may still provide a non-interactive
            # fallback.  Preserve only the exception type for a safe error if
            # no such fallback is available; never include credential data.
            oauth_error = exc
            config = None

    legacy_values = [
        os.getenv("LONGBRIDGE_APP_KEY", "").strip(),
        os.getenv("LONGBRIDGE_APP_SECRET", "").strip(),
        os.getenv("LONGBRIDGE_ACCESS_TOKEN", "").strip(),
    ]
    if config is None and all(legacy_values):
        for factory_name in ("from_apikey_env", "from_env"):
            factory = getattr(Config, factory_name, None)
            if factory is None:
                continue
            try:
                config = factory()
                break
            except Exception:
                continue
        if config is None:
            config = Config.from_apikey(*legacy_values)
    if config is None:
        if oauth_error is not None:
            diagnostic = _safe_provider_error(oauth_error)
            raise SessionError(
                "Longbridge OAuth 无交互认证失败："
                f"{diagnostic['error_type']}；"
                f"root={diagnostic['root_error_type']}；"
                f"code={diagnostic['root_error_code'] or diagnostic['error_code'] or 'none'}；"
                f"message={diagnostic['root_message'] or diagnostic['message'] or 'none'}"
            ) from oauth_error
        raise SessionError("Longbridge 已声明但没有可用的无交互认证配置")
    try:
        return QuoteContext(config)
    except TypeError:
        creator = getattr(QuoteContext, "create", None)
        if creator is None:
            raise
        return creator(config)


class LongbridgeBatchQuoteFetcher:
    """Authenticated HK L1 snapshots with separate price-time safeguards."""

    min_interval_seconds = 30.0

    def __init__(
        self,
        *,
        freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
        chunk_size: int = DEFAULT_LONGBRIDGE_CHUNK_SIZE,
        context_factory: Callable[[], Any] = _noninteractive_longbridge_context,
        configured: Optional[bool] = None,
        recovery_attempts: int = 1,
        retry_backoff_seconds: float = 1.0,
        sleeper: Callable[[float], None] = time.sleep,
    ):
        self.freshness_seconds = freshness_seconds
        self.chunk_size = min(DEFAULT_LONGBRIDGE_CHUNK_SIZE, max(1, int(chunk_size)))
        self.context_factory = context_factory
        self.configured = (
            longbridge_intraday_configured() if configured is None else bool(configured)
        )
        self._context: Any = None
        self.realtime_entitled: Optional[bool] = None
        self.recovery_attempts = max(0, min(int(recovery_attempts), 2))
        self.retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self.sleeper = sleeper
        self.last_error: Dict[str, str] = {}
        self.last_recovery_attempted = False
        self.last_recovery_succeeded = False
        self.auth_blocked = False
        self.auth_block_reason = ""
        self.auth_failure_count = 0
        self.last_auth_blocked_new = False

    def recent_trades(self, symbol: str, count: int) -> Sequence[Any]:
        if not self.realtime_entitled or self._context is None:
            raise RuntimeError("HK real-time quote context unavailable")
        return self._context.trades(to_longbridge_symbol(symbol), count)

    def fetch(
        self, symbols: Sequence[str], *, now: Optional[datetime] = None
    ) -> Dict[str, RealtimeQuote]:
        started = time.monotonic()
        fetched_at = now or datetime.now(SHANGHAI_TZ)
        canonical = list(
            dict.fromkeys(
                canonical_symbol(symbol)
                for symbol in symbols
                if canonical_symbol(symbol).startswith("HK")
            )
        )
        if not canonical:
            return {}
        if not self.configured:
            self.realtime_entitled = False
            return {
                symbol: RealtimeQuote(
                    symbol=symbol,
                    fetched_at=_iso(fetched_at),
                    is_stale=True,
                    source="longbridge_unconfigured",
                )
                for symbol in canonical
            }
        self.last_auth_blocked_new = False
        if self.auth_blocked:
            self.last_recovery_attempted = False
            self.last_recovery_succeeded = False
            return {
                symbol: RealtimeQuote(
                    symbol=symbol,
                    fetched_at=_iso(fetched_at),
                    is_stale=True,
                    source="longbridge_auth_blocked",
                )
                for symbol in canonical
            }
        self.last_error = {}
        self.last_recovery_attempted = False
        self.last_recovery_succeeded = False
        for attempt in range(self.recovery_attempts + 1):
            if attempt:
                self.last_recovery_attempted = True
                if self.retry_backoff_seconds > 0:
                    self.sleeper(
                        self.retry_backoff_seconds * (2 ** (attempt - 1))
                    )
            try:
                if self._context is None:
                    self._context = self.context_factory()
                    self.realtime_entitled = _has_hk_realtime_package(
                        _package_rows(self._context)
                    )
                results: Dict[str, RealtimeQuote] = {}
                for offset in range(0, len(canonical), self.chunk_size):
                    chunk = canonical[offset : offset + self.chunk_size]
                    records = self._context.quote(
                        [to_longbridge_symbol(symbol) for symbol in chunk]
                    )
                    results.update(
                        parse_longbridge_batch(
                            records,
                            chunk,
                            fetched_at=(now + timedelta(seconds=time.monotonic() - started)
                                        if now else datetime.now(SHANGHAI_TZ)),
                            freshness_seconds=self.freshness_seconds,
                            realtime_entitled=bool(self.realtime_entitled),
                        )
                    )
                if not self.realtime_entitled:
                    results = {
                        symbol: replace(
                            quote,
                            provider_snapshot_fresh=False,
                            is_stale=True,
                            source="longbridge_realtime_permission_missing",
                        )
                        for symbol, quote in results.items()
                    }
                if attempt:
                    self.last_recovery_succeeded = True
                self.last_error = {}
                return results
            except Exception as exc:
                self.last_error = _safe_provider_error(exc)
                fatal_auth = _fatal_longbridge_auth_error(self.last_error)
                print(
                    "Longbridge 港股批量行情失败，保留严格降级："
                    f"attempt={attempt + 1}/{self.recovery_attempts + 1} "
                    f"{self.last_error['error_type']} "
                    f"{self.last_error['error_code']} "
                    f"{self.last_error['message']} "
                    f"root={self.last_error['root_error_type']} "
                    f"{self.last_error['root_error_code']} "
                    f"{self.last_error['root_message']}",
                    file=sys.stderr,
                )
                self._context = None
                self.realtime_entitled = None
                if fatal_auth:
                    self.auth_blocked = True
                    self.last_auth_blocked_new = True
                    self.auth_failure_count += 1
                    self.auth_block_reason = (
                        self.last_error.get("root_error_type")
                        or self.last_error.get("error_type")
                        or "oauth_auth_failure"
                    )
                    print(
                        "Longbridge OAuth 已判定为本场不可恢复；停止重复重建，"
                        "等待凭据恢复或下一次独立任务。",
                        file=sys.stderr,
                    )
                    break
        return {
            symbol: RealtimeQuote(
                symbol=symbol,
                fetched_at=_iso(fetched_at),
                is_stale=True,
                source="longbridge_batch_error",
            )
            for symbol in canonical
        }


class DecisionQuoteFetcher:
    """Tencent and Longbridge with an optional Tongdaxin fallback."""

    min_interval_seconds = 30.0

    def __init__(
        self,
        *,
        freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
        tencent_fetcher: Optional[TencentBatchQuoteFetcher] = None,
        longbridge_fetcher: Optional[LongbridgeBatchQuoteFetcher] = None,
        tdx_loader: Optional[Callable[[Sequence[str]], Mapping[str, Any]]] = None,
        tdx_exchanges: Optional[Sequence[str]] = None,
    ):
        self.freshness_seconds = freshness_seconds
        self.tencent_fetcher = tencent_fetcher or TencentBatchQuoteFetcher(
            freshness_seconds=freshness_seconds
        )
        self.longbridge_fetcher = longbridge_fetcher or LongbridgeBatchQuoteFetcher(
            freshness_seconds=freshness_seconds
        )
        configured_exchanges = os.getenv("TDX_FALLBACK_EXCHANGES", "").split(",")
        self.tdx_exchanges = {
            value.strip().upper() for value in (
                configured_exchanges if tdx_exchanges is None else tdx_exchanges
            )
        } & {"SH", "SZ", "BJ", "HK"}
        self.tdx_loader = tdx_loader
        if self.tdx_loader is None and os.getenv("TDX_DATA_TOKEN", "").strip():
            from src.services.tdx_decision_quotes import fetch_dated_snapshots

            self.tdx_loader = fetch_dated_snapshots
        self.min_interval_seconds = max(
            float(getattr(self.tencent_fetcher, "min_interval_seconds", 0.0)),
            float(getattr(self.longbridge_fetcher, "min_interval_seconds", 0.0)),
        )
        self.last_diagnostics: Dict[str, Any] = {}

    def _expire_trade(self, quote: Optional[RealtimeQuote], selected_at: datetime) -> Optional[RealtimeQuote]:
        if quote is None:
            return None
        if quote.symbol.startswith("HK"):
            return _guard_hk_trade(quote, selected_at, self.freshness_seconds)
        if quote.is_stale:
            return quote
        timestamp = _parse_iso(quote.provider_timestamp)
        if timestamp is not None:
            age = (selected_at - timestamp).total_seconds()
            if age > self.freshness_seconds:
                return replace(quote, is_stale=True, stale_seconds=age)
        return quote

    def _tdx_codes(self, symbols: Sequence[str], now: datetime) -> Dict[str, str]:
        if self.tdx_loader is None:
            return {}
        offered = {}
        for symbol in symbols:
            if re.fullmatch(r"HK[0-9]{5}", symbol):
                exchange, code = "HK", symbol[2:]
            elif re.fullmatch(r"[0-9]{6}", symbol):
                exchange, code = _a_share_exchange(symbol).upper(), symbol
            else:
                continue
            if (symbol == "300308" or exchange in self.tdx_exchanges) and self._in_tdx_session(now, exchange):
                offered[symbol] = f"{code}.{exchange}"
        return offered

    def _tdx_fallback(
        self, results: Dict[str, RealtimeQuote], offered: Mapping[str, str], selected_at: datetime,
    ) -> Dict[str, Any]:
        missing = {}
        for symbol, code in offered.items():
            baseline = self._expire_trade(results.get(symbol), selected_at)
            if baseline:
                results[symbol] = baseline
                if baseline.price is not None and baseline.provider_timestamp and not baseline.is_stale:
                    continue
            missing[symbol] = code
        if not missing:
            return {"status": "tencent_healthy" if tuple(offered) == ("300308",) else "primary_healthy"}

        started = time.monotonic()
        try:
            rows = self.tdx_loader(list(missing.values()))
        except Exception as exc:
            return {"status": "provider_error", "error_class": type(exc).__name__, "requested": len(missing)}
        received = selected_at + timedelta(seconds=time.monotonic() - started)
        outcomes: Dict[str, int] = {}
        recovered_by_market: Dict[str, int] = {}
        for symbol, code in missing.items():
            row = rows.get(code) if isinstance(rows, Mapping) else None
            exchange = code.rsplit(".", 1)[-1]
            replacement, status = self._tdx_quote(symbol, exchange, row, results.get(symbol), received)
            outcomes[status] = outcomes.get(status, 0) + 1
            if replacement is not None:
                results[symbol] = replacement
                recovered_by_market[exchange] = recovered_by_market.get(exchange, 0) + 1
        return {
            "status": next(iter(outcomes)) if len(outcomes) == 1 else "partial",
            "requested": len(missing), "recovered": outcomes.get("recovered", 0),
            "recovered_by_market": recovered_by_market, "outcomes": outcomes,
        }

    def _tdx_quote(
        self, symbol: str, exchange: str, row: Any, baseline: Optional[RealtimeQuote], received: datetime,
    ) -> tuple[Optional[RealtimeQuote], str]:
        if not isinstance(row, Mapping):
            return None, "missing_quote"
        if _nonnegative_float(row.get("DelayMin")) != 0:
            return None, "provider_delay_or_unverified"
        if str(row.get("IsHKGP")) != ("1" if exchange == "HK" else "0") or not str(row.get("Name") or "").strip():
            return None, "invalid_security_metadata"
        raw_stamp = f"{row.get('HqDate', '')}{row.get('RefreshTime', '')}"
        stamp = parse_tencent_timestamp(raw_stamp) if re.fullmatch(r"[0-9]{14}", raw_stamp) else None
        if stamp is None or stamp.date() != received.date():
            return None, "invalid_quote_timestamp"
        age = (received - stamp).total_seconds()
        if age < 0 or age > min(self.freshness_seconds, DEFAULT_FRESHNESS_SECONDS):
            return None, "stale_or_future_quote"
        if not self._in_tdx_session(received, exchange) or not self._in_tdx_session(stamp, exchange):
            return None, "outside_continuous_trading"
        price = _positive_float(row.get("Now"))
        previous_close = _positive_float(row.get("LastClose"))
        if price is None or previous_close is None:
            return None, "invalid_quote_price"
        return RealtimeQuote(
            symbol=symbol, name=baseline.name if baseline and baseline.name else str(row["Name"]),
            price=price, change_pct=(price / previous_close - 1) * 100,
            volume=_nonnegative_float(row.get("Volume")),
            provider_timestamp=_iso(stamp), fetched_at=_iso(received),
            stale_seconds=age, is_stale=False, source="tdx_aidata_snapshot",
        ), "recovered"

    @staticmethod
    def _in_tdx_session(now: datetime, exchange: str) -> bool:
        local = now.astimezone(SHANGHAI_TZ).time()
        morning_end, afternoon_end = (
            (datetime_time(12), datetime_time(16)) if exchange == "HK"
            else (datetime_time(11, 30), datetime_time(14, 57))
        )
        return (datetime_time(9, 30) <= local < morning_end
                or datetime_time(13) <= local < afternoon_end)

    def fetch(
        self, symbols: Sequence[str], *, now: Optional[datetime] = None
    ) -> Dict[str, RealtimeQuote]:
        started = time.monotonic()
        fetched_at = now or datetime.now(SHANGHAI_TZ)
        canonical = list(dict.fromkeys(canonical_symbol(symbol) for symbol in symbols))
        tdx_codes = self._tdx_codes(canonical, fetched_at)
        tencent_error = ""
        try:
            results = self.tencent_fetcher.fetch(canonical, now=fetched_at)
        except Exception as exc:
            if not tdx_codes:
                raise
            results = {}
            tencent_error = type(exc).__name__
        baseline_diagnostics = dict(
            getattr(self.tencent_fetcher, "last_diagnostics", {}) or {}
        )
        hk_symbols = [symbol for symbol in canonical if symbol.startswith("HK")]
        upgraded = 0
        provider_timestamped = 0
        inactive_price_timestamps = 0
        primary_fallback_covered = 0
        degradation_reasons: Dict[str, int] = {}
        longbridge_error = ""
        try:
            longbridge = self.longbridge_fetcher.fetch(
                hk_symbols, now=fetched_at + timedelta(seconds=time.monotonic() - started)
            )
        except Exception as exc:
            if not any(code.endswith(".HK") for code in tdx_codes.values()):
                raise
            longbridge = {}
            longbridge_error = type(exc).__name__
        # Account for time spent pulling both sources before choosing a price.
        selected_at = fetched_at.astimezone(SHANGHAI_TZ) + timedelta(seconds=time.monotonic() - started)
        for symbol in hk_symbols:
            candidate = self._expire_trade(longbridge.get(symbol), selected_at)
            baseline = self._expire_trade(results.get(symbol), selected_at)
            fallback = None
            if (
                baseline is not None
                and baseline.price is not None
                and baseline.provider_timestamp
                and not baseline.is_stale
            ):
                # Reuse the Tencent parser's unchanged timestamp/price gates.
                # A fresh pull of an old Longbridge trade must not hide this
                # independently timestamped fallback.
                fallback = replace(
                    baseline,
                    provider_snapshot_fresh=False,
                    source=f"{baseline.source}:fresh_hk_fallback",
                )
            if candidate is not None and candidate.provider_timestamp:
                provider_timestamped += 1
            reason = ""
            if candidate is None:
                reason = "longbridge_quote_missing"
            elif candidate.price is None:
                reason = candidate.source or "longbridge_price_missing"
            elif not candidate.provider_timestamp:
                reason = "longbridge_provider_timestamp_missing"
            elif candidate.source == "longbridge_realtime_permission_missing":
                reason = "longbridge_realtime_permission_missing"
            elif not candidate.provider_snapshot_fresh:
                reason = "longbridge_provider_snapshot_unverified"
            if reason:
                degradation_reasons[reason] = degradation_reasons.get(reason, 0) + 1
                if fallback is not None:
                    # Tencent is allowed to carry the decision only when its
                    # own provider timestamp passes the same hard freshness
                    # gate.  Typical delayed HK quotes remain blocked.
                    results[symbol] = fallback
                    primary_fallback_covered += 1
                    continue
                if candidate is not None and candidate.price is not None:
                    blocked = replace(
                        candidate,
                        provider_snapshot_fresh=False,
                        is_stale=True,
                        source=f"{reason}:strict_hk_block",
                    )
                    if baseline is not None and not blocked.name:
                        blocked = replace(blocked, name=baseline.name)
                elif baseline is not None:
                    blocked = replace(
                        baseline,
                        provider_snapshot_fresh=False,
                        is_stale=True,
                        source=f"{reason}:strict_hk_block",
                    )
                else:
                    blocked = candidate or RealtimeQuote(
                        symbol=symbol,
                        fetched_at=_iso(fetched_at),
                        is_stale=True,
                        source=f"{reason}:strict_hk_block",
                    )
                results[symbol] = blocked
                continue
            if baseline is not None and not candidate.name:
                candidate = replace(candidate, name=baseline.name)
            results[symbol] = candidate
            upgraded += 1
            if candidate.is_stale:
                inactive_price_timestamps += 1
                if fallback is not None:
                    results[symbol] = fallback
                    primary_fallback_covered += 1
        tdx = self._tdx_fallback(results, tdx_codes, selected_at) if tdx_codes else {}
        if tdx_codes:
            finished = fetched_at + timedelta(seconds=time.monotonic() - started)
            for symbol in hk_symbols:
                results[symbol] = _guard_hk_trade(results[symbol], finished, self.freshness_seconds)
        self.last_diagnostics = {
            "baseline": "tencent_batch",
            "baseline_diagnostics": baseline_diagnostics,
            "baseline_error": tencent_error,
            "tdx_fallback": tdx,
            "longbridge_fetch_error": longbridge_error,
            "hk_realtime_source": "longbridge_batch",
            "longbridge_configured": bool(self.longbridge_fetcher.configured),
            "hk_realtime_entitled": bool(
                getattr(self.longbridge_fetcher, "realtime_entitled", False)
            ),
            "hk_requested": len(hk_symbols),
            "hk_live_snapshot_covered": upgraded,
            "hk_fresh_upgraded": upgraded - inactive_price_timestamps,
            "hk_provider_timestamped": provider_timestamped,
            "hk_price_timestamp_stale": inactive_price_timestamps,
            "hk_degraded": bool(hk_symbols and upgraded != len(hk_symbols)),
            "hk_degradation_reasons": degradation_reasons,
            "hk_primary_fallback_fresh_covered": primary_fallback_covered,
            "hk_tradeable_covered": sum(not results[symbol].is_stale for symbol in hk_symbols),
            "longbridge_last_error": dict(
                getattr(self.longbridge_fetcher, "last_error", {}) or {}
            ),
            "longbridge_recovery_attempted": bool(
                getattr(
                    self.longbridge_fetcher,
                    "last_recovery_attempted",
                    False,
                )
            ),
            "longbridge_recovery_succeeded": bool(
                getattr(
                    self.longbridge_fetcher,
                    "last_recovery_succeeded",
                    False,
                )
            ),
            "longbridge_auth_mode": (
                "oauth"
                if _longbridge_oauth_client_id()
                else "legacy"
                if all(
                    os.getenv(name, "").strip()
                    for name in (
                        "LONGBRIDGE_APP_KEY",
                        "LONGBRIDGE_APP_SECRET",
                        "LONGBRIDGE_ACCESS_TOKEN",
                    )
                )
                else "unconfigured"
            ),
            "longbridge_oauth_cache_source": os.getenv(
                "LONGBRIDGE_OAUTH_CACHE_SOURCE", "runtime_bootstrap_or_local"
            ),
            "longbridge_auth_blocked": bool(
                getattr(self.longbridge_fetcher, "auth_blocked", False)
            ),
            "longbridge_auth_blocked_new": bool(
                getattr(self.longbridge_fetcher, "last_auth_blocked_new", False)
            ),
            "longbridge_auth_block_reason": str(
                getattr(self.longbridge_fetcher, "auth_block_reason", "") or ""
            ),
            "longbridge_auth_failure_count": int(
                getattr(self.longbridge_fetcher, "auth_failure_count", 0) or 0
            ),
            "strict_no_delayed_trade_decisions": True,
        }
        return results


def _quote_has_live_snapshot(quote: RealtimeQuote) -> bool:
    """Return whether provider availability is healthy for coverage checks.

    An old latest-trade time remains non-tradeable (``is_stale``), but an
    authenticated real-time Longbridge snapshot is still a healthy data path
    when the security simply had no new trade.
    """

    return bool(
        quote.price is not None
        and (not quote.is_stale or quote.provider_snapshot_fresh)
    )


def _empty_state(now: Optional[datetime] = None) -> Dict[str, Any]:
    return {
        "schema_version": STATE_SCHEMA_VERSION,
        "symbols": {},
        "outbox": [],
        # Raw market/risk events remain append-only for audit and the shadow
        # experiment even when the user-facing decision gate suppresses Push.
        "event_ledger": [],
        "decision_notifications": {},
        "provider": {
            "consecutive_low_coverage": 0,
            "degraded": False,
            "health_alert_active": False,
            "data_capabilities": {
                "realtime_price": "available_when_fresh",
                "provider_timestamp": "required",
                "volume": "available_when_provider_supplies",
                "intraday_kline": "not_collected_by_this_monitor",
                "level2_order_book": "unavailable",
            },
        },
        "updated_at": _iso(now or datetime.now(SHANGHAI_TZ)),
    }


def load_state_v2(path: Path, *, now: Optional[datetime] = None) -> Dict[str, Any]:
    if not path.exists():
        return _empty_state(now)
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SessionError(f"无法读取盘中会话状态 {path}: {exc}") from exc
    if not isinstance(state, dict):
        raise SessionError(f"盘中会话状态不是 JSON 对象: {path}")
    if state.get("schema_version") == STATE_SCHEMA_VERSION:
        if not isinstance(state.get("symbols"), dict) or not isinstance(
            state.get("outbox"), list
        ):
            raise SessionError(f"盘中会话状态 v2 结构无效: {path}")
        state.setdefault("provider", {})
        state.setdefault("event_ledger", [])
        state.setdefault("decision_notifications", {})
        _suppress_legacy_raw_outbox(
            state, now=now or datetime.now(SHANGHAI_TZ)
        )
        return state
    if state.get("schema_version") == 1:
        # Best-effort migration from the former once-per-day condition list.
        migrated = _empty_state(now)
        for trade_date, symbols in (state.get("conditions_by_date") or {}).items():
            if not isinstance(symbols, Mapping):
                continue
            for symbol, conditions in symbols.items():
                symbol_state = migrated["symbols"].setdefault(
                    canonical_symbol(symbol), {"conditions": {}}
                )
                for condition in conditions if isinstance(conditions, list) else []:
                    symbol_state["conditions"][str(condition)] = {
                        "status": "active",
                        "severity": "warning",
                        "activated_at": f"{trade_date}T00:00:00+08:00",
                        "cleared_at": None,
                        "last_notified_at": f"{trade_date}T00:00:00+08:00",
                        "last_notified_price": None,
                        "last_event_id": None,
                    }
        return migrated
    raise SessionError(f"盘中会话状态版本不受支持: {path}")


def save_state_v2(path: Path, state: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except OSError:
            pass
        raise


def load_reference_levels_batch(
    database_path: Path,
    symbols: Sequence[str],
    *,
    now: Optional[datetime] = None,
    max_signal_age_days: int = DEFAULT_REFERENCE_SIGNAL_MAX_AGE_DAYS,
    diagnostics: Optional[MutableMapping[str, Any]] = None,
) -> Dict[str, ReferenceLevels]:
    """Load all latest reference levels once at session start.

    The existing helper opens SQLite once per symbol.  That is acceptable for a
    one-shot check but unnecessary in a minute loop, so this loader keeps a
    single read-only connection and performs compact per-symbol queries.
    """

    result = {canonical_symbol(symbol): ReferenceLevels() for symbol in symbols}
    if diagnostics is not None:
        diagnostics.update({symbol: {"status": "unavailable", "reason": "database_missing"}
                            for symbol in result})
    if not database_path.exists():
        return result
    try:
        connection = sqlite3.connect(f"file:{database_path}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
    except sqlite3.Error as exc:
        if diagnostics is not None:
            for detail in diagnostics.values():
                detail.update(reason="database_unreadable", error_class=type(exc).__name__)
        return result

    def columns(table: str) -> set[str]:
        try:
            return {
                str(row[1])
                for row in connection.execute(f'PRAGMA table_info("{table}")').fetchall()
            }
        except sqlite3.Error:
            return set()

    signal_columns = columns("decision_signals")
    history_columns = columns("analysis_history")
    current = now or datetime.now(SHANGHAI_TZ)
    if current.tzinfo is None:
        current = current.replace(tzinfo=SHANGHAI_TZ)
    current_utc = current.astimezone(timezone.utc)
    cutoff_utc = current_utc - timedelta(days=max(0, max_signal_age_days))
    current_text = current_utc.strftime("%Y-%m-%d %H:%M:%S")
    cutoff_text = cutoff_utc.strftime("%Y-%m-%d %H:%M:%S")
    history_cutoff_text = (
        current.astimezone(SHANGHAI_TZ).replace(tzinfo=None)
        - timedelta(days=max(0, max_signal_age_days))
    ).strftime("%Y-%m-%d %H:%M:%S")
    try:
        for symbol in result:
            aliases = _symbol_aliases(symbol)
            placeholders = ",".join("?" for _ in aliases)
            signal = None
            history = None
            if "stock_code" in signal_columns:
                filters = [f"UPPER(stock_code) IN ({placeholders})"]
                parameters: List[Any] = list(aliases)
                if "source_type" in signal_columns:
                    filters.append("(source_type IS NULL OR source_type = 'analysis')")
                if "status" in signal_columns:
                    filters.append("(status IS NULL OR status = 'active')")
                if "expires_at" in signal_columns:
                    if "created_at" in signal_columns:
                        filters.append(
                            "((expires_at IS NOT NULL "
                            "AND datetime(expires_at) > datetime(?)) "
                            "OR (expires_at IS NULL AND created_at IS NOT NULL "
                            "AND datetime(created_at) >= datetime(?)))"
                        )
                        parameters.extend([current_text, cutoff_text])
                    else:
                        filters.append(
                            "(expires_at IS NOT NULL "
                            "AND datetime(expires_at) > datetime(?))"
                        )
                        parameters.append(current_text)
                elif "created_at" in signal_columns:
                    filters.append(
                        "(created_at IS NOT NULL "
                        "AND datetime(created_at) >= datetime(?))"
                    )
                    parameters.append(cutoff_text)
                else:
                    # An undated analysis signal cannot safely remain a
                    # permanent intraday stop/target reference.
                    filters.append("0 = 1")
                if "created_at" in signal_columns:
                    filters.append("datetime(created_at) <= datetime(?)")
                    parameters.append(current_text)
                ordering = (
                    "datetime(created_at) DESC, id DESC"
                    if {"created_at", "id"}.issubset(signal_columns)
                    else "rowid DESC"
                )
                try:
                    signal = connection.execute(
                        "SELECT * FROM decision_signals WHERE "
                        + " AND ".join(filters)
                        + f" ORDER BY {ordering} LIMIT 1",
                        parameters,
                    ).fetchone()
                except sqlite3.Error:
                    signal = None
            if "code" in history_columns:
                history_date_column = (
                    "created_at"
                    if "created_at" in history_columns
                    else "trade_date"
                    if "trade_date" in history_columns
                    else ""
                )
                ordering = (
                    "datetime(created_at) DESC, id DESC"
                    if {"created_at", "id"}.issubset(history_columns)
                    else "datetime(trade_date) DESC, id DESC"
                    if {"trade_date", "id"}.issubset(history_columns)
                    else "rowid DESC"
                )
                if history_date_column:
                    try:
                        history = connection.execute(
                            f"SELECT * FROM analysis_history "
                            f"WHERE UPPER(code) IN ({placeholders}) "
                            f"AND {history_date_column} IS NOT NULL "
                            f"AND datetime({history_date_column}) >= datetime(?) "
                            f"AND datetime({history_date_column}) <= datetime(?) "
                            f"ORDER BY {ordering} LIMIT 1",
                            [*aliases, history_cutoff_text, current.astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S")],
                        ).fetchone()
                    except sqlite3.Error:
                        history = None

            history_blocked = _history_reference_blocked(
                connection, history, aliases, now=current,
                max_signal_age_days=max_signal_age_days,
            )
            if history_blocked:
                history = None

            def value(row: Optional[sqlite3.Row], field: str) -> Any:
                return row[field] if row is not None and field in row.keys() else None

            signal_stop = _positive_float(value(signal, "stop_loss"))
            signal_target = _positive_float(value(signal, "target_price"))
            history_stop = _positive_float(value(history, "stop_loss"))
            history_target = _positive_float(value(history, "take_profit"))
            result[symbol] = ReferenceLevels(
                name=str(value(signal, "stock_name") or value(history, "name") or ""),
                stop_loss=signal_stop if signal_stop is not None else history_stop,
                target_price=(
                    signal_target if signal_target is not None else history_target
                ),
                stop_source="decision_signals" if signal_stop is not None else (
                    "analysis_history" if history_stop is not None else ""
                ),
                target_source="decision_signals" if signal_target is not None else (
                    "analysis_history" if history_target is not None else ""
                ),
            )
            if diagnostics is not None:
                detail: Dict[str, Any] = {
                    "status": "available" if signal_stop or signal_target or history_stop or history_target else "unavailable",
                    "reason": "", "sources": {}, "max_age_days": max_signal_age_days,
                    "stop_source": result[symbol].stop_source,
                    "target_source": result[symbol].target_source,
                    "affected_capabilities": [],
                }
                for table, code_field, available_columns, selected in (
                    ("decision_signals", "stock_code", signal_columns, signal),
                    ("analysis_history", "code", history_columns, history),
                ):
                    source = {"status": "table_missing"}
                    if code_field in available_columns:
                        try:
                            raw = connection.execute(
                                f"SELECT * FROM {table} WHERE UPPER({code_field}) IN ({placeholders}) "
                                "ORDER BY rowid DESC LIMIT 1", list(aliases)
                            ).fetchone()
                            source = {"status": "record_missing" if raw is None else
                                      "eligible" if selected is not None else "ineligible",
                                      "latest_created_at": value(raw, "created_at") or value(raw, "trade_date"),
                                      "latest_expires_at": value(raw, "expires_at"),
                                      "record_status": value(raw, "status"),
                                      "source_type": value(raw, "source_type"),
                                      "selected_created_at": value(selected, "created_at") or value(selected, "trade_date")}
                            if raw is not None and selected is None:
                                created = value(raw, "created_at") or value(raw, "trade_date")
                                expiry = value(raw, "expires_at")
                                def date_cmp(left: Any, right: str, operator: str) -> bool:
                                    return bool(connection.execute(
                                        f"SELECT datetime(?) {operator} datetime(?)", (left, right)
                                    ).fetchone()[0])
                                if table == "decision_signals" and value(raw, "source_type") not in (None, "analysis"):
                                    source["status"] = "non_analysis_signal"
                                elif table == "decision_signals" and value(raw, "status") not in (None, "active"):
                                    source["status"] = "inactive_signal"
                                elif created and date_cmp(created, current_text if table == "decision_signals" else current.astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S"), ">"):
                                    source["status"] = "future_dated"
                                elif expiry and date_cmp(expiry, current_text, "<="):
                                    source["status"] = "expired_signal"
                                elif not created and not expiry:
                                    source["status"] = "undated"
                                elif not expiry and date_cmp(created, cutoff_text if table == "decision_signals" else history_cutoff_text, "<"):
                                    source["status"] = "too_old"
                                else:
                                    source["status"] = "invalid_date_or_schema"
                        except sqlite3.Error as exc:
                            source = {"status": "query_failed", "error_class": type(exc).__name__}
                    detail["sources"][table] = source
                if history_blocked:
                    detail["sources"]["analysis_history"]["status"] = "linked_signal_ineligible"
                if detail["status"] == "unavailable":
                    statuses = [v["status"] for v in detail["sources"].values()]
                    detail["reason"] = ("no_valid_dated_reference" if any(v in statuses for v in ("expired_signal", "too_old", "undated", "inactive_signal", "future_dated", "non_analysis_signal", "invalid_date_or_schema", "linked_signal_ineligible"))
                                        else "levels_missing" if "eligible" in statuses
                                        else "query_failed" if "query_failed" in statuses
                                        else "record_or_schema_missing")
                if result[symbol].stop_loss is None:
                    detail["affected_capabilities"].append("stop_loss_monitoring")
                if result[symbol].target_price is None:
                    detail["affected_capabilities"].append("target_price_monitoring")
                diagnostics[symbol] = detail

    finally:
        connection.close()
    return result


def default_phase_resolver(market: str, now: datetime) -> str:
    try:
        from src.core.trading_calendar import infer_market_phase

        phase = infer_market_phase(market, current_time=now)
        return str(getattr(phase, "value", phase))
    except Exception as exc:
        print(f"{market} 市场阶段判断失败，按关闭处理: {exc}", file=sys.stderr)
        return "unknown"


def active_symbols_at(
    symbols: Sequence[str],
    now: datetime,
    phase_resolver: Callable[[str, datetime], str] = default_phase_resolver,
) -> List[str]:
    phase_cache = market_phases_at(symbols, now, phase_resolver)
    active: List[str] = []
    for symbol in symbols:
        market = market_for_symbol(symbol)
        if phase_cache[market] in _OPEN_PHASES:
            active.append(canonical_symbol(symbol))
    return active


def market_phases_at(
    symbols: Sequence[str],
    now: datetime,
    phase_resolver: Callable[[str, datetime], str] = default_phase_resolver,
) -> Dict[str, str]:
    """Resolve each represented market exactly once for a loop iteration."""

    phases: Dict[str, str] = {}
    for symbol in symbols:
        market = market_for_symbol(symbol)
        if market not in phases:
            phases[market] = str(phase_resolver(market, now))
    return phases


def _condition_severity(alert: RiskAlert, levels: ReferenceLevels) -> str:
    if alert.condition == "sharp_drop" and alert.change_pct is not None:
        return "critical" if alert.change_pct <= -5.0 else "high"
    if (
        alert.condition == "stop_loss"
        and levels.stop_loss
        and alert.price <= levels.stop_loss * 0.98
    ):
        return "critical"
    return alert.severity


def _price_deteriorated(
    condition: str,
    current_price: float,
    last_price: Any,
    deterioration_pct: float,
) -> bool:
    previous = _positive_float(last_price)
    if previous is None:
        return False
    ratio = deterioration_pct / 100.0
    if condition in {"sharp_drop", "stop_loss"}:
        return current_price <= previous * (1 - ratio)
    if condition in {"sharp_rise", "target_reached"}:
        return current_price >= previous * (1 + ratio)
    return False


def _event_id(
    *,
    now: datetime,
    symbol: str,
    condition: str,
    transition: str,
    severity: str,
    price: Optional[float],
) -> str:
    price_bucket = f"{price:.3f}" if price is not None else "none"
    material = (
        f"{now.date().isoformat()}|{symbol}|{condition}|{transition}|"
        f"{severity}|{price_bucket}|{_iso(now)}"
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:20]


def _queue_event(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    symbol: str,
    name: str,
    condition: str,
    transition: str,
    severity: str,
    price: Optional[float],
    change_pct: Optional[float],
    reference_price: Optional[float],
    message: str,
    volume: Optional[float] = None,
    queue_for_push: bool = True,
    payload: Optional[Mapping[str, Any]] = None,
    decision_result: str = "pending",
) -> Dict[str, Any]:
    event = {
        "event_id": _event_id(
            now=now,
            symbol=symbol,
            condition=condition,
            transition=transition,
            severity=severity,
            price=price,
        ),
        "created_at": _iso(now),
        "symbol": symbol,
        "name": name,
        "condition": condition,
        "transition": transition,
        "severity": severity,
        "price": price,
        "change_pct": change_pct,
        "reference_price": reference_price,
        "volume": volume,
        "message": message,
        "decision_result": decision_result,
        "attempts": 0,
        "next_attempt_at": _iso(now),
    }
    if payload:
        event["payload"] = dict(payload)
    ledger = state.setdefault("event_ledger", [])
    ledger_ids = {str(item.get("event_id")) for item in ledger}
    if event["event_id"] not in ledger_ids:
        ledger.append(event)
    existing_ids = {str(item.get("event_id")) for item in state.setdefault("outbox", [])}
    if queue_for_push and event["event_id"] not in existing_ids:
        state["outbox"].append(event)
    return event


def _cancel_outbox_events(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    predicate: Callable[[Mapping[str, Any]], bool],
    reason: str,
) -> int:
    """Cancel no-longer-valid pending events while retaining a bounded audit."""

    kept: List[Dict[str, Any]] = []
    cancelled: List[Dict[str, Any]] = []
    for event in state.get("outbox", []):
        if predicate(event):
            cancelled.append(
                {
                    **event,
                    "cancelled_at": _iso(now),
                    "cancel_reason": reason,
                }
            )
        else:
            kept.append(event)
    if cancelled:
        state["outbox"] = kept
        audit = state.setdefault("cancelled_events", [])
        audit.extend(cancelled)
        del audit[:-200]
    return len(cancelled)


def _cancel_events_for_cleared_conditions(
    state: MutableMapping[str, Any], *, now: datetime
) -> int:
    def is_cleared(event: Mapping[str, Any]) -> bool:
        symbol = str(event.get("symbol") or "")
        condition = str(event.get("condition") or "")
        if not symbol or symbol == "SYSTEM" or not condition:
            return False
        condition_state = (
            state.get("symbols", {})
            .get(symbol, {})
            .get("conditions", {})
            .get(condition, {})
        )
        return condition_state.get("status") == "cleared"

    return _cancel_outbox_events(
        state,
        now=now,
        predicate=is_cleared,
        reason="condition_cleared_before_delivery",
    )


def update_condition_state(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    quote: RealtimeQuote,
    alerts: Sequence[RiskAlert],
    levels: ReferenceLevels,
    cooldown_seconds: float,
    deterioration_pct: float,
    down_threshold_pct: float = 3.0,
    up_threshold_pct: float = 5.0,
    clear_hysteresis_pct: float = 0.5,
) -> int:
    """Persist raw condition transitions without directly pushing price alarms."""

    symbol_state = state.setdefault("symbols", {}).setdefault(
        quote.symbol, {"conditions": {}}
    )
    symbol_state["last_quote"] = asdict(quote)
    conditions = symbol_state.setdefault("conditions", {})
    current_by_condition = {alert.condition: alert for alert in alerts}
    created = 0

    for condition, alert in current_by_condition.items():
        severity = _condition_severity(alert, levels)
        previous = conditions.get(condition) or {}
        transition = ""
        if previous.get("status") != "active":
            transition = "activated"
        elif _SEVERITY_RANK.get(severity, 0) > _SEVERITY_RANK.get(
            str(previous.get("severity") or "info"), 0
        ):
            transition = "severity_up"
        elif _price_deteriorated(
            condition,
            alert.price,
            previous.get("last_event_price") or previous.get("last_notified_price"),
            deterioration_pct,
        ):
            transition = "deteriorated"

        condition_state = {
            **previous,
            "status": "active",
            "severity": severity,
            "activated_at": previous.get("activated_at") or _iso(now),
            "cleared_at": None,
        }
        conditions[condition] = condition_state
        if transition:
            event = _queue_event(
                state,
                now=now,
                symbol=quote.symbol,
                name=quote.name or levels.name,
                condition=condition,
                transition=transition,
                severity=severity,
                price=alert.price,
                change_pct=alert.change_pct,
                reference_price=alert.reference_price,
                message=alert.message,
                volume=quote.volume,
                queue_for_push=False,
                decision_result="awaiting_decision_gate",
                payload={
                    "quote_time": quote.provider_timestamp,
                    "quote_received_at": quote.fetched_at,
                    "signal_time": _iso(now),
                    "data_quality": "stale" if quote.is_stale else "fresh_l1",
                    "source": quote.source,
                },
            )
            condition_state["last_event_id"] = event["event_id"]
            condition_state["last_event_at"] = _iso(now)
            condition_state["last_event_price"] = alert.price
            created += 1

    # A valid fresh quote may clear a previously active condition.  Missing or
    # stale quotes never clear risk state.
    if quote.price is not None and not quote.is_stale:
        for condition, condition_state in list(conditions.items()):
            if (
                condition not in current_by_condition
                and condition_state.get("status") == "active"
            ):
                may_clear = True
                if condition == "stop_loss" and levels.stop_loss:
                    may_clear = quote.price > levels.stop_loss * (
                        1 + clear_hysteresis_pct / 100
                    )
                elif condition == "target_reached" and levels.target_price:
                    may_clear = quote.price < levels.target_price * (
                        1 - clear_hysteresis_pct / 100
                    )
                elif condition == "sharp_drop":
                    may_clear = (
                        quote.change_pct is not None
                        and quote.change_pct
                        > -(max(0.0, down_threshold_pct - clear_hysteresis_pct))
                    )
                elif condition == "sharp_rise":
                    may_clear = (
                        quote.change_pct is not None
                        and quote.change_pct
                        < max(0.0, up_threshold_pct - clear_hysteresis_pct)
                    )
                if may_clear:
                    condition_state["status"] = "cleared"
                    condition_state["cleared_at"] = _iso(now)
                    condition_state["severity"] = "info"
                    _cancel_outbox_events(
                        state,
                        now=now,
                        predicate=lambda event, symbol=quote.symbol, current=condition: (
                            event.get("symbol") == symbol
                            and event.get("condition") == current
                        ),
                        reason="condition_cleared_before_delivery",
                    )
                    _queue_event(
                        state,
                        now=now,
                        symbol=quote.symbol,
                        name=quote.name or levels.name,
                        condition=condition,
                        transition="cleared",
                        severity="info",
                        price=quote.price,
                        change_pct=quote.change_pct,
                        reference_price=(
                            levels.stop_loss
                            if condition == "stop_loss"
                            else levels.target_price
                            if condition == "target_reached"
                            else None
                        ),
                        volume=quote.volume,
                        message="该底层风险/价格条件已解除。",
                        queue_for_push=False,
                        decision_result="risk_cleared_no_push",
                        payload={
                            "quote_time": quote.provider_timestamp,
                            "quote_received_at": quote.fetched_at,
                            "signal_time": _iso(now),
                            "data_quality": "fresh_l1",
                            "source": quote.source,
                        },
                    )
                    decision_state = (
                        state.setdefault("decision_notifications", {})
                        .setdefault(quote.symbol, {})
                        .setdefault(condition, {})
                    )
                    decision_state["status"] = "cleared"
                    decision_state["cleared_at"] = _iso(now)
                    created += 1
    return created


def is_near_threshold(
    quote: RealtimeQuote,
    levels: ReferenceLevels,
    *,
    down_threshold_pct: float,
    up_threshold_pct: float,
    near_level_pct: float,
    near_change_points: float,
) -> bool:
    if quote.price is None or quote.is_stale:
        return False
    if levels.stop_loss:
        distance = abs(quote.price - levels.stop_loss) / levels.stop_loss * 100
        if distance <= near_level_pct:
            return True
    if levels.target_price:
        distance = abs(quote.price - levels.target_price) / levels.target_price * 100
        if distance <= near_level_pct:
            return True
    if quote.change_pct is not None:
        if abs(quote.change_pct - up_threshold_pct) <= near_change_points:
            return True
        if abs(quote.change_pct + down_threshold_pct) <= near_change_points:
            return True
    return False


def _trusted_conditional_review_candidate(candidate: Mapping[str, Any]) -> bool:
    """Revalidate the scanner's narrow one-pass/one-watch exception."""

    reviews = [candidate.get("qwen_review"), candidate.get("deepseek_review")]
    if not all(isinstance(review, Mapping) for review in reviews):
        return False
    if not all(review.get("verdict_schema_valid") is True for review in reviews):
        return False
    verdicts = [str(review.get("verdict") or "").strip().lower() for review in reviews]
    if sorted(verdicts) != ["pass", "watch"]:
        return False
    watch_review = reviews[verdicts.index("watch")]
    if watch_review.get("hard_risk") is True:
        return False
    if str(watch_review.get("watch_reason_code") or "") != "non_critical_data_gap":
        return False
    expected = opportunity_policy(DEFAULT_OPPORTUNITY_TIER)
    numeric_contract = {
        "initial_position_fraction": expected.initial_position_fraction,
        "add_position_fraction": expected.add_position_fraction,
        "cash_floor_ratio": expected.cash_floor_ratio,
        "max_single_position_ratio": expected.max_single_position_ratio,
    }
    for key, expected_value in numeric_contract.items():
        actual = _finite_float(candidate.get(key))
        if actual is None or not math.isclose(
            actual, expected_value, rel_tol=0.0, abs_tol=1e-9
        ):
            return False
    return bool(
        candidate.get("conditional_review") is True
        and candidate.get("model_disagreement") is True
        and candidate.get("consensus_mode") == CONDITIONAL_CONSENSUS_MODE
        and candidate.get("opportunity_tier") == DEFAULT_OPPORTUNITY_TIER
        and candidate.get("research_evidence_attempted") is True
    )


@dataclass(frozen=True)
class CandidatePlanFileSnapshot:
    plans: List[Dict[str, Any]]
    content_fingerprint: str
    generated_at: Optional[datetime]
    status: str
    scan_artifact: bool
    reason: str = ""


def _normalise_candidate_plan_payload(
    payload: Any, *, now: datetime
) -> tuple[List[Dict[str, Any]], Optional[datetime], str, bool, str]:
    trusted_scan = False
    scan_artifact = isinstance(payload, Mapping)
    generated_at: Optional[datetime] = None
    if scan_artifact:
        generated_at = _parse_iso(payload.get("generated_at"))
        current = now
        if current.tzinfo is None:
            current = current.replace(tzinfo=SHANGHAI_TZ)
        current = current.astimezone(SHANGHAI_TZ)
        generated_fresh = (
            generated_at is not None
            and 0
            <= (current - generated_at).total_seconds()
            <= DEFAULT_CANDIDATE_PLAN_MAX_AGE_DAYS * 86400
        )
        trusted_scan = bool(
            payload.get("simulation_only") is True
            and payload.get("auto_order_enabled") is False
            and payload.get("human_confirmation_required") is True
            and payload.get("safe_to_push") is True
            and payload.get("review_complete") is True
            and generated_fresh
        )
        items = payload.get("candidates")
    else:
        items = payload
    # A root scanner artifact is an all-or-nothing trust boundary.  An expired,
    # incomplete, or blocked scan must not regain entry through a candidate's
    # pre-existing ``scope=simulation`` field.  Bare lists remain supported for
    # explicitly supplied local watchlists.
    if scan_artifact and not trusted_scan:
        return [], generated_at, "untrusted", True, "root_contract_not_satisfied"
    if not isinstance(items, list):
        return [], generated_at, "invalid", scan_artifact, "candidate_list_missing"
    normalised: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        candidate = dict(item)
        reviews = [candidate.get("qwen_review"), candidate.get("deepseek_review")]
        reviewer_reject = any(
            isinstance(review, Mapping)
            and (
                str(review.get("verdict") or "").strip().lower() == "reject"
                or review.get("hard_risk") is True
            )
            for review in reviews
        )
        consensus_trusted = bool(
            candidate.get("model_disagreement") is not True
            or _trusted_conditional_review_candidate(candidate)
        )
        trusted_candidate = bool(
            trusted_scan
            and not hk_announcement_lookup_failed(
                candidate.get("code") or candidate.get("symbol"), candidate.get("research_evidence")
            )
            and candidate.get("eligible_for_intraday_review") is True
            and candidate.get("review_complete") is True
            and candidate.get("action") == "conditional_buy"
            and candidate.get("research_status") in {"ready", "actionable", "approved"}
            and candidate.get("hard_risk_veto") is not True
            and not reviewer_reject
            and consensus_trusted
        )
        if trusted_candidate:
            candidate["_trusted_opportunity_policy"] = True
            candidate["_scan_generated_at"] = _iso(generated_at)
        if not candidate.get("scope") and trusted_candidate:
            # A scanner artifact satisfying the simulation/human-review
            # contract, plus an explicit per-candidate eligibility gate, is
            # converted into a watchlist scope.  A root-level ``safe_to_push``
            # only means that a research report may be sent; it never upgrades
            # a watch/deep-research candidate into an entry review.
            candidate["scope"] = "watchlist"
            candidate["position_state"] = "flat"
            candidate.setdefault(
                "expected_holding_days", DEFAULT_EXPECTED_HOLDING_DAYS
            )
            plan = candidate.get("plan")
            if isinstance(plan, Mapping):
                round_trip = _nonnegative_float(plan.get("round_trip_cost_bps"))
                if round_trip is not None:
                    candidate.setdefault(
                        "market_costs",
                        {
                            "entry_fee_bps": round_trip / 2,
                            "exit_fee_bps": round_trip / 2,
                        },
                    )
            reviews = [
                candidate.get("qwen_review"),
                candidate.get("deepseek_review"),
            ]
            confidences = [
                _finite_float(review.get("confidence"))
                for review in reviews
                if isinstance(review, Mapping)
            ]
            if confidences and all(value is not None for value in confidences):
                candidate.setdefault("confidence", min(confidences))
            availability = candidate.get("data_availability")
            if isinstance(availability, Mapping):
                candidate.setdefault(
                    "data_quality",
                    (
                        "high"
                        if availability.get("basic_quote") == "available"
                        and availability.get("ohlcv") == "available"
                        else "degraded"
                    ),
                )
        if (
            str(candidate.get("scope") or "").lower()
            in {"simulation", "watchlist"}
            and (
                not scan_artifact
                or trusted_candidate
            )
        ):
            normalised.append(candidate)
    return (
        normalised,
        generated_at,
        "trusted" if scan_artifact else "local_watchlist",
        scan_artifact,
        "",
    )


def _check_overnight_membership(plans, generated_at, current):
    """Limit yesterday's HK entry plans to today's verified southbound stocks."""
    day = current.astimezone(SHANGHAI_TZ).date()
    if not generated_at or generated_at.astimezone(SHANGHAI_TZ).date() == day:
        return plans

    def symbol(plan):
        return str(plan.get("code") or plan.get("symbol") or "").upper()

    if not any(symbol(plan).startswith("HK") for plan in plans):
        return plans
    try:
        from src.services.hk_connect_membership import load_membership
        from src.services.research_execution import run_isolated

        eligible = set(run_isolated(lambda: load_membership(day), 10.0, network_timeout_seconds=5))
    except Exception as exc:
        print(f"港股通名单核验不可用：{type(exc).__name__}", flush=True)
        eligible = set()
    kept = [plan for plan in plans if not symbol(plan).startswith("HK") or symbol(plan) in eligible]
    if len(kept) != len(plans):
        print(f"港股通隔夜计划未通过当日成分核验，暂停 {len(plans) - len(kept)} 项", flush=True)
    return kept


def read_candidate_plan_snapshot(
    path: Optional[Path], *, now: Optional[datetime] = None
) -> CandidatePlanFileSnapshot:
    """Read one atomic candidate-plan generation with audit metadata."""

    if path is None or not path.exists():
        return CandidatePlanFileSnapshot([], "", None, "missing", False, "file_missing")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        return CandidatePlanFileSnapshot(
            [], "", None, "invalid", False, f"read_error:{type(exc).__name__}"
        )
    fingerprint = hashlib.sha256(raw).hexdigest()
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return CandidatePlanFileSnapshot(
            [], fingerprint, None, "invalid", False, f"json_error:{type(exc).__name__}"
        )
    current = now or datetime.now(SHANGHAI_TZ)
    plans, generated_at, status, scan_artifact, reason = (
        _normalise_candidate_plan_payload(payload, now=current)
    )
    return CandidatePlanFileSnapshot(
        plans,
        fingerprint,
        generated_at,
        status,
        scan_artifact,
        reason,
    )


def load_candidate_plans(
    path: Optional[Path], *, now: Optional[datetime] = None
) -> List[Dict[str, Any]]:
    """Read the optional, read-only JSON interface from a scanner/planner.

    The monitor never asks the scanner to trade. A producer must explicitly
    label every item ``scope=simulation`` or ``scope=watchlist``; unlabeled
    objects are ignored by the policy gate.
    """

    snapshot = read_candidate_plan_snapshot(path, now=now)
    if snapshot.status == "invalid":
        print(
            f"候选计划 JSON 不可用，跳过自适应复核: {snapshot.reason}",
            file=sys.stderr,
        )
    return list(snapshot.plans)


def _decision_signal_data_quality(raw_value: Any) -> Any:
    """Return the conservative quality value consumed by the adaptive gate."""

    if raw_value in (None, ""):
        return None
    try:
        value = json.loads(raw_value) if isinstance(raw_value, str) else raw_value
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    if isinstance(value, Mapping):
        level = str(value.get("level") or "").strip().lower()
        if level:
            return level
        score = _finite_float(value.get("overall_score", value.get("score")))
        if score is None:
            return None
        return score / 100.0 if score > 1 else score
    return value


def load_fixed_watch_candidate_plans(
    database_path: Path,
    *,
    now: Optional[datetime] = None,
    max_signal_age_days: int = DEFAULT_REFERENCE_SIGNAL_MAX_AGE_DAYS,
) -> List[Dict[str, Any]]:
    """Load only fixed SECONDARY candidates from reliable close-analysis plans.

    The database is queried once per configured fixed candidate, never scanned.
    Returned plans still pass through ``enqueue_adaptive_plan_reviews`` and the
    existing after-cost adaptive policy before any watch-only event is created.
    """

    if not database_path.exists():
        return []
    fixed_symbols = [
        symbol
        for symbol, symbol_contexts in watch_contexts_by_symbol().items()
        if any(
            str(context.get("layer") or "") == "SECONDARY_ACCOUNT_WATCH"
            and str(context.get("status") or "") == "candidate"
            for context in symbol_contexts
        )
    ]
    if not fixed_symbols:
        return []
    try:
        connection = sqlite3.connect(f"file:{database_path}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
    except sqlite3.Error:
        return []
    current = now or datetime.now(SHANGHAI_TZ)
    if current.tzinfo is None:
        current = current.replace(tzinfo=SHANGHAI_TZ)
    current_utc = current.astimezone(timezone.utc)
    cutoff_utc = current_utc - timedelta(days=max(0, max_signal_age_days))
    current_text = current_utc.strftime("%Y-%m-%d %H:%M:%S")
    cutoff_text = cutoff_utc.strftime("%Y-%m-%d %H:%M:%S")
    plans: List[Dict[str, Any]] = []
    try:
        for symbol in fixed_symbols:
            aliases = [symbol.upper()]
            if symbol.isdigit() and len(symbol) == 6:
                exchange = _a_share_exchange(symbol).upper()
                aliases.extend(
                    (
                        f"{exchange}{symbol}",
                        f"{exchange}.{symbol}",
                        f"{symbol}.{exchange}",
                    )
                )
            aliases = list(dict.fromkeys(aliases))
            placeholders = ",".join("?" for _ in aliases)
            try:
                row = connection.execute(
                    f"""
                    SELECT stock_name, confidence, entry_low, entry_high,
                           stop_loss, target_price, data_quality_summary_json
                    FROM decision_signals
                    WHERE UPPER(stock_code) IN ({placeholders})
                      AND source_type = 'analysis'
                      AND source_report_id IS NOT NULL
                      AND status = 'active'
                      AND plan_quality = 'complete'
                      AND action IN ('buy', 'add', 'hold', 'watch')
                      AND created_at IS NOT NULL
                      AND datetime(created_at) <= datetime(?)
                      AND datetime(created_at) >= datetime(?)
                      AND expires_at IS NOT NULL
                      AND datetime(expires_at) > datetime(?)
                    ORDER BY datetime(created_at) DESC, id DESC
                    LIMIT 1
                    """,
                    (*aliases, current_text, cutoff_text, current_text),
                ).fetchone()
            except sqlite3.Error:
                continue
            if row is None:
                continue
            entry_low, entry_high, stop_loss, target_price = (
                _positive_float(row[field])
                for field in ("entry_low", "entry_high", "stop_loss", "target_price")
            )
            confidence = _finite_float(row["confidence"])
            data_quality = _decision_signal_data_quality(
                row["data_quality_summary_json"]
            )
            if (
                any(
                    value is None
                    for value in (entry_low, entry_high, stop_loss, target_price)
                )
                or entry_low > entry_high
                or confidence is None
                or data_quality in (None, "")
            ):
                continue
            plan_price = (entry_low + entry_high) / 2.0
            if not stop_loss < plan_price < target_price:
                continue
            plans.append(
                {
                    "scope": "watchlist",
                    "symbol": symbol,
                    "name": str(row["stock_name"] or ""),
                    "position_state": "flat",
                    "expected_holding_days": DEFAULT_EXPECTED_HOLDING_DAYS,
                    "confidence": confidence,
                    "data_quality": data_quality,
                    "market_costs": dict(SHADOW_DEFAULT_COSTS),
                    "plan": {
                        "entry_low": entry_low,
                        "entry_high": entry_high,
                        "plan_price": plan_price,
                        "stop_loss": stop_loss,
                        "target_price": target_price,
                    },
                    "source": "p3_close_analysis",
                }
            )
    finally:
        connection.close()
    return plans


def _candidate_plan_payload(
    candidate: Mapping[str, Any],
    quote: RealtimeQuote,
    *,
    observed_at: Optional[datetime] = None,
    confidence_multiplier: float = 1.0,
) -> Optional[Dict[str, Any]]:
    scope = str(candidate.get("scope") or "").strip().lower()
    if scope not in {"simulation", "watchlist"}:
        return None
    try:
        symbol = canonical_symbol(str(candidate.get("symbol") or candidate.get("code") or ""))
    except Exception:
        return None
    if symbol != quote.symbol or quote.price is None or quote.is_stale:
        return None
    provider_time = _parse_iso(quote.provider_timestamp)
    if provider_time is None:
        return None
    fetched_time = _parse_iso(quote.fetched_at)
    if fetched_time is None:
        return None
    if symbol.startswith("HK"):
        if not _hk_price_in_window(provider_time, fetched_time, DEFAULT_FRESHNESS_SECONDS):
            return None
        age = (max(observed_at or fetched_time, fetched_time) - provider_time).total_seconds()
    else:
        age = max(0.0, (fetched_time - provider_time).total_seconds())
    if age > DEFAULT_FRESHNESS_SECONDS:
        return None

    plan = candidate.get("plan")
    plan = plan if isinstance(plan, Mapping) else candidate
    entry_low = _positive_float(plan.get("entry_low"))
    entry_high = _positive_float(plan.get("entry_high"))
    plan_price = _positive_float(plan.get("plan_price", plan.get("entry_mid")))
    if plan_price is None and entry_low is not None and entry_high is not None:
        plan_price = (entry_low + entry_high) / 2
    raw_confidence = _finite_float(candidate.get("confidence"))
    multiplier = _finite_float(confidence_multiplier)
    if multiplier is None or not 0 <= multiplier <= 1:
        multiplier = 0.0
    adjusted_confidence = (
        min(1.0, max(0.0, raw_confidence * multiplier))
        if raw_confidence is not None
        else None
    )
    candidate_policy = opportunity_policy(
        candidate.get("opportunity_tier")
        if candidate.get("_trusted_opportunity_policy") is True
        else DEFAULT_OPPORTUNITY_TIER
    )
    payload = {
        "symbol": symbol,
        # Scanner markets use A/HK_CONNECT; the deterministic policy contract
        # uses cn/hk, so canonical symbol identity is the single source of truth.
        "market": market_for_symbol(symbol),
        "plan_price": plan_price,
        "stop_loss": plan.get("stop_loss"),
        "target_price": plan.get("target_price", plan.get("take_profit_1")),
        "confidence": adjusted_confidence,
        "data_quality": candidate.get("data_quality"),
        "market_costs": candidate.get("market_costs"),
        "expected_holding_days": candidate.get("expected_holding_days"),
        "quote_price": quote.price,
        "data_age_seconds": age,
        "position_state": (
            "held"
            if str(candidate.get("holding_state") or "").strip().lower()
            in {"paper_held", "simulation_holding"}
            else str(candidate.get("position_state") or "unknown").strip().lower()
        ),
        "incumbent_annualized_utility": candidate.get(
            "incumbent_annualized_utility", 0.0
        ),
        "opportunity_tier": candidate_policy.tier,
        "cash_floor_ratio": candidate_policy.cash_floor_ratio,
        "max_single_position_ratio": candidate_policy.max_single_position_ratio,
        "initial_position_fraction": candidate_policy.initial_position_fraction,
        "add_position_fraction": candidate_policy.add_position_fraction,
    }
    # Do not call the underlying policy's emergency incomplete-plan path.
    # Every monitor-generated manual-review event must start from a complete
    # plan and explicit market-cost assumptions.
    required = (
        payload["plan_price"],
        _positive_float(payload["stop_loss"]),
        _positive_float(payload["target_price"]),
        _finite_float(payload["confidence"]),
        _positive_float(payload["expected_holding_days"]),
        payload["data_quality"],
    )
    costs = payload["market_costs"]
    if (
        any(value is None or value == "" for value in required)
        or not isinstance(costs, Mapping)
        or _nonnegative_float(costs.get("entry_fee_bps")) is None
        or _nonnegative_float(costs.get("exit_fee_bps")) is None
    ):
        return None
    payload["_scope"] = scope
    payload["_holding_state"] = str(candidate.get("holding_state") or "").strip().lower()
    payload["_name"] = str(candidate.get("name") or quote.name or "")
    payload["_entry_low"] = entry_low
    payload["_entry_high"] = entry_high
    payload["_raw_confidence"] = raw_confidence
    payload["_confidence_multiplier"] = multiplier
    payload["_scan_generated_at"] = str(
        candidate.get("_scan_generated_at") or ""
    )
    if entry_low is None or entry_high is None or entry_low > entry_high:
        return None
    return payload


def _clear_adaptive_entry_review(
    state: MutableMapping[str, Any],
    *,
    symbol: str,
    now: datetime,
    reason: str,
) -> None:
    symbol_state = state.get("symbols", {}).get(symbol)
    if isinstance(symbol_state, MutableMapping):
        reviews = symbol_state.get("adaptive_reviews")
        if isinstance(reviews, MutableMapping):
            entry_state = reviews.get("adaptive_entry_review")
            if (
                isinstance(entry_state, MutableMapping)
                and entry_state.get("status") == "active"
            ):
                entry_state["status"] = "cleared"
                entry_state["cleared_at"] = _iso(now)
    _cancel_outbox_events(
        state,
        now=now,
        predicate=lambda event: (
            event.get("symbol") == symbol
            and event.get("condition") == "adaptive_entry_review"
        ),
        reason=reason,
    )


def _clear_watch_entry_notification(
    state: MutableMapping[str, Any],
    *,
    symbol: str,
    now: datetime,
    reason: str,
    only_if_unnotified: bool = False,
) -> None:
    """Re-arm a watch Push only after a true zone exit or plan removal."""

    watch_notifications = state.get("watch_decision_notifications")
    if isinstance(watch_notifications, MutableMapping):
        for layer_state in watch_notifications.values():
            if not isinstance(layer_state, MutableMapping):
                continue
            symbol_state = layer_state.get(symbol)
            if not isinstance(symbol_state, MutableMapping):
                continue
            watch_entry = symbol_state.get("adaptive_entry_review")
            if (
                isinstance(watch_entry, MutableMapping)
                and watch_entry.get("status") == "active"
                and (
                    not only_if_unnotified
                    or not watch_entry.get("notified_at")
                )
            ):
                watch_entry["status"] = "cleared"
                watch_entry["cleared_at"] = _iso(now)
    _cancel_outbox_events(
        state,
        now=now,
        predicate=lambda event: (
            event.get("symbol") == symbol
            and str(event.get("condition") or "").endswith(
                ":adaptive_entry_review"
            )
        ),
        reason=reason,
    )


def enqueue_adaptive_plan_reviews(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    quotes: Sequence[RealtimeQuote],
    candidates: Sequence[Mapping[str, Any]],
    confidence_multipliers: Optional[Mapping[str, float]] = None,
) -> int:
    """Queue deduplicated simulation/manual-review events from complete plans."""

    by_symbol = {quote.symbol: quote for quote in quotes}
    created = 0
    for candidate in candidates:
        raw_symbol = str(candidate.get("symbol") or candidate.get("code") or "")
        try:
            symbol = canonical_symbol(raw_symbol)
        except Exception:
            continue
        quote = by_symbol.get(symbol)
        if quote is None:
            _clear_adaptive_entry_review(
                state,
                symbol=symbol,
                now=now,
                reason="candidate_quote_unavailable_before_delivery",
            )
            continue
        payload = _candidate_plan_payload(
            candidate,
            quote,
            observed_at=now,
            confidence_multiplier=(
                confidence_multipliers.get(symbol, 1.0)
                if confidence_multipliers is not None
                else 1.0
            ),
        )
        if payload is None:
            _clear_adaptive_entry_review(
                state,
                symbol=symbol,
                now=now,
                reason="candidate_plan_or_quote_invalid_before_delivery",
            )
            continue
        fingerprint_payload = {
            key: payload.get(key)
            for key in (
                "symbol",
                "market",
                "plan_price",
                "stop_loss",
                "target_price",
                "confidence",
                "expected_holding_days",
                "data_quality",
                "market_costs",
                "_raw_confidence",
                "_confidence_multiplier",
                "_entry_low",
                "_entry_high",
                "_scope",
                "_holding_state",
                "_scan_generated_at",
                "opportunity_tier",
                "cash_floor_ratio",
                "max_single_position_ratio",
                "initial_position_fraction",
                "add_position_fraction",
            )
        }
        fingerprint = hashlib.sha256(
            json.dumps(
                fingerprint_payload, ensure_ascii=False, sort_keys=True
            ).encode("utf-8")
        ).hexdigest()[:20]
        symbol_state = state.setdefault("symbols", {}).setdefault(
            symbol, {"conditions": {}}
        )
        reviews = symbol_state.setdefault("adaptive_reviews", {})
        entry_state = reviews.get("adaptive_entry_review") or {}
        position_state = str(payload.get("position_state") or "unknown")
        if position_state != "flat":
            _clear_adaptive_entry_review(
                state,
                symbol=symbol,
                now=now,
                reason="candidate_no_longer_flat_before_delivery",
            )
        if (
            entry_state.get("status") == "active"
            and entry_state.get("fingerprint") != fingerprint
        ):
            entry_state["status"] = "cleared"
            entry_state["cleared_at"] = _iso(now)
            reviews["adaptive_entry_review"] = entry_state
            _cancel_outbox_events(
                state,
                now=now,
                predicate=lambda event, current_symbol=symbol: (
                    event.get("symbol") == current_symbol
                    and event.get("condition") == "adaptive_entry_review"
                ),
                reason="candidate_plan_changed_before_delivery",
            )
        in_entry_zone = bool(
            position_state == "flat"
            and payload["_entry_low"] <= quote.price <= payload["_entry_high"]
            and quote.price > float(payload["stop_loss"])
            and quote.price < float(payload["target_price"])
        )
        if position_state == "flat" and not in_entry_zone:
            if entry_state.get("status") == "active":
                _clear_adaptive_entry_review(
                    state,
                    symbol=symbol,
                    now=now,
                    reason="candidate_left_entry_zone_before_delivery",
                )
                _clear_watch_entry_notification(
                    state,
                    symbol=symbol,
                    now=now,
                    reason="candidate_left_entry_zone_before_delivery",
                )
            continue
        if (
            position_state == "flat"
            and entry_state.get("status") == "active"
            and entry_state.get("fingerprint") == fingerprint
        ):
            previous_event = next((
                event for event in reversed(state.get("event_ledger", []))
                if event.get("event_id") == entry_state.get("event_id")
            ), {})
            old_quality = (previous_event.get("payload") or {}).get("data_quality")
            if (previous_event.get("decision_result") == "no_operation_unreliable_data"
                    and isinstance(old_quality, (int, float)) and not isinstance(old_quality, bool)
                    and not previous_event.get("decision_event_id")):
                # A numeric research score was formerly mistaken for quote
                # quality. Re-evaluate only after the current plan and fresh
                # quote passed the original gates above; keep the same plan ID.
                entry_state.update(status="cleared", cleared_at=_iso(now))
            else:
                continue

        policy_state = symbol_state.setdefault(
            "adaptive_policy",
            {"incumbent_annualized_utility": 0.0},
        )
        same_plan_rearmed = bool(
            entry_state.get("status") == "cleared"
            and entry_state.get("fingerprint") == fingerprint
        )
        payload["incumbent_annualized_utility"] = (
            0.0
            if same_plan_rearmed
            else _finite_float(policy_state.get("incumbent_annualized_utility"))
            or 0.0
        )
        try:
            decision = evaluate_adaptive_signal(adaptive_input_from_mapping(payload))
        except Exception as exc:
            print(
                f"{symbol} 自适应候选策略评估失败，已跳过且不影响行情监控: {exc}",
                file=sys.stderr,
            )
            continue
        if not decision.eligible_for_manual_review:
            continue
        if decision.candidate_action == CONSIDER_ENTRY:
            if not in_entry_zone:
                continue
            condition = "adaptive_entry_review"
            wording = (
                f"模拟/自选股候选已进入计划观察区 "
                f"{payload['_entry_low']:.3f}–{payload['_entry_high']:.3f}，"
                "并通过税费滑点后的风险收益门槛，仅供人工复核；"
                "这不是买入指令，系统不会下单。"
            )
            if payload["_confidence_multiplier"] < 1:
                wording += (
                    f" 当前缺少可验证的可靠 Level-2，置信度已按 "
                    f"{payload['_confidence_multiplier']:.0%} 折减并使用"
                    "基础行情、技术与研究数据降级评估。"
                )
        elif decision.candidate_action == RISK_EXIT_REVIEW:
            if payload["_holding_state"] not in {"paper_held", "simulation_holding"}:
                # A missing/real-world holding state must never be translated
                # into a sell-like message.
                continue
            condition = "adaptive_risk_review"
            wording = (
                "模拟持仓触及计划风险位，仅供人工复核；这不是卖出指令，"
                "系统不知道真实持仓且不会下单。"
            )
        else:
            continue
        previous_review = reviews.get(condition) or {}
        if (
            previous_review.get("status") == "active"
            and previous_review.get("fingerprint") == fingerprint
        ):
            continue
        event = _queue_event(
            state,
            now=now,
            symbol=symbol,
            name=str(payload["_name"]),
            condition=condition,
            transition="manual_review",
            severity="warning" if condition == "adaptive_entry_review" else "high",
            price=quote.price,
            change_pct=quote.change_pct,
            reference_price=_positive_float(payload["plan_price"]),
            volume=quote.volume,
            message=wording,
            queue_for_push=False,
            decision_result="awaiting_decision_gate",
            payload={
                "signal_time": _iso(now),
                "quote_time": quote.provider_timestamp,
                "quote_received_at": quote.fetched_at,
                # _candidate_plan_payload already required a fresh timestamped
                # L1 quote and evaluated the research score independently.
                "data_quality": "fresh_l1",
                "research_data_quality": payload.get("data_quality"),
                "source": quote.source,
                "market": payload.get("market"),
                "entry_low": payload.get("_entry_low"),
                "entry_high": payload.get("_entry_high"),
                "stop_loss": payload.get("stop_loss"),
                "target_price": payload.get("target_price"),
                "confidence": payload.get("confidence"),
                "raw_confidence": payload.get("_raw_confidence"),
                "confidence_multiplier": payload.get("_confidence_multiplier"),
                "market_costs": payload.get("market_costs"),
                "plan_fingerprint": fingerprint,
                "scope": payload.get("_scope"),
                "scan_generated_at": payload.get("_scan_generated_at"),
                "opportunity_tier": payload.get("opportunity_tier"),
                "cash_floor_ratio": payload.get("cash_floor_ratio"),
                "max_single_position_ratio": payload.get(
                    "max_single_position_ratio"
                ),
                "initial_position_fraction": payload.get(
                    "initial_position_fraction"
                ),
                "add_position_fraction": payload.get(
                    "add_position_fraction"
                ),
            },
        )
        reviews[condition] = {
            "fingerprint": fingerprint,
            "event_id": event["event_id"],
            "reviewed_at": _iso(now),
            "activated_at": _iso(now),
            "cleared_at": None,
            "status": "active",
            "scope": payload["_scope"],
            "simulation_only": True,
        }
        utility = _finite_float(
            getattr(decision, "annualized_after_cost_utility", None)
        )
        if utility is not None and condition == "adaptive_entry_review":
            policy_state.update(
                {
                    "fingerprint": fingerprint,
                    "incumbent_annualized_utility": utility,
                    "updated_at": _iso(now),
                    "simulation_only": True,
                }
            )
        created += 1
    return created


def clear_removed_adaptive_plan_reviews(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    candidates: Sequence[Mapping[str, Any]],
) -> int:
    """Invalidate queued entry reviews no longer present in the trusted plan set."""

    current_symbols = set()
    for candidate in candidates:
        try:
            current_symbols.add(
                canonical_symbol(
                    str(candidate.get("symbol") or candidate.get("code") or "")
                )
            )
        except Exception:
            continue

    cleared = 0
    for symbol, symbol_state in list(state.get("symbols", {}).items()):
        if symbol in current_symbols or not isinstance(symbol_state, MutableMapping):
            continue
        reviews = symbol_state.get("adaptive_reviews")
        if not isinstance(reviews, MutableMapping):
            continue
        symbol_cleared = False
        for condition, review_state in list(reviews.items()):
            if (
                not str(condition).startswith("adaptive_")
                or not isinstance(review_state, MutableMapping)
                or review_state.get("status") != "active"
            ):
                continue
            review_state["status"] = "cleared"
            review_state["cleared_at"] = _iso(now)
            symbol_cleared = True
            cleared += 1
        if symbol_cleared:
            _cancel_outbox_events(
                state,
                now=now,
                predicate=lambda event, current_symbol=symbol: (
                    event.get("symbol") == current_symbol
                    and str(event.get("condition") or "").startswith("adaptive_")
                ),
                reason="candidate_removed_or_scan_became_untrusted",
            )
        if "adaptive_entry_review" in reviews:
            _clear_adaptive_entry_review(
                state,
                symbol=symbol,
                now=now,
                reason="candidate_removed_or_scan_became_untrusted",
            )
            # A temporarily missing producer/DB is not evidence that price
            # left the entry zone.  Preserve a delivered fingerprint, but
            # re-arm a watch event that never reached the user.
            _clear_watch_entry_notification(
                state,
                symbol=symbol,
                now=now,
                reason="candidate_removed_or_scan_became_untrusted",
                only_if_unnotified=True,
            )
    return cleared


_TRADE_ACTION_LABELS = {
    "buy_0_25": "建议买入0.25成",
    "buy_0_5": "建议买入0.5成",
    "buy_1_0": "建议买入1成",
    "add_0_25": "建议加仓0.25成",
    "add_0_5": "建议加仓0.5成",
    "add_1_0": "建议加仓1成",
    "reduce_1_4": "建议减仓1/4",
    "reduce_1_3": "建议减仓1/3",
    "reduce_1_2": "建议减仓1/2",
    "clear": "建议清仓",
}

_DECISION_ACTION_LABELS = {
    **_TRADE_ACTION_LABELS,
    "hold_cash_guardrail": "建议不减仓，继续持有",
}

_SELL_ACTION_FRACTIONS = {
    "reduce_1_4": 0.25,
    "reduce_1_3": 1.0 / 3.0,
    "reduce_1_2": 0.5,
    "clear": 1.0,
}


def _decision_deadline(now: datetime, symbol: str, stored: Any = None) -> datetime:
    local = now.astimezone(SHANGHAI_TZ)
    if symbol.startswith("HK"):
        from src.core.trading_calendar import market_session_close
        # An unknown session cannot authorize a new alert or extend an old one.
        close = market_session_close("hk", local) or local.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        close = datetime.combine(local.date(), datetime_time(15, 0), tzinfo=SHANGHAI_TZ)
    return min(close, _parse_iso(stored) or close)


def _decision_valid_until(now: datetime, symbol: str) -> str:
    return _iso(_decision_deadline(now, symbol))


def _expired_hk_decision(event: Mapping[str, Any], now: datetime) -> bool:
    symbol = str(event.get("symbol") or "")
    payload = event.get("payload") or {}
    if not symbol.startswith("HK") or payload.get("kind") != "trade_decision":
        return False
    stamp = _parse_iso(payload.get("quote_time"))
    deadline = _parse_iso(payload.get("valid_until"))
    return (not stamp or not deadline or now >= _decision_deadline(now, symbol, deadline)
            or default_phase_resolver("hk", now) not in _OPEN_PHASES
            or not _hk_price_in_window(stamp, now, DEFAULT_FRESHNESS_SECONDS))


def _shadow_strategy_quantity(
    shadow_state: Optional[Mapping[str, Any]], symbol: str
) -> float:
    if not shadow_state:
        return 0.0
    try:
        return shadow_strategy_quantity(shadow_state, symbol)
    except (KeyError, TypeError, ValueError):
        return 0.0


def _shadow_strategy_cash(
    shadow_state: Optional[Mapping[str, Any]], symbol: str
) -> float:
    if not shadow_state:
        return 0.0
    currency = "HKD" if symbol.startswith("HK") else "CNY"
    try:
        return shadow_strategy_cash(shadow_state, currency)
    except (KeyError, TypeError, ValueError):
        return 0.0


def _shadow_strategy_cash_ratio(
    shadow_state: Optional[Mapping[str, Any]], symbol: str
) -> Optional[float]:
    if not shadow_state:
        return None
    cash = _shadow_strategy_cash(shadow_state, symbol)
    try:
        nav = float(shadow_strategy_nav(shadow_state))
    except (KeyError, ShadowExperimentError, TypeError, ValueError):
        return None
    if not math.isfinite(cash) or not math.isfinite(nav) or nav <= 0:
        return None
    return min(max(cash / nav, 0.0), 1.0)


def _shadow_pending_buy_reservation(
    shadow_state: Optional[Mapping[str, Any]],
) -> float:
    """Return CNY cash reserved by not-yet-executed simulated buy signals."""

    if not shadow_state:
        return 0.0
    pending_ids = {
        str(item)
        for item in (shadow_state.get("pending_signal_ids") or [])
        if str(item)
    }
    if not pending_ids:
        return 0.0
    reserved = 0.0
    for signal in shadow_state.get("signal_ledger") or []:
        if not isinstance(signal, Mapping):
            continue
        if str(signal.get("signal_id") or "") not in pending_ids:
            continue
        if not str(signal.get("action") or "").startswith(("buy_", "add_")):
            continue
        notional = _nonnegative_float(signal.get("requested_notional"))
        if notional is None:
            continue
        costs = signal.get("market_costs") or {}
        fee_bps = _nonnegative_float(costs.get("entry_fee_bps")) or 0.0
        slippage_bps = _nonnegative_float(costs.get("entry_slippage_bps")) or 0.0
        reserved += notional * (1.0 + (fee_bps + slippage_bps) / 10_000.0)
    return reserved


def _shadow_pending_symbol_notional(
    shadow_state: Optional[Mapping[str, Any]], symbol: str
) -> float:
    """Return pending simulated buy/add notional for one symbol in CNY."""

    if not shadow_state:
        return 0.0
    pending_ids = {
        str(item)
        for item in (shadow_state.get("pending_signal_ids") or [])
        if str(item)
    }
    reserved = 0.0
    for signal in shadow_state.get("signal_ledger") or []:
        if not isinstance(signal, Mapping):
            continue
        if str(signal.get("signal_id") or "") not in pending_ids:
            continue
        if str(signal.get("symbol") or "") != symbol:
            continue
        if not str(signal.get("action") or "").startswith(("buy_", "add_")):
            continue
        reserved += _nonnegative_float(signal.get("requested_notional")) or 0.0
    return reserved


def _shadow_plan_already_sized(
    shadow_state: Optional[Mapping[str, Any]],
    *,
    symbol: str,
    plan_fingerprint: Any,
) -> bool:
    fingerprint = str(plan_fingerprint or "").strip()
    if not shadow_state or not fingerprint:
        return False
    return any(
        isinstance(signal, Mapping)
        and str(signal.get("symbol") or "") == symbol
        and str(signal.get("plan_fingerprint") or "") == fingerprint
        and str(signal.get("action") or "").startswith(("buy_", "add_"))
        for signal in (shadow_state.get("signal_ledger") or [])
    )


def _shadow_position_basis_price(
    shadow_state: Optional[Mapping[str, Any]], symbol: str
) -> Optional[float]:
    if not shadow_state:
        return None
    positions = (
        (shadow_state.get("strategy_shadow_portfolio") or {}).get("positions")
        or {}
    )
    position = positions.get(symbol) if isinstance(positions, Mapping) else None
    if not isinstance(position, Mapping):
        return None
    return _positive_float(position.get("experiment_basis_price"))


def _candidate_sizing_decision(
    shadow_state: Optional[Mapping[str, Any]],
    *,
    symbol: str,
    quote_price: float,
    opportunity_tier: Any,
    market_costs: Optional[Mapping[str, Any]],
) -> CandidateSizingDecision:
    """Choose one staged tranche under tiered cash and concentration limits."""

    policy = opportunity_policy(opportunity_tier)
    if not shadow_state:
        return CandidateSizingDecision(
            None, "shadow_unavailable", policy, 0.0, 0.0, 0.0, 0.0
        )
    cash = _shadow_strategy_cash(shadow_state, symbol)
    try:
        nav = float(shadow_strategy_nav(shadow_state))
    except (KeyError, ShadowExperimentError, TypeError, ValueError):
        return CandidateSizingDecision(
            None, "nav_unavailable", policy, 0.0, 0.0, 0.0, 0.0
        )
    if cash <= 0 or not math.isfinite(nav) or nav <= 0:
        return CandidateSizingDecision(
            None, "insufficient_cash", policy, 0.0, 0.0, 0.0, 0.0
        )

    quantity = _shadow_strategy_quantity(shadow_state, symbol)
    fx_to_cny = SHADOW_HKD_CNY_BASELINE_FX if symbol.startswith("HK") else 1.0
    current_position_ratio = max(quantity * quote_price * fx_to_cny / nav, 0.0)
    pending_symbol_ratio = _shadow_pending_symbol_notional(
        shadow_state, symbol
    ) / nav
    reserved_position_ratio = current_position_ratio + pending_symbol_ratio
    minimum_projected_position_ratio = (
        reserved_position_ratio + POSITION_STEP_FRACTION
    )

    if quantity > 0:
        basis_price = _shadow_position_basis_price(shadow_state, symbol)
        if basis_price is None or quote_price + 1e-9 < basis_price:
            return CandidateSizingDecision(
                None,
                "add_requires_right_side_confirmation",
                policy,
                current_position_ratio,
                minimum_projected_position_ratio,
                cash / nav,
                0.0,
            )
    if minimum_projected_position_ratio > policy.max_single_position_ratio + 1e-9:
        return CandidateSizingDecision(
            None,
            "single_position_limit",
            policy,
            current_position_ratio,
            minimum_projected_position_ratio,
            cash / nav,
            0.0,
        )

    unreserved_cash = max(cash - _shadow_pending_buy_reservation(shadow_state), 0.0)
    minimum_cash_reserve = nav * policy.cash_floor_ratio
    costs = market_costs or {}
    fee_bps = _nonnegative_float(costs.get("entry_fee_bps")) or 0.0
    slippage_bps = _nonnegative_float(costs.get("entry_slippage_bps")) or 0.0
    cost_multiplier = 1.0 + (fee_bps + slippage_bps) / 10_000.0
    preferred_fraction = (
        policy.add_position_fraction
        if quantity > 0
        else policy.initial_position_fraction
    )
    choices = tuple(
        fraction
        for fraction in SUPPORTED_TRANCHE_FRACTIONS
        if fraction <= preferred_fraction + 1e-9
    )
    suffix_by_fraction = {0.10: "1_0", 0.05: "0_5", 0.025: "0_25"}
    for fraction in choices:
        projected_position_ratio = reserved_position_ratio + fraction
        if projected_position_ratio > policy.max_single_position_ratio + 1e-9:
            continue
        required_cash = nav * fraction * cost_multiplier
        projected_cash_ratio = (unreserved_cash - required_cash) / nav
        if unreserved_cash + 1e-9 < required_cash:
            continue
        if unreserved_cash - required_cash + 1e-9 < minimum_cash_reserve:
            continue
        prefix = "add" if quantity > 0 else "buy"
        return CandidateSizingDecision(
            f"{prefix}_{suffix_by_fraction[fraction]}",
            "approved",
            policy,
            current_position_ratio,
            projected_position_ratio,
            projected_cash_ratio,
            fraction,
        )

    minimum_required_cash = nav * POSITION_STEP_FRACTION * cost_multiplier
    minimum_projected_cash_ratio = (
        unreserved_cash - minimum_required_cash
    ) / nav
    reason = (
        "insufficient_cash"
        if unreserved_cash + 1e-9 < minimum_required_cash
        else "cash_floor"
    )
    return CandidateSizingDecision(
        None,
        reason,
        policy,
        current_position_ratio,
        minimum_projected_position_ratio,
        minimum_projected_cash_ratio,
        0.0,
    )


def _mark_raw_decision(
    event: MutableMapping[str, Any],
    *,
    result: str,
    decision_event_id: Optional[str] = None,
) -> None:
    event["decision_result"] = result
    if decision_event_id:
        event["decision_event_id"] = decision_event_id


def _raw_decision_priority(
    event: Mapping[str, Any], levels: Mapping[str, ReferenceLevels]
) -> int:
    condition = str(event.get("condition") or "")
    price = _positive_float(event.get("price"))
    symbol = str(event.get("symbol") or "")
    if condition == "stop_loss":
        stop = _positive_float(levels.get(symbol, ReferenceLevels()).stop_loss)
        if event.get("severity") == "critical" or (
            price is not None and stop is not None and price <= stop * 0.98
        ):
            return 100
        return 70
    if condition == "adaptive_risk_review":
        return 80
    if condition == "target_reached":
        target = _positive_float(levels.get(symbol, ReferenceLevels()).target_price)
        return 65 if price is not None and target is not None and price >= target * 1.05 else 50
    if condition == "adaptive_entry_review":
        return 30
    return 0


def enqueue_cash_available_candidate_rechecks(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    quotes: Sequence[RealtimeQuote],
    candidates: Sequence[Mapping[str, Any]],
    shadow_state: Optional[Mapping[str, Any]],
) -> int:
    """Re-arm a still-valid observed candidate when same-market cash appears."""

    if shadow_state is None:
        return 0
    candidate_symbols = set()
    for candidate in candidates:
        try:
            candidate_symbols.add(
                canonical_symbol(str(candidate.get("symbol") or candidate.get("code") or ""))
            )
        except Exception:
            continue
    quote_by_symbol = {quote.symbol: quote for quote in quotes}
    created = 0
    for symbol, conditions in (state.get("decision_notifications") or {}).items():
        if symbol not in candidate_symbols or not isinstance(conditions, Mapping):
            continue
        decision_state = conditions.get("adaptive_entry_review") or {}
        if decision_state.get("last_action") != "observe":
            continue
        review = (
            state.get("symbols", {})
            .get(symbol, {})
            .get("adaptive_reviews", {})
            .get("adaptive_entry_review", {})
        )
        source_payload = decision_state.get("source_payload") or {}
        if (
            review.get("status") != "active"
            or review.get("fingerprint") != source_payload.get("plan_fingerprint")
        ):
            continue
        quote = quote_by_symbol.get(symbol)
        low = _positive_float(source_payload.get("entry_low"))
        high = _positive_float(source_payload.get("entry_high"))
        stop = _positive_float(source_payload.get("stop_loss"))
        target = _positive_float(source_payload.get("target_price"))
        if (
            quote is None
            or quote.is_stale
            or quote.price is None
            or not all((low, high, stop, target))
            or not (low <= quote.price <= high)
            or not (stop < quote.price < target)
        ):
            continue
        sizing = _candidate_sizing_decision(
            shadow_state,
            symbol=symbol,
            quote_price=quote.price,
            opportunity_tier=source_payload.get("opportunity_tier"),
            market_costs=(source_payload.get("market_costs") or {}),
        )
        if sizing.action is None:
            continue
        payload = {
            **dict(source_payload),
            "signal_time": _iso(now),
            "quote_time": quote.provider_timestamp,
            "quote_received_at": quote.fetched_at,
            "source": quote.source,
        }
        _queue_event(
            state,
            now=now,
            symbol=symbol,
            name=quote.name,
            condition="adaptive_entry_review",
            transition="cash_available_recheck",
            severity="warning",
            price=quote.price,
            change_pct=quote.change_pct,
            reference_price=low,
            volume=quote.volume,
            message="影子账户已有同币种可用现金，重新核对仍有效的可信候选计划。",
            queue_for_push=False,
            payload=payload,
            decision_result="awaiting_decision_gate",
        )
        created += 1
    return created


def process_actionable_decisions(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    raw_events: Sequence[MutableMapping[str, Any]],
    levels: Mapping[str, ReferenceLevels],
    shadow_state: Optional[MutableMapping[str, Any]] = None,
    signal_recorder: Optional[
        Callable[[MutableMapping[str, Any], Mapping[str, Any]], Mapping[str, Any]]
    ] = None,
) -> int:
    """Turn raw events into deterministic simulation decisions.

    Plain percentage moves remain in ``event_ledger`` but never pass this gate.
    A decision is pushed only when a trusted plan/reference level changes the
    simulated action or materially upgrades its risk tier.  No LLM, broker,
    Level-2, news, flow or fabricated evidence is used here.
    """

    created = 0
    actionable = {
        "stop_loss",
        "target_reached",
        "adaptive_entry_review",
        "adaptive_risk_review",
    }
    by_symbol: Dict[str, List[MutableMapping[str, Any]]] = {}
    for event in raw_events:
        if str(event.get("condition") or "") in actionable:
            by_symbol.setdefault(str(event.get("symbol") or ""), []).append(event)
    winner_ids = {
        str(
            max(
                events,
                key=lambda item: (
                    _raw_decision_priority(item, levels),
                    str(item.get("event_id") or ""),
                ),
            ).get("event_id")
            or ""
        )
        for events in by_symbol.values()
    }
    for raw_event in raw_events:
        condition = str(raw_event.get("condition") or "")
        transition = str(raw_event.get("transition") or "")
        if condition in {
            "data_quality",
            "reference_data_quality",
            "schedule_late",
        } or transition == "cleared":
            continue
        if condition in {"sharp_rise", "sharp_drop"}:
            _mark_raw_decision(raw_event, result="no_operation_price_move_only")
            continue
        if condition in actionable and str(raw_event.get("event_id") or "") not in winner_ids:
            _mark_raw_decision(raw_event, result="merged_into_stronger_same_cycle_decision")
            continue

        symbol = str(raw_event.get("symbol") or "")
        price = _positive_float(raw_event.get("price"))
        raw_payload = raw_event.get("payload") or {}
        quote_time = str(raw_payload.get("quote_time") or "")
        data_quality = str(raw_payload.get("data_quality") or "unknown")
        quantity = _shadow_strategy_quantity(shadow_state, symbol)
        key_level: Optional[float] = None
        next_trigger = "等待新的可靠计划或关键价位；无条件变化时不操作。"
        action = "no_operation"
        conclusion = "不操作 / 继续持有"
        position_change = "0"
        basis = "当前证据不足以改变模拟仓位。"
        invalidation = "出现更新且可靠的关键位或研究计划后重新评估。"
        severity = str(raw_event.get("severity") or "info")
        cash_ratio: Optional[float] = None
        sizing: Optional[CandidateSizingDecision] = None

        if price is None or data_quality not in {"fresh_l1", "high", "medium"}:
            _mark_raw_decision(raw_event, result="no_operation_unreliable_data")
            continue

        reference = levels.get(symbol, ReferenceLevels())
        if condition == "stop_loss":
            key_level = _positive_float(reference.stop_loss) or _positive_float(
                raw_event.get("reference_price")
            )
            if quantity <= 0 or key_level is None:
                _mark_raw_decision(raw_event, result="no_operation_no_shadow_holding_or_level")
                continue
            if price <= key_level * 0.98 or severity == "critical":
                action = "clear"
                conclusion = "建议止损清仓"
                position_change = "-100%"
            else:
                action = "reduce_1_3"
                conclusion = "建议止损减仓1/3"
                position_change = "-1/3"
            basis = "价格有效跌破系统已有可靠止损参考位，既有风险确认条件已满足。"
            invalidation = (
                f"价格重新站回 {key_level * 1.005:.3f} 后撤销本止损建议。"
            )
            next_trigger = (
                f"若继续跌至 {key_level * 0.98:.3f} 或风险升级则建议清仓；"
                f"{invalidation}"
            )
        elif condition == "target_reached":
            key_level = _positive_float(reference.target_price) or _positive_float(
                raw_event.get("reference_price")
            )
            if quantity <= 0 or key_level is None:
                _mark_raw_decision(raw_event, result="no_operation_no_shadow_holding_or_level")
                continue
            cash_ratio = _shadow_strategy_cash_ratio(shadow_state, symbol)
            if (
                cash_ratio is not None
                and cash_ratio >= DEFAULT_TARGET_CASH_MAX_RATIO
            ):
                action = "hold_cash_guardrail"
                conclusion = "建议不减仓，继续持有"
                position_change = "0"
                basis = (
                    f"价格已到目标参考位，但模拟组合现金占比约 {cash_ratio:.1%}，"
                    "已达到15%–25%目标现金带上沿；继续常规止盈会使组合进一步退出市场。"
                )
                invalidation = (
                    "现金占比重新低于25%、出现更优的完整换仓计划，或硬止损/风险门触发后重新评估。"
                )
                next_trigger = "硬止损不受本护栏影响；若现金回落到目标带内，再按目标位复核止盈。"
            elif price >= key_level * 1.05:
                action = "reduce_1_2"
                conclusion = "建议止盈减仓1/2"
                position_change = "-1/2"
            else:
                action = "reduce_1_4"
                conclusion = "建议止盈减仓1/4"
                position_change = "-1/4"
            if action != "hold_cash_guardrail":
                basis = "价格有效到达系统已有可靠目标参考位，按既定计划锁定部分收益。"
                invalidation = (
                    f"价格回落至 {key_level * 0.995:.3f} 下方后撤销本止盈建议。"
                )
                next_trigger = (
                    f"若继续有效突破 {key_level * 1.05:.3f} 则升级为建议减仓1/2；"
                    f"{invalidation}"
                )
        elif condition == "adaptive_entry_review":
            key_level = _positive_float(raw_payload.get("entry_low"))
            entry_high = _positive_float(raw_payload.get("entry_high"))
            stop_loss = _positive_float(raw_payload.get("stop_loss"))
            target = _positive_float(raw_payload.get("target_price"))
            if not all((key_level, entry_high, stop_loss, target)):
                _mark_raw_decision(raw_event, result="no_operation_incomplete_plan")
                continue
            if _shadow_plan_already_sized(
                shadow_state,
                symbol=symbol,
                plan_fingerprint=raw_payload.get("plan_fingerprint"),
            ):
                _mark_raw_decision(
                    raw_event,
                    result="no_operation_scan_already_sized",
                )
                continue
            sizing = _candidate_sizing_decision(
                shadow_state,
                symbol=symbol,
                quote_price=price,
                opportunity_tier=raw_payload.get("opportunity_tier"),
                market_costs=(raw_payload.get("market_costs") or {}),
            )
            if sizing.action is None:
                observe_fingerprint = hashlib.sha256(
                    json.dumps(
                        {
                            "condition": condition,
                            "action": "observe",
                            "reason": sizing.reason,
                            "opportunity_tier": sizing.policy.tier,
                            "plan_fingerprint": raw_payload.get(
                                "plan_fingerprint"
                            ),
                        },
                        sort_keys=True,
                    ).encode("utf-8")
                ).hexdigest()[:20]
                observe_state = (
                    state.setdefault("decision_notifications", {})
                    .setdefault(symbol, {})
                    .setdefault(condition, {})
                )
                observe_state.update(
                    {
                        "status": "active",
                        "fingerprint": observe_fingerprint,
                        "last_action": "observe",
                        "source_event_id": raw_event.get("event_id"),
                        "source_payload": dict(raw_payload),
                        "updated_at": _iso(now),
                    }
                )
                _mark_raw_decision(
                    raw_event,
                    result=(
                        "no_operation_insufficient_cash_for_explicit_buy"
                        if sizing.reason
                        in {"cash_floor", "insufficient_cash", "nav_unavailable"}
                        else f"no_operation_{sizing.reason}"
                    ),
                )
                continue
            else:
                action = sizing.action
                conclusion = _TRADE_ACTION_LABELS[action]
                position_change = f"+{_percentage_text(sizing.tranche_fraction)} NAV"
                cash_ratio = _shadow_strategy_cash_ratio(shadow_state, symbol)
                if action.startswith("add_"):
                    basis = (
                        f"新一轮独立扫描与双模型复核仍判定为{sizing.policy.label}，"
                        "价格未跌破实验基准；"
                        f"本次逐级加仓{_percentage_text(sizing.tranche_fraction)}，"
                        f"预计单股仓位约 {sizing.projected_position_ratio:.1%}，"
                        f"不超过本档上限 {sizing.policy.max_single_position_ratio:.0%}。"
                    )
                else:
                    basis = (
                        f"候选被判定为{sizing.policy.label}并进入可信计划区；"
                        f"本次分级建仓{_percentage_text(sizing.tranche_fraction)}，"
                        "后续必须经新的"
                        "独立扫描确认才可逐级增加。"
                    )
            invalidation = (
                f"价格跌破 {stop_loss:.3f}、离开 {key_level:.3f}–{entry_high:.3f} "
                f"买入区或超过 {target:.3f} 后，本建议失效。"
            )
            next_trigger = (
                f"仅在 {key_level:.3f}–{entry_high:.3f} 内维持预案；"
                f"跌破 {stop_loss:.3f} 或超过 {target:.3f} 时取消追入。"
            )
        elif condition == "adaptive_risk_review":
            key_level = _positive_float(raw_payload.get("stop_loss")) or _positive_float(
                raw_event.get("reference_price")
            )
            if quantity <= 0 or key_level is None:
                _mark_raw_decision(raw_event, result="no_operation_no_shadow_holding_or_level")
                continue
            action = "reduce_1_2"
            conclusion = "建议风险减仓1/2"
            position_change = "-1/2"
            basis = "模拟持仓触及已落盘候选计划风险位，确定性风险门已触发。"
            invalidation = (
                f"价格重新站回 {key_level * 1.005:.3f} 后撤销剩余减仓建议。"
            )
            next_trigger = (
                f"若继续跌破 {key_level * 0.98:.3f} 则建议清仓；"
                f"{invalidation}"
            )
        else:
            _mark_raw_decision(raw_event, result="no_operation_unsupported_event")
            continue

        fingerprint_material = {
            "condition": condition,
            "action": action,
            "severity": severity,
            "key_level": key_level,
            "plan_fingerprint": raw_payload.get("plan_fingerprint"),
            "cash_guardrail_band": (
                "at_or_above_max"
                if cash_ratio is not None
                and cash_ratio >= DEFAULT_TARGET_CASH_MAX_RATIO
                else "below_max"
            ),
            "opportunity_tier": (
                sizing.policy.tier if sizing is not None else None
            ),
            "projected_position_ratio": (
                sizing.projected_position_ratio if sizing is not None else None
            ),
        }
        fingerprint = hashlib.sha256(
            json.dumps(fingerprint_material, sort_keys=True).encode("utf-8")
        ).hexdigest()[:20]
        decision_state = (
            state.setdefault("decision_notifications", {})
            .setdefault(symbol, {})
            .setdefault(condition, {})
        )
        if (
            decision_state.get("status") == "active"
            and decision_state.get("fingerprint") == fingerprint
        ):
            _mark_raw_decision(raw_event, result="suppressed_unchanged_decision")
            continue
        if decision_state.get("status") == "active":
            _cancel_outbox_events(
                state,
                now=now,
                predicate=lambda event, current_symbol=symbol, current=condition: (
                    event.get("symbol") == current_symbol
                    and event.get("condition") == current
                    and (event.get("payload") or {}).get("kind")
                    == "trade_decision"
                ),
                reason="actionable_decision_replaced_before_delivery",
            )

        signal_id = ""
        if action in _TRADE_ACTION_LABELS and signal_recorder is not None and shadow_state:
            signal_time = _signal_time_at_or_after_quote(now, quote_time)
            signal = {
                "signal_id": f"signal-{raw_event.get('event_id')}",
                "event_id": str(raw_event.get("event_id") or ""),
                "trade_date": now.date().isoformat(),
                "symbol": symbol,
                "signal_time": _iso(signal_time),
                "quote_time": quote_time,
                "signal_price": price,
                "action": action,
                "position_delta": position_change,
                "reason": basis,
                "current_key_level": key_level,
                "next_trigger": next_trigger,
                "data_quality": data_quality,
                "category": (
                    "existing_position_management"
                    if symbol in (shadow_state.get("initial_positions") or {})
                    else "new_candidate_selection"
                ),
                "market_costs": raw_payload.get("market_costs"),
                "plan_fingerprint": raw_payload.get("plan_fingerprint"),
                "scan_generated_at": raw_payload.get("scan_generated_at"),
                "opportunity_tier": (
                    sizing.policy.tier if sizing is not None else None
                ),
                "tranche_fraction": (
                    sizing.tranche_fraction if sizing is not None else None
                ),
            }
            try:
                saved_signal = signal_recorder(shadow_state, signal)
            except Exception as exc:
                _mark_raw_decision(raw_event, result=f"signal_persist_failed:{exc}")
                verification = (
                    state.setdefault("provider", {}).get(
                        "integration_verification"
                    )
                )
                if isinstance(verification, MutableMapping):
                    verification["signal_persist_failures"] = int(
                        verification.get("signal_persist_failures") or 0
                    ) + 1
                    reasons = verification.setdefault(
                        "signal_persist_failure_reasons", {}
                    )
                    reason = type(exc).__name__
                    reasons[reason] = int(reasons.get(reason) or 0) + 1
                continue
            signal_id = str(saved_signal.get("signal_id") or signal["signal_id"])

        decision_event = _queue_event(
            state,
            now=now,
            symbol=symbol,
            name=str(raw_event.get("name") or ""),
            condition=condition,
            transition=action,
            severity=severity,
            price=price,
            change_pct=_finite_float(raw_event.get("change_pct")),
            reference_price=key_level,
            volume=_nonnegative_float(raw_event.get("volume")),
            message=basis,
            decision_result="push_actionable_decision",
            payload={
                "kind": "trade_decision",
                "conclusion": conclusion,
                "action": _DECISION_ACTION_LABELS.get(action, "不操作 / 等待条件"),
                "action_code": action,
                "position_change": position_change,
                "basis": basis,
                "key_level": key_level,
                "trigger_price": key_level,
                "order_price": price,
                "invalidation": invalidation,
                "valid_until": _decision_valid_until(now, symbol),
                "next_trigger": next_trigger,
                "data_quality": data_quality,
                "quote_time": quote_time,
                "quote_received_at": raw_payload.get("quote_received_at"),
                "signal_id": signal_id,
                "source_event_id": raw_event.get("event_id"),
                "simulation_only": True,
                "human_review_required": True,
                "portfolio_cash_ratio": cash_ratio,
                "target_cash_band": [
                    DEFAULT_TARGET_CASH_MIN_RATIO,
                    DEFAULT_TARGET_CASH_MAX_RATIO,
                ],
                "opportunity_tier": (
                    sizing.policy.tier if sizing is not None else None
                ),
                "opportunity_tier_label": (
                    sizing.policy.label if sizing is not None else None
                ),
                "cash_floor_ratio": (
                    sizing.policy.cash_floor_ratio if sizing is not None else None
                ),
                "projected_cash_ratio": (
                    sizing.projected_cash_ratio if sizing is not None else None
                ),
                "current_position_ratio": (
                    sizing.current_position_ratio if sizing is not None else None
                ),
                "projected_position_ratio": (
                    sizing.projected_position_ratio if sizing is not None else None
                ),
                "max_single_position_ratio": (
                    sizing.policy.max_single_position_ratio
                    if sizing is not None
                    else None
                ),
                "initial_position_fraction": (
                    sizing.policy.initial_position_fraction
                    if sizing is not None
                    else None
                ),
                "add_position_fraction": (
                    sizing.policy.add_position_fraction
                    if sizing is not None
                    else None
                ),
                "tranche_fraction": (
                    sizing.tranche_fraction
                    if sizing is not None
                    else None
                ),
            },
        )
        decision_state.update(
            {
                "status": "active",
                "fingerprint": fingerprint,
                "last_action": action,
                "source_event_id": raw_event.get("event_id"),
                "source_payload": dict(raw_payload),
                "decision_event_id": decision_event["event_id"],
                "updated_at": _iso(now),
            }
        )
        _mark_raw_decision(
            raw_event,
            result=f"decision:{action}",
            decision_event_id=decision_event["event_id"],
        )
        created += 1
    return created


def process_watch_account_decisions(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    raw_events: Sequence[MutableMapping[str, Any]],
    levels: Mapping[str, ReferenceLevels],
    contexts_by_symbol: Optional[
        Mapping[str, Sequence[Mapping[str, str]]]
    ] = None,
) -> int:
    """Create account-labelled human-review alerts without touching PRIMARY A/B.

    Watch layers reuse the already-fetched quote and reference level.  This
    function has no shadow-state or signal-recorder argument by design, so a
    FAMILY/SECONDARY/SISTER decision cannot enter PRIMARY NAV or execution.
    """

    contexts = contexts_by_symbol or watch_contexts_by_symbol()
    actionable = {
        "stop_loss",
        "target_reached",
        "adaptive_entry_review",
        "adaptive_risk_review",
    }
    candidates: Dict[tuple[str, str], List[MutableMapping[str, Any]]] = {}
    for event in raw_events:
        symbol = str(event.get("symbol") or "")
        condition = str(event.get("condition") or "")
        transition = str(event.get("transition") or "")
        if condition in {"sharp_rise", "sharp_drop"}:
            continue
        if condition not in actionable and transition != "cleared":
            continue
        for context in contexts.get(symbol, ()):
            key = (str(context.get("layer") or ""), symbol)
            candidates.setdefault(key, []).append(event)

    created = 0
    watch_state = state.setdefault("watch_decision_notifications", {})
    for (layer, symbol), events in candidates.items():
        context = next(
            (
                item
                for item in contexts.get(symbol, ())
                if str(item.get("layer") or "") == layer
            ),
            None,
        )
        if context is None:
            continue
        event = max(
            events,
            key=lambda item: (
                1 if str(item.get("transition") or "") == "cleared" else 2,
                _raw_decision_priority(item, levels),
                str(item.get("event_id") or ""),
            ),
        )
        condition = str(event.get("condition") or "")
        transition = str(event.get("transition") or "")
        status = str(context.get("status") or "")
        raw_payload = event.get("payload") or {}
        price = _positive_float(event.get("price"))
        data_quality = str(raw_payload.get("data_quality") or "unknown")
        if price is None or data_quality not in {"fresh_l1", "high", "medium"}:
            continue

        condition_state = (
            watch_state.setdefault(layer, {})
            .setdefault(symbol, {})
            .setdefault(condition, {})
        )
        reference = levels.get(symbol, ReferenceLevels())
        key_level: Optional[float] = None
        action = "不操作"
        action_code = "hold"
        position_change = "0"
        conclusion = "继续持有"
        basis = "没有新的可靠条件改变当前人工复核结论。"
        next_trigger = "等待新的可靠关键位或研究计划。"
        invalidation = "出现新的可靠关键位或研究计划后重新评估。"

        if transition == "cleared":
            if condition_state.get("status") != "active":
                continue
            conclusion = "风险解除，继续持有" if status != "candidate" else "风险解除，继续观察"
            basis = "此前已提醒的风险条件已由新鲜行情确认解除。"
            action = "不操作"
            action_code = "hold"
        elif condition == "adaptive_entry_review":
            # A watch-only candidate has neither durable cash nor an approved
            # position size.  Entering a zone is therefore not an executable
            # buy decision and must remain in the audit ledger only.
            event.setdefault("watch_decision_results", {})[layer] = (
                "no_operation_no_explicit_buy_size"
            )
            continue
        elif status == "candidate":
            # A not-yet-held candidate can never receive a reduce/clear alert.
            continue
        elif condition in {"stop_loss", "adaptive_risk_review"}:
            key_level = _positive_float(reference.stop_loss) or _positive_float(
                raw_payload.get("stop_loss")
            ) or _positive_float(event.get("reference_price"))
            if key_level is None:
                continue
            if price <= key_level * 0.98 or event.get("severity") == "critical":
                conclusion = "建议止损清仓"
                action = "建议卖出全部持仓"
                action_code = "clear"
                position_change = "-100%"
            elif condition == "adaptive_risk_review":
                conclusion = "建议风险减仓1/2"
                action = "建议卖出持仓1/2"
                action_code = "reduce_1_2"
                position_change = "-1/2"
            else:
                conclusion = "建议止损减仓1/3"
                action = "建议卖出持仓1/3"
                action_code = "reduce_1_3"
                position_change = "-1/3"
            basis = "价格有效跌破已有可靠风险参考位，需要人工复核持仓风险。"
            invalidation = (
                f"价格重新站回 {key_level * 1.005:.3f} 后撤销本卖出建议。"
            )
            next_trigger = (
                f"若继续跌至 {key_level * 0.98:.3f} 则风险升级；"
                f"{invalidation}"
            )
        elif condition == "target_reached":
            # Watch layers intentionally have no durable NAV/cash/rebalancing
            # state.  Emitting repeated discretionary profit-taking reductions
            # here creates a one-way sell valve because the same layer cannot
            # safely size replacement buys.  Keep the event in the audit ledger
            # but do not turn it into an actionable sell alert until a durable
            # account-level rebalancing contract exists.  Hard stop/risk exits
            # above remain fully active.
            event.setdefault("watch_decision_results", {})[layer] = (
                "no_operation_missing_account_rebalancing_context"
            )
            continue
        else:
            continue

        fingerprint = hashlib.sha256(
            json.dumps(
                {
                    "condition": condition,
                    "transition": transition,
                    "conclusion": conclusion,
                    "severity": str(event.get("severity") or "info"),
                    "key_level": key_level,
                    "plan_fingerprint": raw_payload.get("plan_fingerprint"),
                },
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()[:20]
        if (
            condition_state.get("status") == "active"
            and condition_state.get("fingerprint") == fingerprint
        ):
            continue

        unique_condition = f"watch:{layer}:{condition}"
        _cancel_outbox_events(
            state,
            now=now,
            predicate=lambda queued, current_symbol=symbol, current=unique_condition: (
                queued.get("symbol") == current_symbol
                and queued.get("condition") == current
            ),
            reason="watch_decision_replaced_before_delivery",
        )
        decision_event = _queue_event(
            state,
            now=now,
            symbol=symbol,
            name=str(context.get("name") or event.get("name") or ""),
            condition=unique_condition,
            transition="watch_human_review",
            severity=str(event.get("severity") or "warning"),
            price=price,
            change_pct=_finite_float(event.get("change_pct")),
            reference_price=key_level,
            volume=_nonnegative_float(event.get("volume")),
            message=basis,
            decision_result="push_watch_account_decision",
            payload={
                "kind": "trade_decision",
                "account_layer": layer,
                "account_prefix": str(context.get("push_prefix") or ""),
                "holding_status": status,
                "conclusion": conclusion,
                "action": action,
                "action_code": action_code,
                "position_change": position_change,
                "basis": basis,
                "key_level": key_level,
                "trigger_price": key_level,
                "order_price": price,
                "invalidation": invalidation,
                "valid_until": _decision_valid_until(now, symbol),
                "next_trigger": next_trigger,
                "data_quality": data_quality,
                "quote_time": raw_payload.get("quote_time"),
                "quote_received_at": raw_payload.get("quote_received_at"),
                "source_event_id": event.get("event_id"),
                "simulation_only": True,
                "human_review_required": True,
                "primary_shadow_eligible": False,
            },
        )
        condition_state.update(
            {
                "status": "cleared" if transition == "cleared" else "active",
                "fingerprint": fingerprint,
                "decision_event_id": decision_event["event_id"],
                "notified_at": None,
                "updated_at": _iso(now),
            }
        )
        event.setdefault("watch_decision_results", {})[layer] = (
            f"decision:{conclusion}"
        )
        created += 1
    return created


def _delivery_position_quantities(
    shadow_state: Optional[Mapping[str, Any]],
    private_watch_config: Optional[Mapping[str, Any]],
) -> Dict[str, Dict[str, float]]:
    """Build a transient quantity index that must never enter session state."""

    result: Dict[str, Dict[str, float]] = {}
    if shadow_state:
        raw_positions = (
            shadow_state.get("strategy_shadow_portfolio", {}).get("positions", {})
        )
        if isinstance(raw_positions, Mapping):
            result["PRIMARY_PORTFOLIO"] = {
                str(symbol): float(position.get("quantity"))
                for symbol, position in raw_positions.items()
                if isinstance(position, Mapping)
                and _positive_float(position.get("quantity")) is not None
            }
    account_layers = {
        "primary_live": "PRIMARY_LIVE_HOLDINGS",
        "secondary_account": "SECONDARY_ACCOUNT_WATCH",
        "sister_managed": "SISTER_MANAGED_WATCH",
    }
    for account, layer in account_layers.items():
        account_payload = (private_watch_config or {}).get(account) or {}
        positions = account_payload.get("positions") or []
        if not isinstance(positions, list):
            continue
        layer_positions: Dict[str, float] = {}
        for position in positions:
            if not isinstance(position, Mapping):
                continue
            quantity = _positive_float(position.get("quantity"))
            if quantity is None:
                continue
            layer_positions[str(position.get("symbol") or "")] = quantity
        if layer_positions:
            result[layer] = layer_positions
    return result


def _format_share_quantity(value: float) -> str:
    return f"{value:.0f}" if float(value).is_integer() else f"{value:g}"


def _suggested_quantity_text(
    event: Mapping[str, Any],
    position_quantities: Optional[Mapping[str, Mapping[str, float]]],
) -> str:
    payload = event.get("payload") or {}
    action_code = str(payload.get("action_code") or "")
    layer = str(payload.get("account_layer") or "PRIMARY_PORTFOLIO")
    symbol = str(event.get("symbol") or "")
    held_quantity = _positive_float(
        (position_quantities or {}).get(layer, {}).get(symbol)
    )
    fraction = _SELL_ACTION_FRACTIONS.get(action_code)
    if fraction is not None:
        if held_quantity is not None:
            suggested = (
                held_quantity
                if fraction >= 1.0
                else float(math.floor(held_quantity * fraction))
            )
            if suggested >= 1:
                return f"{_format_share_quantity(suggested)} 股"
        if fraction >= 1.0:
            return "全部持仓"
        denominator = round(1.0 / fraction)
        return f"当前持仓的 1/{denominator}"
    if action_code in {"buy_0_25", "add_0_25"}:
        return "策略净值的 2.5%（股数按下一笔新鲜报价计算）"
    if action_code in {"buy_0_5", "add_0_5"}:
        return "策略净值的 5%（股数按下一笔新鲜报价计算）"
    if action_code in {"buy_1_0", "add_1_0"}:
        return "策略净值的 10%（股数按下一笔新鲜报价计算）"
    if action_code == "hold_cash_guardrail":
        return "0 股（保留现有持仓）"
    return "0 股"


def render_outbox(
    events: Sequence[Mapping[str, Any]],
    now: datetime,
    *,
    position_quantities: Optional[Mapping[str, Mapping[str, float]]] = None,
) -> str:
    labels = {
        "sharp_drop": "日内跌幅风险",
        "sharp_rise": "日内快速上涨",
        "stop_loss": "到达止损参考区",
        "target_reached": "到达目标参考区",
        "data_quality": "行情数据降级",
        "reference_data_quality": "参考位数据降级",
        "schedule_late": "计划时段未执行",
        "adaptive_entry_review": "模拟候选人工复核",
        "adaptive_risk_review": "模拟持仓风险复核",
    }
    lines = [
        "# 盘中交易决策提醒",
        "",
        f"- 时间：{_iso(now)}",
        f"- 新事件：{len(events)}",
        "",
        "> 仅推送具有可靠行情、持仓和关键位依据的明确建议；系统不会自动下单。",
        "",
    ]
    for event in events:
        name = str(event.get("name") or "").strip()
        symbol = str(event.get("symbol") or "SYSTEM")
        price = _positive_float(event.get("price"))
        change_pct = _finite_float(event.get("change_pct"))
        volume = _nonnegative_float(event.get("volume"))
        display = f"{name} ({symbol})" if name else symbol
        payload = event.get("payload") or {}
        if payload.get("kind") == "trade_decision":
            validity = payload.get("valid_until") or "仅限本交易日"
            if symbol.startswith("HK"):
                validity = _iso(_decision_deadline(now, symbol, validity))
            account_prefix = str(payload.get("account_prefix") or "")
            if account_prefix:
                display = f"{account_prefix}{display}"
            trigger_price = _positive_float(payload.get("trigger_price"))
            order_price = _positive_float(payload.get("order_price"))
            lines.extend(
                [
                    f"## {display}｜{payload.get('conclusion') or '等待条件'}",
                    "",
                    f"- 当前价格：{price:.3f}" if price is not None else "- 当前价格：无可靠价格",
                    (
                        f"- 当前涨跌：{change_pct:+.2f}%"
                        if change_pct is not None
                        else "- 当前涨跌：无可靠数据"
                    ),
                    f"- 建议动作：{payload.get('action') or '不操作'}",
                    (
                        "- 建议数量："
                        + _suggested_quantity_text(event, position_quantities)
                    ),
                    f"- 建议仓位变化：{payload.get('position_change') or '0'}",
                    f"- 主要依据：{payload.get('basis') or event.get('message')}",
                    (
                        f"- 触发价：{trigger_price:.3f}"
                        if trigger_price is not None
                        else "- 触发价：没有可用的可靠关键位"
                    ),
                    (
                        f"- 委托参考价：{order_price:.3f}"
                        if order_price is not None
                        else "- 委托参考价：等待下一笔新鲜报价"
                    ),
                    f"- 失效条件：{payload.get('invalidation') or '等待新的可靠条件'}",
                    f"- 有效期：{validity}",
                    f"- 下一触发条件：{payload.get('next_trigger') or '等待新的可靠条件'}",
                    (
                        f"- 数据质量：{payload.get('data_quality') or 'unknown'}；"
                        f"行情时间：{payload.get('quote_time') or 'unknown'}"
                    ),
                    f"- 信号号：`{payload.get('signal_id') or event.get('event_id')}`",
                    "",
                    "这是研究系统给出的明确操作建议；下单前仍需人工确认，系统不会自动连接券商。",
                    "",
                ]
            )
            continue
        details = []
        if price is not None:
            details.append(f"价格 {price:.3f}")
        if change_pct is not None:
            details.append(f"涨跌 {change_pct:+.2f}%")
        if volume is not None:
            details.append(f"成交量 {volume:.0f}")
        lines.extend(
            [
                f"## {display} · {labels.get(str(event.get('condition')), event.get('condition'))}",
                "",
                f"- 严重度：{event.get('severity')}",
                f"- 状态：{event.get('transition')}",
                f"- 数据：{'；'.join(details) if details else '无可靠价格'}",
                f"- 事件号：`{event.get('event_id')}`",
                f"- 提示：{event.get('message')}",
                "",
            ]
        )
    return "\n".join(lines).rstrip() + "\n"


def _default_notification_sender(*, title: str, content: str) -> bool:
    token = os.getenv("PUSHPLUS_TOKEN", "").strip()
    if not token:
        return False
    return send_pushplus(
        token=token,
        topic=os.getenv("PUSHPLUS_TOPIC", "").strip(),
        title=title,
        content=content,
        timeout_seconds=10.0,
    )


def flush_outbox(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    sender: Callable[..., bool] = _default_notification_sender,
    event_predicate: Optional[Callable[[Mapping[str, Any]], bool]] = None,
    position_quantities: Optional[Mapping[str, Mapping[str, float]]] = None,
) -> int:
    flush_start = time.monotonic()
    _suppress_legacy_raw_outbox(state, now=now)
    # Defensive restart guard: an event retained by a prior failed delivery
    # must not be sent after a newer fresh quote has cleared its condition.
    _cancel_events_for_cleared_conditions(state, now=now)
    _cancel_outbox_events(
        state, now=now, predicate=lambda event: _expired_hk_decision(event, now),
        reason="hk_decision_or_quote_expired",
    )
    due: List[Dict[str, Any]] = []
    for event in state.get("outbox", []):
        if event_predicate is not None and not event_predicate(event):
            continue
        next_attempt = _parse_iso(event.get("next_attempt_at"))
        if next_attempt is None or next_attempt <= now:
            due.append(event)
    # Rendering can take a quote across its expiry boundary. Rebuild only
    # when at least one event expired, so the loop is bounded by batch size.
    while due:
        content = render_outbox(due, now, position_quantities=position_quantities)
        dispatch = now + timedelta(seconds=time.monotonic() - flush_start)
        expired = {event["event_id"] for event in due if _expired_hk_decision(event, dispatch)}
        if not expired:
            break
        _cancel_outbox_events(state, now=dispatch, predicate=lambda e: e.get("event_id") in expired,
                              reason="hk_decision_or_quote_expired")
        due = [event for event in due if event["event_id"] not in expired]
    else:
        _refresh_pushplus_session(state)
        return 0

    account_prefixes = {
        str((event.get("payload") or {}).get("account_prefix") or "")
        for event in due
        if str((event.get("payload") or {}).get("account_prefix") or "")
    }
    has_unlabelled = any(
        not str((event.get("payload") or {}).get("account_prefix") or "")
        for event in due
    )
    if len(account_prefixes) == 1 and not has_unlabelled:
        title_prefix = next(iter(account_prefixes))
    elif account_prefixes:
        title_prefix = "【多账户】"
    else:
        title_prefix = ""
    failure_reason: Optional[str] = None
    try:
        sent = bool(
            sender(
                title=(
                    f"{title_prefix}盘中交易决策提醒 - "
                    f"{now.strftime('%m-%d %H:%M')}"
                ),
                content=content,
            )
        )
    except Exception as exc:
        print(f"PushPlus 推送异常，保留 outbox 重试: {exc}", file=sys.stderr)
        sent = False
        failure_reason = f"sender_exception:{type(exc).__name__}"

    # After a JSON restore the queue and the ledger no longer share objects.
    returned = now + timedelta(seconds=time.monotonic() - flush_start)
    ledger = {item.get("event_id"): item for item in state.get("event_ledger", [])}
    for event in due:
        audit = {"started_at": dispatch.isoformat(), "returned_at": returned.isoformat(),
                 "sender_accepted": sent, "attempt": int(event.get("attempts") or 0) + 1}
        stamp = _parse_iso((event.get("payload") or {}).get("quote_time"))
        if stamp:
            audit["quote_age_seconds"] = (dispatch - stamp).total_seconds()
        event["last_dispatch"] = audit
        if event["event_id"] in ledger:
            ledger[event["event_id"]]["last_dispatch"] = audit

    if not sent:
        session = state.setdefault("provider", {}).get("pushplus_session")
        if isinstance(session, MutableMapping):
            session["failed_attempts"] = int(
                session.get("failed_attempts") or 0
            ) + 1
            session["last_failure"] = failure_reason or "sender_returned_false"
        for event in due:
            attempts = int(event.get("attempts") or 0) + 1
            event["attempts"] = attempts
            delay = min(600, 30 * (2 ** min(attempts - 1, 5)))
            event["next_attempt_at"] = _iso(now + timedelta(seconds=delay))
        _refresh_pushplus_session(state)
        return 0

    sent_ids = {event["event_id"] for event in due}
    state["outbox"] = [
        event for event in state.get("outbox", []) if event.get("event_id") not in sent_ids
    ]
    session = state.setdefault("provider", {}).get("pushplus_session")
    if isinstance(session, MutableMapping):
        actionable_sent = sum(
            1 for event in due if _is_actionable_trade_decision(event)
        )
        session["actionable_sent"] = int(
            session.get("actionable_sent") or 0
        ) + actionable_sent
        session["system_sent"] = int(session.get("system_sent") or 0) + (
            len(due) - actionable_sent
        )
        session["last_failure"] = None
    for event in due:
        symbol_state = state.get("symbols", {}).get(event.get("symbol"), {})
        condition_state = symbol_state.get("conditions", {}).get(event.get("condition"))
        if isinstance(condition_state, MutableMapping):
            condition_state["last_notified_at"] = _iso(now)
            condition_state["last_notified_price"] = event.get("price")
            condition_state["last_event_id"] = event.get("event_id")
        payload = event.get("payload") or {}
        account_layer = str(payload.get("account_layer") or "")
        event_condition = str(event.get("condition") or "")
        if account_layer and event_condition.startswith(f"watch:{account_layer}:"):
            watch_condition = event_condition.rsplit(":", 1)[-1]
            watch_state = (
                state.get("watch_decision_notifications", {})
                .get(account_layer, {})
                .get(str(event.get("symbol") or ""), {})
                .get(watch_condition)
            )
            if (
                isinstance(watch_state, MutableMapping)
                and watch_state.get("decision_event_id") == event.get("event_id")
            ):
                watch_state["notified_at"] = _iso(now)
        if event.get("condition") == "data_quality":
            provider = state.setdefault("provider", {})
            if event.get("transition") == "degraded":
                provider["health_alert_notified"] = True
            elif event.get("transition") == "recovered":
                provider["health_alert_notified"] = False
    _refresh_pushplus_session(state)
    return len(due)


def _queue_data_health_event(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    valid_count: int,
    total_count: int,
) -> int:
    provider = state.setdefault("provider", {})
    if provider.get("health_alert_active"):
        return 0
    provider["health_alert_active"] = True
    _queue_event(
        state,
        now=now,
        symbol="SYSTEM",
        name="行情数据源",
        condition="data_quality",
        transition="degraded",
        severity="warning",
        price=None,
        change_pct=None,
        reference_price=None,
        message=(
            f"连续多轮有效行情不足（本轮 {valid_count}/{total_count}），"
            "已自动降频并等待数据源恢复；缺失行情不会触发买卖提示。"
        ),
        payload={
            "signal_time": _iso(now),
            "quote_time": None,
            "data_quality": "degraded",
            "valid_count": valid_count,
            "total_count": total_count,
        },
        decision_result="push_data_degradation_once",
    )
    return 1


def _queue_reference_health_event(
    state: MutableMapping[str, Any],
    *,
    now: datetime,
    covered_count: int,
    total_count: int,
    database_available: bool,
) -> int:
    provider = state.setdefault("provider", {})
    if provider.get("reference_alert_active"):
        return 0
    provider["reference_alert_active"] = True
    _queue_event(
        state,
        now=now,
        symbol="SYSTEM",
        name="止损/目标参考位",
        condition="reference_data_quality",
        transition="degraded",
        severity="warning",
        price=None,
        change_pct=None,
        reference_price=None,
        message=(
            f"参考位覆盖 {covered_count}/{total_count}；"
            f"收盘数据库{'存在' if database_available else '缺失'}。"
            "本会话仍可按新鲜实时涨跌监控，但不会假装已覆盖缺失标的的"
            "止损或目标位。"
        ),
        payload={
            "signal_time": _iso(now),
            "quote_time": None,
            "data_quality": "reference_levels_degraded",
            "covered_count": covered_count,
            "total_count": total_count,
        },
        decision_result="push_reference_degradation_once",
    )
    return 1


def run_cycle(
    *,
    symbols: Sequence[str],
    primary_symbols: Optional[Sequence[str]] = None,
    state: MutableMapping[str, Any],
    levels: Mapping[str, ReferenceLevels],
    fetcher: Any,
    now: datetime,
    min_quote_coverage: float = DEFAULT_MIN_QUOTE_COVERAGE,
    down_threshold_pct: float = 3.0,
    up_threshold_pct: float = 5.0,
    near_level_pct: float = DEFAULT_NEAR_LEVEL_PCT,
    near_change_points: float = DEFAULT_NEAR_CHANGE_POINTS,
    fast_hold_seconds: float = DEFAULT_FAST_HOLD_SECONDS,
    normal_interval_seconds: float = DEFAULT_NORMAL_INTERVAL_SECONDS,
    fast_interval_seconds: float = DEFAULT_FAST_INTERVAL_SECONDS,
    degraded_interval_seconds: float = DEFAULT_DEGRADED_INTERVAL_SECONDS,
    low_coverage_limit: int = DEFAULT_LOW_COVERAGE_LIMIT,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    deterioration_pct: float = DEFAULT_DETERIORATION_PCT,
    candidate_plans: Sequence[Mapping[str, Any]] = (),
    level2_adapter: Optional[Level2DataAdapter] = None,
    notification_sender: Callable[..., bool] = _default_notification_sender,
    shadow_state: Optional[MutableMapping[str, Any]] = None,
    shadow_signal_recorder: Optional[
        Callable[[MutableMapping[str, Any], Mapping[str, Any]], Mapping[str, Any]]
    ] = None,
    shadow_freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
    private_watch_config: Optional[Mapping[str, Any]] = None,
) -> CycleResult:
    cycle_start = time.monotonic()

    def checked_quotes(batch: Sequence[RealtimeQuote]) -> List[RealtimeQuote]:
        observed = now.astimezone(SHANGHAI_TZ) + timedelta(seconds=time.monotonic() - cycle_start)
        return [_guard_hk_trade(item, observed, shadow_freshness_seconds) for item in batch]

    ledger_start = len(state.setdefault("event_ledger", []))
    clear_removed_adaptive_plan_reviews(
        state,
        now=now,
        candidates=candidate_plans,
    )
    canonical = list(dict.fromkeys(canonical_symbol(symbol) for symbol in symbols))
    primary_set = (
        {canonical_symbol(symbol) for symbol in primary_symbols}
        if primary_symbols is not None
        else set(canonical)
    )
    primary_canonical = [symbol for symbol in canonical if symbol in primary_set]
    context_index = watch_contexts_by_symbol()
    watch_only_symbols = set(context_index) - primary_set
    try:
        fetched = fetcher.fetch(canonical, now=now)
    except Exception as exc:
        print(f"批量行情本轮失败，进入降级统计: {exc}", file=sys.stderr)
        fetched = {}
    quotes = [
        fetched.get(symbol)
        or RealtimeQuote(
            symbol=symbol,
            fetched_at=_iso(now),
            is_stale=True,
            source="missing",
        )
        for symbol in canonical
    ]
    fetcher_diagnostics = getattr(fetcher, "last_diagnostics", None)
    if isinstance(fetcher_diagnostics, Mapping):
        provider_state = state.setdefault("provider", {})
        quote_diagnostics = dict(fetcher_diagnostics)
        provider_state["quote_fetcher"] = quote_diagnostics
        verification = provider_state.get("integration_verification")
        hk_requested = int(quote_diagnostics.get("hk_requested") or 0)
        if isinstance(verification, MutableMapping) and hk_requested > 0:
            verification["hk_cycles_checked"] = int(
                verification.get("hk_cycles_checked") or 0
            ) + 1
            fully_live = (
                int(quote_diagnostics.get("hk_live_snapshot_covered") or 0)
                == hk_requested
                and int(quote_diagnostics.get("hk_provider_timestamped") or 0)
                == hk_requested
            )
            if fully_live:
                verification["hk_cycles_fully_live"] = int(
                    verification.get("hk_cycles_fully_live") or 0
                ) + 1
            else:
                verification["hk_degraded_cycles"] = int(
                    verification.get("hk_degraded_cycles") or 0
                ) + 1
                cumulative_reasons = verification.setdefault(
                    "hk_degradation_reasons", {}
                )
                for reason, count in (
                    quote_diagnostics.get("hk_degradation_reasons") or {}
                ).items():
                    cumulative_reasons[str(reason)] = int(
                        cumulative_reasons.get(str(reason)) or 0
                    ) + int(count or 0)
            fully_fresh = (
                int(quote_diagnostics.get("hk_fresh_upgraded") or 0)
                == hk_requested
            )
            if fully_fresh:
                verification["hk_cycles_fully_fresh"] = int(
                    verification.get("hk_cycles_fully_fresh") or 0
                ) + 1
            verification["hk_price_timestamp_stale_observations"] = int(
                verification.get("hk_price_timestamp_stale_observations") or 0
            ) + int(quote_diagnostics.get("hk_price_timestamp_stale") or 0)
            if quote_diagnostics.get("longbridge_recovery_attempted"):
                verification["longbridge_recovery_attempts"] = int(
                    verification.get("longbridge_recovery_attempts") or 0
                ) + 1
                outcome_key = (
                    "longbridge_recovery_successes"
                    if quote_diagnostics.get("longbridge_recovery_succeeded")
                    else "longbridge_recovery_failures"
                )
                verification[outcome_key] = int(
                    verification.get(outcome_key) or 0
                ) + 1
            if quote_diagnostics.get("longbridge_auth_blocked_new"):
                verification["longbridge_auth_blocks"] = int(
                    verification.get("longbridge_auth_blocks") or 0
                ) + 1
            if quote_diagnostics.get("longbridge_auth_blocked"):
                verification["longbridge_auth_block_reason"] = str(
                    quote_diagnostics.get("longbridge_auth_block_reason") or ""
                )
            verification["hk_primary_fallback_fresh_covered"] = int(
                verification.get("hk_primary_fallback_fresh_covered") or 0
            ) + int(
                quote_diagnostics.get("hk_primary_fallback_fresh_covered") or 0
            )
        if isinstance(verification, MutableMapping):
            tdx_fallback = quote_diagnostics.get("tdx_fallback") or {}
            tdx_status = tdx_fallback.get("status")
            if tdx_status:
                counts = tdx_fallback.get("outcomes") or {tdx_status: 1}
                outcomes = verification.setdefault("tdx_fallback_outcomes", {})
                for status, count in counts.items():
                    outcomes[status] = int(outcomes.get(status, 0)) + int(count)
                markets = verification.setdefault("tdx_fallback_recovered_by_market", {})
                for exchange, count in tdx_fallback.get("recovered_by_market", {}).items():
                    markets[exchange] = int(markets.get(exchange, 0)) + int(count)
            baseline_diagnostics = quote_diagnostics.get("baseline_diagnostics")
            if isinstance(baseline_diagnostics, Mapping):
                alternate_requests = int(
                    baseline_diagnostics.get("fallback_requested") or 0
                )
                alternate_covered = int(
                    baseline_diagnostics.get("fallback_covered") or 0
                )
                for key, increment in (
                    ("tencent_alternate_route_requests", alternate_requests),
                    ("tencent_alternate_route_fresh_covered", alternate_covered),
                    (
                        "tencent_route_price_returned",
                        int(baseline_diagnostics.get("route_price_returned") or 0),
                    ),
                    (
                        "tencent_route_provider_timestamped",
                        int(
                            baseline_diagnostics.get("route_provider_timestamped")
                            or 0
                        ),
                    ),
                    (
                        "tencent_route_stale_or_untradeable",
                        int(
                            baseline_diagnostics.get("route_stale_or_untradeable")
                            or 0
                        ),
                    ),
                    (
                        "tencent_route_missing",
                        int(baseline_diagnostics.get("route_missing") or 0),
                    ),
                ):
                    verification[key] = int(verification.get(key) or 0) + increment
                rejection_counts = verification.setdefault("tencent_route_rejections", {})
                for reason, count in (baseline_diagnostics.get("route_rejections") or {}).items():
                    rejection_counts[reason] = int(rejection_counts.get(reason) or 0) + int(count)
                # Backward-compatible aliases for older report consumers.
                verification["primary_fallback_requests"] = int(
                    verification.get("primary_fallback_requests") or 0
                ) + alternate_requests
                verification["primary_fallback_covered"] = int(
                    verification.get("primary_fallback_covered") or 0
                ) + alternate_covered
    quotes = checked_quotes(quotes)
    primary_valid = [
        quote
        for quote in quotes
        if quote.symbol in primary_set
        and _quote_has_live_snapshot(quote)
    ]
    quote_map = {quote.symbol: quote for quote in quotes}
    if shadow_state is not None:
        shadow_quote_map = {
            symbol: quote
            for symbol, quote in quote_map.items()
            if symbol not in watch_only_symbols
        }
        # Pending signals are evaluated before this cycle creates any new
        # signal, guaranteeing that a signal cannot fill on its own quote.
        execute_shadow_pending(
            shadow_state,
            shadow_quote_map,
            now=now,
            freshness_seconds=shadow_freshness_seconds,
        )
        update_shadow_latest_quotes(
            shadow_state,
            shadow_quote_map,
            now,
            freshness_seconds=shadow_freshness_seconds,
        )
    coverage = (
        len(primary_valid) / len(primary_canonical) if primary_canonical else 0.0
    )
    provider = state.setdefault("provider", {})
    layer_symbols: Dict[str, set[str]] = {}
    for symbol, contexts in context_index.items():
        if symbol not in canonical:
            continue
        for context in contexts:
            layer_symbols.setdefault(str(context.get("layer") or ""), set()).add(
                symbol
            )
    provider["coverage_by_account_layer"] = {
        "PRIMARY_PORTFOLIO": {
            "valid": len(primary_valid),
            "total": len(primary_canonical),
            "coverage": coverage,
            "drives_primary_degradation": True,
        },
        **{
            layer: {
                "valid": sum(
                    1
                    for quote in quotes
                    if quote.symbol in members
                    and _quote_has_live_snapshot(quote)
                ),
                "total": len(members),
                "coverage": (
                    sum(
                        1
                        for quote in quotes
                        if quote.symbol in members
                        and _quote_has_live_snapshot(quote)
                    )
                    / len(members)
                    if members
                    else 0.0
                ),
                "drives_primary_degradation": False,
            }
            for layer, members in layer_symbols.items()
        },
    }
    recovery_events = 0
    depth_adapter = level2_adapter or Level2DataAdapter()
    try:
        level2_by_symbol = depth_adapter.assess(canonical, now=now)
        if not isinstance(level2_by_symbol, Mapping):
            raise TypeError("level2 assessment must be a mapping")
        level2_by_symbol = dict(level2_by_symbol)
    except Exception:
        # An injected provider/adapter remains an external runtime boundary.
        # Preserve the fresh L1 safety monitor even if that boundary fails in
        # an unexpected way.
        level2_by_symbol = {
            symbol: Level2Assessment(
                symbol=symbol,
                status=LEVEL2_PROVIDER_ERROR,
                usable_as_level2=False,
                confidence_multiplier=0.60,
                reason_codes=("level2_adapter_failed",),
            )
            for symbol in canonical
        }
    for symbol in canonical:
        if not isinstance(level2_by_symbol.get(symbol), Level2Assessment):
            level2_by_symbol[symbol] = Level2Assessment(
                symbol=symbol,
                status=LEVEL2_PROVIDER_ERROR,
                usable_as_level2=False,
                confidence_multiplier=0.60,
                reason_codes=("level2_assessment_invalid",),
            )
    try:
        level2_configured = bool(getattr(depth_adapter, "configured", False))
    except Exception:
        level2_configured = False
    level2_assessments = [
        level2_by_symbol[symbol]
        for symbol in canonical
        if symbol in level2_by_symbol
    ]
    level2_available = sum(
        1 for assessment in level2_assessments if assessment.usable_as_level2
    )
    level2_statuses: Dict[str, int] = {}
    for assessment in level2_assessments:
        level2_statuses[assessment.status] = (
            level2_statuses.get(assessment.status, 0) + 1
        )
    provider["level2"] = {
        "configured": level2_configured,
        "provider": str(
            getattr(getattr(depth_adapter, "provider", None), "provider_name", "")
            or ""
        ),
        "usable_symbols": level2_available,
        "total_symbols": len(canonical),
        "coverage": level2_available / len(canonical) if canonical else 0.0,
        "statuses": level2_statuses,
        "assessments": {
            assessment.symbol: assessment.as_dict()
            for assessment in level2_assessments
        },
        "fallback_active": level2_available < len(canonical),
        "last_checked_at": _iso(now),
    }
    provider.setdefault("data_capabilities", {})["level2_order_book"] = (
        "authorized_fresh_complete"
        if level2_available == len(canonical) and canonical
        else "partial_authorized_fresh_complete"
        if level2_available
        else "unavailable_using_declared_fallback"
    )
    if not primary_valid or coverage < min_quote_coverage:
        provider["consecutive_low_coverage"] = (
            int(provider.get("consecutive_low_coverage") or 0) + 1
        )
    else:
        provider["consecutive_low_coverage"] = 0
        provider["degraded"] = False
        if provider.get("health_alert_active"):
            _cancel_outbox_events(
                state,
                now=now,
                predicate=lambda event: (
                    event.get("symbol") == "SYSTEM"
                    and event.get("condition") == "data_quality"
                ),
                reason="quote_coverage_recovered_before_delivery",
            )
            if provider.get("health_alert_notified"):
                _queue_event(
                    state,
                    now=now,
                    symbol="SYSTEM",
                    name="行情数据源",
                    condition="data_quality",
                    transition="recovered",
                    severity="info",
                    price=None,
                    change_pct=None,
                    reference_price=None,
                    message="连续覆盖率已恢复到决策要求，行情数据源已恢复。",
                    payload={
                        "signal_time": _iso(now),
                        "quote_time": None,
                        "data_quality": "recovered",
                        "valid_count": len(primary_valid),
                        "total_count": len(primary_canonical),
                    },
                    decision_result="push_data_recovery_once",
                )
                recovery_events += 1
        provider["health_alert_active"] = False

    degraded = int(provider.get("consecutive_low_coverage") or 0) >= low_coverage_limit
    provider["degraded"] = degraded
    verification = provider.get("integration_verification")
    if isinstance(verification, MutableMapping) and degraded:
        verification["primary_degraded_cycles"] = int(
            verification.get("primary_degraded_cycles") or 0
        ) + 1
    created = recovery_events
    if degraded:
        created += _queue_data_health_event(
            state,
            now=now,
            valid_count=len(primary_valid),
            total_count=len(primary_canonical),
        )

    fast_until = _parse_iso(provider.get("fast_until"))
    fresh_risk_or_near = False
    # Depth and shadow-state work can outlast a price that passed on receipt.
    quotes = checked_quotes(quotes)
    for quote in quotes:
        reference = levels.get(quote.symbol, ReferenceLevels())
        conservative_quote = QuoteSnapshot(
            symbol=quote.symbol,
            name=quote.name or reference.name,
            price=quote.price,
            change_pct=quote.change_pct,
            is_stale=quote.is_stale,
            source=quote.source,
        )
        alerts = evaluate_quote(
            conservative_quote,
            reference,
            down_threshold_pct=down_threshold_pct,
            up_threshold_pct=up_threshold_pct,
        )
        created += update_condition_state(
            state,
            now=now,
            quote=quote,
            alerts=alerts,
            levels=reference,
            cooldown_seconds=cooldown_seconds,
            deterioration_pct=deterioration_pct,
            down_threshold_pct=down_threshold_pct,
            up_threshold_pct=up_threshold_pct,
        )
        if alerts or is_near_threshold(
            quote,
            reference,
            down_threshold_pct=down_threshold_pct,
            up_threshold_pct=up_threshold_pct,
            near_level_pct=near_level_pct,
            near_change_points=near_change_points,
        ):
            fresh_risk_or_near = True
            candidate = now + timedelta(seconds=fast_hold_seconds)
            if fast_until is None or candidate > fast_until:
                fast_until = candidate

    if fast_until is not None:
        provider["fast_until"] = _iso(fast_until)
    created += enqueue_adaptive_plan_reviews(
        state,
        now=now,
        quotes=quotes,
        candidates=candidate_plans,
        confidence_multipliers={
            symbol: assessment.confidence_multiplier
            for symbol, assessment in level2_by_symbol.items()
        },
    )
    created += enqueue_cash_available_candidate_rechecks(
        state,
        now=now,
        quotes=quotes,
        candidates=candidate_plans,
        shadow_state=shadow_state,
    )
    raw_events = [
        event
        for event in state.get("event_ledger", [])[ledger_start:]
        if isinstance(event, MutableMapping)
    ]
    live_holdings = {item.symbol for item in PRIMARY_LIVE_HOLDINGS.instruments}
    created += process_actionable_decisions(
        state,
        now=now,
        raw_events=[
            event
            for event in raw_events
            if str(event.get("symbol") or "") not in (watch_only_symbols | live_holdings)
        ],
        levels=levels,
        shadow_state=shadow_state,
        signal_recorder=shadow_signal_recorder,
    )
    created += process_watch_account_decisions(
        state,
        now=now,
        raw_events=raw_events,
        levels=levels,
        contexts_by_symbol=context_index,
    )
    recorded = now + timedelta(seconds=time.monotonic() - cycle_start)
    for event in state["event_ledger"][ledger_start:]:
        if (event.get("payload") or {}).get("kind") == "trade_decision":
            event["decision_recorded_at"] = recorded.isoformat()
    provider["last_coverage"] = coverage
    provider["last_checked_at"] = _iso(now)
    state["updated_at"] = _iso(now)

    notified = flush_outbox(
        state,
        now=now + timedelta(seconds=time.monotonic() - cycle_start),
        sender=notification_sender,
        position_quantities=_delivery_position_quantities(
            shadow_state,
            private_watch_config,
        ),
    )
    provider_minimum = max(0.0, float(getattr(fetcher, "min_interval_seconds", 0.0)))
    if fresh_risk_or_near:
        # Partial provider degradation must not slow symbols whose own fresh
        # quote is already at/near a risk threshold.
        interval = fast_interval_seconds
    elif degraded:
        interval = degraded_interval_seconds
    elif fast_until is not None and fast_until > now:
        interval = fast_interval_seconds
    else:
        interval = normal_interval_seconds
    interval = max(interval, provider_minimum)
    return CycleResult(
        checked_at=_iso(now),
        active_symbols=canonical,
        quotes=quotes,
        valid_quote_count=len(primary_valid),
        coverage=coverage,
        new_event_count=created,
        pending_event_count=len(state.get("outbox", [])),
        notified_event_count=notified,
        next_interval_seconds=interval,
        degraded=degraded,
        level2_assessments=level2_assessments,
    )


def render_session_report(
    *,
    now: datetime,
    symbols: Sequence[str],
    last_cycle: Optional[CycleResult],
    cycles: int,
    events_created: int,
    events_notified: int,
    pending_events: int,
    provider_status: Optional[Mapping[str, Any]] = None,
) -> str:
    provider_status = provider_status or {}
    reference = provider_status.get("reference_levels") or {}
    level2 = provider_status.get("level2") or {}
    quote_fetcher = provider_status.get("quote_fetcher") or {}
    integration_verification = provider_status.get("integration_verification") or {}
    pushplus_session = provider_status.get("pushplus_session") or {}
    late_schedule = provider_status.get("late_schedule") or {}
    candidate_monitoring = provider_status.get("candidate_plan_monitoring") or {}
    lines = [
        "# 分钟级盘中模拟监控",
        "",
        f"- 更新时间：{_iso(now)}",
        f"- 配置标的：{len(symbols)}",
        f"- 会话循环：{cycles}",
        f"- 产生事件：{events_created}",
        f"- 已推送事件：{events_notified}",
        f"- 待重试事件：{pending_events}",
        f"- 会话状态：{provider_status.get('session_status') or 'running'}",
        (
            f"- 参考位覆盖：{reference.get('covered_symbols', 0)}/"
            f"{reference.get('total_symbols', len(symbols))}"
            f"（{float(reference.get('coverage') or 0):.2%}）"
        ),
        "",
        "> 仅用于模拟监控和人工复核；不连接券商，不自动下单。",
        "",
        "## 数据能力说明",
        "",
        "- 实时价格：A股使用腾讯批量基础行情；港股优先使用已授权的 Longbridge L1，腾讯仅作严格降级。",
        "- 行情时效：提供方时间戳缺失或超过配置的新鲜度阈值时，不生成交易建议。",
        "- 成交量：仅在基础行情字段可用时记录。",
        "- 分时 K 线：本监控尚未采集，不会声称已分析。",
        (
            "- Level-2 盘口："
            + (
                f"已对 {level2.get('usable_symbols', 0)}/"
                f"{level2.get('total_symbols', len(symbols))} 个标的通过授权、"
                "新鲜度和深度完整性校验。"
                if level2.get("usable_symbols")
                else "当前状态 unavailable：没有通过授权、新鲜度和完整性校验的可靠数据；"
                "本监控仅继续使用新鲜基础行情和已落盘的参考位/候选计划，并降低"
                "候选信号置信度。技术、公告、基本面或资金证据只有在上游明确提供"
                "来源与时间戳时才可使用，本轮不会声称已自行采集。"
            )
        ),
        "- 数据等级护栏：L1 永远不会标记或展示为 Level-2。",
    ]
    if reference.get("by_symbol"):
        lines.extend(["", "## 持仓参考位诊断", "",
                      "| 标的 | 状态/原因 | 最近分析时间 | 受影响能力 |",
                      "| --- | --- | --- | --- |"])
        for symbol, detail in reference["by_symbol"].items():
            dates = "; ".join(str(v.get("latest_created_at") or "-")
                              for v in detail.get("sources", {}).values())
            lines.append(f"| {symbol} | {detail.get('status')} / {detail.get('reason') or '-'} | "
                         f"{dates} | {', '.join(detail.get('affected_capabilities', [])) or '-'} |")
        lines.append("")
    if quote_fetcher:
        lines.append(
            "- 港股实时源状态："
            f"Longbridge "
            f"{'已配置' if quote_fetcher.get('longbridge_configured') else '未配置'}；"
            f"实时行情权限 {'已验证' if quote_fetcher.get('hk_realtime_entitled') else '未验证'}；"
            f"最近一轮实时快照覆盖 {quote_fetcher.get('hk_live_snapshot_covered', 0)}/"
            f"{quote_fetcher.get('hk_requested', 0)}。"
        )
        lines.append(
            "- 港股提供方时间戳："
            f"{quote_fetcher.get('hk_provider_timestamped', 0)}/"
            f"{quote_fetcher.get('hk_requested', 0)}；"
            f"本会话完整实时快照轮次 {integration_verification.get('hk_cycles_fully_live', 0)}/"
            f"{integration_verification.get('hk_cycles_checked', 0)}。"
        )
        lines.append(
            "- 港股可用于建议的新鲜成交价："
            f"最近一轮 {quote_fetcher.get('hk_fresh_upgraded', 0)}/"
            f"{quote_fetcher.get('hk_requested', 0)}；"
            f"本会话全数新鲜轮次 {integration_verification.get('hk_cycles_fully_fresh', 0)}/"
            f"{integration_verification.get('hk_cycles_checked', 0)}。"
        )
        inactive_price_count = int(
            integration_verification.get(
                "hk_price_timestamp_stale_observations"
            )
            or 0
        )
        if inactive_price_count:
            lines.append(
                "- 港股无近期成交快照："
                f"{inactive_price_count} 次；实时链路正常，但最新成交时间超过"
                "交易建议阈值，已禁止触发买卖建议，不计作行情源降级。"
            )
        hk_reasons = integration_verification.get("hk_degradation_reasons") or {}
        if isinstance(hk_reasons, Mapping) and hk_reasons:
            lines.append(
                "- 港股行情降级原因："
                + "；".join(
                    f"{reason}={count}"
                    for reason, count in sorted(hk_reasons.items())
                )
            )
        elif int(integration_verification.get("hk_cycles_checked") or 0) > 0:
            lines.append("- 港股行情降级：本会话未发生。")
        lines.append(
            "- Longbridge 会话恢复："
            f"尝试 {int(integration_verification.get('longbridge_recovery_attempts') or 0)} 次；"
            f"成功 {int(integration_verification.get('longbridge_recovery_successes') or 0)} 次；"
            f"失败 {int(integration_verification.get('longbridge_recovery_failures') or 0)} 次；"
            f"认证熔断 {int(integration_verification.get('longbridge_auth_blocks') or 0)} 次。"
        )
        lines.append(
            "- Longbridge 认证状态："
            f"模式={quote_fetcher.get('longbridge_auth_mode') or 'unknown'}；"
            f"缓存来源={quote_fetcher.get('longbridge_oauth_cache_source') or 'unknown'}；"
            f"本场熔断={'是' if quote_fetcher.get('longbridge_auth_blocked') else '否'}；"
            f"原因={quote_fetcher.get('longbridge_auth_block_reason') or '无'}。"
        )
        longbridge_error = quote_fetcher.get("longbridge_last_error") or {}
        if isinstance(longbridge_error, Mapping) and longbridge_error:
            lines.append(
                "- Longbridge 最近错误："
                f"{longbridge_error.get('error_type') or 'unknown'}；"
                f"{longbridge_error.get('error_code') or 'no_code'}；"
                f"{longbridge_error.get('message') or 'no_message'}；"
                f"根因={longbridge_error.get('root_error_type') or 'unknown'}；"
                f"{longbridge_error.get('root_error_code') or 'no_code'}；"
                f"{longbridge_error.get('root_message') or 'no_message'}。"
            )
        lines.append(
            "- 腾讯备用路由（同提供方双入口）："
            f"请求 {int(integration_verification.get('tencent_alternate_route_requests') or 0)} 个标的路由次；"
            f"新鲜恢复 {int(integration_verification.get('tencent_alternate_route_fresh_covered') or 0)}；"
            f"返回价格 {int(integration_verification.get('tencent_route_price_returned') or 0)}；"
            f"带提供方时间戳 {int(integration_verification.get('tencent_route_provider_timestamped') or 0)}；"
            f"陈旧/不可交易 {int(integration_verification.get('tencent_route_stale_or_untradeable') or 0)}；"
            f"缺失 {int(integration_verification.get('tencent_route_missing') or 0)}。"
        )
        lines.append(
            "- 港股新鲜备用行情："
            f"通过同一 90 秒门槛恢复 {int(integration_verification.get('hk_primary_fallback_fresh_covered') or 0)} 个标的次；"
            "延迟行情仍保持拦截。"
        )
        lines.append(
            "- PRIMARY/交易日历降级："
            f"PRIMARY={int(integration_verification.get('primary_degraded_cycles') or 0)} 轮；"
            f"交易日历={int(integration_verification.get('calendar_degraded_cycles') or 0)} 轮。"
        )
        signal_failures = int(
            integration_verification.get("signal_persist_failures") or 0
        )
        lines.append(f"- 模拟信号落盘失败：{signal_failures} 次。")
    if pushplus_session:
        push_status = str(pushplus_session.get("status") or "unknown")
        if push_status == "actionable_sent":
            push_text = (
                "明确买卖建议已发送 "
                f"{int(pushplus_session.get('actionable_sent') or 0)} 条"
            )
        elif push_status in {"send_failed", "pending_retry"}:
            push_text = (
                "发送失败，待重试 "
                f"{int(pushplus_session.get('pending_actionable') or 0)} 条买卖建议、"
                f"{int(pushplus_session.get('pending_system') or 0)} 条系统通知"
            )
        elif push_status == "not_configured":
            push_text = "未配置 PushPlus"
        else:
            push_text = "无有效买卖动作，未发送交易建议"
        if int(pushplus_session.get("system_sent") or 0) > 0:
            push_text += (
                f"；另发送系统通知 {int(pushplus_session.get('system_sent') or 0)} 条"
            )
        lines.append(f"- PushPlus 结果：{push_text}。")
    level2_statuses = level2.get("statuses") or {}
    if isinstance(level2_statuses, Mapping) and level2_statuses:
        lines.append(
            "- Level-2 状态计数："
            + "；".join(
                f"{status}={count}"
                for status, count in sorted(level2_statuses.items())
            )
        )
    assessments = level2.get("assessments") or {}
    reason_counts: Dict[str, int] = {}
    if isinstance(assessments, Mapping):
        for assessment in assessments.values():
            if not isinstance(assessment, Mapping):
                continue
            for reason in assessment.get("reason_codes") or []:
                text = str(reason or "").strip()
                if text:
                    reason_counts[text] = reason_counts.get(text, 0) + 1
    if reason_counts:
        lines.append(
            "- Level-2 降级原因："
            + "；".join(
                f"{reason}={count}" for reason, count in sorted(reason_counts.items())
            )
        )
    if candidate_monitoring:
        fingerprint = str(
            candidate_monitoring.get("active_content_fingerprint") or ""
        )
        lines.extend(
            [
                "",
                "## 候选计划热加载",
                "",
                (
                    "- 当前计划："
                    f"{int(candidate_monitoring.get('plan_count') or 0)} 个；"
                    "可信扫描候选 "
                    f"{int(candidate_monitoring.get('trusted_scan_plan_count') or 0)} 个；"
                    "固定观察 "
                    f"{int(candidate_monitoring.get('fixed_watch_plan_count') or 0)} 个。"
                ),
                (
                    "- 热加载："
                    f"检查 {int(candidate_monitoring.get('hot_reload_checks') or 0)} 次；"
                    f"应用 {int(candidate_monitoring.get('hot_reload_applied') or 0)} 次；"
                    f"忽略 {int(candidate_monitoring.get('hot_reload_ignored') or 0)} 次；"
                    "安全清空 "
                    f"{int(candidate_monitoring.get('hot_reload_fail_closed') or 0)} 次。"
                ),
                (
                    "- 最近状态："
                    f"{candidate_monitoring.get('last_reload_status') or 'unknown'}；"
                    f"原因={candidate_monitoring.get('last_reload_reason') or '无'}。"
                ),
                (
                    "- 扫描版本："
                    f"generated_at={candidate_monitoring.get('scan_generated_at') or '-'}；"
                    f"fingerprint={fingerprint[:12] or '-'}。"
                ),
            ]
        )
        extra_symbols = candidate_monitoring.get("extra_symbols") or []
        if isinstance(extra_symbols, Sequence) and not isinstance(
            extra_symbols, (str, bytes)
        ):
            lines.append(
                "- 盘中新增监控："
                f"{len(extra_symbols)}/"
                f"{int(candidate_monitoring.get('extra_symbol_limit') or 0)} 个。"
            )
    if late_schedule:
        lines.extend(
            [
                "",
                "## 调度时效",
                "",
                "- 本轮未抓取盘中行情：外部 dispatch 到达时，目标交易时段已经结束。",
                f"- 实际到达：{late_schedule.get('observed_at') or '-'}",
                f"- 目标结束：{late_schedule.get('intended_end_at') or '-'}",
                f"- 超时秒数：{float(late_schedule.get('delay_seconds') or 0):.0f}",
                "- 处理：保留既有状态，不补造历史盘中数据，也不发送买卖信号。",
            ]
        )
    if last_cycle is not None:
        primary_coverage = (
            provider_status.get("coverage_by_account_layer", {}).get(
                "PRIMARY_PORTFOLIO", {}
            )
        )
        primary_total = int(
            primary_coverage.get("total", last_cycle.valid_quote_count)
        )
        lines.extend(
            [
                "",
                "## 最近一轮",
                "",
                f"- 开市标的：{len(last_cycle.active_symbols)}",
                (
                    f"- PRIMARY有效行情：{last_cycle.valid_quote_count}/"
                    f"{primary_total}（{last_cycle.coverage:.2%}）"
                ),
                f"- 下一轮间隔：{last_cycle.next_interval_seconds:.0f} 秒",
                f"- 数据源降级：{'是' if last_cycle.degraded else '否'}",
                (
                    f"- Level-2 有效覆盖："
                    f"{sum(1 for item in last_cycle.level2_assessments if item.status == LEVEL2_AVAILABLE)}"
                    f"/{len(last_cycle.level2_assessments)}"
                ),
            ]
        )
    return "\n".join(lines).rstrip() + "\n"


def _write_report(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _notify_shadow_scorecard(
    shadow_state: MutableMapping[str, Any],
    *,
    now: datetime,
    sender: Callable[..., bool],
) -> bool:
    daily_nav = shadow_state.get("daily_nav") or []
    if not daily_nav:
        return False
    notifications = shadow_state.setdefault("scorecard_notifications", {})
    for item in daily_nav:
        trade_date = str(item.get("trade_date") or "")
        notifications.setdefault(trade_date, {"status": "pending", "attempts": 0})

    for item in daily_nav:
        trade_date = str(item.get("trade_date") or "")
        notification = notifications[trade_date]
        if notification.get("status") == "sent":
            continue
        try:
            sent = bool(
                sender(
                    title=f"策略 vs 死拿每日成绩单 - {trade_date}",
                    content=render_shadow_scorecard(
                        shadow_state, trade_date=trade_date
                    ),
                )
            )
        except Exception as exc:
            print(
                f"A/B 每日成绩单 PushPlus 异常，保留状态下次重试: {exc}",
                file=sys.stderr,
            )
            sent = False
        notification["attempts"] = int(notification.get("attempts") or 0) + 1
        notification["last_attempt_at"] = _iso(now)
        if not sent:
            return False
        notification["status"] = "sent"
        notification["sent_at"] = _iso(now)
    return True


def _merge_candidate_plan_sources(
    scanner_plans: Sequence[Mapping[str, Any]],
    fixed_watch_plans: Sequence[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    """Prefer the current trusted scan over the fixed-watch fallback."""

    merged = [dict(candidate) for candidate in scanner_plans]
    seen: set[str] = set()
    for candidate in merged:
        try:
            seen.add(
                canonical_symbol(
                    str(candidate.get("symbol") or candidate.get("code") or "")
                )
            )
        except Exception:
            continue
    for candidate in fixed_watch_plans:
        try:
            symbol = canonical_symbol(
                str(candidate.get("symbol") or candidate.get("code") or "")
            )
        except Exception:
            continue
        if symbol in seen:
            continue
        merged.append(dict(candidate))
        seen.add(symbol)
    return merged


def _extra_candidate_symbols(
    candidate_plans: Sequence[Mapping[str, Any]],
    configured_symbols: Sequence[str],
) -> List[str]:
    extras: List[str] = []
    configured = set(configured_symbols)
    for candidate in candidate_plans:
        try:
            symbol = canonical_symbol(
                str(candidate.get("symbol") or candidate.get("code") or "")
            )
        except Exception:
            continue
        if symbol and symbol not in configured and symbol not in extras:
            extras.append(symbol)
        if len(extras) >= MAX_EXTRA_CANDIDATE_SYMBOLS:
            break
    return extras


def _session_symbol_universe(
    *,
    configured_symbols: Sequence[str],
    extra_candidates: Sequence[str],
    shadow_symbols: Sequence[str],
) -> List[str]:
    return list(
        dict.fromkeys(
            [
                *PRIMARY_SYMBOLS,
                *configured_symbols,
                *account_quote_symbols(),
                *extra_candidates,
                *shadow_symbols,
            ]
        )
    )


def run_session(
    *,
    stocks: str,
    end_at: datetime,
    database_path: Path,
    state_path: Path,
    report_path: Path,
    candidate_plans_path: Optional[Path] = None,
    shadow_state_path: Optional[Path] = None,
    shadow_report_path: Optional[Path] = None,
    shadow_initial_portfolio_json: Optional[str] = None,
    fetcher: Any = None,
    level2_adapter: Optional[Level2DataAdapter] = None,
    phase_resolver: Callable[[str, datetime], str] = default_phase_resolver,
    clock: Callable[[], datetime] = lambda: datetime.now(SHANGHAI_TZ),
    sleeper: Callable[[float], None] = time.sleep,
    notification_sender: Callable[..., bool] = _default_notification_sender,
    normal_interval_seconds: float = DEFAULT_NORMAL_INTERVAL_SECONDS,
    fast_interval_seconds: float = DEFAULT_FAST_INTERVAL_SECONDS,
    degraded_interval_seconds: float = DEFAULT_DEGRADED_INTERVAL_SECONDS,
    freshness_seconds: float = DEFAULT_FRESHNESS_SECONDS,
    min_quote_coverage: float = DEFAULT_MIN_QUOTE_COVERAGE,
    down_threshold_pct: float = 3.0,
    up_threshold_pct: float = 5.0,
    near_level_pct: float = DEFAULT_NEAR_LEVEL_PCT,
    near_change_points: float = DEFAULT_NEAR_CHANGE_POINTS,
    fast_hold_seconds: float = DEFAULT_FAST_HOLD_SECONDS,
    low_coverage_limit: int = DEFAULT_LOW_COVERAGE_LIMIT,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    deterioration_pct: float = DEFAULT_DETERIORATION_PCT,
    max_cycles: int = 0,
    late_start_policy: str = "error",
) -> SessionResult:
    configured_symbols = normalize_stock_list(stocks)
    if not configured_symbols:
        raise SessionError("股票列表为空")
    if end_at.tzinfo is None:
        end_at = end_at.replace(tzinfo=SHANGHAI_TZ)
    end_at = end_at.astimezone(SHANGHAI_TZ)
    if normal_interval_seconds <= 0 or fast_interval_seconds <= 0:
        raise SessionError("监控间隔必须大于零")
    if not 0 <= min_quote_coverage <= 1:
        raise SessionError("最低行情覆盖率必须在 0 到 1 之间")
    if low_coverage_limit < 1:
        raise SessionError("连续低覆盖轮数必须至少为 1")
    if late_start_policy not in {"error", "skip"}:
        raise SessionError("late_start_policy 必须是 error 或 skip")

    started = clock().astimezone(SHANGHAI_TZ)
    private_watch_config: Dict[str, Any] = {}
    try:
        # Keep private sizes in memory only so a Push can state a concrete
        # quantity.  They are never copied into state, reports or artifacts.
        private_watch_config = load_private_watch_config()
    except ValueError:
        # A malformed optional side-account payload must never block PRIMARY.
        # Ignore its private fields without echoing any payload value.
        print(
            "::warning::旁路观察账户私密配置无效；本轮忽略私密字段，PRIMARY继续",
            file=sys.stderr,
        )
    shadow_state: Optional[MutableMapping[str, Any]] = None
    if shadow_state_path is not None:
        try:
            # Legacy argument retained for API compatibility only. PRIMARY is
            # restore-only and must never consume an initialization payload.
            shadow_state = load_or_initialize_shadow(
                shadow_state_path,
                None,
                started,
            )
        except ShadowExperimentError as exc:
            raise SessionError(f"A/B 影子账户状态无效: {exc}") from exc
    if end_at <= started:
        if late_start_policy == "error":
            raise SessionError(
                f"监控时段已过期：当前 {_iso(started)}，结束时间 {_iso(end_at)}"
            )
        state = load_state_v2(state_path, now=started)
        provider = state.setdefault("provider", {})
        _initialize_pushplus_session(state, now=started)
        provider["integration_verification"] = {
            "started_at": _iso(started),
            "hk_cycles_checked": 0,
            "hk_cycles_fully_live": 0,
            "hk_cycles_fully_fresh": 0,
            "hk_degraded_cycles": 0,
            "hk_degradation_reasons": {},
            "hk_price_timestamp_stale_observations": 0,
            "longbridge_recovery_attempts": 0,
            "longbridge_recovery_successes": 0,
            "longbridge_recovery_failures": 0,
            "longbridge_auth_blocks": 0,
            "longbridge_auth_block_reason": "",
            "hk_primary_fallback_fresh_covered": 0,
            "tencent_alternate_route_requests": 0,
            "tencent_alternate_route_fresh_covered": 0,
            "tencent_route_price_returned": 0,
            "tencent_route_provider_timestamped": 0,
            "tencent_route_stale_or_untradeable": 0,
            "tencent_route_missing": 0,
            "primary_fallback_requests": 0,
            "primary_fallback_covered": 0,
            "primary_degraded_cycles": 0,
            "calendar_degraded_cycles": 0,
            "signal_persist_failures": 0,
            "signal_persist_failure_reasons": {},
        }
        delay_seconds = max(0.0, (started - end_at).total_seconds())
        provider["session_status"] = "late_schedule_skipped"
        provider["late_schedule"] = {
            "session": (
                "morning"
                if end_at.timetz().replace(tzinfo=None) <= datetime_time(12, 2)
                else "afternoon"
            ),
            "observed_at": _iso(started),
            "intended_end_at": _iso(end_at),
            "delay_seconds": delay_seconds,
            "policy": "skip_without_backfill",
        }
        notified = 0
        created = 0
        session_name = str(provider["late_schedule"]["session"])
        notification_key = f"{started.date().isoformat()}:{session_name}"
        notification_states = provider.get("late_schedule_notifications")
        if not isinstance(notification_states, MutableMapping):
            notification_states = {}
            provider["late_schedule_notifications"] = notification_states
        notification_state = notification_states.get(notification_key)
        pending_ids = {
            str(event.get("event_id") or "")
            for event in state.get("outbox", [])
            if event.get("condition") == "schedule_late"
            and event.get("schedule_key") == notification_key
        }
        should_queue = not isinstance(notification_state, MutableMapping) or (
            notification_state.get("status") != "sent"
            and str(notification_state.get("event_id") or "") not in pending_ids
        )
        if should_queue:
            event = _queue_event(
                state,
                now=started,
                symbol="SYSTEM",
                name=f"{session_name} 盘中监控",
                condition="schedule_late",
                transition="missed",
                severity="warning",
                price=None,
                change_pct=None,
                reference_price=None,
                message=(
                    f"外部 dispatch 在目标结束时间 {_iso(end_at)} 之后"
                    f" {delay_seconds / 60:.0f} 分钟才到达；本轮已安全跳过，"
                    "没有补造盘中数据，也没有产生买卖信号。"
                ),
                payload={
                    "signal_time": _iso(started),
                    "quote_time": None,
                    "data_quality": "scheduler_missed",
                    "intended_end_at": _iso(end_at),
                },
                decision_result="push_scheduler_missed_once",
            )
            event["schedule_key"] = notification_key
            notification_state = {
                "status": "pending",
                "event_id": event["event_id"],
                "queued_at": _iso(started),
            }
            notification_states[notification_key] = notification_state
            created = 1
            for stale_key in sorted(notification_states)[:-20]:
                notification_states.pop(stale_key, None)
        event_id = str(notification_state.get("event_id") or "")
        notified = flush_outbox(
            state,
            now=started,
            sender=notification_sender,
            event_predicate=lambda event: (
                event.get("condition") == "schedule_late"
                and event.get("schedule_key") == notification_key
            ),
        )
        event_pending = any(
            str(event.get("event_id") or "") == event_id
            for event in state.get("outbox", [])
        )
        if event_id and not event_pending:
            notification_state["status"] = "sent"
            notification_state["notified_at"] = _iso(started)
        _refresh_pushplus_session(state)
        pushplus_session = provider.get("pushplus_session")
        if isinstance(pushplus_session, MutableMapping):
            pushplus_session["ended_at"] = _iso(started)
        verification = provider.get("integration_verification")
        if isinstance(verification, MutableMapping):
            verification["ended_at"] = _iso(started)
        state["updated_at"] = _iso(started)
        if shadow_state is not None and shadow_state_path is not None:
            record_shadow_status(
                shadow_state,
                "scheduler_missed",
                now=started,
                reason="target_session_arrived_after_end_without_backfill",
                details={"intended_end_at": _iso(end_at), "session": session_name},
            )
            save_shadow_state(shadow_state_path, shadow_state)
            if shadow_report_path is not None:
                _write_report(shadow_report_path, render_shadow_scorecard(shadow_state))
        save_state_v2(state_path, state)
        _write_report(
            report_path,
            render_session_report(
                now=started,
                symbols=configured_symbols,
                last_cycle=None,
                cycles=0,
                events_created=created,
                events_notified=notified,
                pending_events=len(state.get("outbox", [])),
                provider_status=provider,
            ),
        )
        return SessionResult(
            started_at=_iso(started),
            ended_at=_iso(started),
            cycles=0,
            quote_cycles=0,
            events_created=created,
            events_notified=notified,
            final_pending_events=len(state.get("outbox", [])),
            termination_reason="late_schedule_skipped",
            state_path=state_path,
            report_path=report_path,
        )

    candidate_file_snapshot = read_candidate_plan_snapshot(
        candidate_plans_path, now=started
    )
    scanner_candidate_plans = list(candidate_file_snapshot.plans)
    if candidate_file_snapshot.scan_artifact:
        scanner_candidate_plans = _check_overnight_membership(
            scanner_candidate_plans, candidate_file_snapshot.generated_at, started)
    fixed_watch_candidate_plans = load_fixed_watch_candidate_plans(
        database_path,
        now=started,
    )
    candidate_plans = _merge_candidate_plan_sources(
        scanner_candidate_plans, fixed_watch_candidate_plans
    )
    extra_candidates = _extra_candidate_symbols(candidate_plans, configured_symbols)
    shadow_symbols: List[str] = []
    if shadow_state is not None:
        shadow_symbols.extend(shadow_initial_symbols(shadow_state))
        shadow_positions = (
            shadow_state.get("strategy_shadow_portfolio", {}).get("positions", {})
        )
        shadow_symbols.extend(str(symbol) for symbol in shadow_positions)
    # PRIMARY is always first.  Side accounts share one deduplicated quote
    # request but never become PRIMARY A/B positions or coverage denominators.
    symbols = _session_symbol_universe(
        configured_symbols=configured_symbols,
        extra_candidates=extra_candidates,
        shadow_symbols=shadow_symbols,
    )

    state = load_state_v2(state_path, now=started)
    clear_removed_adaptive_plan_reviews(
        state,
        now=started,
        candidates=candidate_plans,
    )
    reference_details: Dict[str, Any] = {}
    levels = load_reference_levels_batch(database_path, symbols, now=started, diagnostics=reference_details)
    primary_reference_symbols = list(PRIMARY_SYMBOLS)
    covered_references = sum(
        1
        for symbol in primary_reference_symbols
        for reference in (levels.get(symbol, ReferenceLevels()),)
        if reference.stop_loss is not None or reference.target_price is not None
    )
    reference_summary = {
        "database_available": database_path.exists(),
        "covered_symbols": covered_references,
        "total_symbols": len(primary_reference_symbols),
        "coverage": (
            covered_references / len(primary_reference_symbols)
            if primary_reference_symbols
            else 0.0
        ),
        "scope": "PRIMARY_PORTFOLIO_only",
        "max_age_days": DEFAULT_REFERENCE_SIGNAL_MAX_AGE_DAYS,
        "by_symbol": {symbol: reference_details.get(symbol, {}) for symbol in primary_reference_symbols},
        "status": (
            "available"
            if covered_references == len(primary_reference_symbols)
            else "partial"
            if covered_references
            else "unavailable"
        ),
    }
    provider = state.setdefault("provider", {})
    provider.pop("late_schedule", None)
    _initialize_pushplus_session(state, now=started)
    provider["integration_verification"] = {
        "started_at": _iso(started),
        "hk_cycles_checked": 0,
        "hk_cycles_fully_live": 0,
        "hk_cycles_fully_fresh": 0,
        "hk_degraded_cycles": 0,
        "hk_degradation_reasons": {},
        "hk_price_timestamp_stale_observations": 0,
        "longbridge_recovery_attempts": 0,
        "longbridge_recovery_successes": 0,
        "longbridge_recovery_failures": 0,
        "longbridge_auth_blocks": 0,
        "longbridge_auth_block_reason": "",
        "hk_primary_fallback_fresh_covered": 0,
        "tencent_alternate_route_requests": 0,
        "tencent_alternate_route_fresh_covered": 0,
        "tencent_route_price_returned": 0,
        "tencent_route_provider_timestamped": 0,
        "tencent_route_stale_or_untradeable": 0,
        "tencent_route_missing": 0,
        "primary_fallback_requests": 0,
        "primary_fallback_covered": 0,
        "primary_degraded_cycles": 0,
        "calendar_degraded_cycles": 0,
        "signal_persist_failures": 0,
        "signal_persist_failure_reasons": {},
    }
    provider["reference_levels"] = reference_summary
    provider["candidate_plan_monitoring"] = {
        "path": str(candidate_plans_path) if candidate_plans_path else "",
        "plan_count": len(candidate_plans),
        "trusted_scan_plan_count": len(scanner_candidate_plans),
        "fixed_watch_plan_count": len(fixed_watch_candidate_plans),
        "extra_symbols": extra_candidates,
        "extra_symbol_limit": MAX_EXTRA_CANDIDATE_SYMBOLS,
        "hot_reload_checks": 0,
        "hot_reload_applied": 0,
        "hot_reload_ignored": 0,
        "hot_reload_fail_closed": 0,
        "last_reload_status": candidate_file_snapshot.status,
        "last_reload_reason": candidate_file_snapshot.reason,
        "requires_scan_artifact": (
            candidate_file_snapshot.status != "local_watchlist"
        ),
        "active_content_fingerprint": candidate_file_snapshot.content_fingerprint,
        "scan_generated_at": (
            _iso(candidate_file_snapshot.generated_at)
            if candidate_file_snapshot.generated_at is not None
            else ""
        ),
    }
    provider.setdefault(
        "data_capabilities",
        {
            "realtime_price": "available_when_fresh",
            "provider_timestamp": "required",
            "volume": "available_when_provider_supplies",
            "intraday_kline": "not_collected_by_this_monitor",
            "level2_order_book": "unavailable",
        },
    )
    if covered_references == 0:
        _queue_reference_health_event(
            state,
            now=started,
            covered_count=0,
            total_count=len(primary_reference_symbols),
            database_available=database_path.exists(),
        )
    else:
        if provider.get("reference_alert_active"):
            _cancel_outbox_events(
                state,
                now=started,
                predicate=lambda event: (
                    event.get("symbol") == "SYSTEM"
                    and event.get("condition") == "reference_data_quality"
                ),
                reason="reference_levels_recovered_before_delivery",
            )
        provider["reference_alert_active"] = False

    quote_fetcher = fetcher or DecisionQuoteFetcher(
        freshness_seconds=freshness_seconds
    )
    depth_adapter = level2_adapter or Level2DataAdapter()
    cycles = 0
    quote_cycles = 0
    created_total = 0
    notified_total = 0
    last_cycle: Optional[CycleResult] = None
    termination_reason = "end_at"
    observed_candidate_fingerprints = {
        candidate_file_snapshot.content_fingerprint
    } if candidate_file_snapshot.content_fingerprint else set()
    last_trusted_scan_generated_at = (
        candidate_file_snapshot.generated_at
        if candidate_file_snapshot.status == "trusted"
        else None
    )
    hot_reload_requires_scan_artifact = (
        candidate_file_snapshot.status != "local_watchlist"
    )

    while True:
        now = clock().astimezone(SHANGHAI_TZ)
        if now >= end_at or (max_cycles and cycles >= max_cycles):
            termination_reason = "max_cycles" if max_cycles and cycles >= max_cycles else "end_at"
            break
        monitoring = provider.get("candidate_plan_monitoring")
        if candidate_plans_path is not None and isinstance(
            monitoring, MutableMapping
        ):
            monitoring["hot_reload_checks"] = int(
                monitoring.get("hot_reload_checks") or 0
            ) + 1
            refreshed = read_candidate_plan_snapshot(candidate_plans_path, now=now)
            fingerprint = refreshed.content_fingerprint
            if fingerprint and fingerprint not in observed_candidate_fingerprints:
                observed_candidate_fingerprints.add(fingerprint)
                generated_at = refreshed.generated_at
                demonstrably_older = bool(
                    generated_at is not None
                    and last_trusted_scan_generated_at is not None
                    and generated_at <= last_trusted_scan_generated_at
                )
                if demonstrably_older:
                    monitoring["hot_reload_ignored"] = int(
                        monitoring.get("hot_reload_ignored") or 0
                    ) + 1
                    monitoring["last_reload_status"] = "ignored_out_of_order"
                    monitoring["last_reload_reason"] = (
                        "scan_generated_at_not_newer_than_active"
                    )
                else:
                    trusted_refresh = bool(
                        refreshed.status == "trusted"
                        or (
                            refreshed.status == "local_watchlist"
                            and not hot_reload_requires_scan_artifact
                        )
                    )
                    reload_reason = refreshed.reason
                    if (
                        not trusted_refresh
                        and refreshed.status == "local_watchlist"
                        and hot_reload_requires_scan_artifact
                    ):
                        reload_reason = "scan_artifact_required_for_hot_reload"
                    scanner_candidate_plans = (
                        list(refreshed.plans) if trusted_refresh else []
                    )
                    if trusted_refresh and refreshed.scan_artifact:
                        scanner_candidate_plans = _check_overnight_membership(
                            scanner_candidate_plans, refreshed.generated_at, now)
                    candidate_plans = _merge_candidate_plan_sources(
                        scanner_candidate_plans, fixed_watch_candidate_plans
                    )
                    extra_candidates = _extra_candidate_symbols(
                        candidate_plans, configured_symbols
                    )
                    symbols = _session_symbol_universe(
                        configured_symbols=configured_symbols,
                        extra_candidates=extra_candidates,
                        shadow_symbols=shadow_symbols,
                    )
                    cleared = clear_removed_adaptive_plan_reviews(
                        state,
                        now=now,
                        candidates=candidate_plans,
                    )
                    monitoring["hot_reload_applied"] = int(
                        monitoring.get("hot_reload_applied") or 0
                    ) + 1
                    if not trusted_refresh:
                        monitoring["hot_reload_fail_closed"] = int(
                            monitoring.get("hot_reload_fail_closed") or 0
                        ) + 1
                    if refreshed.status == "trusted":
                        last_trusted_scan_generated_at = generated_at
                        hot_reload_requires_scan_artifact = True
                    monitoring.update(
                        {
                            "plan_count": len(candidate_plans),
                            "trusted_scan_plan_count": len(
                                scanner_candidate_plans
                            ),
                            "extra_symbols": extra_candidates,
                            "last_reload_status": (
                                "applied"
                                if trusted_refresh
                                else "fail_closed"
                            ),
                            "last_reload_reason": reload_reason,
                            "requires_scan_artifact": (
                                hot_reload_requires_scan_artifact
                            ),
                            "last_reload_cleared_reviews": cleared,
                            "active_content_fingerprint": fingerprint,
                            "scan_generated_at": (
                                _iso(generated_at)
                                if generated_at is not None
                                else ""
                            ),
                        }
                    )
        phases = market_phases_at(symbols, now, phase_resolver)
        provider["market_phases"] = phases
        phase_values = set(phases.values())
        if phase_values and phase_values == {"non_trading"}:
            termination_reason = "all_markets_non_trading"
            provider["session_status"] = termination_reason
            state["updated_at"] = _iso(now)
            save_state_v2(state_path, state)
            if shadow_state is not None and shadow_state_path is not None:
                save_shadow_state(shadow_state_path, shadow_state)
                if shadow_report_path is not None:
                    _write_report(shadow_report_path, render_shadow_scorecard(shadow_state))
            _write_report(
                report_path,
                render_session_report(
                    now=now,
                    symbols=symbols,
                    last_cycle=last_cycle,
                    cycles=cycles,
                    events_created=created_total,
                    events_notified=notified_total,
                    pending_events=len(state.get("outbox", [])),
                    provider_status=provider,
                ),
            )
            break
        if phase_values and phase_values.issubset({"non_trading", "unknown"}) and (
            "unknown" in phase_values
        ):
            termination_reason = "calendar_unknown_no_open_market"
            provider["session_status"] = termination_reason
            provider["calendar_degraded"] = True
            verification = provider.get("integration_verification")
            if isinstance(verification, MutableMapping):
                verification["calendar_degraded_cycles"] = int(
                    verification.get("calendar_degraded_cycles") or 0
                ) + 1
            state["updated_at"] = _iso(now)
            save_state_v2(state_path, state)
            if shadow_state is not None and shadow_state_path is not None:
                record_shadow_status(
                    shadow_state,
                    "data_unavailable",
                    now=now,
                    reason="calendar_unknown_no_open_market",
                )
                save_shadow_state(shadow_state_path, shadow_state)
                if shadow_report_path is not None:
                    _write_report(shadow_report_path, render_shadow_scorecard(shadow_state))
            _write_report(
                report_path,
                render_session_report(
                    now=now,
                    symbols=symbols,
                    last_cycle=last_cycle,
                    cycles=cycles,
                    events_created=created_total,
                    events_notified=notified_total,
                    pending_events=len(state.get("outbox", [])),
                    provider_status=provider,
                ),
            )
            break
        provider["calendar_degraded"] = "unknown" in phase_values
        if provider["calendar_degraded"]:
            verification = provider.get("integration_verification")
            if isinstance(verification, MutableMapping):
                verification["calendar_degraded_cycles"] = int(
                    verification.get("calendar_degraded_cycles") or 0
                ) + 1
        active = [
            canonical_symbol(symbol)
            for symbol in symbols
            if phases.get(market_for_symbol(symbol)) in _OPEN_PHASES
        ]
        cycles += 1
        interval = normal_interval_seconds
        if active:
            last_cycle = run_cycle(
                symbols=active,
                primary_symbols=[
                    symbol for symbol in active if symbol in set(PRIMARY_SYMBOLS)
                ],
                state=state,
                levels=levels,
                fetcher=quote_fetcher,
                now=now,
                min_quote_coverage=min_quote_coverage,
                down_threshold_pct=down_threshold_pct,
                up_threshold_pct=up_threshold_pct,
                near_level_pct=near_level_pct,
                near_change_points=near_change_points,
                fast_hold_seconds=fast_hold_seconds,
                normal_interval_seconds=normal_interval_seconds,
                fast_interval_seconds=fast_interval_seconds,
                degraded_interval_seconds=degraded_interval_seconds,
                low_coverage_limit=low_coverage_limit,
                cooldown_seconds=cooldown_seconds,
                deterioration_pct=deterioration_pct,
                candidate_plans=candidate_plans,
                level2_adapter=depth_adapter,
                notification_sender=notification_sender,
                shadow_state=shadow_state,
                shadow_signal_recorder=(
                    record_shadow_signal if shadow_state is not None else None
                ),
                shadow_freshness_seconds=freshness_seconds,
                private_watch_config=private_watch_config,
            )
            quote_cycles += 1
            created_total += last_cycle.new_event_count
            notified_total += last_cycle.notified_event_count
            interval = last_cycle.next_interval_seconds
        else:
            # Markets are closed/lunching/unknown.  Pending outbox events are
            # still retried without fetching prices.
            notified_total += flush_outbox(
                state,
                now=now,
                sender=notification_sender,
                position_quantities=_delivery_position_quantities(
                    shadow_state,
                    private_watch_config,
                ),
            )
            state["updated_at"] = _iso(now)

        save_state_v2(state_path, state)
        if shadow_state is not None and shadow_state_path is not None:
            save_shadow_state(shadow_state_path, shadow_state)
            if shadow_report_path is not None:
                _write_report(shadow_report_path, render_shadow_scorecard(shadow_state))
        _write_report(
            report_path,
            render_session_report(
                now=now,
                symbols=symbols,
                last_cycle=last_cycle,
                cycles=cycles,
                events_created=created_total,
                events_notified=notified_total,
                pending_events=len(state.get("outbox", [])),
                provider_status=provider,
            ),
        )
        if max_cycles and cycles >= max_cycles:
            termination_reason = "max_cycles"
            break
        remaining = max(0.0, (end_at - clock().astimezone(SHANGHAI_TZ)).total_seconds())
        if remaining <= 0:
            break
        sleeper(min(interval, remaining))

    ended = clock().astimezone(SHANGHAI_TZ)
    provider["session_status"] = termination_reason
    _refresh_pushplus_session(state)
    pushplus_session = provider.get("pushplus_session")
    if isinstance(pushplus_session, MutableMapping):
        pushplus_session["ended_at"] = _iso(ended)
    verification = provider.get("integration_verification")
    if isinstance(verification, MutableMapping):
        verification["ended_at"] = _iso(ended)
    state["updated_at"] = _iso(ended)
    if shadow_state is not None and shadow_state_path is not None:
        if (
            ended.date().isoformat() > SHADOW_BASELINE_DATE
            and ended.timetz().replace(tzinfo=None) >= datetime_time(16, 0)
        ):
            strategy_positions = (
                shadow_state.get("strategy_shadow_portfolio", {}).get("positions", {})
            )
            closing_symbols = list(
                dict.fromkeys(
                    [*shadow_initial_symbols(shadow_state), *strategy_positions.keys()]
                )
            )
            closing_quotes: Dict[str, Any] = dict(
                shadow_state.get("strategy_shadow_portfolio", {}).get(
                    "latest_quotes", {}
                )
            )
            try:
                fetched_close = quote_fetcher.fetch(closing_symbols, now=ended)
                closing_quotes.update(fetched_close)
            except Exception as exc:
                record_shadow_status(
                    shadow_state,
                    "data_unavailable",
                    now=ended,
                    reason="closing_quote_fetch_failed",
                    details={"error_type": type(exc).__name__},
                )
            execute_shadow_pending(
                shadow_state,
                {
                    symbol: quote
                    for symbol, quote in closing_quotes.items()
                    if symbol
                    not in (set(watch_contexts_by_symbol()) - set(PRIMARY_SYMBOLS))
                },
                now=ended,
                freshness_seconds=freshness_seconds,
                session_closed=True,
            )
            record_shadow_daily_nav(
                shadow_state,
                ended.date().isoformat(),
                closing_quotes,
                recorded_at=ended,
            )
            _notify_shadow_scorecard(
                shadow_state,
                now=ended,
                sender=notification_sender,
            )
        save_shadow_state(shadow_state_path, shadow_state)
        if shadow_report_path is not None:
            _write_report(shadow_report_path, render_shadow_scorecard(shadow_state))
    save_state_v2(state_path, state)
    _write_report(
        report_path,
        render_session_report(
            now=ended,
            symbols=symbols,
            last_cycle=last_cycle,
            cycles=cycles,
            events_created=created_total,
            events_notified=notified_total,
            pending_events=len(state.get("outbox", [])),
            provider_status=provider,
        ),
    )
    return SessionResult(
        started_at=_iso(started),
        ended_at=_iso(ended),
        cycles=cycles,
        quote_cycles=quote_cycles,
        events_created=created_total,
        events_notified=notified_total,
        final_pending_events=len(state.get("outbox", [])),
        termination_reason=termination_reason,
        state_path=state_path,
        report_path=report_path,
    )


def resolve_session_end(now: datetime, session: str) -> datetime:
    local = now.astimezone(SHANGHAI_TZ)
    normalized = session.strip().lower()
    if normalized == "auto":
        # 12:02–12:29 used to select an already-expired morning window and
        # return a misleading zero-loop success.
        normalized = "morning" if local.time() < datetime_time(12, 2) else "afternoon"
    end_time = {
        "morning": datetime_time(12, 2),
        "afternoon": datetime_time(16, 2),
    }.get(normalized)
    if end_time is None:
        raise SessionError("session 必须是 auto、morning 或 afternoon")
    return datetime.combine(local.date(), end_time, tzinfo=SHANGHAI_TZ)


def _positive_number(raw: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("必须是数字") from exc
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError("必须是大于零的有限数字")
    return value


def _coverage(raw: str) -> float:
    value = _finite_float(raw)
    if value is None or not 0 <= value <= 1:
        raise argparse.ArgumentTypeError("必须在 0 到 1 之间")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stocks", required=True, help="逗号或空格分隔的 A/H 股票代码")
    parser.add_argument(
        "--session",
        choices=("auto", "morning", "afternoon"),
        default="auto",
    )
    parser.add_argument("--db", type=Path, default=Path("data/stock_analysis.db"))
    parser.add_argument(
        "--state", type=Path, default=Path("data/intraday/session_state.json")
    )
    parser.add_argument(
        "--report", type=Path, default=Path("reports/intraday_session.md")
    )
    parser.add_argument(
        "--candidate-plans",
        type=Path,
        default=None,
        help="可选：只读 simulation/watchlist 候选计划 JSON",
    )
    parser.add_argument(
        "--shadow-state",
        type=Path,
        default=None,
        help="可选：加密运行环境中解密后的 A/B 影子账户状态路径",
    )
    parser.add_argument(
        "--shadow-report",
        type=Path,
        default=None,
        help="可选：私密 A/B 每日成绩单路径",
    )
    parser.add_argument(
        "--normal-interval", type=_positive_number, default=DEFAULT_NORMAL_INTERVAL_SECONDS
    )
    parser.add_argument(
        "--fast-interval", type=_positive_number, default=DEFAULT_FAST_INTERVAL_SECONDS
    )
    parser.add_argument(
        "--degraded-interval",
        type=_positive_number,
        default=DEFAULT_DEGRADED_INTERVAL_SECONDS,
    )
    parser.add_argument(
        "--freshness-seconds", type=_positive_number, default=DEFAULT_FRESHNESS_SECONDS
    )
    parser.add_argument(
        "--min-quote-coverage", type=_coverage, default=DEFAULT_MIN_QUOTE_COVERAGE
    )
    parser.add_argument("--down-threshold", type=_positive_number, default=3.0)
    parser.add_argument("--up-threshold", type=_positive_number, default=5.0)
    parser.add_argument("--near-level-pct", type=_positive_number, default=0.75)
    parser.add_argument("--near-change-points", type=_positive_number, default=0.5)
    parser.add_argument("--fast-hold-seconds", type=_positive_number, default=300.0)
    parser.add_argument("--low-coverage-limit", type=int, default=3)
    parser.add_argument("--cooldown-seconds", type=_positive_number, default=900.0)
    parser.add_argument("--deterioration-pct", type=_positive_number, default=1.0)
    parser.add_argument(
        "--max-cycles",
        type=int,
        default=0,
        help="测试用；0 表示持续到绝对结束时间",
    )
    parser.add_argument(
        "--late-start-policy",
        choices=("error", "skip"),
        default="error",
        help="计划任务迟到且时段已结束时：报错或保留状态后安全跳过",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    now = datetime.now(SHANGHAI_TZ)
    try:
        result = run_session(
            stocks=args.stocks,
            end_at=resolve_session_end(now, args.session),
            database_path=args.db,
            state_path=args.state,
            report_path=args.report,
            candidate_plans_path=args.candidate_plans,
            shadow_state_path=args.shadow_state,
            shadow_report_path=args.shadow_report,
            normal_interval_seconds=args.normal_interval,
            fast_interval_seconds=args.fast_interval,
            degraded_interval_seconds=args.degraded_interval,
            freshness_seconds=args.freshness_seconds,
            min_quote_coverage=args.min_quote_coverage,
            down_threshold_pct=args.down_threshold,
            up_threshold_pct=args.up_threshold,
            near_level_pct=args.near_level_pct,
            near_change_points=args.near_change_points,
            fast_hold_seconds=args.fast_hold_seconds,
            low_coverage_limit=args.low_coverage_limit,
            cooldown_seconds=args.cooldown_seconds,
            deterioration_pct=args.deterioration_pct,
            max_cycles=max(0, args.max_cycles),
            late_start_policy=args.late_start_policy,
        )
    except SessionError as exc:
        print(f"分钟级盘中监控失败: {exc}", file=sys.stderr)
        return 2
    if result.termination_reason == "late_schedule_skipped":
        message = (
            "分钟级盘中监控未执行：计划任务到达过晚，已保留状态并安全跳过；"
            f"pending={result.final_pending_events} state={result.state_path}"
        )
        print(message)
        if os.getenv("GITHUB_ACTIONS", "").strip().lower() == "true":
            print(f"::warning title=盘中模拟监控未执行::{message}")
            summary_path = os.getenv("GITHUB_STEP_SUMMARY", "").strip()
            if summary_path:
                try:
                    with Path(summary_path).open("a", encoding="utf-8") as handle:
                        handle.write("## ⚠️ 盘中模拟监控未执行\n\n")
                        handle.write(message + "\n")
                except OSError as exc:
                    print(f"写入 GitHub 摘要失败: {exc}", file=sys.stderr)
    else:
        print(
            "分钟级盘中监控完成: "
            f"cycles={result.cycles} quote_cycles={result.quote_cycles} "
            f"events_created={result.events_created} "
            f"events_notified={result.events_notified} "
            f"pending={result.final_pending_events} state={result.state_path}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
