# -*- coding: utf-8 -*-
"""Deterministic A-share and Hong Kong Stock Connect market scanner.

The scanner deliberately separates cheap, vectorised market-wide work from
expensive per-symbol and LLM work:

* L1 normalises and filters full-market snapshots without invoking an LLM.
* L2 loads history for at most ``top_a_history + top_hk_history`` symbols.
* L3 sends only the final shortlist to two independent reviewers.

All external providers are injectable so unit tests never need network, model,
notification, or broker access.  This module has no order-placement capability.
"""

from __future__ import annotations

import copy

from src.services.review_fact_consistency import validate_review_facts
import json
import math
import os
import queue
import re
import tempfile
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime, time as wall_time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from data_provider.akshare_compat import AkshareAPIUnavailable, resolve_akshare_api
from src.services.announcement_gate import hk_announcement_lookup_failed
from src.services.position_sizing_policy import (
    STANDARD_TIER,
    classify_opportunity,
    opportunity_policy,
)
from src.services.hk_connect_membership import SOURCE as HK_MEMBERSHIP_SOURCE
from src.services.hkex_daily_quotes import SOURCE as HKEX_CLOSE_SOURCE
from src.services.market_scan_research import has_announcement_excerpt, meaningful
from src.services.research_execution import ResearchCallError, run_isolated
from src.services.tencent_market_snapshot import HK_CLOSE_CONFIRMATION_SOURCE, HK_QUOTE_FRESHNESS_SECONDS


SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
HK_CLOSE_DAILY_SOURCE = "akshare.stock_hk_hist"
HK_FINAL_QUOTE_REFRESH_SECONDS = 5.0
HK_INDEPENDENT_GAP_SECONDS = 8.0
HK_CLOSE_DAILY_BUDGET_SECONDS = 30.0
HK_CLOSE_CONFIRMATION_BUDGET_SECONDS = 65.0
HK_CLOSE_MEMBERSHIP_BUDGET_SECONDS = 35.0
HK_CLOSE_DAILY_MAX_REQUESTS = 20
HK_CLOSE_DAILY_REQUEST_SECONDS = 4.0
HKEX_CLOSE_ATTEMPT_SECONDS = 20.0
HKEX_CLOSE_RETRY_DELAYS = (0.0, 30.0, 60.0)
HKEX_CLOSE_BUDGET_SECONDS = sum(HKEX_CLOSE_RETRY_DELAYS) + len(HKEX_CLOSE_RETRY_DELAYS) * HKEX_CLOSE_ATTEMPT_SECONDS
SCHEMA_VERSION = 1
MARKET_A = "A"
MARKET_HK = "HK_CONNECT"
INITIAL_POSITION_FRACTION = 0.025
HK_MEMBERSHIP_WARNING_THRESHOLDS = (168.0, 72.0, 24.0)

SnapshotLoader = Callable[[], Any]
MembershipSnapshotLoader = Callable[[Sequence[str]], Any]
HistoryLoader = Callable[[str, int], Any]
Reviewer = Callable[[Sequence[Mapping[str, Any]]], Any]
ResearchEvidenceLoader = Callable[[Mapping[str, Any]], Any]
Clock = Callable[[], datetime]
Sleeper = Callable[[float], None]

WATCH_REASON_CODES = {
    "passed",
    "non_critical_data_gap",
    "trend_or_entry_uncertain",
    "risk_reward_insufficient",
    "material_fundamental_or_event_risk",
    "hard_risk",
    "other",
}
CONDITIONAL_CONSENSUS_MODE = "conditional_one_pass_one_noncritical_watch"
FULL_CONSENSUS_MODE = "full_dual_pass"


class MarketScanError(RuntimeError):
    """Raised when a scan cannot satisfy its safety contract."""


class MarketScanDeadlineExceeded(MarketScanError):
    """Raised when a bounded scan operation exhausts its deadline."""

    def __init__(
        self,
        *,
        stage_name: str,
        item_or_symbol: str,
        provider: str,
        timeout_budget: float,
        scope: str,
    ) -> None:
        self.stage_name = stage_name
        self.item_or_symbol = item_or_symbol
        self.provider = provider
        self.timeout_budget = float(timeout_budget)
        self.scope = scope
        super().__init__(
            f"{scope}_timeout:stage={stage_name}:item={item_or_symbol}:"
            f"provider={provider}:budget={timeout_budget:.3f}s"
        )


def _call_with_hard_timeout(
    callback: Callable[[], Any],
    *,
    timeout_seconds: float,
    stage_name: str,
    item_or_symbol: str,
    provider: str,
    attempt: int = 1,
) -> Any:
    """Run an untrusted blocking SDK call behind a daemon-thread deadline."""

    started_monotonic = time.monotonic()
    started_at = _now_shanghai().isoformat(timespec="seconds")
    outcome: queue.Queue[Tuple[str, Any]] = queue.Queue(maxsize=1)

    def invoke() -> None:
        try:
            outcome.put(("ok", callback()))
        except BaseException as exc:  # noqa: BLE001 - transported to caller.
            outcome.put(("error", exc))

    thread = threading.Thread(
        target=invoke,
        name=f"market-scan-{stage_name}-{provider}"[:80],
        daemon=True,
    )
    event = {
        "event": "market_scan_stage",
        "stage_name": stage_name,
        "item_or_symbol": item_or_symbol,
        "provider": provider,
        "started_at": started_at,
        "elapsed": 0.0,
        "attempt": int(attempt),
        "timeout_budget": round(float(timeout_seconds), 3),
        "result": "started",
        "error_class": "",
    }
    print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
    thread.start()
    thread.join(max(0.001, float(timeout_seconds)))
    elapsed = time.monotonic() - started_monotonic
    if thread.is_alive():
        event.update(
            {
                "elapsed": round(elapsed, 3),
                "result": "timeout",
                "error_class": "MarketScanDeadlineExceeded",
            }
        )
        print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
        raise MarketScanDeadlineExceeded(
            stage_name=stage_name,
            item_or_symbol=item_or_symbol,
            provider=provider,
            timeout_budget=timeout_seconds,
            scope="call",
        )
    kind, value = outcome.get_nowait()
    event.update(
        {
            "elapsed": round(elapsed, 3),
            "result": "success" if kind == "ok" else "error",
            "error_class": "" if kind == "ok" else type(value).__name__,
        }
    )
    print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
    if kind == "error":
        raise value
    return value


def _membership_cache_warning(
    age_hours: float, max_age_hours: float
) -> Dict[str, Any]:
    remaining = max(0.0, float(max_age_hours) - float(age_hours))
    threshold = next(
        (
            value
            for value in sorted(HK_MEMBERSHIP_WARNING_THRESHOLDS)
            if remaining <= value
        ),
        None,
    )
    level = (
        "critical"
        if threshold == 24.0
        else "warning"
        if threshold == 72.0
        else "notice"
        if threshold == 168.0
        else "none"
    )
    return {
        "membership_remaining_hours": round(remaining, 4),
        "membership_warning_level": level,
        "membership_warning_threshold_hours": threshold,
    }


@dataclass(frozen=True)
class MarketScanConfig:
    """Runtime limits and guardrails for one scan."""

    top_a_history: int = 40
    top_hk_history: int = 20
    final_top_n: int = 12
    history_lookback_days: int = 120
    min_history_bars: int = 60
    min_a_amount: float = 50_000_000.0
    min_hk_amount: float = 20_000_000.0
    max_a_change_pct: float = 9.5
    max_hk_change_pct: float = 15.0
    min_listing_days: int = 20
    max_ma20_extension: float = 0.15
    max_annualized_volatility: float = 1.10
    max_drawdown: float = 0.40
    min_net_rr: float = 1.8
    max_stop_distance_pct: float = 0.12
    a_round_trip_cost_bps: float = 25.0
    hk_round_trip_cost_bps: float = 50.0
    a_cache_max_age_hours: float = 6.0
    hk_cache_max_age_hours: float = 6.0
    hk_membership_cache_max_age_hours: float = 24.0 * 35.0
    min_actionable_data_quality: float = 0.70
    enabled_markets: Tuple[str, ...] = (MARKET_A, MARKET_HK)
    snapshot_retries: int = 2
    snapshot_retry_backoff_seconds: float = 0.0
    snapshot_provider_timeout_seconds: float = 150.0
    snapshot_stage_timeout_seconds: float = 480.0
    history_symbol_timeout_seconds: float = 45.0
    history_stage_timeout_seconds: float = 900.0
    research_symbol_timeout_seconds: float = 30.0
    research_stage_timeout_seconds: float = 300.0
    reviewer_timeout_seconds: float = 540.0
    reviewer_stage_timeout_seconds: float = 1100.0
    total_timeout_seconds: float = 1800.0
    a_cache_path: Path = Path("data/market_scan/a_share_snapshot.json")
    hk_cache_path: Path = Path("data/market_scan/hk_connect_snapshot.json")
    hk_membership_cache_path: Path = Path(
        "data/market_scan/hk_connect_membership.json"
    )
    runtime_state_path: Path = Path("data/market_scan/runtime.json")

    def __post_init__(self) -> None:
        if self.top_a_history < 1 or self.top_hk_history < 1:
            raise ValueError("history shortlist sizes must be positive")
        if not 1 <= self.final_top_n <= self.top_a_history + self.top_hk_history:
            raise ValueError("final_top_n must fit inside the history shortlist")
        if self.min_history_bars < 30:
            raise ValueError("min_history_bars must be at least 30")
        if self.min_net_rr <= 0:
            raise ValueError("min_net_rr must be positive")
        if self.snapshot_retries < 1 or self.snapshot_retries > 5:
            raise ValueError("snapshot_retries must be between 1 and 5")
        if self.snapshot_retry_backoff_seconds < 0:
            raise ValueError("snapshot_retry_backoff_seconds cannot be negative")
        timeout_fields = (
            self.snapshot_provider_timeout_seconds,
            self.snapshot_stage_timeout_seconds,
            self.history_symbol_timeout_seconds,
            self.history_stage_timeout_seconds,
            self.research_symbol_timeout_seconds,
            self.research_stage_timeout_seconds,
            self.reviewer_timeout_seconds,
            self.reviewer_stage_timeout_seconds,
            self.total_timeout_seconds,
        )
        if any(value <= 0 for value in timeout_fields):
            raise ValueError("market scan timeout budgets must be positive")
        if self.total_timeout_seconds >= 75 * 60:
            raise ValueError("total_timeout_seconds must remain below GitHub's 75m limit")
        if self.hk_membership_cache_max_age_hours <= 0:
            raise ValueError("hk_membership_cache_max_age_hours must be positive")
        if not 0.70 <= self.min_actionable_data_quality <= 1:
            raise ValueError(
                "min_actionable_data_quality must be between 0.70 and 1"
            )
        enabled = tuple(dict.fromkeys(self.enabled_markets))
        if not enabled or any(item not in {MARKET_A, MARKET_HK} for item in enabled):
            raise ValueError("enabled_markets must contain A and/or HK_CONNECT")
        object.__setattr__(self, "enabled_markets", enabled)


@dataclass
class L1Result:
    """Market-wide deterministic screening result."""

    a_candidates: List[Dict[str, Any]]
    hk_candidates: List[Dict[str, Any]]
    as_of: Dict[str, str]
    diagnostics: Dict[str, Any]
    a_safe_halt: bool = False
    hk_safe_halt: bool = False
    push_block_reasons: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class TradePlanValidation:
    valid: bool
    reasons: Tuple[str, ...]
    net_rr: Optional[float]


def _now_shanghai() -> datetime:
    return datetime.now(tz=SHANGHAI_TZ)


def _iso_datetime(value: Any, *, fallback: Optional[datetime] = None) -> str:
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value or "").strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except (TypeError, ValueError):
            parsed = fallback or _now_shanghai()
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=SHANGHAI_TZ)
    return parsed.astimezone(SHANGHAI_TZ).isoformat(timespec="seconds")


def _parse_datetime(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=SHANGHAI_TZ)
    return parsed.astimezone(timezone.utc)


def _finite_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _json_safe(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value) if math.isfinite(float(value)) else None
    if isinstance(value, (pd.Timestamp, datetime)):
        return _iso_datetime(value)
    if pd.isna(value):
        return None
    return value


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    try:
        with os.fdopen(file_descriptor, "w", encoding="utf-8") as handle:
            json.dump(_json_safe(payload), handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
    finally:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass


def _normalise_symbol(value: Any, market: str) -> str:
    text = str(value or "").strip().upper()
    if not text:
        return ""
    if market == MARKET_HK:
        match = re.fullmatch(r"HK[.\-]?(\d{1,5})", text)
        if not match:
            match = re.fullmatch(r"(\d{1,5})[.\-]?HK", text)
        if not match and text.isdigit() and len(text) <= 5:
            match = re.fullmatch(r"(\d{1,5})", text)
        return f"HK{match.group(1).zfill(5)}" if match else ""

    match = re.fullmatch(r"(?:SH|SZ|BJ|SS)[.\-]?(\d{6})", text)
    if not match:
        match = re.fullmatch(r"(\d{6})[.\-]?(?:SH|SZ|BJ|SS)", text)
    if not match and text.isdigit() and len(text) == 6:
        match = re.fullmatch(r"(\d{6})", text)
    return match.group(1) if match else ""


def _coerce_snapshot_payload(
    raw: Any,
    *,
    now: datetime,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    metadata: Dict[str, Any] = {}
    records = raw
    if isinstance(raw, tuple) and len(raw) == 2:
        records, raw_metadata = raw
        if isinstance(raw_metadata, Mapping):
            metadata = dict(raw_metadata)
    elif isinstance(raw, Mapping):
        metadata = {
            key: value
            for key, value in raw.items()
            if key not in {"records", "items", "data", "stocks"}
        }
        for key in ("records", "items", "data", "stocks"):
            if key in raw:
                records = raw[key]
                break
    frame = records.copy() if isinstance(records, pd.DataFrame) else pd.DataFrame(records or [])
    raw_as_of = str(metadata.get("as_of") or "").strip()
    metadata["as_of"] = _iso_datetime(raw_as_of) if raw_as_of else ""
    metadata["fetched_at"] = _iso_datetime(metadata.get("fetched_at"), fallback=now)
    return frame, metadata


SNAPSHOT_ALIASES: Dict[str, Tuple[str, ...]] = {
    "code": ("code", "symbol", "stock_code", "代码", "股票代码", "证券代码"),
    "name": ("name", "stock_name", "名称", "股票名称", "证券简称", "中文名称"),
    "price": ("price", "latest", "last", "最新价", "现价", "收盘"),
    "change_pct": ("change_pct", "pct_chg", "涨跌幅", "涨幅"),
    "volume": ("volume", "vol", "成交量"),
    "amount": ("amount", "turnover", "成交额", "成交金额"),
    "turnover_rate": ("turnover_rate", "换手率"),
    "volume_ratio": ("volume_ratio", "量比"),
    "pe": ("pe", "pe_ratio", "市盈率-动态", "市盈率"),
    "pb": ("pb", "pb_ratio", "市净率"),
    "total_mv": ("total_mv", "market_cap", "总市值"),
    "change_60d": ("change_60d", "60日涨跌幅"),
    "list_date": ("list_date", "上市日期"),
    "listing_days": ("listing_days", "上市天数"),
    "is_connect": ("is_connect", "港股通", "is_hk_connect"),
    "provider_timestamp": ("provider_timestamp", "日期时间"),
}


def _first_column(frame: pd.DataFrame, aliases: Iterable[str]) -> Optional[pd.Series]:
    for name in aliases:
        if name in frame.columns:
            return frame[name]
    return None


def _snapshot_contract_diagnostics(
    frame: pd.DataFrame,
    *,
    market: str,
    minimum_coverage: float = 0.90,
) -> Dict[str, Any]:
    """Validate the L1 capabilities required by deterministic screening.

    A provider returning a non-empty DataFrame is not sufficient.  The L1
    filter requires code/name plus finite price, change, volume and amount.
    Missing turnover/amount capability must therefore fail closed instead of
    masquerading as a healthy universe with zero eligible symbols.
    """

    required = ("code", "name", "price", "change_pct", "volume", "amount")
    resolved: Dict[str, Optional[pd.Series]] = {
        field: _first_column(frame, SNAPSHOT_ALIASES[field]) for field in required
    }
    missing_fields = [field for field, series in resolved.items() if series is None]
    coverage: Dict[str, float] = {}
    row_count = len(frame)
    for field, series in resolved.items():
        if series is None or row_count == 0:
            coverage[field] = 0.0
            continue
        if field in {"code", "name"}:
            valid = series.fillna("").astype(str).str.strip().ne("")
        else:
            numeric = pd.to_numeric(series, errors="coerce")
            valid = numeric.notna() & np.isfinite(numeric)
        coverage[field] = round(float(valid.mean()), 4)

    low_coverage_fields = [
        field
        for field in required
        if field not in missing_fields and coverage.get(field, 0.0) < minimum_coverage
    ]
    return {
        "market": market,
        "row_count": row_count,
        "required_fields": list(required),
        "missing_fields": missing_fields,
        "coverage": coverage,
        "minimum_coverage": minimum_coverage,
        "low_coverage_fields": low_coverage_fields,
        "usable_for_l1": bool(
            row_count > 0 and not missing_fields and not low_coverage_fields
        ),
    }


def _require_snapshot_contract(frame: pd.DataFrame, *, market: str) -> Dict[str, Any]:
    diagnostics = _snapshot_contract_diagnostics(frame, market=market)
    if not diagnostics["usable_for_l1"]:
        raise MarketScanError(
            "snapshot_contract_failed:"
            f"missing={','.join(diagnostics['missing_fields']) or 'none'}:"
            f"low_coverage={','.join(diagnostics['low_coverage_fields']) or 'none'}"
        )
    return diagnostics


def _normalise_snapshot(frame: pd.DataFrame, *, market: str, now: datetime) -> pd.DataFrame:
    normalised = pd.DataFrame(index=frame.index)
    for target, aliases in SNAPSHOT_ALIASES.items():
        source = _first_column(frame, aliases)
        if source is not None:
            normalised[target] = source

    if "code" not in normalised.columns:
        return pd.DataFrame(columns=("code", "name", "market"))
    normalised["code"] = normalised["code"].map(lambda value: _normalise_symbol(value, market))
    normalised["name"] = normalised.get("name", pd.Series("", index=normalised.index)).fillna("").astype(str).str.strip()
    normalised["market"] = market

    for column in (
        "price",
        "change_pct",
        "volume",
        "amount",
        "turnover_rate",
        "volume_ratio",
        "pe",
        "pb",
        "total_mv",
        "change_60d",
        "listing_days",
    ):
        if column in normalised.columns:
            normalised[column] = pd.to_numeric(normalised[column], errors="coerce")
        else:
            normalised[column] = np.nan

    if "list_date" in normalised.columns:
        list_dates = pd.to_datetime(normalised["list_date"].astype(str), errors="coerce")
        calculated_days = (pd.Timestamp(now.date()) - list_dates.dt.normalize()).dt.days
        normalised["listing_days"] = normalised["listing_days"].fillna(calculated_days)
    if "is_connect" in normalised.columns:
        normalised["is_connect"] = normalised["is_connect"].map(
            lambda value: str(value).strip().lower() in {"1", "true", "yes", "y", "是", "沪港通", "深港通"}
            if not isinstance(value, bool)
            else value
        )

    normalised = normalised[normalised["code"].astype(bool)]
    normalised = normalised.drop_duplicates(subset=["code"], keep="first")
    return normalised.reset_index(drop=True)


def _hk_rows_for_session(frame: pd.DataFrame, now: datetime, fetched_at: Any) -> pd.DataFrame:
    """After the close auction, require a post-auction fetch and closing-session quote time."""
    local = now.astimezone(SHANGHAI_TZ)
    auction_end = local.replace(hour=16, minute=10, second=0, microsecond=0)
    if local < auction_end or frame.empty:
        return frame
    fetched = _parse_datetime(fetched_at)
    if fetched is None or not auction_end <= fetched <= local + timedelta(seconds=30):
        return frame.iloc[:0]
    if "provider_timestamp" not in frame:
        return frame.iloc[:0]
    close_start = auction_end.replace(minute=0)
    stamps = pd.to_datetime(frame["provider_timestamp"].fillna("").map(_parse_datetime), utc=True)
    return frame.loc[stamps.between(close_start, fetched + timedelta(seconds=30))]


def _fresh_hk_intraday_rows(frame: pd.DataFrame, observed_at: datetime) -> pd.DataFrame:
    if frame.empty or "provider_timestamp" not in frame:
        return frame.iloc[:0]
    local = observed_at.astimezone(SHANGHAI_TZ)
    oldest = max(local - timedelta(seconds=HK_QUOTE_FRESHNESS_SECONDS),
                 local.replace(hour=0, minute=0, second=0, microsecond=0))
    stamps = pd.to_datetime(frame["provider_timestamp"].map(_parse_datetime), utc=True)
    numbers = frame[["price", "change_pct", "volume", "amount"]]
    usable = np.isfinite(numbers).all(axis=1) & numbers[["price", "volume", "amount"]].gt(0).all(axis=1)
    return frame.loc[stamps.between(oldest, local) & usable]


def _corroborate_hk_stale(recovery: dict, evidence: Mapping[str, Any], finished: datetime) -> None:
    """Cross-check responses only. Never merge fields or return a price to the ranking path."""
    independent = recovery.get("independent") or {}
    for code, price in independent.get("invalid_stale_prices", {}).items():
        other = evidence.get(code, {})
        received = _parse_datetime(other.get("received_at"))
        stamp = _parse_datetime(other.get("price_at"))
        if not independent.get("fresh_at_receipt"):
            reason = "no_fresh_control"
        elif other.get("conflict"):
            reason = "tencent_price_conflict"
        elif not received or not stamp:
            reason = "no_valid_tencent_evidence"
        elif (stamp.astimezone(SHANGHAI_TZ).date() != finished.astimezone(SHANGHAI_TZ).date()
              or not 0 <= (finished - received).total_seconds() <= HK_QUOTE_FRESHNESS_SECONDS
              or (received - stamp).total_seconds() <= HK_QUOTE_FRESHNESS_SECONDS):
            reason = "invalid_evidence_time"
        elif price != other.get("price"):
            reason = "price_mismatch"
        else:
            independent.setdefault("corroborated_stale", {})[code] = other
            continue
        independent.setdefault("stale_check_failures", {})[code] = reason


def _hk_intraday_availability(
    coverage: Mapping[str, Any], recovery: Mapping[str, Any], *, started: datetime, finished: datetime,
) -> Dict[str, Any]:
    """Account for this pull independently of the prices allowed into L1."""
    missing = set(coverage["missing_codes"])
    independent = recovery.get("independent") or {}
    stale, expired = set(), set()
    # Never carry evidence from an old pull through a stalled collection or a date change.
    if (started.astimezone(SHANGHAI_TZ).date() == finished.astimezone(SHANGHAI_TZ).date()
            and 0 <= (finished - started).total_seconds() <= HK_QUOTE_FRESHNESS_SECONDS):
        # A realtime entitlement alone cannot rule out a uniformly delayed feed.
        recent = set(independent.get("fresh_at_receipt", {}))
        if recent:
            stale = missing.intersection(independent.get("validated_stale_codes", ()))
            stale.update(missing.intersection(independent.get("corroborated_stale", {})))
        # Each of these passed the price gate earlier in this same pull.
        expired = missing.intersection(recent.union(recovery.get("expired_before_finalisation", ()))) - stale
    unverified = missing - stale - expired
    return {
        "response_count": coverage["expected_count"] - len(unverified),
        "stale_at_receipt_codes": sorted(stale),
        "expired_during_collection_codes": sorted(expired),
        "unverified_codes": sorted(unverified),
    }


def _hk_expiring_prices(frame: pd.DataFrame, observed_at: datetime, budget: float) -> Dict[str, datetime]:
    cutoff = observed_at - timedelta(seconds=HK_QUOTE_FRESHNESS_SECONDS - budget)
    return {
        code: stamp for code, value in zip(frame["code"], frame.get("provider_timestamp", ()))
        if (stamp := _parse_datetime(value)) is not None and stamp <= cutoff
    }


def _hk_snapshot_coverage(
    frame: pd.DataFrame, membership_codes: set[str], suspended_codes: Iterable[str] = (),
) -> Dict[str, Any]:
    suspended = membership_codes.intersection(suspended_codes)
    active = membership_codes - suspended
    present = set(frame["code"]) & active
    usable = set()
    if not frame.empty:
        numeric = frame[["price", "change_pct", "volume", "amount"]]
        valid = numeric.notna().all(axis=1) & np.isfinite(numeric).all(axis=1)
        valid &= numeric[["price", "volume", "amount"]].ge(0).all(axis=1)
        usable = set(frame.loc[valid, "code"]) & active
    return {
        "expected_count": len(active),
        "universe_count": len(membership_codes),
        "suspended_codes": sorted(suspended),
        "received_count": len(present),
        "covered_count": len(usable),
        "missing_codes": sorted(active - usable),
        "absent_codes": sorted(active - present),
        "invalid_codes": sorted(present - usable),
    }


def _filter_and_rank_l1(
    frame: pd.DataFrame,
    *,
    market: str,
    config: MarketScanConfig,
    limit: int,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    total = len(frame)
    if total == 0:
        return [], {"input_count": 0, "eligible_count": 0, "filtered": {"empty": 0}}

    min_amount = config.min_a_amount if market == MARKET_A else config.min_hk_amount
    max_change = config.max_a_change_pct if market == MARKET_A else config.max_hk_change_pct

    required_missing = (
        frame["price"].isna()
        | frame["change_pct"].isna()
        | frame["volume"].isna()
        | frame["amount"].isna()
    )
    invalid_name = pd.Series(False, index=frame.index)
    new_listing_name = pd.Series(False, index=frame.index)
    if market == MARKET_A:
        invalid_name = frame["name"].str.upper().str.contains(
            r"(?:^|\*)ST|退$|退市",
            regex=True,
            na=False,
        )
        # AkShare's realtime snapshot normally has no listing date.  N/C are
        # exchange status prefixes for the first day / early post-IPO period.
        new_listing_name = frame["name"].str.upper().str.contains(
            r"^[NCＮＣ]",
            regex=True,
            na=False,
        )
    suspended = (frame["price"] <= 0) | (frame["volume"] <= 0) | (frame["amount"] <= 0)
    illiquid = frame["amount"] < min_amount
    overextended = frame["change_pct"] > max_change
    too_new = frame["listing_days"].notna() & (frame["listing_days"] < config.min_listing_days)

    eligible_mask = ~(
        required_missing
        | invalid_name
        | new_listing_name
        | suspended
        | illiquid
        | overextended
        | too_new
    )
    eligible = frame.loc[eligible_mask].copy()
    diagnostics = {
        "input_count": total,
        "eligible_count": len(eligible),
        "filtered": {
            "data_missing": int(required_missing.sum()),
            "st_or_delisting": int(invalid_name.sum()),
            "new_listing_name": int(new_listing_name.sum()),
            "suspended_or_zero_turnover": int(suspended.sum()),
            "amount_below_minimum": int(illiquid.sum()),
            "extreme_chase": int(overextended.sum()),
            "listing_history_too_short": int(too_new.sum()),
        },
        "minimum_amount": min_amount,
        "maximum_change_pct": max_change,
    }
    if eligible.empty:
        return [], diagnostics

    amount_rank = eligible["amount"].rank(pct=True).fillna(0.0)
    change_score = (1.0 - (eligible["change_pct"] - 3.0).abs() / max(max_change, 1.0)).clip(0.0, 1.0)
    turnover = eligible["turnover_rate"].clip(lower=0.0)
    turnover_score = (turnover / 8.0).clip(0.0, 1.0).fillna(0.25)
    volume_ratio = eligible["volume_ratio"].clip(lower=0.0)
    volume_score = (volume_ratio / 2.0).clip(0.0, 1.0).fillna(0.25)
    change_60d = eligible["change_60d"].clip(lower=-30.0, upper=80.0)
    change_60d_score = ((change_60d + 30.0) / 110.0).fillna(0.5)

    eligible["l1_score"] = (
        amount_rank * 40.0
        + change_score * 25.0
        + turnover_score * 15.0
        + volume_score * 10.0
        + change_60d_score * 10.0
    )
    eligible = eligible.sort_values(
        ["l1_score", "amount", "code"],
        ascending=[False, False, True],
        kind="stable",
    ).head(limit)
    return [_json_safe(record) for record in eligible.to_dict(orient="records")], diagnostics


def _normalise_history(raw: Any) -> Tuple[pd.DataFrame, str]:
    source = ""
    records = raw
    if isinstance(raw, tuple) and len(raw) == 2:
        records, source = raw
    frame = records.copy() if isinstance(records, pd.DataFrame) else pd.DataFrame(records or [])
    if frame.empty:
        return frame, str(source or "")

    aliases = {
        "date": ("date", "trade_date", "datetime", "日期"),
        "open": ("open", "开盘"),
        "high": ("high", "最高"),
        "low": ("low", "最低"),
        "close": ("close", "收盘", "price"),
        "volume": ("volume", "vol", "成交量"),
        "amount": ("amount", "成交额"),
    }
    normalised = pd.DataFrame(index=frame.index)
    for target, candidates in aliases.items():
        column = _first_column(frame, candidates)
        if column is not None:
            normalised[target] = column
    if "close" not in normalised.columns:
        return pd.DataFrame(), str(source or "")
    for column in ("open", "high", "low"):
        if column not in normalised.columns:
            normalised[column] = normalised["close"]
    if "volume" not in normalised.columns:
        normalised["volume"] = 0.0
    for column in ("open", "high", "low", "close", "volume", "amount"):
        if column in normalised.columns:
            normalised[column] = pd.to_numeric(normalised[column], errors="coerce")
    if "date" in normalised.columns:
        normalised["date"] = pd.to_datetime(normalised["date"], errors="coerce")
        normalised = normalised.sort_values("date", kind="stable")
    normalised = normalised.dropna(subset=["close", "high", "low"])
    return normalised.reset_index(drop=True), str(source or "")


def _maximum_drawdown(close: pd.Series) -> float:
    rolling_peak = close.cummax()
    drawdown = close / rolling_peak - 1.0
    value = _finite_float(drawdown.min())
    return value if value is not None else -1.0


def _history_features(
    candidate: Mapping[str, Any],
    history: pd.DataFrame,
    *,
    source: str,
    config: MarketScanConfig,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if len(history) < config.min_history_bars:
        return None, "history_too_short"

    close = history["close"].astype(float)
    high = history["high"].astype(float)
    low = history["low"].astype(float)
    previous_close = close.shift(1)
    true_range = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)

    price = _finite_float(candidate.get("price")) or _finite_float(close.iloc[-1])
    ma20 = _finite_float(close.tail(20).mean())
    ma60 = _finite_float(close.tail(60).mean())
    previous_ma20 = _finite_float(close.iloc[-25:-5].mean()) if len(close) >= 25 else None
    atr = _finite_float(true_range.tail(14).mean())
    if not price or not ma20 or not ma60 or not atr or atr <= 0:
        return None, "history_metrics_missing"

    returns = close.pct_change().replace([np.inf, -np.inf], np.nan).dropna()
    volatility = _finite_float(returns.tail(20).std(ddof=0) * math.sqrt(252.0)) or 0.0
    drawdown = _maximum_drawdown(close.tail(60))
    momentum20 = price / float(close.iloc[-21]) - 1.0 if len(close) >= 21 and close.iloc[-21] > 0 else 0.0
    momentum60 = price / float(close.iloc[-61]) - 1.0 if len(close) >= 61 and close.iloc[-61] > 0 else 0.0
    ma20_slope = ma20 / previous_ma20 - 1.0 if previous_ma20 and previous_ma20 > 0 else 0.0
    ma20_extension = price / ma20 - 1.0

    if price < ma60 or ma20_slope < -0.01:
        return None, "weak_or_falling_trend"
    if ma20_extension > config.max_ma20_extension:
        return None, "extreme_ma20_extension"
    if volatility > config.max_annualized_volatility:
        return None, "volatility_too_high"
    if drawdown < -config.max_drawdown:
        return None, "drawdown_too_large"

    recent_low = _finite_float(low.tail(10).min()) or ma20
    support_candidates = [level for level in (recent_low, ma20) if 0 < level < price]
    support = max(support_candidates) if support_candidates else min(ma20, price - atr)
    resistance = _finite_float(high.tail(20).max()) or price

    enriched = dict(candidate)
    enriched.update(
        {
            "history_source": source,
            "history_bars": len(history),
            "price": price,
            "ma20": ma20,
            "ma60": ma60,
            "ma20_slope": ma20_slope,
            "ma20_extension": ma20_extension,
            "momentum20": momentum20,
            "momentum60": momentum60,
            "atr14": atr,
            "atr_pct": atr / price,
            "annualized_volatility20": volatility,
            "max_drawdown60": drawdown,
            "support": support,
            "resistance": resistance,
        }
    )
    return enriched, None


def _rank_l2(candidates: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    if not candidates:
        return []
    frame = pd.DataFrame(candidates)
    ranked_groups: List[pd.DataFrame] = []
    for _market, group in frame.groupby("market", sort=False):
        current = group.copy()
        momentum_raw = current["momentum20"] * 0.65 + current["momentum60"] * 0.35
        trend_raw = (
            (current["price"] > current["ma20"]).astype(float) * 0.35
            + (current["ma20"] > current["ma60"]).astype(float) * 0.35
            + current["ma20_slope"].clip(-0.05, 0.10) * 3.0
        )
        current["technical_score"] = (
            current["l1_score"] * 0.25
            + momentum_raw.rank(pct=True).fillna(0.0) * 25.0
            + trend_raw.rank(pct=True).fillna(0.0) * 25.0
            + (-current["annualized_volatility20"]).rank(pct=True).fillna(0.0) * 12.5
            + current["max_drawdown60"].rank(pct=True).fillna(0.0) * 12.5
        )
        ranked_groups.append(current)
    combined = pd.concat(ranked_groups, ignore_index=True)
    combined = combined.sort_values(
        ["technical_score", "amount", "code"],
        ascending=[False, False, True],
        kind="stable",
    )
    return [_json_safe(record) for record in combined.to_dict(orient="records")]


def compute_net_rr(
    *,
    entry: float,
    stop_loss: float,
    target: float,
    round_trip_cost_bps: float,
) -> Optional[float]:
    """Calculate reward/risk after an approximate full round-trip cost."""

    if not (0 < stop_loss < entry < target):
        return None
    cost = entry * max(round_trip_cost_bps, 0.0) / 10_000.0
    net_reward = target - entry - cost
    net_risk = entry - stop_loss + cost
    if net_reward <= 0 or net_risk <= 0:
        return None
    return net_reward / net_risk


def validate_trade_plan(
    plan: Mapping[str, Any],
    *,
    min_net_rr: float,
) -> TradePlanValidation:
    """Validate price ordering and the configured net risk/reward boundary."""

    fields = {
        name: _finite_float(plan.get(name))
        for name in ("entry_low", "entry_high", "stop_loss", "take_profit_1", "take_profit_2", "net_rr")
    }
    reasons: List[str] = []
    if any(value is None for value in fields.values()):
        reasons.append("missing_or_non_finite_price")
        return TradePlanValidation(False, tuple(reasons), fields["net_rr"])

    assert all(value is not None for value in fields.values())
    if not (
        fields["stop_loss"]
        < fields["entry_low"]
        <= fields["entry_high"]
        < fields["take_profit_1"]
        < fields["take_profit_2"]
    ):
        reasons.append("invalid_price_order")
    if fields["net_rr"] + 1e-9 < min_net_rr:
        reasons.append("net_rr_below_minimum")
    return TradePlanValidation(not reasons, tuple(reasons), fields["net_rr"])


def _build_trade_plan(
    candidate: Mapping[str, Any],
    *,
    config: MarketScanConfig,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    price = _finite_float(candidate.get("price"))
    atr = _finite_float(candidate.get("atr14"))
    support = _finite_float(candidate.get("support"))
    if not price or not atr or not support:
        return None, "plan_inputs_missing"

    entry_high = price - 0.20 * atr
    entry_low = max(support, price - 0.80 * atr)
    if entry_low > entry_high:
        entry_low = max(0.01, entry_high - 0.30 * atr)
    entry_mid = (entry_low + entry_high) / 2.0
    stop_loss = min(support - 0.35 * atr, entry_low - atr)
    if stop_loss <= 0 or stop_loss >= entry_low:
        return None, "invalid_stop_loss"
    risk = entry_mid - stop_loss
    if risk <= 0 or risk / entry_mid > config.max_stop_distance_pct:
        return None, "stop_distance_too_large"

    take_profit_1 = entry_mid + 2.30 * risk
    take_profit_2 = entry_mid + 3.20 * risk
    costs = (
        config.a_round_trip_cost_bps
        if candidate.get("market") == MARKET_A
        else config.hk_round_trip_cost_bps
    )
    net_rr = compute_net_rr(
        entry=entry_mid,
        stop_loss=stop_loss,
        target=take_profit_1,
        round_trip_cost_bps=costs,
    )
    if net_rr is None:
        return None, "net_rr_unavailable"

    plan = {
        "entry_low": round(entry_low, 4),
        "entry_high": round(entry_high, 4),
        "entry_mid": round(entry_mid, 4),
        "stop_loss": round(stop_loss, 4),
        "take_profit_1": round(take_profit_1, 4),
        "take_profit_2": round(take_profit_2, 4),
        "net_rr": round(net_rr, 4),
        "round_trip_cost_bps": costs,
        "condition": "仅当价格进入买入区且趋势、成交量未恶化时考虑",
        "invalidation": "跌破止损失效点则原计划失效",
        "take_profit_rule": "第一目标分批减仓，第二目标继续减仓或使用移动止损",
    }
    validation = validate_trade_plan(plan, min_net_rr=config.min_net_rr)
    if not validation.valid:
        return None, ",".join(validation.reasons)
    return plan, None


def _normalise_verdict(value: Any) -> str:
    text = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    if text in {"pass", "buy", "approve", "conditional_buy", "通过", "买入", "可考虑"}:
        return "pass"
    if text in {"reject", "sell", "avoid", "否决", "拒绝", "回避", "卖出"}:
        return "reject"
    return "watch"


def _normalise_watch_reason_code(value: Any, *, verdict: str, hard_risk: bool) -> str:
    if hard_risk:
        return "hard_risk"
    if verdict == "pass":
        return "passed"
    text = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    return text if text in WATCH_REASON_CODES - {"passed"} else "other"


def _normalise_review_payload(raw: Any, candidates: Sequence[Mapping[str, Any]], market_by_code: Mapping[str, str]) -> Dict[str, Dict[str, Any]]:
    value = raw
    if isinstance(raw, Mapping):
        for key in ("reviews", "candidates", "results", "items"):
            if isinstance(raw.get(key), list):
                value = raw[key]
                break
    if not isinstance(value, list):
        value = []

    reviews: Dict[str, Dict[str, Any]] = {}
    for item in value:
        if not isinstance(item, Mapping):
            continue
        raw_code = item.get("code") or item.get("symbol") or item.get("stock_code")
        market = market_by_code.get(str(raw_code or "").strip(), "")
        code = _normalise_symbol(raw_code, market) if market else ""
        if not code:
            for candidate in candidates:
                candidate_code = str(candidate.get("code") or "")
                if str(raw_code or "").strip().upper() == candidate_code:
                    code = candidate_code
                    break
        if not code or code not in market_by_code:
            continue
        confidence = _finite_float(item.get("confidence"))
        raw_verdict = item.get("verdict") or item.get("action")
        verdict = _normalise_verdict(raw_verdict)
        verdict_schema_valid = str(raw_verdict or "").strip().lower() in {
            "pass",
            "watch",
            "reject",
        }
        hard_risk = bool(item.get("hard_risk") or item.get("hard_reject"))
        reviews[code] = {
            "verdict": verdict,
            "verdict_schema_valid": verdict_schema_valid,
            "confidence": min(max(confidence if confidence is not None else 0.0, 0.0), 1.0),
            "hard_risk": hard_risk,
            "entry_timing_only": item.get("entry_timing_only") is True,
            "watch_reason_code": _normalise_watch_reason_code(
                item.get("watch_reason_code") or item.get("reason_code"),
                verdict=verdict,
                hard_risk=hard_risk,
            ),
            "thesis": str(item.get("thesis") or item.get("reason") or "").strip(),
            "risks": [str(text).strip() for text in (item.get("risks") or []) if str(text).strip()],
            "invalidators": [
                str(text).strip()
                for text in (item.get("invalidators") or item.get("invalidation") or [])
                if str(text).strip()
            ],
            "facts": [str(text).strip() for text in (item.get("facts") or []) if str(text).strip()],
            "inferences": [
                str(text).strip() for text in (item.get("inferences") or []) if str(text).strip()
            ],
            "view": str(item.get("view") or "").strip(),
            "numeric_facts": copy.deepcopy(item.get("numeric_facts")),
        }
    return reviews


def _missing_review(reason: str) -> Dict[str, Any]:
    return {
        "verdict": "watch",
        "verdict_schema_valid": False,
        "confidence": 0.0,
        "hard_risk": False,
        "entry_timing_only": False,
        "watch_reason_code": "other",
        "thesis": "",
        "risks": [reason],
        "invalidators": [],
        "facts": [],
        "inferences": [],
        "view": "",
    }


_ENTRY_TIMING_TEXT_MARKERS = (
    "当前价",
    "现价",
    "买入区",
    "入场区",
    "entry_low",
    "entry_high",
    "未进入",
    "高于区间",
    "低于区间",
    "高于买入",
    "低于买入",
    "等待回落",
    "等待回踩",
    "回到区间",
    "回落至区间",
)

_SUBSTANTIVE_REVIEW_RISK_MARKERS = (
    "基本面",
    "财务",
    "公告",
    "事件",
    "监管",
    "停牌",
    "退市",
    "流动性",
    "数据质量",
    "数据不足",
    "缺失",
    "趋势恶化",
    "趋势不确定",
    "趋势尚未确认",
    "趋势转弱",
    "趋势偏弱",
    "均线",
    "成交量",
    "量价",
    "波动",
    "估值",
    "阻力位",
    "阻力",
    "压力位",
    "压力",
    "上行空间受限",
    "上行空间有限",
    "上行空间不足",
    "下行风险",
    "赔率",
    "盈亏比恶化",
    "风险收益恶化",
    "风险回报恶化",
    "风险收益比",
    "风险回报比",
    "收益风险比",
    "resistance",
    "upside limited",
    "limited upside",
    "downside risk",
    "risk-reward",
    "risk reward",
    "odds",
    "风险收益不足",
    "risk_reward_insufficient",
    "hard_risk",
)


def _entry_timing_only_watch(
    review: Mapping[str, Any],
    candidate: Mapping[str, Any],
) -> bool:
    """Return True only for an explicitly timing-only model watch.

    The raw model review is never rewritten in-place.  This narrow adapter is
    allowed to neutralise a *watch* for consensus only when the model explicitly
    declares that its concern is entry timing, the deterministic plan is valid,
    the current snapshot is actually outside that plan, and no substantive risk
    language is present.  Rejects, hard risks and mixed-risk watches stay
    untouched.
    """

    if (
        review.get("verdict") != "watch"
        or review.get("watch_reason_code") != "trend_or_entry_uncertain"
        or review.get("hard_risk")
        or review.get("verdict_schema_valid") is not True
    ):
        return False

    plan = candidate.get("plan") or {}
    validation = validate_trade_plan(plan, min_net_rr=0.0)
    if not validation.valid:
        return False

    price = _finite_float(candidate.get("price"))
    entry_low = _finite_float(plan.get("entry_low"))
    entry_high = _finite_float(plan.get("entry_high"))
    if price is None or entry_low is None or entry_high is None:
        return False
    if entry_low <= price <= entry_high:
        return False

    texts = [
        str(review.get("thesis") or ""),
        str(review.get("view") or ""),
        *[str(item) for item in (review.get("risks") or [])],
        *[str(item) for item in (review.get("inferences") or [])],
    ]
    combined = "\n".join(texts).lower()
    if any(marker.lower() in combined for marker in _SUBSTANTIVE_REVIEW_RISK_MARKERS):
        return False
    return any(marker.lower() in combined for marker in _ENTRY_TIMING_TEXT_MARKERS)


def _effective_review_for_consensus(
    review: Mapping[str, Any],
    candidate: Mapping[str, Any],
) -> Tuple[Dict[str, Any], bool]:
    effective = copy.deepcopy(dict(review))
    if not _entry_timing_only_watch(review, candidate):
        effective["entry_timing_override"] = False
        effective["entry_timing_override_basis"] = ""
        return effective, False
    effective.update(
        {
            "verdict": "pass",
            "watch_reason_code": "passed",
            "entry_timing_override": True,
            "entry_timing_override_basis": (
                "model_declared_and_program_verified"
                if review.get("entry_timing_only") is True
                else "program_inferred_from_timing_only_review"
            ),
            "entry_timing_override_reason": (
                "timing_only_watch_deferred_to_intraday_fresh_buy_zone_gate"
            ),
        }
    )
    return effective, True


def _build_v4_evidence_contract(
    candidate: Mapping[str, Any],
    *,
    as_of: str,
    snapshot_fetched_at: str = "",
    snapshot_source: str = "",
    research_evidence: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Separate verified facts, deterministic inferences, and cautious views."""

    valuation_available = any(
        _finite_float(candidate.get(field)) is not None for field in ("pe", "pb")
    )
    quote_available = all(
        _finite_float(candidate.get(field)) is not None
        for field in ("price", "amount", "change_pct")
    )
    ohlcv_available = int(candidate.get("history_bars") or 0) >= 60
    research = dict(research_evidence or {})
    fundamentals = research.get("fundamentals")
    fundamentals = dict(fundamentals) if isinstance(fundamentals, Mapping) else {}
    valuation_research = (((fundamentals.get("data") or {}).get("valuation") or {}).get("data") or {})
    valuation_available = valuation_available or any(_finite_float(valuation_research.get(field)) is not None
                                                     for field in ("pe_ratio", "pb_ratio"))
    announcements_and_news = research.get("announcements_and_news")
    announcements_and_news = (
        dict(announcements_and_news)
        if isinstance(announcements_and_news, Mapping)
        else {}
    )
    fundamentals_status = str(fundamentals.get("status") or "unavailable").lower()
    if fundamentals_status not in {"available", "partial"}:
        fundamentals_status = "unavailable"
    news_status = str(
        announcements_and_news.get("status") or "unavailable"
    ).lower()
    if news_status not in {"available", "partial"}:
        news_status = "unavailable"
    official_announcements = research.get("announcements") or {}
    verified_excerpt = isinstance(official_announcements, Mapping) and any(
        has_announcement_excerpt(item) for item in (official_announcements.get("items") or [])
    )
    announcements_status = "partial" if verified_excerpt and news_status == "unavailable" else news_status
    availability = {
        "basic_quote": "available" if quote_available else "partial",
        "ohlcv": "available" if ohlcv_available else "partial",
        "valuation": "partial" if valuation_available else "unavailable",
        "fundamentals": fundamentals_status,
        "industry": "unavailable",
        # News search is useful corroboration but is not mislabelled as an
        # exchange-filed announcement. It therefore contributes at most
        # partial event coverage unless the loader verifies announcements.
        "announcements": announcements_status,
        "capital_flow": "unavailable",
        "policy": "unavailable",
        "order_book_l1": "unavailable",
        "level2": "unavailable",
    }
    data_quality = (
        (0.30 if quote_available else 0.10)
        + (0.40 if ohlcv_available else 0.10)
        + (0.10 if valuation_available else 0.0)
        + (
            0.10
            if fundamentals_status == "available"
            else 0.05
            if fundamentals_status == "partial"
            else 0.0
        )
        + (
            0.10
            if news_status == "available"
            else 0.05
            if news_status == "partial"
            else 0.0
        )
    )
    if candidate.get("market") == MARKET_A:
        market_costs = {
            "entry_fee_bps": 3.0,
            "exit_fee_bps": 8.0,
            "entry_slippage_bps": 7.0,
            "exit_slippage_bps": 7.0,
        }
        policy_market = "cn"
    else:
        market_costs = {
            "entry_fee_bps": 10.0,
            "exit_fee_bps": 10.0,
            "entry_slippage_bps": 15.0,
            "exit_slippage_bps": 15.0,
        }
        policy_market = "hk"
    facts = {
        "as_of": as_of,
        "snapshot_fetched_at": snapshot_fetched_at,
        "snapshot_source": snapshot_source,
        "price": candidate.get("price"),
        "change_pct": candidate.get("change_pct"),
        "amount": candidate.get("amount"),
        "turnover_rate": candidate.get("turnover_rate"),
        "volume_ratio": candidate.get("volume_ratio"),
        "pe": candidate.get("pe"),
        "pb": candidate.get("pb"),
        "ma20": candidate.get("ma20"),
        "ma60": candidate.get("ma60"),
        "atr14": candidate.get("atr14"),
        "annualized_volatility20": candidate.get("annualized_volatility20"),
        "max_drawdown60": candidate.get("max_drawdown60"),
        "history_source": candidate.get("history_source"),
        "fundamentals": _json_safe(fundamentals),
        "announcements_and_news": _json_safe(announcements_and_news),
        # A provider-indexed official document is distinct from news, and the
        # index does not prove the document contents were reviewed. Keep the
        # existing quality weights and decision gates unchanged.
        "official_announcements": _json_safe(official_announcements),
    }
    above_ma20 = bool(
        _finite_float(candidate.get("price"))
        and _finite_float(candidate.get("ma20"))
        and float(candidate["price"]) > float(candidate["ma20"])
    )
    inferences = {
        "trend": (
            "价格位于MA20上方，技术趋势暂偏强"
            if above_ma20
            else "未确认价格位于MA20上方"
        ),
        "support_hypothesis": "支撑与压力来自OHLCV规则计算，需由后续行情验证",
        "capital_behavior": (
            "缺少可靠Level-2和逐笔资金数据，不能把抢筹、洗盘或诱多表述为事实"
        ),
    }
    view = {
        "short_term": "技术候选，等待深度研究与触发条件确认",
        "swing": "仅保留条件价格计划，不构成买入建议",
        "medium_term": (
            "已补充可得基本面与事件证据，仍需关注明确缺口"
            if fundamentals_status != "unavailable"
            or announcements_status != "unavailable"
            else "基本面、公告、行业与政策数据不足"
        ),
        "long_term": (
            "已有部分基本面证据，但不足以替代持续跟踪"
            if fundamentals_status != "unavailable"
            else "基本面与估值覆盖不足，无法形成长期观点"
        ),
    }
    deep_research_missing = [
        key
        for key, status in availability.items()
        if key
        in {
            "fundamentals",
            "industry",
            "announcements",
            "capital_flow",
            "policy",
            "order_book_l1",
            "level2",
        }
        and status == "unavailable"
    ]
    return {
        "data_availability": availability,
        "data_quality": round(min(data_quality, 1.0), 4),
        "facts": _json_safe(facts),
        "inferences": inferences,
        "view": view,
        "scenario_probabilities": None,
        "scenario_probability_reason": "数据维度不足，不输出伪精确的涨跌概率",
        "t_trade": {
            "eligible": False,
            "reason": "缺少可靠分时、盘口和Level-2数据，无法验证扣费后胜率与期望收益",
        },
        "simulated_portfolio_weight": 0.0,
        "simulation_advice": "等待",
        "scope": "simulation",
        "symbol": candidate.get("code"),
        "policy_market": policy_market,
        "position_state": "flat",
        "expected_holding_days": 10,
        "market_costs": market_costs,
        "human_confirmation_required": True,
        "eligible_for_intraday_review": False,
        "research_evidence": _json_safe(research),
        "research_evidence_attempted": bool(research.get("attempted")),
        "deep_research_missing": deep_research_missing,
    }


class MarketScanService:
    """Run a layered market scan with independent model review."""

    def __init__(
        self,
        *,
        a_snapshot_loader: SnapshotLoader,
        hk_connect_snapshot_loader: SnapshotLoader,
        history_loader: HistoryLoader,
        qwen_reviewer: Optional[Reviewer],
        deepseek_reviewer: Optional[Reviewer],
        research_evidence_loader: Optional[ResearchEvidenceLoader] = None,
        hk_all_snapshot_loader: Optional[SnapshotLoader] = None,
        hk_membership_snapshot_loader: Optional[MembershipSnapshotLoader] = None,
        hk_close_daily_loader: Optional[Callable[[str, date], pd.DataFrame]] = None,
        hk_close_membership_loader: Optional[Callable[[date], set[str]]] = None,
        hk_close_bulk_loader: Optional[Callable[[date, set[str]], dict]] = None,
        hk_close_confirmation_loader: Optional[Callable[[date, set[str]], dict]] = None,
        hk_gap_snapshot_loader: Optional[MembershipSnapshotLoader] = None,
        hk_independent_gap_loader: Optional[MembershipSnapshotLoader] = None,
        config: Optional[MarketScanConfig] = None,
        clock: Clock = _now_shanghai,
        sleeper: Sleeper = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.a_snapshot_loader = a_snapshot_loader
        self.hk_connect_snapshot_loader = hk_connect_snapshot_loader
        self.hk_all_snapshot_loader = hk_all_snapshot_loader
        self.hk_membership_snapshot_loader = hk_membership_snapshot_loader
        self.hk_close_daily_loader = hk_close_daily_loader
        self.hk_close_membership_loader = hk_close_membership_loader
        self.hk_close_bulk_loader = hk_close_bulk_loader
        self.hk_close_confirmation_loader = hk_close_confirmation_loader
        self.hk_gap_snapshot_loader = hk_gap_snapshot_loader
        self.hk_independent_gap_loader = hk_independent_gap_loader
        self.history_loader = history_loader
        self.qwen_reviewer = qwen_reviewer
        self.deepseek_reviewer = deepseek_reviewer
        self.research_evidence_loader = research_evidence_loader
        self.config = config or MarketScanConfig()
        self.clock = clock
        self.sleeper = sleeper
        self.monotonic = monotonic
        self._scan_started_monotonic: Optional[float] = None
        self._scan_started_at = ""
        self._total_deadline: Optional[float] = None
        self._stage_deadline: Optional[float] = None
        self._stage_name = "initializing"
        self._runtime_failures: List[str] = []
        self._last_stage_event: Dict[str, Any] = {}

    def _start_scan_budget(self) -> None:
        if self._scan_started_monotonic is not None:
            return
        self._scan_started_monotonic = self.monotonic()
        self._scan_started_at = _iso_datetime(self.clock())
        self._total_deadline = (
            self._scan_started_monotonic + self.config.total_timeout_seconds
        )
        self._write_runtime_state(status="running")

    def _begin_stage(self, stage_name: str, budget_seconds: float) -> None:
        self._start_scan_budget()
        now = self.monotonic()
        self._stage_name = stage_name
        self._stage_deadline = min(
            float(self._total_deadline or now), now + float(budget_seconds)
        )

    def _remaining_call_budget(self, requested: float, *, now: Optional[float] = None) -> Tuple[float, str]:
        if now is None:
            now = self.monotonic()
        total_remaining = float(self._total_deadline or now) - now
        stage_remaining = float(self._stage_deadline or now) - now
        budget = min(float(requested), total_remaining, stage_remaining)
        if budget <= 0:
            scope = "total" if total_remaining <= 0 else "stage"
            failure = f"market_scan_{scope}_timeout:{self._stage_name}"
            if scope == "total":
                self._runtime_failures.append(failure)
                self._write_runtime_state(status="timeout", error=failure)
            raise MarketScanDeadlineExceeded(
                stage_name=self._stage_name,
                item_or_symbol="",
                provider="budget_guard",
                timeout_budget=max(0.0, budget),
                scope=scope,
            )
        scope = (
            "total"
            if total_remaining <= min(float(requested), stage_remaining)
            else "stage"
            if stage_remaining <= float(requested)
            else "call"
        )
        return budget, scope

    def _write_runtime_state(self, *, status: str, error: str = "") -> None:
        started = self._scan_started_monotonic
        payload = {
            "schema_version": 1,
            "status": status,
            "scan_started_at": self._scan_started_at,
            "updated_at": _iso_datetime(self.clock()),
            "elapsed_seconds": round(
                max(0.0, self.monotonic() - started) if started is not None else 0.0,
                3,
            ),
            "stage_name": self._stage_name,
            "last_stage_event": _json_safe(self._last_stage_event),
            "operational_failures": list(dict.fromkeys(self._runtime_failures)),
            "error": str(error or "")[:1000],
            "simulation_only": True,
            "auto_order_enabled": False,
        }
        _atomic_write_json(self.config.runtime_state_path, payload)

    def record_termination(self, reason: str) -> None:
        """Persist the last active call when the runner receives termination."""

        self._runtime_failures.append("market_scan_terminated")
        self._write_runtime_state(status="terminated", error=reason)

    def runtime_diagnostics(self) -> Dict[str, Any]:
        try:
            payload = json.loads(
                self.config.runtime_state_path.read_text(encoding="utf-8")
            )
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return {}
        return dict(payload) if isinstance(payload, Mapping) else {}

    def _timed_call(
        self,
        callback: Callable[[], Any],
        *,
        timeout_seconds: float,
        item_or_symbol: str,
        provider: str,
        attempt: int = 1,
    ) -> Any:
        collect = self._start_timed_call(
            lambda _deadline: callback(), timeout_seconds=timeout_seconds,
            item_or_symbol=item_or_symbol, provider=provider, attempt=attempt,
        )
        return collect()

    def _start_timed_call(
        self,
        callback: Callable[[float], Any],
        *,
        timeout_seconds: float,
        item_or_symbol: str,
        provider: str,
        attempt: int = 1,
    ) -> Callable[[], Any]:
        """Start a bounded call and return its result collector for the scan thread."""
        started_monotonic = self.monotonic()
        budget, limiting_scope = self._remaining_call_budget(timeout_seconds, now=started_monotonic)
        deadline = started_monotonic + budget
        stage_name = self._stage_name
        started_at = _iso_datetime(self.clock())
        outcome: queue.Queue[Tuple[str, Any, float]] = queue.Queue(maxsize=1)

        def invoke() -> None:
            try:
                kind, value = "ok", callback(deadline)
            except BaseException as exc:  # noqa: BLE001 - transported to caller.
                kind, value = "error", exc
            outcome.put((kind, value, self.monotonic()))

        event = {
            "event": "market_scan_stage",
            "stage_name": stage_name,
            "item_or_symbol": item_or_symbol,
            "provider": provider,
            "started_at": started_at,
            "elapsed": 0.0,
            "attempt": int(attempt),
            "timeout_budget": round(budget, 3),
            "result": "started",
            "error_class": "",
        }
        self._last_stage_event = dict(event)
        self._write_runtime_state(status="running")
        print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
        thread = threading.Thread(
            target=invoke,
            name=f"market-scan-{stage_name}-{provider}"[:80],
            daemon=True,
        )
        thread.start()

        def collect() -> Any:
            thread.join(max(0.0, deadline - self.monotonic()))
            try:
                kind, value, finished = outcome.get_nowait()
            except queue.Empty:
                kind, value, finished = "timeout", None, self.monotonic()
            elapsed = finished - started_monotonic
            # The other reviewer may finish before we collect its result.
            # Judge timeliness by its own completion time.
            if kind == "timeout" or finished >= deadline:
                event.update(elapsed=round(elapsed, 3), result="timeout",
                             error_class="MarketScanDeadlineExceeded")
                self._last_stage_event = dict(event)
                failure = f"market_scan_{limiting_scope}_timeout:{stage_name}"
                if limiting_scope == "total":
                    self._runtime_failures.append(failure)
                self._write_runtime_state(status="timeout", error=failure)
                print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
                raise MarketScanDeadlineExceeded(
                    stage_name=stage_name,
                    item_or_symbol=item_or_symbol,
                    provider=provider,
                    timeout_budget=budget,
                    scope=limiting_scope,
                )
            event.update(
                {
                    "elapsed": round(elapsed, 3),
                    "result": "success" if kind == "ok" else "error",
                    "error_class": "" if kind == "ok" else type(value).__name__,
                }
            )
            self._last_stage_event = dict(event)
            self._write_runtime_state(status="running")
            print(json.dumps(event, ensure_ascii=False, sort_keys=True), flush=True)
            if kind == "error":
                raise value
            return value

        return collect

    def _wait_before_snapshot_retry(self, attempt: int) -> None:
        """Apply bounded exponential backoff between provider attempts."""

        delay = self.config.snapshot_retry_backoff_seconds * (2 ** max(attempt, 0))
        if delay > 0:
            self.sleeper(delay)

    def run_l1(self) -> L1Result:
        """Run the full-market, vectorised stage.  This method never calls an LLM."""

        now = self.clock()
        if now.tzinfo is None:
            now = now.replace(tzinfo=SHANGHAI_TZ)

        a_enabled = MARKET_A in self.config.enabled_markets
        hk_enabled = MARKET_HK in self.config.enabled_markets
        if a_enabled:
            a_frame, a_metadata, a_safe_halt, a_warning = self._load_a_snapshot(now)
        else:
            a_frame = pd.DataFrame(columns=("code", "name", "market"))
            a_metadata = {"source": "market_closed", "session_status": "closed"}
            a_safe_halt = False
            a_warning = ""
        a_candidates: List[Dict[str, Any]] = []
        a_diagnostics: Dict[str, Any] = {
            "input_count": 0,
            "eligible_count": 0,
            "filtered": {},
        }
        if not a_safe_halt:
            a_candidates, a_diagnostics = _filter_and_rank_l1(
                a_frame,
                market=MARKET_A,
                config=self.config,
                limit=self.config.top_a_history,
            )

        hk_coverage: Dict[str, Any] = {}
        hk_daily_recovery: Dict[str, Any] = {}
        if hk_enabled:
            hk_frame, hk_metadata, hk_safe_halt, hk_warning = (
                self._load_hk_connect_snapshot(now)
            )
            membership_codes = set(hk_metadata.get("membership_codes") or [])
            if self.hk_close_membership_loader is not None and now.astimezone(SHANGHAI_TZ).time() >= wall_time(16, 10):
                # Quote retries can exhaust the snapshot stage. Reserve a separate,
                # bounded close window inside the existing whole-scan deadline.
                bulk_budget = HKEX_CLOSE_BUDGET_SECONDS if self.hk_close_bulk_loader is not None else 0.0
                if self.hk_close_confirmation_loader is not None:
                    bulk_budget += HK_CLOSE_CONFIRMATION_BUDGET_SECONDS
                self._begin_stage(
                    "hk_close_official",
                    HK_CLOSE_MEMBERSHIP_BUDGET_SECONDS + bulk_budget + HK_CLOSE_DAILY_BUDGET_SECONDS,
                )
                trade_date = now.astimezone(SHANGHAI_TZ).date()
                budget, _ = self._remaining_call_budget(HK_CLOSE_MEMBERSHIP_BUDGET_SECONDS)
                try:
                    official = run_isolated(lambda: self.hk_close_membership_loader(trade_date),
                                            budget, network_timeout_seconds=15.0)
                except ResearchCallError as exc:
                    hk_metadata.setdefault("provider_errors", []).append(f"official_membership:{exc}")
                else:
                    membership_codes = official
                    hk_metadata.update(membership_source=HK_MEMBERSHIP_SOURCE, membership_age_hours=0.0,
                                       membership_fetched_at=_iso_datetime(self.clock()),
                                       membership_codes=sorted(official),
                                       **_membership_cache_warning(0.0, self.config.hk_membership_cache_max_age_hours))
                    self._write_hk_membership_cache(hk_metadata)
            if membership_codes:
                hk_frame = hk_frame[hk_frame["code"].isin(membership_codes)].copy()
                membership_frame = hk_frame
                if "cache_age_hours" in hk_metadata:
                    hk_frame = _hk_rows_for_session(hk_frame, now, hk_metadata.get("fetched_at"))
                hk_coverage = _hk_snapshot_coverage(hk_frame, membership_codes)
                missing = hk_coverage["missing_codes"]
                if (
                    missing and self.hk_close_daily_loader is not None
                    and now.astimezone(SHANGHAI_TZ).time() >= wall_time(16, 10)
                ):
                    recovered, hk_daily_recovery = self._recover_hk_close_daily(
                        missing, membership_frame, now
                    )
                    hk_daily_recovery["initial_covered_count"] = hk_coverage["covered_count"]
                    if not recovered.empty:
                        if hk_frame.empty:
                            hk_frame = recovered
                            hk_metadata.update(
                                source=hk_daily_recovery["source"], as_of="",
                                fetched_at=_iso_datetime(self.clock()),
                            )
                        else:
                            hk_metadata["source"] = f"{hk_metadata.get('source') or 'snapshot'}+{hk_daily_recovery['source']}"
                            hk_frame = pd.concat(
                                [hk_frame[~hk_frame["code"].isin(recovered["code"])], recovered],
                                ignore_index=True,
                            )
                    hk_coverage = _hk_snapshot_coverage(
                        hk_frame, membership_codes, hk_daily_recovery.get("hkex_suspended_codes", ()),
                    )
                if now.astimezone(SHANGHAI_TZ).time() < wall_time(16, 10) and "intraday_availability" in hk_metadata:
                    hk_coverage["intraday"] = hk_metadata["intraday_availability"]
                excluded = hk_coverage["missing_codes"] + hk_coverage["suspended_codes"]
                hk_frame = hk_frame[~hk_frame["code"].isin(excluded)]
                hk_safe_halt = hk_frame.empty
                hk_warning = "港股通成分或有效报价不可用，已停止该市场主动推荐" if hk_safe_halt else ""
        else:
            hk_frame = pd.DataFrame(columns=("code", "name", "market"))
            hk_metadata = {"source": "market_closed", "session_status": "closed"}
            hk_safe_halt = False
            hk_warning = ""
        hk_candidates: List[Dict[str, Any]] = []
        hk_diagnostics: Dict[str, Any] = {
            "input_count": 0,
            "eligible_count": 0,
            "filtered": {},
        }
        if not hk_safe_halt:
            hk_candidates, hk_diagnostics = _filter_and_rank_l1(
                hk_frame,
                market=MARKET_HK,
                config=self.config,
                limit=self.config.top_hk_history,
            )

        block_reasons = [reason for reason in (a_warning, hk_warning) if reason]
        return L1Result(
            a_candidates=a_candidates,
            hk_candidates=hk_candidates,
            as_of={
                MARKET_A: str(a_metadata.get("as_of") or ""),
                MARKET_HK: str(hk_metadata.get("as_of") or ""),
            },
            diagnostics={
                MARKET_A: a_diagnostics,
                MARKET_HK: hk_diagnostics,
                "l1_llm_calls": 0,
                "a_snapshot_source": a_metadata.get("source") or "",
                "hk_snapshot_source": hk_metadata.get("source") or "",
                "a_snapshot_fetched_at": a_metadata.get("fetched_at") or "",
                "hk_snapshot_fetched_at": hk_metadata.get("fetched_at") or "",
                "a_snapshot_provider_errors": a_metadata.get("provider_errors") or [],
                "a_snapshot_capability_contract": a_metadata.get("capability_contract") or {},
                "hk_snapshot_provider_errors": hk_metadata.get("provider_errors") or [],
                "hk_quote_requested_count": hk_metadata.get("requested_count"),
                "hk_quote_fresh_count": hk_metadata.get("fresh_count"),
                "hk_quote_route_stats": hk_metadata.get("route_stats") or [],
                "hk_quote_expired_during_batch_count": int(hk_metadata.get("expired_during_batch_count") or 0),
                "hk_quote_gap_recovery": hk_metadata.get("quote_gap_recovery") or {},
                "hk_snapshot_coverage": hk_coverage,
                "hk_close_daily_recovery": hk_daily_recovery,
                "hk_membership_age_hours": hk_metadata.get("membership_age_hours"),
                "hk_membership_source": hk_metadata.get("membership_source") or "",
                "hk_membership_remaining_hours": hk_metadata.get(
                    "membership_remaining_hours"
                ),
                "hk_membership_warning_level": hk_metadata.get(
                    "membership_warning_level"
                )
                or "none",
                "hk_membership_warning_threshold_hours": hk_metadata.get(
                    "membership_warning_threshold_hours"
                ),
                "a_full_market_strict": not a_safe_halt,
                "hk_connect_strict": not hk_safe_halt and not hk_coverage.get("missing_codes"),
                "enabled_markets": list(self.config.enabled_markets),
                "market_session_status": {
                    MARKET_A: "active" if a_enabled else "closed",
                    MARKET_HK: "active" if hk_enabled else "closed",
                },
            },
            a_safe_halt=a_safe_halt,
            hk_safe_halt=hk_safe_halt,
            push_block_reasons=block_reasons,
        )

    def _load_a_snapshot(
        self,
        now: datetime,
    ) -> Tuple[pd.DataFrame, Dict[str, Any], bool, str]:
        self._begin_stage("a_share_snapshot", self.config.snapshot_stage_timeout_seconds)
        provider_errors: List[str] = []
        for attempt in range(self.config.snapshot_retries):
            if attempt:
                self._wait_before_snapshot_retry(attempt - 1)
            try:
                raw = self._timed_call(
                    self.a_snapshot_loader,
                    timeout_seconds=self.config.snapshot_provider_timeout_seconds,
                    item_or_symbol=MARKET_A,
                    provider=getattr(
                        self.a_snapshot_loader, "__name__", "a_snapshot_loader"
                    ),
                    attempt=attempt + 1,
                )
                frame_raw, metadata = _coerce_snapshot_payload(raw, now=now)
                if not bool(metadata.get("is_full_a_universe")):
                    raise MarketScanError("A-share provider did not prove full-market coverage")
                raw_contract = _require_snapshot_contract(frame_raw, market=MARKET_A)
                frame = _normalise_snapshot(frame_raw, market=MARKET_A, now=now)
                if frame.empty:
                    raise MarketScanError("A-share full-market provider returned no symbols")
                normalised_contract = _require_snapshot_contract(frame, market=MARKET_A)
                metadata["capability_contract"] = {
                    "raw": raw_contract,
                    "normalised": normalised_contract,
                }
                cache_payload = {
                    "schema_version": SCHEMA_VERSION,
                    "saved_at": _iso_datetime(now),
                    "as_of": metadata["as_of"],
                    "fetched_at": metadata["fetched_at"],
                    "source": str(metadata.get("source") or "a_share_provider"),
                    "provider_errors": [
                        *provider_errors,
                        *(str(item) for item in (metadata.get("provider_errors") or [])),
                    ],
                    "capability_contract": metadata.get("capability_contract") or {},
                    "is_full_a_universe": True,
                    "records": frame.to_dict(orient="records"),
                }
                _atomic_write_json(self.config.a_cache_path, cache_payload)
                metadata["source"] = cache_payload["source"]
                metadata["provider_errors"] = cache_payload["provider_errors"]
                return frame.reset_index(drop=True), metadata, False, ""
            except Exception as exc:  # noqa: BLE001 - bounded retries precede cache fallback.
                if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                    raise
                provider_errors.append(f"attempt_{attempt + 1}:{type(exc).__name__}:{exc}")

        cached = self._read_snapshot_cache(
            now,
            path=self.config.a_cache_path,
            market=MARKET_A,
            trust_field="is_full_a_universe",
            max_age_hours=self.config.a_cache_max_age_hours,
        )
        if cached is not None:
            frame, metadata = cached
            metadata["source"] = f"{metadata.get('source') or 'unknown'}:last_good_cache"
            metadata["provider_error"] = provider_errors[-1] if provider_errors else ""
            metadata["provider_errors"] = provider_errors
            metadata["capability_contract"] = (
                metadata.get("capability_contract")
                or _snapshot_contract_diagnostics(frame, market=MARKET_A)
            )
            return frame, metadata, False, ""

        reason = "A股全市场快照不可用或缓存过期，已安全停止本轮主动推送"
        return (
            pd.DataFrame(columns=("code", "name", "market")),
            {
                "as_of": "",
                "fetched_at": "",
                "source": "unavailable",
                "provider_error": provider_errors[-1] if provider_errors else "",
                "provider_errors": provider_errors,
            },
            True,
            reason,
        )

    def _supplement_hk_membership_quotes(
        self, frame: pd.DataFrame, membership_codes: set[str], now: datetime,
    ) -> Tuple[pd.DataFrame, Dict[str, Any]]:
        """Keep slow full-market pagination out of a usable intraday snapshot."""
        coverage = _hk_snapshot_coverage(frame, membership_codes)
        missing = coverage["missing_codes"]
        gap_loader = self.hk_gap_snapshot_loader
        if gap_loader is not None and now.astimezone(SHANGHAI_TZ).time() < wall_time(16, 10):
            frame, recovery = self._recover_hk_snapshot_gaps(
                frame, missing, now, lambda: gap_loader(missing),
                "is_connect_universe", "hk_gap_snapshot_loader", coverage["covered_count"],
            )
            independent_loader = self.hk_independent_gap_loader
            if independent_loader is not None:
                budget = min(HK_INDEPENDENT_GAP_SECONDS, self.config.snapshot_provider_timeout_seconds)
                refresh_budget = min(HK_FINAL_QUOTE_REFRESH_SECONDS, self.config.snapshot_provider_timeout_seconds)
                expiring = _hk_expiring_prices(frame, self.clock(), budget + refresh_budget)
                unresolved = _hk_snapshot_coverage(frame, membership_codes)["missing_codes"]
                requested = sorted(set(unresolved) | expiring.keys())
                if requested:
                    # Include one recently priced member to check the independent feed.
                    # It is never merged or counted as a recovered gap.
                    control = None
                    if unresolved and not frame.empty:
                        active = frame.loc[~frame["code"].isin(requested)]
                        if not active.empty:
                            control = active.loc[active["provider_timestamp"].map(_parse_datetime).idxmax(), "code"]
                    symbols = requested + ([control] if control else [])
                    frame, independent = self._recover_hk_snapshot_gaps(
                        frame, requested, now, lambda: independent_loader(symbols),
                        "is_connect_universe", "hk_independent_gap_loader", len(membership_codes) - len(unresolved),
                        timeout_seconds=budget, newer_than=expiring, control=control,
                    )
                    independent["expiring_requested_count"] = len(expiring)
                    current = _fresh_hk_intraday_rows(frame, self.clock())
                    independent["remaining_missing_count"] = len(membership_codes - set(current["code"]))
                    recovery["independent"] = independent
                    prior = recovery.setdefault("recovered", {})
                    if not (prior.keys() - independent["recovered"].keys()):
                        recovery["source"] = ""
                    prior.update(independent["recovered"])
            frame, recovery = self._finalise_hk_membership_quotes(frame, membership_codes, now, recovery)
            independent = recovery.get("independent") or {}
            replaced_by_refresh = (recovery.get("refresh") or {}).get("recovered", {})
            independent_codes = set(independent.get("recovered", {})) - set(replaced_by_refresh)
            if independent_codes.intersection(recovery.get("recovered", {})):
                recovery["source"] = "+".join(filter(None, (recovery["source"], independent["source"])))
            if self.hk_all_snapshot_loader is None or not recovery.get("remaining_missing_count"):
                return frame, recovery
            if _hk_snapshot_coverage(frame, membership_codes)["covered_count"]:
                recovery["full_market_fallback"] = {"status": "skipped", "reason": "fresh_targeted_quotes_available"}
                return frame, recovery
            frame, full_market = self._recover_hk_snapshot_gaps(
                frame, sorted(membership_codes), now, self.hk_all_snapshot_loader,
                "is_full_hk_universe", "hk_all_snapshot_loader", 0,
            )
            recovery["full_market_fallback"] = full_market
            recovery["remaining_missing_count"] = full_market["remaining_missing_count"]
            if full_market["recovered"]:
                recovery.update(source=full_market["source"], recovered=full_market["recovered"])
            return frame, recovery
        return self._recover_hk_snapshot_gaps(
            frame, missing, now, self.hk_all_snapshot_loader, "is_full_hk_universe", "hk_all_snapshot_loader",
            coverage["covered_count"],
        )

    def _finalise_hk_membership_quotes(
        self, frame: pd.DataFrame, membership_codes: set[str], now: datetime, recovery: Dict[str, Any],
    ) -> Tuple[pd.DataFrame, Dict[str, Any]]:
        """Refresh gaps and prices that could expire during that same refresh."""
        checked_at = self.clock()
        accepted = _fresh_hk_intraday_rows(frame, checked_at)
        aged = sorted(set(frame["code"]) - set(accepted["code"]))
        coverage = _hk_snapshot_coverage(accepted, membership_codes)
        missing = coverage["missing_codes"]
        refreshed: Dict[str, Any] = {}
        if self.hk_membership_snapshot_loader is not None:
            budget = min(HK_FINAL_QUOTE_REFRESH_SECONDS, self.config.snapshot_provider_timeout_seconds)
            expiring = _hk_expiring_prices(accepted, checked_at, budget)
            requested = sorted(set(missing) | expiring.keys())
        else:
            requested = []
        if requested:
            refresh = self.hk_membership_snapshot_loader
            assert refresh is not None
            frame, refreshed = self._recover_hk_snapshot_gaps(
                accepted, requested, now, lambda: refresh(requested),
                "is_connect_universe", "hk_membership_quote_refresh", coverage["covered_count"],
                timeout_seconds=budget, newer_than=expiring,
            )
            refreshed["expiring_requested_count"] = len(expiring)
            final = _fresh_hk_intraday_rows(frame, self.clock())
        else:
            frame = final = accepted
        final_codes = set(final["code"])
        final_coverage = _hk_snapshot_coverage(final, membership_codes)
        accepted_recovery = {
            code: timestamp for code, timestamp in recovery.get("recovered", {}).items()
            if code in final_codes and code not in refreshed.get("recovered", {})
        }
        refreshed_quotes = {code: timestamp for code, timestamp in refreshed.get("recovered", {}).items()
                            if code in final_codes}
        return final, {
            **recovery,
            "initial_covered_count": recovery.get("initial_covered_count", coverage["covered_count"]),
            "requested_count": recovery.get("requested_count", len(missing)),
            "recovered": {**accepted_recovery, **refreshed_quotes},
            "remaining_missing_count": len(final_coverage["missing_codes"]),
            "expired_before_finalisation": sorted(set(aged) | (set(frame["code"]) - final_codes)),
            "refresh": refreshed,
        }

    def _recover_hk_snapshot_gaps(
        self, frame: pd.DataFrame, missing: Sequence[str], now: datetime,
        loader: Optional[SnapshotLoader], proof_flag: str, provider: str, covered_count: int,
        *, timeout_seconds: Optional[float] = None,
        newer_than: Optional[Mapping[str, datetime]] = None,
        control: Optional[str] = None,
    ) -> Tuple[pd.DataFrame, Dict[str, Any]]:
        if not missing or loader is None:
            return frame, {}
        recovery: Dict[str, Any] = {
            "initial_covered_count": covered_count,
            "requested_count": len(missing),
            "source": "",
            "recovered": {},
            "remaining_missing_count": len(missing),
        }
        if control:
            recovery["control_code"] = control
            recovery["requested_count"] += 1
        requested_at = self.clock()
        try:
            raw = self._timed_call(
                loader,
                timeout_seconds=(min(timeout_seconds, self.config.snapshot_provider_timeout_seconds)
                                 if timeout_seconds is not None else self.config.snapshot_provider_timeout_seconds),
                item_or_symbol=f"{len(missing)}_missing_connect_symbols",
                provider=provider,
            )
            rows, metadata = _coerce_snapshot_payload(raw, now=now)
            if not metadata.get(proof_flag):
                raise MarketScanError("HK quote fallback did not prove requested market coverage")
        except Exception as exc:  # A failed supplement must keep the fresh targeted rows.
            if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                raise
            recovery["error"] = f"{type(exc).__name__}:{exc}"
            return frame, recovery

        extra = _normalise_snapshot(rows, market=MARKET_HK, now=now)
        extra = extra[extra["code"].isin(missing) | (extra["code"] == control)].copy()
        recovery["source"] = metadata.get("source") or "hk_full_market_provider"
        recovery["provider_errors"] = list(metadata.get("provider_errors") or [])
        recovery["provider_rejection_counts"] = metadata.get("rejection_counts", {})
        if "live_snapshot_count" in metadata:
            recovery["live_snapshot_count"] = metadata["live_snapshot_count"]
            recovery["stale_price_at_receipt_count"] = metadata["stale_price_at_receipt_count"]
            recovery["stale_at_receipt"] = metadata.get("stale_at_receipt", {})
            recovery["future_at_receipt_count"] = metadata.get("future_at_receipt_count", 0)
        if metadata.get("route_stats"):
            recovery["provider_routes"] = metadata["route_stats"]
        recovery["missing_normalized_count"] = recovery["requested_count"] - len(extra)
        if extra.empty or "provider_timestamp" not in extra:
            recovery["invalid_timestamp_count"] = len(extra)
            return frame, recovery

        selected_at = self.clock().astimezone(SHANGHAI_TZ)
        trade_date = now.astimezone(SHANGHAI_TZ).date()
        closing = selected_at.time() >= wall_time(16, 10)
        if closing:
            extra = _hk_rows_for_session(extra, selected_at, metadata["fetched_at"])
        provider_times = extra["provider_timestamp"].map(_parse_datetime)
        lower_age = -30.0 if closing else 0.0
        ages = provider_times.map(
            lambda stamp: (selected_at - stamp).total_seconds()
            if pd.notna(stamp) and stamp.astimezone(SHANGHAI_TZ).date() == trade_date else np.nan
        )
        fresh = ages.between(lower_age, HK_QUOTE_FRESHNESS_SECONDS)
        numbers = extra[["price", "change_pct", "volume", "amount"]]
        usable = np.isfinite(numbers).all(axis=1) & numbers[["price", "volume", "amount"]].gt(0).all(axis=1)
        if provider == "hk_independent_gap_loader" and "live_received_at" in metadata:
            # Match authenticated, per-symbol receipts to the current request and usable rows.
            receipts = pd.to_datetime(extra["code"].map(metadata["live_received_at"]).map(_parse_datetime), utc=True)
            stamps = pd.to_datetime(provider_times, utc=True)
            verified = receipts.between(requested_at, selected_at) & stamps.le(receipts) & ages.notna()
            fresh &= verified
            recovery["invalid_receipt_codes"] = sorted(extra.loc[~verified, "code"])
            recovery["invalid_value_codes"] = sorted(extra.loc[~usable, "code"])
            recovery["invalid_value_fields"] = {
                extra.at[idx, "code"]: {
                    field: ("not_finite_or_missing" if not math.isfinite(value) else
                            "zero" if value == 0 else "negative")
                    for field, value in row.items()
                    if not math.isfinite(value) or (field != "change_pct" and value <= 0)
                } for idx, row in numbers.loc[~usable].iterrows()
            }
            valid = verified & usable
            within_window = (receipts - stamps).dt.total_seconds().le(HK_QUOTE_FRESHNESS_SECONDS)
            recovery["invalid_stale_prices"] = {
                row.code: row.price for row in extra.loc[verified & ~usable & ~within_window].itertuples()
                if math.isfinite(row.price) and row.price > 0
            }
            recovery["fresh_at_receipt"] = {
                code: {"price_at": stamp, "received_at": metadata["live_received_at"][code]}
                for code, stamp in extra.loc[valid & within_window, ["code", "provider_timestamp"]].values
            }
            recovery["validated_stale_codes"] = sorted(extra.loc[valid & ~within_window, "code"])
        recovery["invalid_timestamp_count"] = int(ages.isna().sum())
        recovery["future_timestamp_count"] = int(ages.lt(lower_age).sum())
        recovery["stale_timestamp_count"] = int(ages.gt(HK_QUOTE_FRESHNESS_SECONDS).sum())
        recovery["invalid_quote_values_count"] = int((fresh & ~usable).sum())
        extra = extra.loc[fresh & usable & (extra["code"] != control)].assign(is_connect=True)
        if newer_than and not extra.empty:
            existing = pd.to_datetime(extra["code"].map(newer_than), utc=True)
            incoming = pd.to_datetime(extra["provider_timestamp"].map(_parse_datetime), utc=True)
            improves = existing.isna() | incoming.gt(existing)
            recovery["non_improving_timestamp_count"] = int((~improves).sum())
            extra = extra.loc[improves]
        if extra.empty:
            return frame, recovery

        recovery["recovered"] = dict(zip(extra["code"], extra["provider_timestamp"]))
        recovery["remaining_missing_count"] = len(missing) - len(extra)
        return pd.concat([frame[~frame["code"].isin(extra["code"])], extra], ignore_index=True), recovery

    def _load_hk_connect_snapshot(
        self,
        now: datetime,
    ) -> Tuple[pd.DataFrame, Dict[str, Any], bool, str]:
        self._begin_stage(
            "hk_connect_snapshot", self.config.snapshot_stage_timeout_seconds
        )
        intraday_targeted = (self.hk_gap_snapshot_loader is not None
                             and self.hk_membership_snapshot_loader is not None
                             and now.astimezone(SHANGHAI_TZ).time() < wall_time(16, 10))
        provider_errors: List[str] = []
        for attempt in range(self.config.snapshot_retries):
            if attempt:
                self._wait_before_snapshot_retry(attempt - 1)
            try:
                raw = self._timed_call(
                    self.hk_connect_snapshot_loader,
                    timeout_seconds=self.config.snapshot_provider_timeout_seconds,
                    item_or_symbol=MARKET_HK,
                    provider=getattr(
                        self.hk_connect_snapshot_loader,
                        "__name__",
                        "hk_connect_snapshot_loader",
                    ),
                    attempt=attempt + 1,
                )
                frame_raw, metadata = _coerce_snapshot_payload(raw, now=now)
                if not bool(metadata.get("is_connect_universe")):
                    raise MarketScanError("HK provider did not prove Stock Connect membership")
                frame = _normalise_snapshot(frame_raw, market=MARKET_HK, now=now)
                if "is_connect" in frame.columns:
                    frame = frame[frame["is_connect"] == True].copy()  # noqa: E712 - pandas mask
                if frame.empty:
                    raise MarketScanError("HK Stock Connect provider returned no eligible constituents")
                cache_payload = {
                    "schema_version": SCHEMA_VERSION,
                    "saved_at": _iso_datetime(now),
                    "as_of": metadata["as_of"],
                    "fetched_at": metadata["fetched_at"],
                    "membership_fetched_at": _iso_datetime(
                        metadata.get("membership_fetched_at"), fallback=now
                    ),
                    "source": str(metadata.get("source") or "hk_connect_provider"),
                    "membership_source": str(
                        metadata.get("source") or "hk_connect_provider"
                    ),
                    "provider_errors": list(metadata.get("provider_errors") or []),
                    "is_connect_universe": True,
                    "membership_codes": sorted(set(frame["code"].astype(str))),
                }
                self._write_hk_membership_cache(cache_payload)
                if intraday_targeted:
                    # Connect's component feed proves membership, not per-symbol price time.
                    break
                frame = _hk_rows_for_session(frame, self.clock(), metadata["fetched_at"])
                if frame.empty:
                    raise MarketScanError("no verified closing-session HK quotes")
                cache_payload["records"] = frame.to_dict(orient="records")
                _atomic_write_json(self.config.hk_cache_path, cache_payload)
                metadata["source"] = cache_payload["source"]
                metadata["provider_errors"] = cache_payload["provider_errors"]
                metadata["membership_codes"] = cache_payload["membership_codes"]
                metadata["membership_age_hours"] = 0.0
                metadata["membership_source"] = cache_payload["membership_source"]
                metadata.update(
                    _membership_cache_warning(
                        0.0, self.config.hk_membership_cache_max_age_hours
                    )
                )
                return frame.reset_index(drop=True), metadata, False, ""
            except Exception as exc:  # noqa: BLE001 - bounded retries precede cache fallback.
                if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                    raise
                provider_errors.append(f"connect:{type(exc).__name__}:{exc}")
                if intraday_targeted and type(exc).__name__ == "Push2RateLimitError":
                    break

        membership = self._read_hk_membership_cache(now)
        if (self.hk_close_membership_loader is not None
                and now.astimezone(SHANGHAI_TZ).time() < wall_time(16, 10)):
            # Resolve membership before targeted quotes, so additions get
            # requested too. Never infer removal from a missing quote.
            trade_date = now.astimezone(SHANGHAI_TZ).date()
            remaining = min(self._stage_deadline, self._total_deadline) - self.monotonic()
            if remaining > 1:
                try:
                    codes = run_isolated(lambda: self.hk_close_membership_loader(trade_date),
                                         min(12.0, remaining / 3), network_timeout_seconds=6)
                except ResearchCallError as exc:
                    provider_errors.append(f"official_membership:{exc}")
                else:
                    details = {"membership_source": HK_MEMBERSHIP_SOURCE,
                               "membership_fetched_at": _iso_datetime(now), "membership_age_hours": 0.0,
                               **_membership_cache_warning(0, self.config.hk_membership_cache_max_age_hours)}
                    self._write_hk_membership_cache(dict(details, membership_codes=sorted(codes)))
                    membership = codes, details
        if membership is not None and self.hk_membership_snapshot_loader is not None:
            membership_codes, membership_metadata = membership
            for attempt in range(self.config.snapshot_retries):
                if attempt:
                    self._wait_before_snapshot_retry(attempt - 1)
                try:
                    raw = self._timed_call(
                        lambda: self.hk_membership_snapshot_loader(
                            sorted(membership_codes)
                        ),
                        timeout_seconds=self.config.snapshot_provider_timeout_seconds,
                        item_or_symbol=f"{len(membership_codes)}_connect_symbols",
                        provider=getattr(
                            self.hk_membership_snapshot_loader,
                            "__name__",
                            "hk_membership_snapshot_loader",
                        ),
                        attempt=attempt + 1,
                    )
                    frame_raw, metadata = _coerce_snapshot_payload(raw, now=now)
                    if not bool(metadata.get("is_connect_universe")):
                        raise MarketScanError(
                            "HK membership quote fallback lost membership provenance"
                        )
                    frame = _normalise_snapshot(frame_raw, market=MARKET_HK, now=now)
                    frame = frame[frame["code"].isin(membership_codes)].copy()
                    first_check = self.clock()
                    if intraday_targeted:
                        frame = _fresh_hk_intraday_rows(frame, first_check)
                    else:
                        frame = _hk_rows_for_session(frame, first_check, metadata["fetched_at"])
                    if frame.empty and not intraday_targeted:
                        raise MarketScanError(
                            "HK membership quote fallback returned no fresh constituents"
                        )
                    frame["is_connect"] = True
                    provider_errors.extend(
                        str(item) for item in (metadata.get("provider_errors") or [])
                    )
                    quote_source = str(
                        metadata.get("source") or "hk_membership_quote_provider"
                    )
                    frame, gap_recovery = self._supplement_hk_membership_quotes(
                        frame, membership_codes, now
                    )
                    if intraday_targeted:
                        finished = self.clock()
                        if quote_source == "tencent.hk_membership_batch":
                            _corroborate_hk_stale(gap_recovery, metadata.get("stale_evidence", {}), finished)
                        metadata["intraday_availability"] = _hk_intraday_availability(
                            _hk_snapshot_coverage(frame, membership_codes), gap_recovery,
                            started=first_check, finished=finished,
                        )
                        metadata["fetched_at"] = _iso_datetime(finished)
                        metadata["as_of"] = (max(frame["provider_timestamp"].map(_parse_datetime)).isoformat()
                                             if not frame.empty else "")
                    if gap_recovery.get("full_market_fallback", {}).get("recovered"):
                        quote_source = gap_recovery["source"]
                    elif gap_recovery.get("recovered") and gap_recovery.get("source"):
                        quote_source = f'{quote_source}+{gap_recovery["source"]}'
                    cache_payload = {
                        "schema_version": SCHEMA_VERSION,
                        "saved_at": _iso_datetime(now),
                        "as_of": metadata["as_of"],
                        "fetched_at": metadata["fetched_at"],
                        "membership_fetched_at": membership_metadata[
                            "membership_fetched_at"
                        ],
                        "source": quote_source,
                        "membership_source": membership_metadata[
                            "membership_source"
                        ],
                        "provider_errors": provider_errors,
                        "is_connect_universe": True,
                        "membership_codes": sorted(membership_codes),
                        "records": frame.to_dict(orient="records"),
                        "quote_gap_recovery": gap_recovery,
                    }
                    if not frame.empty:
                        _atomic_write_json(self.config.hk_cache_path, cache_payload)
                    metadata.update(
                        {
                            "source": quote_source,
                            "membership_codes": cache_payload["membership_codes"],
                            "provider_errors": provider_errors,
                            "quote_gap_recovery": gap_recovery,
                            "membership_age_hours": membership_metadata[
                                "membership_age_hours"
                            ],
                            "membership_source": membership_metadata[
                                "membership_source"
                            ],
                            "membership_remaining_hours": membership_metadata[
                                "membership_remaining_hours"
                            ],
                            "membership_warning_level": membership_metadata[
                                "membership_warning_level"
                            ],
                            "membership_warning_threshold_hours": (
                                membership_metadata[
                                    "membership_warning_threshold_hours"
                                ]
                            ),
                        }
                    )
                    return frame.reset_index(drop=True), metadata, False, ""
                except Exception as exc:  # noqa: BLE001 - bounded provider fallback.
                    if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                        raise
                    provider_errors.append(
                        f"membership_quotes:{type(exc).__name__}:{exc}"
                    )

        if membership is not None and self.hk_all_snapshot_loader is not None:
            membership_codes, membership_metadata = membership
            for attempt in range(self.config.snapshot_retries):
                if attempt:
                    self._wait_before_snapshot_retry(attempt - 1)
                try:
                    raw = self._timed_call(
                        self.hk_all_snapshot_loader,
                        timeout_seconds=self.config.snapshot_provider_timeout_seconds,
                        item_or_symbol="all_hk_quotes",
                        provider=getattr(
                            self.hk_all_snapshot_loader,
                            "__name__",
                            "hk_all_snapshot_loader",
                        ),
                        attempt=attempt + 1,
                    )
                    frame_raw, metadata = _coerce_snapshot_payload(raw, now=now)
                    if not bool(metadata.get("is_full_hk_universe")):
                        raise MarketScanError("HK quote fallback did not prove full-market coverage")
                    frame = _normalise_snapshot(frame_raw, market=MARKET_HK, now=now)
                    frame = frame[frame["code"].isin(membership_codes)].copy()
                    frame = _hk_rows_for_session(frame, self.clock(), metadata["fetched_at"])
                    if intraday_targeted:
                        frame = _fresh_hk_intraday_rows(frame, self.clock())
                    if frame.empty:
                        raise MarketScanError(
                            "HK quote fallback had no overlap with cached Connect membership"
                        )
                    frame["is_connect"] = True
                    provider_errors.extend(
                        str(item) for item in (metadata.get("provider_errors") or [])
                    )
                    quote_source = str(
                        metadata.get("source") or "hk_full_market_provider"
                    )
                    cache_payload = {
                        "schema_version": SCHEMA_VERSION,
                        "saved_at": _iso_datetime(now),
                        "as_of": metadata["as_of"],
                        "fetched_at": metadata["fetched_at"],
                        "membership_fetched_at": membership_metadata[
                            "membership_fetched_at"
                        ],
                        "source": quote_source,
                        "membership_source": membership_metadata[
                            "membership_source"
                        ],
                        "provider_errors": provider_errors,
                        "is_connect_universe": True,
                        "membership_codes": sorted(membership_codes),
                        "records": frame.to_dict(orient="records"),
                    }
                    _atomic_write_json(self.config.hk_cache_path, cache_payload)
                    metadata.update(
                        {
                            "source": quote_source,
                            "membership_codes": cache_payload["membership_codes"],
                            "provider_errors": provider_errors,
                            "membership_age_hours": membership_metadata[
                                "membership_age_hours"
                            ],
                            "membership_source": membership_metadata[
                                "membership_source"
                            ],
                            "membership_remaining_hours": membership_metadata[
                                "membership_remaining_hours"
                            ],
                            "membership_warning_level": membership_metadata[
                                "membership_warning_level"
                            ],
                            "membership_warning_threshold_hours": (
                                membership_metadata[
                                    "membership_warning_threshold_hours"
                                ]
                            ),
                        }
                    )
                    return frame.reset_index(drop=True), metadata, False, ""
                except Exception as exc:  # noqa: BLE001 - bounded provider fallback.
                    if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                        raise
                    provider_errors.append(f"all_hk:{type(exc).__name__}:{exc}")

        cached = self._read_snapshot_cache(
            now,
            path=self.config.hk_cache_path,
            market=MARKET_HK,
            trust_field="is_connect_universe",
            max_age_hours=self.config.hk_cache_max_age_hours,
            membership_max_age_hours=self.config.hk_membership_cache_max_age_hours,
        )
        if cached is not None:
            frame, metadata = cached
            metadata["source"] = f"{metadata.get('source') or 'unknown'}:last_good_cache"
            metadata["provider_error"] = provider_errors[-1] if provider_errors else ""
            metadata["provider_errors"] = provider_errors
            if membership is not None:
                membership_codes, membership_metadata = membership
                metadata.update(membership_metadata, membership_codes=sorted(membership_codes))
            if intraday_targeted:
                frame = _fresh_hk_intraday_rows(frame, self.clock())
            return frame, metadata, False, ""

        reason = "港股通成分数据不可用或缓存过期，已安全停止本轮主动推送"
        return (
            pd.DataFrame(columns=("code", "name", "market")),
            {
                "as_of": "",
                "fetched_at": "",
                "source": "unavailable",
                "provider_error": provider_errors[-1] if provider_errors else "",
                "provider_errors": provider_errors,
                **(membership[1] if membership is not None else {}),
                "membership_codes": sorted(membership[0]) if membership is not None else [],
            },
            True,
            reason,
        )

    def _load_hkex_close_with_retry(
        self, trade_date: date, codes: set[str], deadline: float, diagnostics: Dict[str, Any]
    ) -> Optional[dict]:
        loader = self.hk_close_bulk_loader
        assert loader is not None
        attempts: list[dict] = []
        diagnostics["hkex_attempts"] = attempts
        for delay in HKEX_CLOSE_RETRY_DELAYS:
            if delay:
                # Keep enough time for this fetch and the existing daily fallback.
                if deadline - self.monotonic() < delay + HKEX_CLOSE_ATTEMPT_SECONDS + HK_CLOSE_DAILY_BUDGET_SECONDS:
                    break
                self.sleeper(delay)
            remaining = deadline - self.monotonic() - (HK_CLOSE_DAILY_BUDGET_SECONDS if delay else 0.0)
            if remaining <= 0:
                break
            started_at = _iso_datetime(self.clock())
            execution: dict = {}
            error = ""
            result = None
            status_match = None
            try:
                result = run_isolated(
                    lambda: loader(trade_date, codes),
                    min(remaining, HKEX_CLOSE_ATTEMPT_SECONDS),
                    network_timeout_seconds=12.0,
                    execution_diagnostics=execution,
                )
            except ResearchCallError as exc:
                error = exc.error_class
                # Custom loaders may raise a requests HTTPError without reporting the phase.
                if error == "HTTPError":
                    status_match = re.search(r"\b([45][0-9]{2}) (?:Client|Server) Error\b", str(exc))
            status = next(
                (int(item["phase"].rsplit("_", 1)[1]) for item in reversed(execution.get("phases", []))
                 if item["phase"].startswith("official_http_status_")),
                int(status_match[1]) if status_match else None,
            )
            attempts.append({
                "started_at": started_at, "finished_at": _iso_datetime(self.clock()),
                "http_status": status, "error": error,
            })
            if status is not None:
                diagnostics["hkex_http_status"] = status
            if not error:
                diagnostics.pop("hkex_error", None)
                return result
            diagnostics["hkex_error"] = error
            if error in {"IsolationUnsupported", "WorkerCleanupFailed"}:
                diagnostics["stop_reason"] = error
            if error != "HTTPError" or status != 404:
                break
        return None

    def _recover_hk_close_daily(
        self, missing: Sequence[str], frame: pd.DataFrame, now: datetime
    ) -> Tuple[pd.DataFrame, Dict[str, Any]]:
        """Fill missing L1 rows with verified, unadjusted same-day closing bars."""
        trade_date = now.astimezone(SHANGHAI_TZ).date()
        diagnostics: Dict[str, Any] = {
            "source": HK_CLOSE_DAILY_SOURCE,
            "trade_date": trade_date.isoformat(),
            "attempts": {},
            "recovered": {},
        }
        loader = self.hk_close_daily_loader
        assert loader is not None
        try:
            bulk_budget = HKEX_CLOSE_BUDGET_SECONDS if self.hk_close_bulk_loader is not None else 0.0
            if self.hk_close_confirmation_loader is not None:
                bulk_budget += HK_CLOSE_CONFIRMATION_BUDGET_SECONDS
            budget, _ = self._remaining_call_budget(bulk_budget + HK_CLOSE_DAILY_BUDGET_SECONDS)
        except MarketScanDeadlineExceeded as exc:
            if exc.scope == "total":
                raise
            diagnostics["stop_reason"] = "snapshot_budget_exhausted"
            return pd.DataFrame(), diagnostics
        deadline = self.monotonic() + budget
        names = frame.set_index("code")["name"].to_dict()
        if self.hk_close_bulk_loader is not None:
            bulk = self._load_hkex_close_with_retry(trade_date, set(missing), deadline, diagnostics)
            if "stop_reason" in diagnostics:
                return pd.DataFrame(), diagnostics
            if bulk is not None:
                diagnostics["hkex_suspended_codes"] = bulk["suspended"]
                for code, row in bulk["rows"].items():
                    row["name"] = names.get(code) or row["name"]
                    diagnostics["recovered"][code] = row
                if bulk["rows"]:
                    diagnostics["source"] = HKEX_CLOSE_SOURCE
                missing = [code for code in missing if code not in bulk["rows"]
                           and code not in bulk["suspended"]]
        if missing and self.hk_close_confirmation_loader is not None:
            clock_budget = min(HK_CLOSE_CONFIRMATION_BUDGET_SECONDS,
                               deadline - self.monotonic() - HK_CLOSE_DAILY_BUDGET_SECONDS)
            if clock_budget > 0:
                try:
                    confirmed = run_isolated(
                        lambda: self.hk_close_confirmation_loader(trade_date, set(missing)),
                        clock_budget,
                    )
                except ResearchCallError as exc:
                    diagnostics["closing_snapshot_confirmation"] = {"error": exc.error_class}
                else:
                    admitted = {code: row for code, row in confirmed["rows"].items()
                                if code in missing and row.get("trade_date") == trade_date.isoformat()}
                    diagnostics["closing_snapshot_confirmation"] = {
                        "requested_count": len(missing), "recovered_count": len(admitted),
                        "tencent_count": confirmed["tencent_count"], "sina_count": confirmed["sina_count"],
                        "provider_errors": confirmed["provider_errors"],
                    }
                    if admitted:
                        diagnostics["source"] = (
                            f"{HKEX_CLOSE_SOURCE}+{HK_CLOSE_CONFIRMATION_SOURCE}"
                            if diagnostics["source"] == HKEX_CLOSE_SOURCE else HK_CLOSE_CONFIRMATION_SOURCE
                        )
                        for code, row in admitted.items():
                            diagnostics["recovered"][code] = dict(row, name=names.get(code) or row["name"])
                        missing = [code for code in missing if code not in admitted]
        deadline = min(deadline, self.monotonic() + HK_CLOSE_DAILY_BUDGET_SECONDS)
        for code in missing[:HK_CLOSE_DAILY_MAX_REQUESTS]:
            remaining = deadline - self.monotonic()
            if remaining <= 0:
                diagnostics["stop_reason"] = "budget_exhausted"
                break
            try:
                raw = run_isolated(
                    lambda: loader(code, trade_date),
                    min(remaining, HK_CLOSE_DAILY_REQUEST_SECONDS),
                )
            except ResearchCallError as exc:
                diagnostics["attempts"][code] = exc.error_class
                if exc.error_class in {
                    "IsolationUnsupported", "WorkerCleanupFailed", "Push2RateLimitError",
                    "AkshareAPIUnavailable",
                }:
                    diagnostics["stop_reason"] = exc.error_class
                    break
                continue
            if not isinstance(raw, pd.DataFrame) or "日期" not in raw:
                diagnostics["attempts"][code] = "no_same_day_bar"
                continue
            day = raw.loc[raw["日期"].astype(str).eq(trade_date.isoformat())]
            if len(day) != 1:
                diagnostics["attempts"][code] = "no_unique_same_day_bar"
                continue
            row = day.iloc[0]
            price = _finite_float(row.get("收盘"))
            change = _finite_float(row.get("涨跌幅"))
            volume = _finite_float(row.get("成交量"))
            amount = _finite_float(row.get("成交额"))
            if (
                price is None or price <= 0 or change is None
                or volume is None or volume < 0 or amount is None or amount < 0
            ):
                diagnostics["attempts"][code] = "invalid_close_fields"
                continue
            if HK_CLOSE_DAILY_SOURCE not in diagnostics["source"]:
                diagnostics["source"] += f"+{HK_CLOSE_DAILY_SOURCE}"
            diagnostics["attempts"][code] = "recovered"
            diagnostics["recovered"][code] = {
                "code": code, "name": names.get(code) or code, "price": price,
                "change_pct": change, "volume": volume, "amount": amount,
                "turnover_rate": _finite_float(row.get("换手率")), "is_connect": True,
                "source": HK_CLOSE_DAILY_SOURCE, "trade_date": trade_date.isoformat(),
            }
        diagnostics.setdefault(
            "stop_reason", "request_limit" if len(missing) > HK_CLOSE_DAILY_MAX_REQUESTS else "completed"
        )
        recovered = _normalise_snapshot(
            pd.DataFrame(diagnostics["recovered"].values()), market=MARKET_HK, now=now,
        )
        return recovered, diagnostics

    def _write_hk_membership_cache(self, snapshot: Mapping[str, Any]) -> None:
        """Persist constituent membership separately from volatile quote data."""

        membership_codes = sorted(
            {
                code
                for code in (
                    _normalise_symbol(item, MARKET_HK)
                    for item in (snapshot.get("membership_codes") or [])
                )
                if code
            }
        )
        if not membership_codes:
            raise MarketScanError("HK Connect membership cache would be empty")
        payload = {
            "schema_version": SCHEMA_VERSION,
            "saved_at": str(snapshot.get("membership_fetched_at") or ""),
            "membership_fetched_at": str(
                snapshot.get("membership_fetched_at") or ""
            ),
            "membership_source": str(
                snapshot.get("membership_source") or snapshot.get("source") or ""
            ),
            "is_connect_universe": True,
            "membership_codes": membership_codes,
        }
        _atomic_write_json(self.config.hk_membership_cache_path, payload)

    def _read_hk_membership_cache(
        self, now: datetime
    ) -> Optional[Tuple[set[str], Dict[str, Any]]]:
        """Read membership independently from quote freshness.

        A fresh all-HK quote can safely refresh prices only when it is filtered
        through a bounded, previously proven Stock Connect constituent set.
        Refreshing quotes never extends the constituent-set lifetime.
        """

        payload: Optional[Mapping[str, Any]] = None
        for path in (
            self.config.hk_membership_cache_path,
            self.config.hk_cache_path,
        ):
            try:
                candidate = json.loads(path.read_text(encoding="utf-8"))
            except (FileNotFoundError, OSError, json.JSONDecodeError):
                continue
            if isinstance(candidate, Mapping) and candidate.get(
                "is_connect_universe"
            ):
                payload = candidate
                break
        if payload is None:
            return None
        if not isinstance(payload, Mapping) or not payload.get("is_connect_universe"):
            return None
        membership_fetched_at = _parse_datetime(
            payload.get("membership_fetched_at") or payload.get("saved_at")
        )
        if membership_fetched_at is None:
            return None
        age_hours = (
            now.astimezone(timezone.utc) - membership_fetched_at
        ).total_seconds() / 3600.0
        if (
            age_hours < 0
            or age_hours > self.config.hk_membership_cache_max_age_hours
        ):
            return None
        raw_membership_codes = payload.get("membership_codes")
        if isinstance(raw_membership_codes, list):
            codes = {
                code
                for code in (
                    _normalise_symbol(item, MARKET_HK)
                    for item in raw_membership_codes
                )
                if code
            }
        else:
            frame = _normalise_snapshot(
                pd.DataFrame(payload.get("records") or []),
                market=MARKET_HK,
                now=now,
            )
            codes = set(frame["code"].astype(str)) if not frame.empty else set()
        if not codes:
            return None
        return codes, {
            "membership_fetched_at": _iso_datetime(membership_fetched_at),
            "membership_age_hours": round(age_hours, 4),
            "membership_source": str(
                payload.get("membership_source") or payload.get("source") or ""
            ),
            **_membership_cache_warning(
                age_hours, self.config.hk_membership_cache_max_age_hours
            ),
        }

    @staticmethod
    def _read_snapshot_cache(
        now: datetime,
        *,
        path: Path,
        market: str,
        trust_field: str,
        max_age_hours: float,
        membership_max_age_hours: Optional[float] = None,
    ) -> Optional[Tuple[pd.DataFrame, Dict[str, Any]]]:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return None
        if not isinstance(payload, Mapping) or not payload.get(trust_field):
            return None
        saved_at = _parse_datetime(payload.get("saved_at"))
        now_utc = now.astimezone(timezone.utc)
        if saved_at is None:
            return None
        age_hours = (now_utc - saved_at).total_seconds() / 3600.0
        if age_hours < 0 or age_hours > max_age_hours:
            return None
        membership_fetched_at = _parse_datetime(
            payload.get("membership_fetched_at") or payload.get("saved_at")
        )
        if membership_max_age_hours is not None:
            if membership_fetched_at is None:
                return None
            membership_age_hours = (
                now_utc - membership_fetched_at
            ).total_seconds() / 3600.0
            if (
                membership_age_hours < 0
                or membership_age_hours > membership_max_age_hours
            ):
                return None
        frame = _normalise_snapshot(
            pd.DataFrame(payload.get("records") or []),
            market=market,
            now=now,
        )
        if frame.empty:
            return None
        source = str(payload.get("source") or "")
        if market == MARKET_HK:
            source = source.replace(":cached_connect_membership", "")
        metadata = {
            "as_of": str(payload.get("as_of") or ""),
            "fetched_at": str(payload.get("fetched_at") or payload.get("saved_at") or ""),
            "source": source,
            "cache_age_hours": age_hours,
            trust_field: True,
        }
        if market == MARKET_HK:
            raw_codes = payload.get("membership_codes")
            metadata["membership_codes"] = sorted(
                {_normalise_symbol(code, MARKET_HK) for code in raw_codes} - {""}
                if isinstance(raw_codes, list)
                else set(frame["code"])
            )
        if membership_fetched_at is not None:
            membership_age_hours = (
                now_utc - membership_fetched_at
            ).total_seconds() / 3600.0
            metadata["membership_age_hours"] = round(membership_age_hours, 4)
            metadata["membership_source"] = str(
                payload.get("membership_source") or ""
            )
            if membership_max_age_hours is not None:
                metadata.update(
                    _membership_cache_warning(
                        membership_age_hours, membership_max_age_hours
                    )
                )
        return frame, metadata

    def run(self) -> Dict[str, Any]:
        """Run all stages and return a JSON-serialisable result."""

        self._start_scan_budget()
        generated_at = _iso_datetime(self.clock())
        l1 = self.run_l1()
        history_candidates: List[Dict[str, Any]] = []
        history_rejections: Dict[str, str] = {}
        history_inputs = [*l1.a_candidates, *l1.hk_candidates]
        self._begin_stage("history_and_trade_plan", self.config.history_stage_timeout_seconds)
        for index, candidate in enumerate(history_inputs):
            code = str(candidate.get("code") or "")
            try:
                raw_history = self._timed_call(
                    lambda candidate_code=code: self.history_loader(
                        candidate_code, self.config.history_lookback_days
                    ),
                    timeout_seconds=self.config.history_symbol_timeout_seconds,
                    item_or_symbol=f"{index + 1}/{len(history_inputs)}:{code}",
                    provider=getattr(
                        self.history_loader, "__name__", "history_loader"
                    ),
                )
                history, source = _normalise_history(raw_history)
                enriched, rejection = _history_features(
                    candidate,
                    history,
                    source=source,
                    config=self.config,
                )
            except MarketScanDeadlineExceeded as exc:
                if exc.scope == "total":
                    raise
                if exc.scope == "stage":
                    self._runtime_failures.append("market_scan_stage_timeout:history")
                    for remaining in history_inputs[index:]:
                        remaining_code = str(remaining.get("code") or "")
                        history_rejections[remaining_code] = "history_stage_timeout"
                    break
                enriched, rejection = None, "history_timeout"
            except Exception as exc:  # noqa: BLE001 - one symbol must not abort the scan.
                enriched, rejection = None, f"history_error:{type(exc).__name__}"
            if enriched is None:
                history_rejections[code] = rejection or "history_unavailable"
                continue
            plan, plan_rejection = _build_trade_plan(enriched, config=self.config)
            if plan is None:
                history_rejections[code] = plan_rejection or "trade_plan_invalid"
                continue
            enriched["plan"] = plan
            history_candidates.append(enriched)

        ranked = _rank_l2(history_candidates)[: self.config.final_top_n]
        evidence_contracts: Dict[str, Dict[str, Any]] = {}
        research_requested_count = 0
        research_attempted_count = 0
        research_available_count = 0
        research_status_counts = {"complete": 0, "partial": 0, "unavailable": 0}
        research_block_counts = {"fundamentals": 0, "news": 0, "announcements": 0}
        research_field_counts = {key: 0 for key in ("pe_ratio", "pb_ratio", "dated_financial_report", "revenue",
                                                   "net_profit_parent", "operating_cash_flow", "roe", "announcement_body_excerpt",
                                                   "revenue_yoy", "net_profit_yoy", "historical_announcement_index",
                                                   "historical_announcement_excerpt")}
        announcement_reasons: Dict[str, int] = {}
        research_errors: Dict[str, List[str]] = {}
        review_payload = []
        self._begin_stage(
            "research_enrichment", self.config.research_stage_timeout_seconds
        )
        research_stage_exhausted = False
        for index, candidate in enumerate(ranked):
            code = str(candidate.get("code") or "")
            research_evidence: Dict[str, Any] = {}
            if self.research_evidence_loader is not None:
                research_requested_count += 1
                if research_stage_exhausted:
                    research_evidence = {
                        "attempted": True,
                        "status": "unavailable",
                        "errors": ["research_stage_timeout"],
                    }
                else:
                    try:
                        research_candidate = copy.deepcopy(candidate)
                        research_candidate["_research_timeout_seconds"] = self._remaining_call_budget(
                            self.config.research_symbol_timeout_seconds
                        )[0]
                        is_a = candidate.get("market") == MARKET_A
                        research_candidate["_research_snapshot_source"] = l1.diagnostics.get(
                            "a_snapshot_source" if is_a else "hk_snapshot_source", ""
                        )
                        research_candidate["_research_snapshot_fetched_at"] = l1.diagnostics.get(
                            "a_snapshot_fetched_at" if is_a else "hk_snapshot_fetched_at", ""
                        )
                        raw_research = self._timed_call(
                            lambda candidate_value=research_candidate: (
                                self.research_evidence_loader(candidate_value)
                            ),
                            timeout_seconds=self.config.research_symbol_timeout_seconds,
                            item_or_symbol=f"{index + 1}/{len(ranked)}:{code}",
                            provider=getattr(
                                self.research_evidence_loader,
                                "__name__",
                                "research_evidence_loader",
                            ),
                        )
                        if isinstance(raw_research, Mapping):
                            research_evidence = dict(raw_research)
                        else:
                            research_evidence = {
                                "attempted": True,
                                "status": "unavailable",
                                "errors": ["research_evidence_invalid_payload"],
                            }
                    except MarketScanDeadlineExceeded as exc:
                        if exc.scope == "total":
                            raise
                        research_stage_exhausted = exc.scope == "stage"
                        research_evidence = {
                            "attempted": True,
                            "status": "unavailable",
                            "errors": [
                                "research_stage_timeout"
                                if research_stage_exhausted
                                else "research_evidence_timeout"
                            ],
                        }
                    except Exception as exc:  # noqa: BLE001 - one symbol must not abort review.
                        research_evidence = {
                            "attempted": True,
                            "status": "unavailable",
                            "errors": [
                                f"research_evidence_error:{type(exc).__name__}"
                            ],
                        }
                research_evidence["attempted"] = True
                research_attempted_count += 1
                def research_block(key: str, payload_key: str) -> Any:
                    block = research_evidence.get(key)
                    return block.get(payload_key) if isinstance(block, Mapping) else None
                blocks = {
                    "fundamentals": research_block("fundamentals", "data"),
                    "news": research_block("announcements_and_news", "items"),
                    "announcements": research_block("announcements", "items"),
                }
                block_available = {key: meaningful(value) for key, value in blocks.items()}
                if any(block_available.values()):
                    research_available_count += 1
                complete = (
                    str(research_evidence.get("status") or "").lower() == "complete"
                    and all(block_available.values())
                )
                evidence_status = "complete" if complete else "partial" if any(block_available.values()) else "unavailable"
                research_status_counts[evidence_status] += 1
                for key, has_block in block_available.items():
                    research_block_counts[key] += int(has_block)
                def as_mapping(value):
                    return value if isinstance(value, Mapping) else {}
                fundamental_data = as_mapping(blocks["fundamentals"])
                valuation_data = as_mapping(as_mapping(fundamental_data.get("valuation")).get("data"))
                financial_report = as_mapping(as_mapping(as_mapping(fundamental_data.get("earnings")).get("data")).get("financial_report"))
                for field in ("pe_ratio", "pb_ratio"):
                    research_field_counts[field] += int(_finite_float(valuation_data.get(field)) is not None)
                for field in ("revenue", "net_profit_parent", "operating_cash_flow", "roe"):
                    research_field_counts[field] += int(_finite_float(financial_report.get(field)) is not None)
                research_field_counts["dated_financial_report"] += int(bool(financial_report.get("report_date")))
                research_field_counts["announcement_body_excerpt"] += int(any(
                    has_announcement_excerpt(item) for item in (blocks["announcements"] or [])
                ))
                reason = research_block("announcements", "coverage_reason")
                if reason not in ("excerpt_available", "empty_index", "outside_window", "index_rejected",
                                  "excerpt_unavailable", "lookup_failed"):
                    reason = "unclassified"
                announcement_reasons[reason] = announcement_reasons.get(reason, 0) + 1
                growth = as_mapping(as_mapping(fundamental_data.get("growth")).get("data"))
                for field in ("revenue_yoy", "net_profit_yoy"):
                    research_field_counts[field] += int(_finite_float(growth.get(field)) is not None)
                historical = research_block("historical_announcements", "items") or []
                research_field_counts["historical_announcement_index"] += int(meaningful(historical))
                research_field_counts["historical_announcement_excerpt"] += int(any(
                    has_announcement_excerpt(item) for item in historical
                ))
                errors = research_evidence.get("errors")
                if isinstance(errors, list) and errors:
                    research_errors[code] = [str(item) for item in errors[:3]]
            payload = self._candidate_for_review(candidate)
            is_a_share = candidate.get("market") == MARKET_A
            evidence_contract = _build_v4_evidence_contract(
                candidate,
                as_of=str(l1.as_of.get(str(candidate.get("market"))) or ""),
                snapshot_fetched_at=str(
                    l1.diagnostics.get(
                        "a_snapshot_fetched_at"
                        if is_a_share
                        else "hk_snapshot_fetched_at"
                    )
                    or ""
                ),
                snapshot_source=str(
                    l1.diagnostics.get(
                        "a_snapshot_source" if is_a_share else "hk_snapshot_source"
                    )
                    or ""
                ),
                research_evidence=research_evidence,
            )
            evidence_contracts[code] = evidence_contract
            payload.update(copy.deepcopy(evidence_contract))
            # Rejected PDF headers and index rows are audit evidence, not
            # company facts. Keep them in the artifact contract, never in
            # either duplicate representation supplied to a model reviewer.
            review_research = payload.get("research_evidence") or {}
            review_research.pop("diagnostics", None)
            for block in (review_research.get("announcements"), review_research.get("historical_announcements"),
                          (payload.get("facts") or {}).get("official_announcements")):
                if not isinstance(block, dict):
                    continue
                block.pop("rejected_rows", None)
                for item in block.get("items") or []:
                    if isinstance(item, dict):
                        item.pop("body_diagnostics", None)
            payload["review_request"] = {
                "proposed_action": "advance_to_intraday_entry_zone_review",
                "deterministic_initial_position_fraction_range": [0.025, 0.10],
                "sizing_policy": (
                    "双模型均pass时规则门按普通/强/极强机会分级；"
                    "一方pass且另一方仅因非关键数据缺失watch时最多2.5%，"
                    "模型不得自行决定仓位"
                ),
                "immediate_buy": False,
                "auto_order": False,
                "human_confirmation_required": True,
            }
            review_payload.append(payload)
        self._begin_stage("dual_model_review", self.config.reviewer_stage_timeout_seconds)
        collect_qwen = self._start_reviewer(
            "qwen",
            self.qwen_reviewer,
            review_payload,
            ranked,
        )
        collect_deepseek = self._start_reviewer(
            "deepseek",
            self.deepseek_reviewer,
            review_payload,
            ranked,
        )
        qwen_reviews, qwen_error = collect_qwen()
        deepseek_reviews, deepseek_error = collect_deepseek()
        # Only explicitly quarantined missing votes can reach here without
        # a channel error. Publish a complete intersection, preserving ranks.
        review_complete = not qwen_error and not deepseek_error
        isolated_codes = [
            str(row["code"]) for row in ranked
            if review_complete and (row["code"] not in qwen_reviews or row["code"] not in deepseek_reviews)
        ]
        if ranked and len(isolated_codes) == len(ranked):
            review_complete = False

        candidates: List[Dict[str, Any]] = []
        candidate_rejection_reasons: Dict[str, int] = {}
        candidate_rejection_reasons_by_market: Dict[str, Dict[str, int]] = {
            MARKET_A: {},
            MARKET_HK: {},
        }
        dual_pass_count = 0
        conditional_consensus_count = 0
        actionable_count = 0
        actionable_by_market = {MARKET_A: 0, MARKET_HK: 0}
        hk_coverage = l1.diagnostics["hk_snapshot_coverage"]
        hk_coverage_incomplete = bool(
            hk_coverage.get("intraday", {}).get("unverified_codes", hk_coverage.get("missing_codes"))
        ) and not l1.hk_safe_halt
        market_snapshot_complete = {
            MARKET_A: not l1.a_safe_halt,
            MARKET_HK: not (l1.hk_safe_halt or hk_coverage_incomplete),
        }

        def count_candidate_rejection(reason: str, market: str) -> None:
            candidate_rejection_reasons[reason] = (
                candidate_rejection_reasons.get(reason, 0) + 1
            )
            market_reasons = candidate_rejection_reasons_by_market.setdefault(
                market, {}
            )
            market_reasons[reason] = market_reasons.get(reason, 0) + 1

        for rank, candidate in enumerate(ranked, start=1):
            code = str(candidate["code"])
            candidate_market = str(candidate.get("market") or "")
            if code in isolated_codes:
                count_candidate_rejection("isolated_review_failure", candidate_market)
                continue
            candidate_snapshot_complete = bool(
                market_snapshot_complete.get(candidate_market, False)
            )
            qwen_raw = qwen_reviews.get(code) or _missing_review(
                qwen_error or "qwen_review_missing"
            )
            deepseek_raw = deepseek_reviews.get(code) or _missing_review(
                deepseek_error or "deepseek_review_missing"
            )
            qwen, qwen_entry_timing_override = _effective_review_for_consensus(
                qwen_raw, candidate
            )
            deepseek, deepseek_entry_timing_override = _effective_review_for_consensus(
                deepseek_raw, candidate
            )
            timing_override_used = bool(
                qwen_entry_timing_override or deepseek_entry_timing_override
            )
            disagreement = qwen["verdict"] != deepseek["verdict"]
            hard_risk = bool(qwen["hard_risk"] or deepseek["hard_risk"])
            both_pass = qwen["verdict"] == deepseek["verdict"] == "pass"
            if both_pass:
                dual_pass_count += 1
            one_pass_one_watch = {qwen["verdict"], deepseek["verdict"]} == {
                "pass",
                "watch",
            }
            watch_review = (
                qwen if qwen["verdict"] == "watch" else deepseek
                if deepseek["verdict"] == "watch"
                else {}
            )
            final_score = (
                float(candidate.get("technical_score") or 0.0) * 0.70
                + float(qwen["confidence"]) * 15.0
                + float(deepseek["confidence"]) * 15.0
            )
            evidence_contract = copy.deepcopy(
                evidence_contracts.get(code)
                or _build_v4_evidence_contract(
                    candidate,
                    as_of=str(l1.as_of.get(candidate_market) or ""),
                )
            )
            conditional_review = bool(
                review_complete
                and one_pass_one_watch
                and qwen.get("verdict_schema_valid") is True
                and deepseek.get("verdict_schema_valid") is True
                and watch_review.get("watch_reason_code")
                == "non_critical_data_gap"
                and evidence_contract.get("research_evidence_attempted") is True
                and not hard_risk
            )
            if conditional_review:
                conditional_consensus_count += 1
            eligible_consensus = both_pass or conditional_review
            consensus_mode = (
                FULL_CONSENSUS_MODE
                if both_pass
                else CONDITIONAL_CONSENSUS_MODE
                if conditional_review
                else "none"
            )
            candidate_output = dict(candidate)
            review_confidence = min(
                (float(qwen["confidence"]) + float(deepseek["confidence"])) / 2.0,
                float(evidence_contract["data_quality"]),
            )
            plan = candidate.get("plan") or {}
            disclosure_failed = hk_announcement_lookup_failed(code, evidence_contract.get("research_evidence"))
            actionable = bool(
                not disclosure_failed
                and review_complete
                and eligible_consensus
                and not hard_risk
                and candidate_snapshot_complete
                and float(evidence_contract["data_quality"])
                >= self.config.min_actionable_data_quality
                and plan
            )
            action = "conditional_buy" if actionable else "watch"
            if actionable:
                actionable_count += 1
                actionable_by_market[candidate_market] = (
                    actionable_by_market.get(candidate_market, 0) + 1
                )
                # A timing-only override restores candidate reachability but
                # must not upgrade sizing.  Because one raw reviewer did not
                # actually return pass, fail closed to the existing 2.5%
                # standard tier just like narrow conditional consensus.
                opportunity = (
                    opportunity_policy(STANDARD_TIER)
                    if conditional_review or timing_override_used
                    else classify_opportunity(
                        rank=rank,
                        data_quality=evidence_contract["data_quality"],
                        net_rr=plan.get("net_rr"),
                        qwen_confidence=qwen.get("confidence"),
                        deepseek_confidence=deepseek.get("confidence"),
                    )
                )
                evidence_contract.update(
                    {
                        "simulated_portfolio_weight": (
                            opportunity.initial_position_fraction
                        ),
                        "simulation_advice": (
                            "进入买入区后建议首笔建仓"
                            f"{opportunity.initial_position_fraction * 100:g}%"
                        ),
                        "eligible_for_intraday_review": True,
                        "opportunity_tier": opportunity.tier,
                        "cash_floor_ratio": opportunity.cash_floor_ratio,
                        "max_single_position_ratio": (
                            opportunity.max_single_position_ratio
                        ),
                        "initial_position_fraction": (
                            opportunity.initial_position_fraction
                        ),
                        "add_position_fraction": (
                            opportunity.add_position_fraction
                        ),
                        "opportunity_tier_evidence": {
                            "rank": rank,
                            "data_quality": evidence_contract["data_quality"],
                            "net_rr": plan.get("net_rr"),
                            "qwen_confidence": qwen.get("confidence"),
                            "deepseek_confidence": deepseek.get("confidence"),
                        },
                    }
                )
                evidence_contract["view"] = {
                    **dict(evidence_contract.get("view") or {}),
                    "short_term": (
                        "模型原始意见仅因当前价未入区而观察；程序只把入场时点"
                        "延后给盘中新鲜价格门，并固定最低2.5%档人工复核"
                        if timing_override_used
                        else (
                            "一方通过、另一方仅因非关键数据缺失而观察；"
                            "仅允许最低档人工复核"
                            if conditional_review
                            else "双模型与规则门已通过，仅在新鲜价格进入计划区时首笔建仓"
                        )
                    ),
                    "swing": (
                        f"首笔按{opportunity.initial_position_fraction * 100:g}%"
                        "模拟净值分级试错，后续加仓仍需新一轮确认"
                    ),
                }
            elif not candidate_snapshot_complete:
                count_candidate_rejection(
                    "a_share_snapshot_incomplete"
                    if candidate_market == MARKET_A
                    else "hk_connect_snapshot_incomplete",
                    candidate_market,
                )
            elif not review_complete:
                count_candidate_rejection(
                    "dual_model_review_incomplete", candidate_market
                )
            elif hard_risk:
                count_candidate_rejection("hard_risk_veto", candidate_market)
            elif "reject" in {qwen["verdict"], deepseek["verdict"]}:
                count_candidate_rejection("model_reject_veto", candidate_market)
            elif any((r.get("numeric_consistency") or {}).get("status") == "inconsistent" for r in (qwen, deepseek)):
                count_candidate_rejection("numeric_fact_inconsistent", candidate_market)
            elif disclosure_failed:
                count_candidate_rejection("hk_announcement_lookup_failed", candidate_market)
            elif disagreement:
                if (
                    one_pass_one_watch
                    and watch_review.get("watch_reason_code")
                    == "non_critical_data_gap"
                    and evidence_contract.get("research_evidence_attempted") is not True
                ):
                    count_candidate_rejection(
                        "research_enrichment_not_attempted", candidate_market
                    )
                elif one_pass_one_watch:
                    count_candidate_rejection(
                        "watch_reason_not_noncritical_data_gap", candidate_market
                    )
                else:
                    count_candidate_rejection("model_disagreement", candidate_market)
            elif not eligible_consensus:
                count_candidate_rejection(
                    "dual_model_not_eligible_consensus", candidate_market
                )
            else:
                count_candidate_rejection(
                    "data_quality_below_actionable_threshold", candidate_market
                )
            candidate_output.update(
                {
                    "rank": rank,
                    "qwen_review_raw": qwen_raw,
                    "deepseek_review_raw": deepseek_raw,
                    "qwen_review": qwen,
                    "deepseek_review": deepseek,
                    "entry_timing_overrides": {
                        "qwen": qwen_entry_timing_override,
                        "deepseek": deepseek_entry_timing_override,
                    },
                    "entry_timing_override_used": timing_override_used,
                    "entry_timing_override_sizing_cap": (
                        STANDARD_TIER if timing_override_used else ""
                    ),
                    "model_disagreement": disagreement,
                    "conditional_review": conditional_review,
                    "consensus_mode": consensus_mode,
                    "hard_risk_veto": hard_risk,
                    "review_complete": review_complete,
                    "action": action,
                    "final_score": round(final_score, 4),
                    "confidence": round(review_confidence, 4),
                    "research_status": (
                        "actionable"
                        if actionable
                        else (
                            "data_quality_not_passed"
                            if (
                                candidate_snapshot_complete
                                and review_complete
                                and eligible_consensus
                                and not hard_risk
                            )
                            else (
                                "snapshot_incomplete"
                                if not candidate_snapshot_complete
                                else "review_not_passed"
                            )
                        )
                    ),
                    "entry_low": plan.get("entry_low"),
                    "entry_high": plan.get("entry_high"),
                    "stop_loss": plan.get("stop_loss"),
                    "take_profit_1": plan.get("take_profit_1"),
                    "take_profit_2": plan.get("take_profit_2"),
                    "action_reason": self._action_reason(
                        review_complete=review_complete,
                        disagreement=disagreement,
                        hard_risk=hard_risk,
                        both_pass=both_pass,
                        conditional_review=conditional_review,
                        actionable=actionable,
                        market=candidate_market,
                        market_snapshot_complete=candidate_snapshot_complete,
                        initial_position_fraction=(
                            evidence_contract.get("initial_position_fraction")
                        ),
                    ),
                    **evidence_contract,
                }
            )
            candidates.append(_json_safe(candidate_output))

        enabled_markets = set(self.config.enabled_markets)
        market_block_reasons = {
            MARKET_A: (
                ["A股全市场快照不可用或缓存过期，已阻止A股主动推荐"]
                if l1.a_safe_halt
                else []
            ),
            MARKET_HK: (
                ["港股通成分或报价快照不可用，已阻止港股通主动推荐"]
                if l1.hk_safe_halt
                else ["港股通成分报价覆盖不完整，本轮仅作观察"]
                if hk_coverage_incomplete
                else []
            ),
        }
        push_block_reasons: List[str] = []
        active_snapshot_halts = {
            MARKET_A: l1.a_safe_halt,
            MARKET_HK: l1.hk_safe_halt,
        }
        if enabled_markets and all(
            active_snapshot_halts[market] for market in enabled_markets
        ):
            push_block_reasons.extend(l1.push_block_reasons)
        if not review_complete:
            push_block_reasons.append("通义或 DeepSeek 独立复核未完成，已停止主动推荐推送")
        if not candidates:
            push_block_reasons.append("没有通过数据、趋势和风险回报护栏的候选")
        if any(
            reason.startswith(("market_scan_stage_timeout", "market_scan_total_timeout"))
            for reason in self._runtime_failures
        ):
            push_block_reasons.append("全市场扫描阶段预算耗尽，结果不完整，已停止主动推荐推送")

        operational_failures: List[str] = list(dict.fromkeys(self._runtime_failures))
        operational_warnings: List[str] = []
        if isolated_codes:
            operational_warnings.append("isolated_review_failure")
        if research_errors:
            # Stable warning fingerprints use existing PushPlus change/recovery
            # deduplication. Detailed per-symbol errors remain in diagnostics.
            operational_warnings.append("research_evidence_provider_degraded")
        if l1.a_safe_halt:
            operational_failures.append("a_share_full_market_snapshot_unavailable")
        if l1.hk_safe_halt:
            operational_failures.append("hk_connect_snapshot_unavailable")
        elif hk_coverage_incomplete:
            operational_failures.append("hk_connect_snapshot_incomplete")
        if ranked and not review_complete:
            operational_failures.append("dual_model_review_incomplete")
        if (MARKET_HK in enabled_markets and (l1.diagnostics.get("hk_membership_age_hours") or 0) >= 24
                and l1.diagnostics.get("hk_membership_warning_level") == "none"):
            operational_warnings.append("hk_connect_membership_not_refreshed_24h")
        membership_warning_level = str(
            l1.diagnostics.get("hk_membership_warning_level") or "none"
        )
        membership_warning_threshold = l1.diagnostics.get(
            "hk_membership_warning_threshold_hours"
        )
        if (
            MARKET_HK in enabled_markets
            and membership_warning_level != "none"
            and membership_warning_threshold is not None
        ):
            operational_warnings.append(
                "hk_connect_membership_cache_expires_within_"
                f"{int(float(membership_warning_threshold))}h"
            )
        all_active_markets_blocked = bool(enabled_markets) and all(
            active_snapshot_halts[market] for market in enabled_markets
        )
        any_active_market_blocked = any(
            active_snapshot_halts[market] for market in enabled_markets
        )
        if any(
            reason.startswith(("market_scan_stage_timeout", "market_scan_total_timeout"))
            for reason in operational_failures
        ):
            operational_status = "failed"
        elif all_active_markets_blocked:
            operational_status = "failed"
        elif ranked and not review_complete:
            operational_status = "failed"
        elif any_active_market_blocked or hk_coverage_incomplete:
            operational_status = "degraded"
        else:
            operational_status = "healthy"

        history_rejection_counts: Dict[str, int] = {}
        for reason in history_rejections.values():
            history_rejection_counts[reason] = history_rejection_counts.get(reason, 0) + 1
        a_input_count = int(l1.diagnostics.get(MARKET_A, {}).get("input_count") or 0)
        hk_input_count = int(l1.diagnostics.get(MARKET_HK, {}).get("input_count") or 0)
        a_eligible_count = int(
            l1.diagnostics.get(MARKET_A, {}).get("eligible_count") or 0
        )
        hk_eligible_count = int(
            l1.diagnostics.get(MARKET_HK, {}).get("eligible_count") or 0
        )
        buy_funnel = {
            "snapshot_input_count": a_input_count + hk_input_count,
            "a_snapshot_input_count": a_input_count,
            "hk_snapshot_input_count": hk_input_count,
            "l1_eligible_count": a_eligible_count + hk_eligible_count,
            "l1_shortlist_count": len(l1.a_candidates) + len(l1.hk_candidates),
            "history_requested_count": len(l1.a_candidates) + len(l1.hk_candidates),
            "history_and_plan_valid_count": len(history_candidates),
            "dual_model_reviewed_count": len(candidates) if review_complete else 0,
            "isolated_review_count": len(isolated_codes),
            "dual_model_pass_count": dual_pass_count,
            "conditional_consensus_count": conditional_consensus_count,
            "eligible_consensus_count": dual_pass_count + conditional_consensus_count,
            "research_requested_count": research_requested_count,
            "research_attempted_count": research_attempted_count,
            "research_available_count": research_available_count,
            "research_available_count_semantics": "any_nonempty_evidence_not_complete",
            "research_complete_count": research_status_counts["complete"],
            "research_partial_count": research_status_counts["partial"],
            "research_unavailable_count": research_status_counts["unavailable"],
            "research_block_coverage": research_block_counts,
            "research_field_coverage": research_field_counts,
            "announcement_coverage_reasons": announcement_reasons,
            "actionable_count": actionable_count,
            "history_rejection_reasons": history_rejection_counts,
            "candidate_rejection_reasons": candidate_rejection_reasons,
            "candidate_rejection_reasons_by_market": (
                candidate_rejection_reasons_by_market
            ),
            "actionable_by_market": actionable_by_market,
        }

        result = {
            "schema_version": SCHEMA_VERSION,
            "generated_at": generated_at,
            "as_of": l1.as_of,
            "simulation_only": True,
            "auto_order_enabled": False,
            "human_confirmation_required": True,
            "v4_contract_version": "market-scan-v4-mvp",
            "data_policy": {
                "active_fetch": True,
                "description": (
                    "系统主动查询可得的全市场基础行情与候选OHLCV；"
                    "未取得的盘口、Level-2、资金、公告和基本面不得推断或编造。"
                ),
                "level2": {
                    "status": "unavailable",
                    "acquisition_policy": "authorized_or_licensed_sources_only",
                    "fallback": (
                        "使用新鲜基础行情、OHLCV、成交量、波动和估值做交叉验证；"
                        "不把普通行情或推算结果冒充Level-2。"
                    ),
                },
            },
            "safe_to_push": not push_block_reasons,
            "push_block_reasons": list(dict.fromkeys(push_block_reasons)),
            "market_block_reasons": market_block_reasons,
            "review_complete": review_complete,
            "review_errors": {
                key: value
                for key, value in {"qwen": qwen_error, "deepseek": deepseek_error}.items()
                if value
            },
            "operational_status": operational_status,
            "operational_failures": operational_failures,
            "operational_warnings": operational_warnings,
            "market_operational_status": {
                MARKET_A: (
                    "closed"
                    if MARKET_A not in enabled_markets
                    else "blocked"
                    if l1.a_safe_halt
                    else "healthy"
                ),
                MARKET_HK: (
                    "closed"
                    if MARKET_HK not in enabled_markets
                    else "blocked"
                    if l1.hk_safe_halt
                    else "degraded"
                    if hk_coverage_incomplete
                    else "healthy"
                ),
            },
            "diagnostics": {
                **l1.diagnostics,
                "runtime": self.runtime_diagnostics(),
                "history_requested_count": len(l1.a_candidates) + len(l1.hk_candidates),
                "history_accepted_count": len(history_candidates),
                "history_rejections": history_rejections,
                "llm_candidate_count": len(ranked),
                "isolated_review_codes": isolated_codes,
                "research_evidence_errors": research_errors,
                "llm_calls": {
                    "qwen": 1 if ranked and self.qwen_reviewer is not None else 0,
                    "deepseek": 1 if ranked and self.deepseek_reviewer is not None else 0,
                },
                # llm_calls counts logical reviews; these are actual batch/retry
                # requests, with no credentials, prompts or provider error bodies.
                "reviewer_requests": {
                    label: copy.deepcopy(dict(details))
                    for label, reviewer in (
                        ("qwen", self.qwen_reviewer),
                        ("deepseek", self.deepseek_reviewer),
                    )
                    if isinstance(details := getattr(reviewer, "diagnostics", None), Mapping)
                    and ranked
                },
                "buy_funnel": buy_funnel,
            },
            "candidates": candidates,
            "disclaimer": (
                "仅用于模拟研究和条件价格计划，不保证收益，不连接券商，也不会自动下单。"
                "任何计划都需在执行前重新核对实时价格、公告、流动性和个人风险承受能力。"
                "当前MVP仍缺少完整基本面、公告、政策、资金和可靠Level-2数据；只有规则、"
                "扣费后风险回报与双模型同时通过的候选，才会按2.5%–10%模拟净值分级进入"
                "盘中价格区复核。"
                "最终是否执行仍由用户人工决定。"
            ),
        }
        for item in candidates:
            errors = {label: detail for label in ("qwen", "deepseek")
                      if (detail := (item.get(f"{label}_review") or {}).get("numeric_consistency") or {}).get("status") == "inconsistent"}
            if errors:
                item["action_reason"] = "模型关键数值与输入事实不一致，禁止进入可执行建议"
                item["numeric_fact_errors"] = errors
        self._stage_name = "completed"
        self._write_runtime_state(status="completed")
        result["diagnostics"]["runtime"] = self.runtime_diagnostics()
        return _json_safe(result)

    @staticmethod
    def _candidate_for_review(candidate: Mapping[str, Any]) -> Dict[str, Any]:
        fields = (
            "code",
            "name",
            "market",
            "price",
            "amount",
            "change_pct",
            "turnover_rate",
            "volume_ratio",
            "pe",
            "pb",
            "total_mv",
            "technical_score",
            "ma20",
            "ma60",
            "momentum20",
            "momentum60",
            "atr_pct",
            "annualized_volatility20",
            "max_drawdown60",
            "support",
            "resistance",
            "plan",
        )
        return {field: copy.deepcopy(candidate.get(field)) for field in fields}

    def _start_reviewer(
        self,
        label: str,
        reviewer: Optional[Reviewer],
        payload: Sequence[Mapping[str, Any]],
        candidates: Sequence[Mapping[str, Any]],
    ) -> Callable[[], Tuple[Dict[str, Dict[str, Any]], str]]:
        if not payload:
            return lambda: ({}, "")
        if reviewer is None:
            return lambda: ({}, f"{label}_reviewer_not_configured")
        def invoke(deadline: float) -> Any:
            inputs = copy.deepcopy(list(payload))
            if getattr(reviewer, "accepts_timeout_seconds", False) is True:
                return reviewer(inputs, timeout_seconds=max(0.0, deadline - self.monotonic()))
            return reviewer(inputs)

        try:
            collect = self._start_timed_call(
                invoke,
                timeout_seconds=self.config.reviewer_timeout_seconds,
                item_or_symbol=f"{len(payload)}_candidates",
                provider=f"{label}_reviewer",
            )
        except MarketScanDeadlineExceeded as exc:
            if exc.scope == "total":
                raise

            def collect(error: MarketScanDeadlineExceeded = exc) -> Any:
                raise error

        return lambda: self._collect_reviewer(label, reviewer, payload, candidates, collect)

    @staticmethod
    def _collect_reviewer(
        label: str,
        reviewer: Reviewer,
        payload: Sequence[Mapping[str, Any]],
        candidates: Sequence[Mapping[str, Any]],
        collect: Callable[[], Any],
    ) -> Tuple[Dict[str, Dict[str, Any]], str]:
        market_by_code = {
            str(candidate["code"]): str(candidate["market"])
            for candidate in candidates
        }
        try:
            raw = collect()
            reviews = _normalise_review_payload(raw, candidates, market_by_code)
        except Exception as exc:  # noqa: BLE001 - model failure becomes a safe watch result.
            if isinstance(exc, MarketScanDeadlineExceeded) and exc.scope == "total":
                raise
            reason_code = str(
                getattr(exc, "reason_code", "")
                or type(exc).__name__
            )
            diagnostics = getattr(reviewer, "diagnostics", None)
            if isinstance(diagnostics, Mapping):
                reason_code = str(diagnostics.get("error_code") or reason_code)
            return {}, f"{label}_review_failed:{reason_code}"
        inputs = {str(item["code"]): item for item in payload}
        for code, review in reviews.items():
            errors = validate_review_facts(review, inputs[code])
            review["numeric_consistency"] = {"status": "inconsistent" if errors else "checked", "errors": errors, "original_verdict": review["verdict"]}
            if errors:
                # Do not retain an eligibility vote based on contradictory facts.
                review.update(verdict="reject" if review["verdict"] == "reject" else "watch", verdict_schema_valid=False,
                              watch_reason_code="other", entry_timing_only=False)
                review["risks"].append("模型关键数值与可信输入不一致，禁止进入可执行建议")
        missing = [code for code in market_by_code if code not in reviews]
        if missing:
            isolated = raw.get("isolated_codes") if isinstance(raw, Mapping) else None
            if reviews and isolated == missing:
                return reviews, ""
            return reviews, f"{label}_review_missing:{','.join(missing)}"
        return reviews, ""

    @staticmethod
    def _action_reason(
        *,
        review_complete: bool,
        disagreement: bool,
        hard_risk: bool,
        both_pass: bool,
        conditional_review: bool,
        actionable: bool,
        market: str,
        market_snapshot_complete: bool,
        initial_position_fraction: Any = None,
    ) -> str:
        if not review_complete:
            return "双模型独立复核不完整，降级为观察"
        if hard_risk:
            return "至少一个模型识别到硬风险，否决主动推荐"
        if not market_snapshot_complete:
            market_label = "A股" if market == MARKET_A else "港股通"
            return f"{market_label}根快照不完整，仅该市场候选降级为观察"
        if conditional_review and actionable:
            return (
                "一方模型通过，另一方仅因非关键数据缺失而观察；"
                "只进入2.5%最低档盘中人工复核，仍须满足全部硬门禁"
            )
        if disagreement:
            return "通义与 DeepSeek 意见冲突，降级为观察"
        if both_pass and actionable:
            try:
                fraction_text = f"{float(initial_position_fraction) * 100:g}%"
            except (TypeError, ValueError):
                fraction_text = "动态仓位"
            return (
                "技术规则、扣费后风险回报与双模型复核通过；"
                f"仅在新鲜价格进入计划区后首笔模拟建仓{fraction_text}，并需人工确认"
            )
        if both_pass:
            return "双模型通过，但数据质量未达到当前主动建仓阈值，保持观察"
        return "双模型未同时通过，保持观察"


def default_a_snapshot_loader() -> Mapping[str, Any]:
    """Load a full A-share snapshot through three independent AkShare routes."""

    import akshare as ak

    provider_errors: List[str] = []
    provider_timeouts = {
        # Eastmoney/Tencent are expected to be relatively quick full snapshots.
        "stock_zh_a_spot_em": 45.0,
        "stock_zh_a_spot_tx": 45.0,
        # AkShare's generic A-share snapshot is a slower paginated fallback.
        # Production on 2026-09-29 reached roughly half of its pages at the old
        # uniform 45s cutoff. Give only this provider a larger *bounded* budget;
        # the enclosing snapshot call/stage deadlines still cap the whole chain.
        "stock_zh_a_spot": 100.0,
    }
    for provider_name in (
        "stock_zh_a_spot_em",
        "stock_zh_a_spot_tx",
        "stock_zh_a_spot",
    ):
        try:
            frame = _call_with_hard_timeout(
                resolve_akshare_api(ak, provider_name),
                timeout_seconds=provider_timeouts[provider_name],
                stage_name="a_share_snapshot_provider",
                item_or_symbol=MARKET_A,
                provider=f"akshare.{provider_name}",
            )
            if not isinstance(frame, pd.DataFrame) or frame.empty:
                raise MarketScanError("provider returned an empty full-market snapshot")
            if provider_name == "stock_zh_a_spot_tx" and "zxj" in frame.columns:
                # AkShare returns Tencent's raw rank-list schema. Volume is in
                # lots (as with Eastmoney); turnover is 10,000 CNY, market cap
                # 100,000,000 CNY. Adapt before the unchanged capability gate.
                frame = frame.rename(columns={
                    "zxj": "price", "zdf": "change_pct", "turnover": "amount",
                    "hsl": "turnover_rate", "lb": "volume_ratio",
                    "pe_ttm": "pe", "pn": "pb", "zsz": "total_mv",
                    "zdf_d60": "change_60d",
                }).copy()
                for field, multiplier in (("amount", 10000), ("total_mv", 100000000)):
                    if field in frame.columns:
                        frame[field] = pd.to_numeric(frame[field], errors="coerce") * multiplier
            capability_contract = _require_snapshot_contract(frame, market=MARKET_A)
            return {
                "records": frame,
                "fetched_at": _iso_datetime(_now_shanghai()),
                "source": f"akshare.{provider_name}",
                "provider_errors": provider_errors,
                "capability_contract": capability_contract,
                "is_full_a_universe": True,
            }
        except Exception as exc:  # noqa: BLE001 - explicit independent provider chain.
            provider_errors.append(f"{provider_name}:{type(exc).__name__}:{exc}")
    raise MarketScanError("; ".join(provider_errors) or "A-share providers unavailable")


def default_hk_connect_snapshot_loader() -> Mapping[str, Any]:
    """Load the strict Stock Connect universe and snapshot through AkShare."""

    import akshare as ak

    frame = _call_with_hard_timeout(
        ak.stock_hk_ggt_components_em,
        timeout_seconds=60.0,
        stage_name="hk_connect_membership_provider",
        item_or_symbol=MARKET_HK,
        provider="akshare.stock_hk_ggt_components_em",
    )
    return {
        "records": frame,
        "fetched_at": _iso_datetime(_now_shanghai()),
        "source": "akshare.stock_hk_ggt_components_em",
        "is_connect_universe": True,
    }


def _load_sina_hk_spot_bounded(*, total_timeout_seconds: float = 55.0) -> pd.DataFrame:
    """Fetch Sina's paginated HK universe with per-request and total deadlines.

    AkShare's public Sina HK snapshot can perform up to 99 bare
    ``requests.get`` calls without timeouts.  Owning this narrow boundary makes
    the exact page visible and prevents one page from pinning the whole scan.
    """

    import requests

    url = (
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "Market_Center.getHKStockData"
    )
    params = {
        "page": "1",
        "num": "60",
        "sort": "symbol",
        "asc": "1",
        "node": "qbgg_hk",
        "_s_r_a": "init",
    }
    started = time.monotonic()
    frames: List[pd.DataFrame] = []
    for page in range(1, 100):
        elapsed = time.monotonic() - started
        remaining = float(total_timeout_seconds) - elapsed
        if remaining <= 0:
            raise MarketScanDeadlineExceeded(
                stage_name="hk_sina_pages",
                item_or_symbol=f"page={page}/99",
                provider="sina_hk_spot",
                timeout_budget=total_timeout_seconds,
                scope="stage",
            )
        page_started = _now_shanghai().isoformat(timespec="seconds")
        page_event = {
            "event": "market_scan_stage",
            "stage_name": "hk_sina_pages",
            "item_or_symbol": f"page={page}/99",
            "provider": "sina_hk_spot",
            "started_at": page_started,
            "elapsed": round(elapsed, 3),
            "attempt": 1,
            "timeout_budget": round(min(remaining, 10.0), 3),
            "result": "started",
            "error_class": "",
        }
        print(json.dumps(page_event, ensure_ascii=False, sort_keys=True), flush=True)
        params["page"] = str(page)
        try:
            response = requests.get(
                url,
                params=params,
                timeout=(min(5.0, remaining), min(10.0, remaining)),
            )
            response.raise_for_status()
            data = response.json()
        except Exception as exc:
            page_event.update(
                {
                    "elapsed": round(time.monotonic() - started, 3),
                    "result": "error",
                    "error_class": type(exc).__name__,
                }
            )
            print(
                json.dumps(page_event, ensure_ascii=False, sort_keys=True),
                flush=True,
            )
            raise
        page_event.update(
            {
                "elapsed": round(time.monotonic() - started, 3),
                "result": "success",
            }
        )
        print(json.dumps(page_event, ensure_ascii=False, sort_keys=True), flush=True)
        if not data:
            break
        frames.append(pd.DataFrame(data))
    if not frames:
        return pd.DataFrame()
    frame = pd.concat(frames, ignore_index=True)
    frame.columns = [
        "代码", "中文名称", "英文名称", "交易类型", "最新价", "昨收", "今开",
        "最高", "最低", "成交量", "-1", "成交额", "日期时间", "买一", "卖一",
        "-2", "-3", "-4", "-5", "-6", "涨跌额", "涨跌幅", "-7", "-8",
    ]
    selected = [
        "日期时间", "代码", "中文名称", "英文名称", "交易类型", "最新价", "涨跌额",
        "涨跌幅", "昨收", "今开", "最高", "最低", "成交量", "成交额", "买一", "卖一",
    ]
    frame = frame[selected]
    for column in (
        "最新价", "涨跌额", "涨跌幅", "昨收", "今开", "最高", "最低", "成交量",
        "成交额", "买一", "卖一",
    ):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def default_hk_all_snapshot_loader() -> Mapping[str, Any]:
    """Load all-HK quotes for filtering through cached Connect membership."""

    import akshare as ak

    provider_errors: List[str] = []
    # The Connect membership path already tried Eastmoney. Prefer an
    # independent transport first so a Push2 issue cannot stop both routes.
    for provider_name in ("stock_hk_spot", "stock_hk_spot_em"):
        try:
            # The dedicated Sina client needs neither SDK alias to be present.
            provider_callback = (
                _load_sina_hk_spot_bounded
                if provider_name == "stock_hk_spot"
                else resolve_akshare_api(ak, provider_name)
            )
            frame = _call_with_hard_timeout(
                provider_callback,
                timeout_seconds=60.0,
                stage_name="hk_all_snapshot_provider",
                item_or_symbol="all_hk_quotes",
                provider=f"akshare.{provider_name}",
            )
            if not isinstance(frame, pd.DataFrame) or frame.empty:
                raise MarketScanError("provider returned an empty full-market snapshot")
            return {
                "records": frame,
                "fetched_at": _iso_datetime(_now_shanghai()),
                "source": f"akshare.{provider_name}",
                "provider_errors": provider_errors,
                "is_full_hk_universe": True,
            }
        except Exception as exc:  # noqa: BLE001 - explicit independent provider chain.
            provider_errors.append(f"{provider_name}:{type(exc).__name__}:{exc}")
    raise MarketScanError("; ".join(provider_errors) or "HK providers unavailable")


def default_hk_membership_snapshot_loader(
    symbols: Sequence[str],
) -> Mapping[str, Any]:
    """Load fresh Tencent quotes for a verified cached Connect membership."""

    from src.services.tencent_market_snapshot import (
        load_fresh_hk_membership_snapshot,
    )

    return load_fresh_hk_membership_snapshot(symbols, allow_empty=True)


def default_history_loader(stock_code: str, lookback_days: int) -> Any:
    """Reuse the project's DB-first multi-provider history chain."""

    from src.services.history_loader import load_history_df

    return load_history_df(stock_code, days=lookback_days)


def default_hk_close_daily_loader(stock_code: str, trade_date: date) -> pd.DataFrame:
    import akshare as ak
    from requests.exceptions import HTTPError

    day = trade_date.strftime("%Y%m%d")
    try:
        return resolve_akshare_api(ak, "stock_hk_hist")(
            symbol=stock_code[2:], period="daily", start_date=day, end_date=day, adjust="",
        )
    except AkshareAPIUnavailable as exc:
        raise ResearchCallError("AkshareAPIUnavailable", str(exc)) from exc
    except HTTPError as exc:
        if exc.response is not None and exc.response.status_code in {403, 429}:
            raise ResearchCallError("Push2RateLimitError") from exc
        raise


def render_market_scan_markdown(result: Mapping[str, Any]) -> str:
    """Render a concise, mobile-friendly scanner report."""

    diagnostics = result.get("diagnostics") or {}
    as_of = result.get("as_of") or {}

    def snapshot_summary(market: str) -> str:
        is_a_share = market == MARKET_A
        market_status = (result.get("market_operational_status") or {}).get(market)
        if market_status == "closed":
            return "休市；本轮未抓取、未筛选"
        strict = bool(
            diagnostics.get(
                "a_full_market_strict" if is_a_share else "hk_connect_strict"
            )
        )
        coverage = diagnostics.get("hk_snapshot_coverage") or {}
        coverage_summary = ""
        intraday = coverage.get("intraday") if not is_a_share else None
        if not is_a_share and not intraday and "expected_count" in coverage:
            coverage_summary = (
                f"；覆盖={coverage['covered_count']}/{coverage['expected_count']}"
                f"；缺失={len(coverage['missing_codes'])}只（代码见JSON归档）"
            )
            if coverage.get("suspended_codes"):
                coverage_summary += f"；成分共{coverage['universe_count']}只，港交所确认停牌{len(coverage['suspended_codes'])}只"
        if intraday:
            expected = coverage["expected_count"]
            coverage_summary = (
                f"；已核验行情响应={intraday['response_count']}/{expected}"
                f"；90秒内有效报价={coverage['covered_count']}/{expected}"
                f"；收到时最新价已超90秒={len(intraday['stale_at_receipt_codes'])}只"
                f"；汇总时过期={len(intraday['expired_during_collection_codes'])}只"
                f"；行情未核实={len(intraday['unverified_codes'])}只"
            )
            audit = (diagnostics.get("hk_quote_gap_recovery") or {}).get("trade_audit") or {}
            observations = list((audit.get("observations") or {}).values())
            if observations:
                trades = sum(item.get("status") == "trade_in_window" for item in observations)
                quiet = sum(item.get("status") == "no_trade_reported_in_window" for item in observations)
                coverage_summary += (
                    f"；逐笔抽查{len(observations)}只，原窗口内未报成交{quiet}只、"
                    f"报有成交{trades}只、证据不足{len(observations) - trades - quiet}只"
                )
        if not strict and market_status != "degraded" and not (intraday and market_status == "healthy"):
            return f"不可用（该市场已安全阻断）{coverage_summary}"
        source = diagnostics.get(
            "a_snapshot_source" if is_a_share else "hk_snapshot_source"
        ) or "未知来源"
        fetched_at = diagnostics.get(
            "a_snapshot_fetched_at" if is_a_share else "hk_snapshot_fetched_at"
        ) or "未知"
        provider_time = as_of.get(market) or "提供方未返回"
        label = "部分快照，仅作观察" if market_status == "degraded" else "研究快照可用"
        return (
            f"{label}；报价来源={source}；本轮抓取={fetched_at}；"
            f"提供方时间={provider_time}{coverage_summary}"
        )

    hk_membership_source = diagnostics.get("hk_membership_source") or "未单独提供"
    hk_membership_age = diagnostics.get("hk_membership_age_hours")
    hk_membership_remaining = diagnostics.get("hk_membership_remaining_hours")
    hk_membership_warning = diagnostics.get("hk_membership_warning_level") or "none"
    hk_membership_summary = (
        "休市；本轮未使用"
        if (result.get("market_operational_status") or {}).get(MARKET_HK) == "closed"
        else f"来源={hk_membership_source}；缓存年龄="
        + (f"{float(hk_membership_age):.1f}小时" if hk_membership_age is not None else "未知")
        + "；距硬到期="
        + (
            f"{float(hk_membership_remaining):.1f}小时"
            if hk_membership_remaining is not None
            else "未知"
        )
        + f"；预警={hk_membership_warning}"
    )
    funnel = diagnostics.get("buy_funnel") or {}

    lines = [
        "# A股 + 港股通全市场分层选股",
        "",
        f"- 数据时间：{result.get('generated_at') or '未知'}",
        f"- A股快照：{snapshot_summary(MARKET_A)}",
        f"- 港股通快照：{snapshot_summary(MARKET_HK)}",
        f"- 港股通成分：{hk_membership_summary}",
        "- 模式：模拟研究；不连接券商；不自动下单",
        f"- 研究扫描链路：{result.get('operational_status') or 'unknown'}",
        "- 运行预警："
        + ("、".join(result.get("operational_warnings") or []) or "无"),
        f"- 可执行条件候选：{funnel.get('actionable_count', 0)}",
        "- 可交易性：研究快照不等于盘中新鲜报价；建仓前仍须通过新鲜L1与人工确认",
        f"- 主动取数：{(result.get('data_policy') or {}).get('description') or '已启用'}",
        "",
    ]
    if diagnostics.get("isolated_review_codes"):
        lines.append("- 单股复核失败，已排除 " + "、".join(diagnostics["isolated_review_codes"]))
    block_reasons = result.get("push_block_reasons") or []
    market_block_reasons = result.get("market_block_reasons") or {}
    if block_reasons or any(market_block_reasons.values()):
        lines.extend(["## 安全状态", ""])
        lines.extend(f"- {reason}" for reason in block_reasons)
        for market, reasons in market_block_reasons.items():
            for reason in reasons or []:
                lines.append(f"- {market}：{reason}")
        lines.append("")

    if funnel:
        lines.extend(
            [
                "## 买入候选漏斗",
                "",
                f"- 全市场输入：{funnel.get('snapshot_input_count', 0)}",
                f"- L1合格/短名单：{funnel.get('l1_eligible_count', 0)} / "
                f"{funnel.get('l1_shortlist_count', 0)}",
                f"- 历史与交易计划有效：{funnel.get('history_and_plan_valid_count', 0)}",
                f"- 研究取数尝试/完整/部分/不可用：{funnel.get('research_attempted_count', 0)} / "
                f"{funnel.get('research_complete_count', 0)} / {funnel.get('research_partial_count', 0)} / "
                f"{funnel.get('research_unavailable_count', 0)}",
                f"- 研究有效覆盖（基本面/新闻/官方公告索引）：{json.dumps(funnel.get('research_block_coverage') or {}, ensure_ascii=False)}",
                f"- 研究字段覆盖（正文摘录不等于全文审查）：{json.dumps(funnel.get('research_field_coverage') or {}, ensure_ascii=False)}",
                f"- 双模型完成/同时通过：{funnel.get('dual_model_reviewed_count', 0)} / "
                f"{funnel.get('dual_model_pass_count', 0)}",
                f"- 可进入盘中买入区复核：{funnel.get('actionable_count', 0)}",
                f"- 分市场可复核：{json.dumps(funnel.get('actionable_by_market') or {}, ensure_ascii=False)}",
                f"- 历史/计划淘汰原因：{json.dumps(funnel.get('history_rejection_reasons') or {}, ensure_ascii=False)}",
                f"- 双模型/质量淘汰原因：{json.dumps(funnel.get('candidate_rejection_reasons') or {}, ensure_ascii=False)}",
                "",
            ]
        )

    candidates = result.get("candidates") or []
    if not candidates:
        lines.extend(["## 本轮结果", "", "没有通过全部数据和风险护栏的候选。", ""])
    for candidate in candidates:
        plan = candidate.get("plan") or {}
        action_label = "条件建仓" if candidate.get("action") == "conditional_buy" else "观察"
        availability = candidate.get("data_availability") or {}
        facts = candidate.get("facts") or {}
        inferences = candidate.get("inferences") or {}
        view = candidate.get("view") or {}
        lines.extend(
            [
                f"## {candidate.get('rank')}. {candidate.get('name') or candidate.get('code')} "
                f"({candidate.get('code')}) · {action_label}",
                "",
                f"- 唯一模拟建议：{candidate.get('simulation_advice') or '等待'}",
                f"- 条件买入区（须有新鲜行情并人工确认）：{plan.get('entry_low', '-')} – {plan.get('entry_high', '-')}",
                f"- 计划失效点：{plan.get('stop_loss', '-')}",
                f"- 观察减仓区：{plan.get('take_profit_1', '-')} / {plan.get('take_profit_2', '-')}",
                f"- 计入成本后的风险回报比：{plan.get('net_rr', '-')}",
                f"- 支撑/压力：{candidate.get('support', '-')} / {candidate.get('resistance', '-')}",
                f"- 模型分歧：{'是' if candidate.get('model_disagreement') else '否'}",
                f"- 最终原因：{candidate.get('action_reason') or '-'}",
                f"- 研究字段缺口：{json.dumps((candidate.get('research_evidence') or {}).get('missing_fields') or [], ensure_ascii=False)}",
                "",
                "### 已核验事实",
                "",
                f"- 提供方行情时间：{facts.get('as_of') or '提供方未返回'}",
                f"- 本轮抓取时间/来源：{facts.get('snapshot_fetched_at') or '-'} / "
                f"{facts.get('snapshot_source') or '-'}",
                f"- 价格/涨跌/成交额：{facts.get('price', '-')} / "
                f"{facts.get('change_pct', '-')}% / {facts.get('amount', '-')}",
                f"- PE/PB：{facts.get('pe', '-')} / {facts.get('pb', '-')}",
                "",
                f"- 模型数值校验：通义={(candidate.get('qwen_review') or {}).get('numeric_consistency', {}).get('status', '未完成')}；"
                f"DeepSeek={(candidate.get('deepseek_review') or {}).get('numeric_consistency', {}).get('status', '未完成')}",
                "",
                "### 规则推断（不是事实）",
                "",
                f"- 趋势：{inferences.get('trend') or '-'}",
                f"- 资金行为：{inferences.get('capital_behavior') or '-'}",
                "",
                "### 审慎观点",
                "",
                f"- 短线：{view.get('short_term') or '-'}",
                f"- 波段：{view.get('swing') or '-'}",
                f"- 中线：{view.get('medium_term') or '-'}",
                f"- 长线：{view.get('long_term') or '-'}",
                f"- 数据能力：基础行情={availability.get('basic_quote', '-')}，"
                f"OHLCV={availability.get('ohlcv', '-')}，"
                f"盘口L1={availability.get('order_book_l1', '-')}，"
                f"Level-2={availability.get('level2', '-')}",
                f"- 通义意见：{(candidate.get('qwen_review') or {}).get('verdict', '-')}；"
                f"{(candidate.get('qwen_review') or {}).get('thesis', '')}",
                f"- DeepSeek 意见：{(candidate.get('deepseek_review') or {}).get('verdict', '-')}；"
                f"{(candidate.get('deepseek_review') or {}).get('thesis', '')}",
                "",
            ]
        )

    lines.extend(["---", "", str(result.get("disclaimer") or "")])
    return "\n".join(lines).rstrip() + "\n"
