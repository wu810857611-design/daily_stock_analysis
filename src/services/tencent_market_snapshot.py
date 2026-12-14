# -*- coding: utf-8 -*-
"""Fresh Tencent quote fallback for a previously verified symbol universe."""

from __future__ import annotations

import math
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence
from urllib import request
from zoneinfo import ZoneInfo


SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
PRIMARY_ENDPOINT = "https://qt.gtimg.cn/q="
ALTERNATE_ENDPOINT = "https://web.sqt.gtimg.cn/q="
SINA_HK_ENDPOINT = "https://hq.sinajs.cn/list="
HK_CLOSE_CONFIRMATION_SOURCE = "tencent+sina.hk_closing_snapshots"
HK_QUOTE_FRESHNESS_SECONDS = 90.0
_HK_BATCH_WORKERS = 4
_RECORD = re.compile(r'v_((?:r_)?[A-Za-z0-9]+)="([^"]*)"')
_SINA_RECORD = re.compile(r'var hq_str_rt_hk([0-9]{5})="([^"]*)"')


def _number(value: Any) -> Optional[float]:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _symbol_to_provider(symbol: str) -> str:
    token = str(symbol or "").strip().upper()
    if token.startswith("HK") and token[2:].isdigit():
        return f"r_hk{token[2:].zfill(5)}"
    raise ValueError(f"unsupported Tencent HK symbol: {symbol}")


def _symbol_from_provider(symbol: str) -> str:
    token = str(symbol or "").strip().lower()
    if token.startswith("r_hk"):
        token = token[2:]
    if token.startswith("hk") and token[2:].isdigit():
        return f"HK{token[2:].zfill(5)}"
    return ""


def _provider_time(value: Any) -> Optional[datetime]:
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) < 14:
        return None
    try:
        return datetime.strptime(digits[:14], "%Y%m%d%H%M%S").replace(
            tzinfo=SHANGHAI_TZ
        )
    except ValueError:
        return None


def _parse_payload(
    payload: str,
    requested: Sequence[str],
    *,
    now: datetime,
    freshness_seconds: float,
    closing: bool = False,
    rejection_counts: Optional[Counter] = None,
    stale_evidence: Optional[dict] = None,
) -> Dict[str, Mapping[str, Any]]:
    expected = set(requested)
    parsed: Dict[str, Mapping[str, Any]] = {}
    for provider_symbol, raw_fields in _RECORD.findall(payload or ""):
        symbol = _symbol_from_provider(provider_symbol)
        if not symbol or symbol not in expected:
            continue
        fields = raw_fields.split("~")
        if (closing or provider_symbol.lower().startswith("r_hk")) and (
            len(fields) < 76 or fields[2] != symbol[2:] or fields[75] != "HKD"
        ):
            if rejection_counts is not None:
                rejection_counts["invalid_identity_or_currency"] += 1
            continue
        price = _number(fields[3] if len(fields) > 3 else None)
        change_pct = _number(fields[32] if len(fields) > 32 else None)
        volume = _number(fields[6] if len(fields) > 6 else None)
        # HK field 37 is turnover in HKD, unlike the A-share ten-thousand unit.
        turnover = _number(fields[37] if len(fields) > 37 else None)
        timestamp = _provider_time(fields[30] if len(fields) > 30 else None)
        reason = _time_rejection(timestamp, now, freshness_seconds, closing)
        # Retain only identity-checked evidence outside records. A zero/zero
        # turnover pair can corroborate an old price, never a tradable quote.
        if (stale_evidence is not None and reason == "stale_timestamp" and not closing
                and provider_symbol.lower().startswith("r_hk")
                and timestamp.date() == now.astimezone(SHANGHAI_TZ).date()
                and price is not None and price > 0 and change_pct is not None
                and (_eligible_turnover(volume, turnover, closing=False) or volume == turnover == 0)):
            previous = stale_evidence.get(symbol)
            if previous and previous.get("price") != price:
                stale_evidence[symbol] = {"conflict": True}
            else:
                stale_evidence[symbol] = {"price": price, "price_at": timestamp.isoformat(),
                                          "received_at": now.isoformat()}
        if not reason and (price is None or price <= 0 or change_pct is None
                           or not _eligible_turnover(volume, turnover, closing)):
            reason = "invalid_quote_values"
        if reason:
            if rejection_counts is not None:
                rejection_counts[reason] += 1
            continue
        parsed[symbol] = {
            "code": symbol,
            "name": str(fields[1] if len(fields) > 1 else "").strip(),
            "price": price,
            "change_pct": change_pct,
            "volume": volume,
            "amount": turnover,
            "provider_timestamp": timestamp.isoformat(timespec="seconds"),
            "is_connect": True,
        }
    return parsed


def _time_rejection(timestamp: Optional[datetime], now: datetime, freshness_seconds: float, closing: bool) -> str:
    if timestamp is None:
        return "missing_or_invalid_timestamp"
    local = now.astimezone(SHANGHAI_TZ)
    if closing:
        close = local.replace(hour=16, minute=10, second=0, microsecond=0)
        return "" if local >= close and close.replace(minute=0) <= timestamp <= close else "outside_close_window"
    if timestamp > local:
        return "future_timestamp"
    if timestamp.date() != local.date() or (local - timestamp).total_seconds() > freshness_seconds:
        return "stale_timestamp"
    return ""


def _eligible_turnover(volume: Optional[float], amount: Optional[float], closing: bool) -> bool:
    return volume is not None and amount is not None and (
        (volume > 0 and amount > 0) or (closing and volume == amount == 0)
    )


def _read_batches(read: Callable, batches: Sequence):
    if len(batches) <= 1 or _HK_BATCH_WORKERS == 1:
        return list(map(read, batches))
    with ThreadPoolExecutor(max_workers=min(len(batches), _HK_BATCH_WORKERS)) as pool:
        return list(pool.map(read, batches))


def load_fresh_hk_membership_snapshot(
    symbols: Sequence[str],
    *,
    now: Optional[datetime] = None,
    freshness_seconds: float = HK_QUOTE_FRESHNESS_SECONDS,
    timeout_seconds: float = 8.0,
    chunk_size: int = 50,
    opener: Callable[..., Any] = request.urlopen,
    endpoints: Sequence[str] = (PRIMARY_ENDPOINT, ALTERNATE_ENDPOINT),
    closing: bool = False,
    allow_empty: bool = False,
) -> Mapping[str, Any]:
    """Fetch fresh quotes for a cached, independently verified HK Connect set.

    Old or timestamp-less quotes are omitted.  Membership provenance remains
    owned by the caller and this function never expands the supplied universe.
    """

    canonical = sorted(
        {
            f"HK{str(symbol).strip().upper().removeprefix('HK').zfill(5)}"
            for symbol in symbols
            if str(symbol or "").strip().upper().removeprefix("HK").isdigit()
        }
    )
    if not canonical:
        raise ValueError("verified HK Connect membership is empty")

    def read_batch(unresolved: list[str]):
        records: Dict[str, Mapping[str, Any]] = {}
        provider_errors: List[str] = []
        route_stats: List[Dict[str, Any]] = []
        stale_evidence = {}
        for route_index, endpoint in enumerate(endpoints):
            if not unresolved:
                break
            route = "primary" if route_index == 0 else "alternate"
            query = ",".join(_symbol_to_provider(symbol) for symbol in unresolved)
            outgoing = request.Request(
                f"{endpoint}{query}",
                headers={
                    "Referer": "https://finance.qq.com/",
                    "User-Agent": "daily-stock-analysis/market-scan",
                },
                method="GET",
            )
            try:
                with opener(outgoing, timeout=timeout_seconds) as response:
                    payload = response.read().decode("gbk", errors="replace")
                sampled_at = now or datetime.now(SHANGHAI_TZ)
                rejection_counts = Counter()
                parsed = _parse_payload(
                    payload,
                    unresolved,
                    now=sampled_at,
                    freshness_seconds=freshness_seconds,
                    closing=closing,
                    rejection_counts=rejection_counts, stale_evidence=stale_evidence,
                )
            except Exception as exc:  # noqa: BLE001 - bounded provider fallback.
                provider_errors.append(f"{route}:{type(exc).__name__}:{exc}")
                route_stats.append(
                    {"route": route, "requested_keys": query.split(","),
                     "requested": len(unresolved), "fresh": 0, "failed": True}
                )
                continue
            records.update(parsed)
            route_stats.append(
                {
                    "route": route,
                    "requested_keys": query.split(","),
                    "requested": len(unresolved),
                    "fresh": len(parsed),
                    "rejection_counts": dict(rejection_counts),
                    "failed": False,
                }
            )
            unresolved = [symbol for symbol in unresolved if symbol not in parsed]
        return records, provider_errors, route_stats, stale_evidence

    chunk_size = max(1, int(chunk_size))
    batches = [canonical[i:i + chunk_size] for i in range(0, len(canonical), chunk_size)]
    records = {}
    provider_errors = []
    route_stats = []
    stale_evidence = {}
    for quotes, errors, routes, stale in _read_batches(read_batch, batches):
        stale_evidence.update(stale)
        records.update(quotes)
        provider_errors.extend(errors)
        route_stats.extend(routes)
    fetched_at = now or datetime.now(SHANGHAI_TZ)
    previously_fresh = len(records)
    if not closing:
        records = {
            code: row for code, row in records.items()
            if not _time_rejection(
                _provider_time(row["provider_timestamp"]), fetched_at, freshness_seconds, closing=False,
            )
        }
    expired_during_batch = previously_fresh - len(records)
    if not records and not allow_empty:
        detail = "; ".join(provider_errors) or "no fresh timestamped quotes"
        raise RuntimeError(f"Tencent HK membership quote fallback unavailable: {detail}")
    provider_times = sorted(str(item["provider_timestamp"]) for item in records.values())
    return {
        "records": list(records.values()),
        "as_of": provider_times[-1] if provider_times else "",
        "fetched_at": fetched_at.isoformat(timespec="seconds"),
        "source": "tencent.hk_membership_batch",
        "stale_evidence": stale_evidence,
        "provider_errors": provider_errors,
        "route_stats": route_stats,
        "requested_count": len(canonical),
        "fresh_count": len(records),
        "expired_during_batch_count": expired_during_batch,
        "is_connect_universe": True,
    }


def load_sina_hk_membership_snapshot(
    symbols: Sequence[str], *, now: Optional[datetime] = None,
    closing: bool = False, opener: Callable[..., Any] = request.urlopen,
) -> Mapping[str, Any]:
    """Read only the supplied HK symbols from Sina's timestamped HK quote route."""
    codes = sorted({code for code in symbols if re.fullmatch(r"HK[0-9]{5}", code)})

    def read_batch(codes: list[str]):
        batch = {code[2:] for code in codes}
        rows = []
        rejection_counts: Counter = Counter()
        query = ",".join(f"rt_hk{code}" for code in sorted(batch))
        outgoing = request.Request(SINA_HK_ENDPOINT + query, headers={
            "Referer": "https://finance.sina.com.cn/",
            "User-Agent": "Mozilla/5.0",
        })
        try:
            with opener(outgoing, timeout=5) as response:
                payload = response.read(128 * 1024).decode("gb18030", errors="replace")
        except (OSError, ValueError) as exc:
            return [], [f"{type(exc).__name__}:{exc}"], rejection_counts
        sampled_at = now or datetime.now(SHANGHAI_TZ)
        seen = set()
        for code, payload_row in _SINA_RECORD.findall(payload):
            fields = payload_row.split(",")
            if code not in batch or code in seen or len(fields) < 19:
                continue
            stamp = _provider_time(fields[17] + fields[18])
            price, change, amount, volume = (_number(fields[i]) for i in (6, 8, 11, 12))
            reason = _time_rejection(stamp, sampled_at, HK_QUOTE_FRESHNESS_SECONDS, closing)
            if not reason and (price is None or price <= 0 or change is None
                               or not _eligible_turnover(volume, amount, closing)):
                reason = "invalid_quote_values"
            if reason:
                rejection_counts[reason] += 1
                continue
            seen.add(code)
            rows.append({"code": f"HK{code}", "name": fields[1], "price": price, "change_pct": change,
                         "volume": volume, "amount": amount, "is_connect": True,
                         "provider_timestamp": stamp.isoformat(timespec="seconds")})
        return rows, [], rejection_counts

    batches = [codes[offset:offset + 50] for offset in range(0, len(codes), 50)]
    rows = []
    errors = []
    rejection_counts: Counter = Counter()
    for batch_rows, batch_errors, batch_rejections in _read_batches(read_batch, batches):
        rows.extend(batch_rows)
        errors.extend(batch_errors)
        rejection_counts.update(batch_rejections)
    return {"records": rows, "source": "sina.hk_membership_batch", "is_connect_universe": True,
            "fetched_at": (now or datetime.now(SHANGHAI_TZ)).isoformat(timespec="seconds"),
            "provider_errors": errors, "rejection_counts": dict(rejection_counts)}


def load_confirmed_hk_closes(trade_date: date, symbols: set[str]) -> dict:
    """Admit a close only when both post-auction providers agree on the final tranche."""
    now = datetime.now(SHANGHAI_TZ)
    if now.date() != trade_date or (now.hour, now.minute) < (16, 10):
        raise ValueError("HK closing snapshots require a same-day post-auction fetch")
    codes = sorted(symbols)
    batches = [codes[i:i+50] for i in range(0, len(codes), 50)]
    sources = (load_fresh_hk_membership_snapshot, load_sina_hk_membership_snapshot)
    results = [{}, {}]
    errors = []

    def read(index: int, batch: list[str]):
        loader = sources[index]
        try:
            response = loader(batch, now=now, closing=True)
        except RuntimeError as exc:
            return index, [], [f"{loader.__name__}:{exc}"]
        return index, response["records"], response["provider_errors"]

    with ThreadPoolExecutor(max_workers=4) as pool:
        requests = [pool.submit(read, index, batch) for batch in batches for index in range(2)]
        for future in requests:
            index, quotes, provider_errors = future.result()
            results[index].update({row["code"]: row for row in quotes})
            errors.extend(provider_errors)

    tencent, sina = results
    rows = {}
    for code, row in tencent.items():
        peer = sina.get(code)
        if (peer and abs((datetime.fromisoformat(peer["provider_timestamp"])
                         - datetime.fromisoformat(row["provider_timestamp"])).total_seconds()) <= 2
                and peer["price"] == row["price"] and peer["volume"] == row["volume"]
                and abs(peer["amount"] - row["amount"]) <= 0.01
                and row["change_pct"] is not None):
            rows[code] = dict(row, source=HK_CLOSE_CONFIRMATION_SOURCE, trade_date=trade_date.isoformat(),
                              confirming_provider_timestamp=peer["provider_timestamp"])
    return {"rows": rows, "tencent_count": len(tencent), "sina_count": len(sina), "provider_errors": errors}
