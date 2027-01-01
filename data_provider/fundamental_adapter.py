# -*- coding: utf-8 -*-
"""
AkShare fundamental adapter (fail-open).

This adapter intentionally uses capability probing against multiple AkShare
endpoint candidates. It should never raise to caller; partial data is allowed.
"""

from __future__ import annotations

import logging
import math
import numbers
import re
import threading
import time
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

logger = logging.getLogger(__name__)

_DIVIDEND_KEYWORD_MAP: Dict[str, List[str]] = {
    "per_share": [
        "每股派息",
        "每股现金红利",
        "每股分红",
        "每股派现",
        "派现(元/股)",
        "派息(元/股)",
        "税前派息(元/股)",
        "现金分红(税前)",
    ],
    "plan_text": [
        "分配方案",
        "分红方案",
        "实施方案",
        "派息方案",
        "方案",
        "预案",
        "方案说明",
    ],
    "ex_dividend_date": ["除权除息日", "除息日", "除权日", "除权除息", "除息日期"],
    "record_date": ["股权登记日", "登记日"],
    "announce_date": ["公告日期", "公告日", "实施公告日", "预案公告日"],
    "report_date": ["报告期", "报告日期", "截止日期", "统计截止日期"],
}


def _safe_float(value: Any) -> Optional[float]:
    """Best-effort float conversion."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            number = float(value)
            return number if math.isfinite(number) else None
        except (TypeError, ValueError):
            return None
    s = str(value).strip().replace(",", "").replace("%", "")
    multiplier = 1.0
    for unit, factor in (("亿元", 1e8), ("万元", 1e4), ("亿", 1e8), ("万", 1e4), ("元", 1.0)):
        if s.endswith(unit):
            multiplier = factor
            s = s[:-len(unit)]
            break
    if not s:
        return None
    try:
        number = float(s) * multiplier
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def _safe_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _safe_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    try:
        parsed = pd.to_datetime(value)
    except Exception:
        return None
    if pd.isna(parsed):
        return None
    try:
        return parsed.to_pydatetime()
    except Exception:
        return None


def _holding_code(value: Any) -> str:
    # A numeric column can lose leading zeros or acquire a .0 suffix.
    raw = _safe_str(value).upper()
    match = re.fullmatch(r"([0-9]{1,6})(?:\.0+)?", raw)
    if match:
        return match[1].zfill(6)
    tagged = re.fullmatch(r"(SH|SZ|BJ)([0-9]{6})|([0-9]{6})\.(SH|SZ|BJ)", raw)
    if tagged:
        code, exchange = tagged[2] or tagged[3], tagged[1] or tagged[4]
        if code.startswith({"SH": ("6",), "SZ": ("0", "3"), "BJ": ("4", "8", "92")}[exchange]):
            return code
    return ""


def _normalize_code(raw: Any) -> str:
    s = _safe_str(raw).upper()
    if "." in s:
        s = s.split(".", 1)[0]
    s = re.sub(r"^(SH|SZ|BJ)", "", s)
    return s


def _pick_by_keywords(row: pd.Series, keywords: List[str]) -> Optional[Any]:
    """
    Return first non-empty row value whose column name contains any keyword.
    """
    # Provider tables can repeat indicator names after transposition. row.get
    # then returns a Series and silently loses every repeated numeric field.
    # Prefer exact labels (including unit suffixes), never a growth rate when
    # asking for an absolute income/profit value.
    def label(value: Any) -> str:
        return re.sub(r"[（(].*?[）)]", "", str(value)).replace("_", "").strip()
    for exact in (True, False):
        for keyword in keywords:
            for index, col in enumerate(row.index):
                if keyword in {"营业总收入", "营业收入", "营收", "归母净利润", "净利润",
                               "经营现金流", "经营活动现金流", "经营活动产生的现金流量净额"} and any(
                    term in str(col) for term in ("同比", "增长", "比率", "每股", "%")
                ):
                    continue
                if (label(col) == keyword if exact else keyword in str(col)):
                    values = [row.iloc[i] for i, other in enumerate(row.index) if other == col
                              and str(row.iloc[i]).strip() not in ("", "-", "nan", "None")]
                    if not values:
                        continue
                    if len({str(value).strip() for value in values}) > 1:
                        return None  # Conflicting duplicate facts must remain missing.
                    value = values[0]
                    unit = re.search(r"[（(](亿元|万元|元)[）)]", str(col))
                    if unit and isinstance(value, numbers.Real):
                        return f"{value}{unit.group(1)}"
                    return value
    return None


def _parse_dividend_plan_to_per_share(plan_text: str) -> Optional[float]:
    """Parse per-share cash dividend from Chinese plan text."""
    text = _safe_str(plan_text)
    if not text:
        return None

    for pattern in (
        r"(?:每)?\s*10\s*股?\s*派(?:发)?\s*([0-9]+(?:\.[0-9]+)?)\s*元",
        r"10\s*派\s*([0-9]+(?:\.[0-9]+)?)\s*元",
    ):
        match = re.search(pattern, text)
        if match:
            parsed = _safe_float(match.group(1))
            if parsed is not None and parsed > 0:
                return parsed / 10.0

    match_per_share = re.search(r"每\s*股\s*派(?:发)?\s*([0-9]+(?:\.[0-9]+)?)\s*元", text)
    if match_per_share:
        parsed = _safe_float(match_per_share.group(1))
        if parsed is not None and parsed > 0:
            return parsed
    return None


def _extract_cash_dividend_per_share(row: pd.Series) -> Optional[float]:
    """Extract pre-tax cash dividend per share from a row."""
    plan_text = _safe_str(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["plan_text"]))
    # Keep pre-tax semantics; skip explicit after-tax plans unless pre-tax marker exists.
    if "税后" in plan_text and "税前" not in plan_text and "含税" not in plan_text:
        return None

    direct = _safe_float(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["per_share"]))
    if direct is not None and direct > 0:
        return direct
    return _parse_dividend_plan_to_per_share(plan_text)


def _filter_rows_by_code(df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    code_cols = [c for c in df.columns if any(k in str(c) for k in ("代码", "股票代码", "证券代码", "symbol", "ts_code"))]
    if not code_cols:
        return df

    target = _normalize_code(stock_code)
    for col in code_cols:
        try:
            series = df[col].astype(str).map(_normalize_code)
            filtered = df[series == target]
            if not filtered.empty:
                return filtered
        except Exception:
            continue
    return pd.DataFrame()


def _normalize_report_date(value: Any) -> Optional[str]:
    parsed = _safe_datetime(value)
    return parsed.date().isoformat() if parsed else None


def _build_dividend_payload(
    dividend_df: pd.DataFrame,
    stock_code: str,
    max_events: int = 5,
) -> Dict[str, Any]:
    work_df = _filter_rows_by_code(dividend_df, stock_code)
    if work_df.empty:
        return {}

    now_date = datetime.now().date()
    ttm_start_date = now_date - timedelta(days=365)
    dedupe_keys = set()
    events: List[Dict[str, Any]] = []

    for _, row in work_df.iterrows():
        if not isinstance(row, pd.Series):
            continue
        ex_dt = _safe_datetime(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["ex_dividend_date"]))
        record_dt = _safe_datetime(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["record_date"]))
        announce_dt = _safe_datetime(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["announce_date"]))
        event_dt = ex_dt or record_dt or announce_dt
        if event_dt is None:
            continue
        event_date = event_dt.date()
        if event_date > now_date:
            continue

        per_share = _extract_cash_dividend_per_share(row)
        if per_share is None or per_share <= 0:
            continue

        dedupe_key = (event_date.isoformat(), round(per_share, 6))
        if dedupe_key in dedupe_keys:
            continue
        dedupe_keys.add(dedupe_key)

        events.append(
            {
                "event_date": event_date.isoformat(),
                "ex_dividend_date": ex_dt.date().isoformat() if ex_dt else None,
                "record_date": record_dt.date().isoformat() if record_dt else None,
                "announcement_date": announce_dt.date().isoformat() if announce_dt else None,
                "cash_dividend_per_share": round(per_share, 6),
                "is_pre_tax": True,
            }
        )

    if not events:
        return {}

    events.sort(key=lambda item: item.get("event_date") or "", reverse=True)
    ttm_events: List[Dict[str, Any]] = []
    for item in events:
        event_dt = _safe_datetime(item.get("event_date"))
        if event_dt is None:
            continue
        event_date = event_dt.date()
        if ttm_start_date <= event_date <= now_date:
            ttm_events.append(item)

    return {
        "events": events[:max(1, max_events)],
        "ttm_event_count": len(ttm_events),
        "ttm_cash_dividend_per_share": (
            round(sum(float(item.get("cash_dividend_per_share") or 0.0) for item in ttm_events), 6)
            if ttm_events else None
        ),
        "coverage": "cash_dividend_pre_tax",
        "as_of": now_date.isoformat(),
    }


def _extract_latest_row(df: pd.DataFrame, stock_code: str) -> Optional[pd.Series]:
    """
    Select the most relevant row for the given stock.
    """
    if df is None or df.empty:
        return None

    code_cols = [c for c in df.columns if any(k in str(c) for k in ("代码", "股票代码", "证券代码", "ts_code", "symbol"))]
    target = _normalize_code(stock_code)
    if code_cols:
        for col in code_cols:
            try:
                series = df[col].astype(str).map(_normalize_code)
                matched = df[series == target]
                if not matched.empty:
                    return matched.iloc[0]
            except Exception:
                continue
        return None

    # Fallback: use latest row
    return df.iloc[0]


def _verified_abstract_growth(frame: pd.DataFrame, row: pd.Series, period: str, growth: dict) -> None:
    """Sina's growth labels omit 同比. Require the matching prior-year amounts."""
    if not re.fullmatch(r"\d{4}-(?:03-31|06-30|09-30|12-31)", period):
        return
    prior_period = str(int(period[:4]) - 1) + period[4:]
    previous = frame[frame["报告期"] == prior_period]
    if len(previous) != 1 or (frame["报告期"] == period).sum() != 1:
        return

    def exact(series: pd.Series, label: str) -> Optional[float]:
        return _safe_float(_pick_by_keywords(series[series.index == label], [label]))

    for field, label, rate_label in (
        ("revenue_yoy", "营业总收入", "营业总收入增长率"),
        ("net_profit_yoy", "归母净利润", "归属母公司净利润增长率"),
    ):
        if growth.get(field) is not None:
            continue
        current, prior = exact(row, label), exact(previous.iloc[0], label)
        reported = exact(row, rate_label)
        if current is None or not prior or reported is None:
            continue
        # A narrowing loss is positive. Never infer a rate from a zero base.
        computed = (current - prior) / abs(prior) * 100
        if math.isclose(computed, reported, rel_tol=0, abs_tol=0.000001):
            growth[field] = reported
            growth.setdefault("field_provenance", {})[field] = {
                "indicator": rate_label, "report_date": period, "prior_period": prior_period,
                "basis": "verified_yoy", "unit": "percentage_points",
            }


class AkshareFundamentalAdapter:
    """AkShare adapter for fundamentals, capital flow and dragon-tiger signals."""

    def __init__(self, call_runner: Optional[Callable[..., Any]] = None) -> None:
        # Scan research supplies a killable per-endpoint boundary. Ordinary
        # analysis retains its existing adapter behaviour.
        self.call_runner = call_runner
        self._holdings_lock = threading.Lock()
        self._holdings_cache = {}
        self._report_locks = {name: threading.Lock() for name in
                              ("stock_report_fund_hold", "stock_yjyg_em", "stock_yjkb_em")}
        self._report_cache = {}

    def _quarter_holdings(self, quarter: str):
        # One 10,000-row market report per quarter, not per symbol. The caller
        # enforces its own deadline. A late worker may warm the next request.
        if self.call_runner:
            return self._call_df_candidates([("stock_institute_hold", {"symbol": quarter})])
        # A stalled upstream must not accumulate more blocked worker threads.
        if not self._holdings_lock.acquire(timeout=0.25):
            return None, None, ["institution:report_pending"]
        try:
            cached = self._holdings_cache.get(quarter)
            if cached and time.monotonic() < cached[0]:
                return cached[1], cached[2], []
            frame, source, errors = self._call_df_candidates([("stock_institute_hold", {"symbol": quarter})])
            if frame is not None and "证券代码" in frame and not errors:
                self._holdings_cache = {quarter: (time.monotonic() + 900, frame, source)}
            return frame, source, errors
        finally:
            self._holdings_lock.release()

    def _market_report_row(self, source, period, stock_code, result, *, cached_only=False):
        """Read a dated market-wide table once. Never pick the first issuer by default."""
        target = _holding_code(stock_code)
        if not target or period is None:
            return None
        stamp = period.strftime("%Y%m%d")
        params = {"date": stamp}
        if source == "stock_report_fund_hold":
            params["symbol"] = "基金持仓"
        lock = self._report_locks[source]
        if self.call_runner:
            if cached_only:
                return None
            frame, _, errors = self._call_df_candidates([(source, params)])
            result["errors"].extend(errors)
        else:
            if not lock.acquire(timeout=0 if cached_only else 0.25):
                result["errors"].append(f"{source}:report_pending")
                return None
            try:
                cached = self._report_cache.get(source)
                if cached and cached[0] == stamp and time.monotonic() < cached[1]:
                    frame = cached[2]
                elif cached_only:
                    return None
                else:
                    frame, _, errors = self._call_df_candidates([(source, params)])
                    result["errors"].extend(errors)
                    if frame is not None and "股票代码" in frame and not errors:
                        self._report_cache[source] = (stamp, time.monotonic() + 900, frame)
            finally:
                lock.release()
        if frame is None or "股票代码" not in frame:
            return None
        rows = frame.loc[frame["股票代码"].map(_holding_code) == target]
        if len(rows) != 1:
            return None
        row = rows.iloc[0]
        for key in ("报告期", "报告日期", "截止日期"):
            if key in row and _normalize_report_date(str(row[key])) != period.date().isoformat():
                result["errors"].append(f"{source}:period_mismatch")
                return None
        return row

    def _call_df_candidates(
        self,
        candidates: List[Tuple[str, Dict[str, Any]]],
        validator: Optional[Callable[[pd.DataFrame], bool]] = None,
    ) -> Tuple[Optional[pd.DataFrame], Optional[str], List[str]]:
        errors: List[str] = []
        try:
            import akshare as ak
        except Exception as exc:
            return None, None, [f"import_akshare:{type(exc).__name__}"]

        for func_name, kwargs in candidates:
            fn = getattr(ak, func_name, None)
            if fn is None:
                continue
            try:
                if self.call_runner:
                    df = (self.call_runner(fn, kwargs, validator=validator) if validator is not None
                          else self.call_runner(fn, kwargs))
                else:
                    df = fn(**kwargs)
                if isinstance(df, pd.Series):
                    df = df.to_frame().T
                if isinstance(df, pd.DataFrame) and not df.empty:
                    if validator is not None and not validator(df):
                        errors.append(f"{func_name}:InvalidPayload")
                        continue
                    return df, func_name, errors
            except Exception as exc:
                errors.append(f"{func_name}:{getattr(exc, 'error_class', type(exc).__name__)}")
                continue
        return None, None, errors

    def get_fundamental_bundle(self, stock_code: str, *, financial_only: bool = False,
                               first_dated_report: bool = False) -> Dict[str, Any]:
        """
        Return normalized fundamental blocks from AkShare with partial tolerance.
        """
        result: Dict[str, Any] = {
            "status": "not_supported",
            "growth": {},
            "earnings": {},
            "institution": {},
            "source_chain": [],
            "errors": [],
        }

        # Financial indicators
        def normalized_financial_frame(frame: pd.DataFrame) -> pd.DataFrame:
            if "指标" in frame.columns:
                date_columns = [c for c in frame.columns if isinstance(c, str)
                                and re.fullmatch(r"\d{4}-?\d{2}-?\d{2}", c)
                                and _safe_datetime(c) is not None]
                if date_columns:
                    frame = frame.set_index("指标")[date_columns].T.reset_index(names="报告期")
            # Some fallbacks return oldest first; ignore future financial rows.
            for date_column in ("报告期", "报告日期", "截止日期", "日期"):
                if date_column in frame.columns:
                    dates = pd.to_datetime(frame[date_column], errors="coerce")
                    frame = frame.loc[dates.notna() & (dates <= pd.Timestamp.now())].copy()
                    frame["报告期"] = dates.loc[frame.index].dt.strftime("%Y-%m-%d")
                    return frame.sort_values("报告期", ascending=False)
            return frame

        def has_financial_evidence(frame: pd.DataFrame) -> bool:
            if isinstance(frame, pd.Series):
                frame = frame.to_frame().T
            if not isinstance(frame, pd.DataFrame):
                return False
            row = _extract_latest_row(normalized_financial_frame(frame), stock_code)
            if row is None:
                return False
            return any(_safe_float(_pick_by_keywords(row, [keyword])) is not None
                       for keyword in ("营业总收入", "营业收入", "归母净利润", "净利润", "净资产收益率", "ROE", "经营现金流"))

        start_year = str(datetime.now().year - 1)
        scoped_sources = [
            ("stock_financial_abstract", {"symbol": stock_code}),
            ("stock_financial_analysis_indicator", {"symbol": stock_code, "start_year": start_year}),
            ("stock_financial_abstract_ths", {"symbol": stock_code, "indicator": "按报告期"}),
        ]
        source_groups = [[source] for source in scoped_sources] if financial_only else [scoped_sources]
        for sources in source_groups:
            fin_df, fin_source, fin_errors = self._call_df_candidates(
                sources, validator=has_financial_evidence if financial_only else None
            )
            result["errors"].extend(fin_errors)
            if fin_df is None:
                continue
            normalized = normalized_financial_frame(fin_df)
            row = _extract_latest_row(normalized, stock_code)
            if row is None:
                continue
            report_date = _normalize_report_date(_pick_by_keywords(row, _DIVIDEND_KEYWORD_MAP["report_date"] + ["日期"]))
            growth = {
                "revenue_yoy": _safe_float(_pick_by_keywords(row, ["营业总收入同比增长率", "营业收入同比", "营收同比", "收入同比"])),
                "net_profit_yoy": _safe_float(_pick_by_keywords(row, ["归母净利润同比增长率", "净利润同比", "净利同比", "归母净利润同比"])),
                "roe": _safe_float(_pick_by_keywords(row, ["净资产收益率", "ROE", "净资产收益"])),
                "gross_margin": _safe_float(_pick_by_keywords(row, ["毛利率"])),
            }
            report = {
                "report_date": report_date,
                "revenue": _safe_float(_pick_by_keywords(row, ["营业总收入", "营业收入", "营收"])),
                "net_profit_parent": _safe_float(_pick_by_keywords(row, ["归母净利润", "归属于母公司所有者的净利润", "母公司股东净利润", "净利润"])),
                "operating_cash_flow": _safe_float(_pick_by_keywords(row, ["经营活动产生的现金流量净额", "经营现金流", "经营活动现金流"])),
                "roe": growth["roe"],
                "currency": "CNY",
                "units": {"revenue": "CNY", "net_profit_parent": "CNY", "operating_cash_flow": "CNY", "roe": "percentage_points"},
            }
            existing = result["earnings"].get("financial_report") or {}
            if existing and (not report_date or report_date != existing.get("report_date")):
                result["errors"].append(f"{fin_source}:ReportPeriodMismatch")
                continue  # Never combine different accounting periods.
            if (financial_only and fin_source == "stock_financial_abstract" and report_date
                    and "指标" in fin_df.columns and "报告期" in normalized.columns):
                _verified_abstract_growth(normalized, row, report_date, growth)
            provenance = growth.pop("field_provenance", {})
            for field, value in growth.items():
                if result["growth"].get(field) is None:
                    result["growth"][field] = value
                    if value is not None:
                        result["growth"].setdefault("field_sources", {})[field] = fin_source
                        if field in provenance:
                            result["growth"].setdefault("field_provenance", {})[field] = provenance[field]
            for field, value in report.items():
                if existing.get(field) is None:
                    existing[field] = value
                    if value is not None:
                        existing.setdefault("field_sources", {})[field] = fin_source
            if any(report.get(key) is not None for key in ("revenue", "net_profit_parent", "operating_cash_flow", "roe")):
                result["earnings"]["financial_report"] = existing
            result["source_chain"].append(f"growth:{fin_source}")
            # The close pipeline has one deadline for the core report. Do not
            # discard usable, dated results waiting for a missing optional field.
            if (first_dated_report and report_date and result["earnings"].get("financial_report")
                    and any(result["growth"].get(key) is not None for key in ("revenue_yoy", "net_profit_yoy"))):
                break
            if not financial_only or (report_date and all(existing.get(field) is not None
                                  for field in ("revenue", "net_profit_parent", "operating_cash_flow", "roe"))
                                  and result["growth"].get("revenue_yoy") is not None
                                  and result["growth"].get("net_profit_yoy") is not None):
                break

        if financial_only:
            result["status"] = "partial" if result["growth"] or result["earnings"] else "not_supported"
            return result

        report = result["earnings"].get("financial_report", {})
        self._add_earnings_extras(stock_code, result, report.get("report_date"))
        self._add_institution(stock_code, report.get("report_date"), result)
        has_content = bool(result["growth"] or result["earnings"] or result["institution"])
        result["status"] = "partial" if has_content else "not_supported"
        return result

    def _add_earnings_extras(self, stock_code: str, result: dict, report_date: Optional[str]) -> None:
        # Both APIs take a report date, never a symbol. Their defaults can be years old.
        period = _safe_datetime(report_date)
        for source, label, keywords in (
            ("stock_yjyg_em", "forecast", ["业绩变动", "预告", "内容", "摘要"]),
            ("stock_yjkb_em", "quick_report", ["快报", "摘要", "说明"]),
        ):
            row = self._market_report_row(source, period, stock_code, result)
            if row is None:
                continue
            summary = _safe_str(_pick_by_keywords(row, keywords))
            if not summary and label == "quick_report":
                eps = _safe_float(row.get("每股收益"))
                if eps is not None:
                    summary = f"每股收益 {eps} 元"
            if summary:
                result["earnings"][label + "_summary"] = summary[:200]
                tag = "quick" if label == "quick_report" else label
                result["source_chain"].append(f"earnings_{tag}:{source}:{period.date()}")

        # Dividend details (cash dividend, pre-tax)
        dividend_df, dividend_source, dividend_errors = self._call_df_candidates([
            ("stock_fhps_detail_em", {"symbol": stock_code}),
            ("stock_history_dividend_detail", {"symbol": stock_code, "indicator": "分红", "date": ""}),
            ("stock_dividend_cninfo", {"symbol": stock_code}),
        ])
        result["errors"].extend(dividend_errors)
        if dividend_df is not None:
            dividend_payload = _build_dividend_payload(dividend_df, stock_code, max_events=5)
            if dividend_payload:
                result["earnings"]["dividend"] = dividend_payload
                result["source_chain"].append(f"dividend:{dividend_source}")

    def _add_institution(self, stock_code: str, report_date: Optional[str], result: dict,
                         *, cached_only: bool = False, allow_funds: bool = False) -> None:
        # AkShare's no-argument endpoints default to an unrelated period or
        # security. Ratings and household counts are not holding changes.
        period = _safe_datetime(report_date)
        if period is None or period.strftime("%m%d") not in {"0331", "0630", "0930", "1231"}:
            result["errors"].append("institution:missing_report_period")
            return
        quarter = f"{period.year}{period.month // 3}"
        target = _holding_code(stock_code)
        if not target:
            result["errors"].append("institution:unverified_issuer")
            return
        if cached_only:
            cached = self._holdings_cache.get(quarter)
            frame, source = cached[1:] if cached and time.monotonic() < cached[0] else (None, None)
        else:
            frame, source, errors = self._quarter_holdings(quarter)
            result["errors"].extend(errors)
            if "institution:report_pending" in errors:
                return
        rows = None
        if frame is not None and "证券代码" in frame:
            rows = frame.loc[frame["证券代码"].map(_holding_code) == target]
            if len(rows) != 1:
                result["errors"].append("institution:unverified_issuer")
            if len(rows) > 1:
                return
        if rows is None or rows.empty:
            if allow_funds and not self.call_runner:
                fund = self._market_report_row("stock_report_fund_hold", period, stock_code, result,
                                               cached_only=cached_only)
                count = _safe_float(fund.get("持有基金家数")) if fund is not None else None
                if count is not None and count > 0 and float(count).is_integer():
                    result["institution"].update(scope="fund_only", fund_count=int(count),
                                                 report_date=period.date().isoformat())
                    result["source_chain"].append(f"institution:stock_report_fund_hold:{period.date()}")
            return
        row = rows.iloc[0]
        for field, column in (("institution_holding_change", "持股比例增幅"),
                              ("institution_count_change", "机构数变化"),
                              ("institution_count", "机构数"), ("holding_ratio", "持股比例")):
            value = _safe_float(row.get(column))
            if value is not None:
                result["institution"][field] = value
        if result["institution"]:
            result["institution"]["report_date"] = period.date().isoformat()
            result["source_chain"].append(f"institution:{source}:{quarter}")

    def cached_institution(self, stock_code: str, report_date: str) -> dict:
        """Recheck a late quarterly report without a lock wait or a second download."""
        result = {"institution": {}, "source_chain": [], "errors": []}
        self._add_institution(stock_code, report_date, result, cached_only=True, allow_funds=True)
        return result

    def get_supplement(self, stock_code: str, section: str, report_date: Optional[str]) -> dict:
        # Allocate independent containers: a timed-out worker can finish late
        # but cannot mutate a published or cached financial report.
        result = {"earnings": {}, "institution": {}, "source_chain": [], "errors": []}
        if section == "institution":
            self._add_institution(stock_code, report_date, result, allow_funds=True)
        elif section == "earnings":
            self._add_earnings_extras(stock_code, result, report_date)
        else:
            raise ValueError("unsupported fundamental supplement")
        return result

    def get_capital_flow(self, stock_code: str, top_n: int = 5) -> Dict[str, Any]:
        """
        Return stock + sector capital flow.
        """
        result: Dict[str, Any] = {
            "status": "not_supported",
            "stock_flow": {},
            "sector_rankings": {"top": [], "bottom": []},
            "source_chain": [],
            "errors": [],
        }

        stock_df, stock_source, stock_errors = self._call_df_candidates([
            ("stock_individual_fund_flow", {"stock": stock_code}),
            ("stock_individual_fund_flow", {"symbol": stock_code}),
            ("stock_individual_fund_flow", {}),
            ("stock_main_fund_flow", {"symbol": stock_code}),
            ("stock_main_fund_flow", {}),
        ])
        result["errors"].extend(stock_errors)
        if stock_df is not None:
            row = _extract_latest_row(stock_df, stock_code)
            if row is not None:
                net_inflow = _safe_float(_pick_by_keywords(row, ["主力净流入", "净流入", "净额"]))
                inflow_5d = _safe_float(_pick_by_keywords(row, ["5日", "五日"]))
                inflow_10d = _safe_float(_pick_by_keywords(row, ["10日", "十日"]))
                result["stock_flow"] = {
                    "main_net_inflow": net_inflow,
                    "inflow_5d": inflow_5d,
                    "inflow_10d": inflow_10d,
                }
                result["source_chain"].append(f"capital_stock:{stock_source}")

        sector_df, sector_source, sector_errors = self._call_df_candidates([
            ("stock_sector_fund_flow_rank", {}),
            ("stock_sector_fund_flow_summary", {}),
        ])
        result["errors"].extend(sector_errors)
        if sector_df is not None:
            name_col = next((c for c in sector_df.columns if any(k in str(c) for k in ("板块", "行业", "名称", "name"))), None)
            flow_col = next((c for c in sector_df.columns if any(k in str(c) for k in ("净流入", "主力", "flow", "净额"))), None)
            if name_col and flow_col:
                work_df = sector_df[[name_col, flow_col]].copy()
                work_df[flow_col] = pd.to_numeric(work_df[flow_col], errors="coerce")
                work_df = work_df.dropna(subset=[flow_col])
                top_df = work_df.nlargest(top_n, flow_col)
                bottom_df = work_df.nsmallest(top_n, flow_col)
                result["sector_rankings"] = {
                    "top": [{"name": _safe_str(r[name_col]), "net_inflow": float(r[flow_col])} for _, r in top_df.iterrows()],
                    "bottom": [{"name": _safe_str(r[name_col]), "net_inflow": float(r[flow_col])} for _, r in bottom_df.iterrows()],
                }
                result["source_chain"].append(f"capital_sector:{sector_source}")

        has_content = bool(result["stock_flow"] or result["sector_rankings"]["top"] or result["sector_rankings"]["bottom"])
        result["status"] = "partial" if has_content else "not_supported"
        return result

    def get_dragon_tiger_flag(self, stock_code: str, lookback_days: int = 20) -> Dict[str, Any]:
        """
        Return dragon-tiger signal in lookback window.
        """
        result: Dict[str, Any] = {
            "status": "not_supported",
            "is_on_list": False,
            "recent_count": 0,
            "latest_date": None,
            "source_chain": [],
            "errors": [],
        }

        df, source, errors = self._call_df_candidates([
            ("stock_lhb_stock_statistic_em", {}),
            ("stock_lhb_detail_em", {}),
            ("stock_lhb_jgmmtj_em", {}),
        ])
        result["errors"].extend(errors)
        if df is None:
            return result

        # Try code filter
        code_cols = [c for c in df.columns if any(k in str(c) for k in ("代码", "股票代码", "证券代码"))]
        target = _normalize_code(stock_code)
        matched = pd.DataFrame()
        for col in code_cols:
            try:
                series = df[col].astype(str).map(_normalize_code)
                cur = df[series == target]
                if not cur.empty:
                    matched = cur
                    break
            except Exception:
                continue
        if matched.empty:
            result["source_chain"].append(f"dragon_tiger:{source}")
            result["status"] = "ok" if code_cols else "partial"
            return result

        date_col = next((c for c in matched.columns if any(k in str(c) for k in ("日期", "上榜", "交易日", "time"))), None)
        parsed_dates: List[datetime] = []
        if date_col is not None:
            for val in matched[date_col].astype(str).tolist():
                try:
                    parsed_dates.append(pd.to_datetime(val).to_pydatetime())
                except Exception:
                    continue
        now = datetime.now()
        start = now - timedelta(days=max(1, lookback_days))
        recent_dates = [d for d in parsed_dates if start <= d <= now]

        result["is_on_list"] = bool(recent_dates)
        result["recent_count"] = len(recent_dates) if recent_dates else int(len(matched))
        result["latest_date"] = max(recent_dates).date().isoformat() if recent_dates else (
            max(parsed_dates).date().isoformat() if parsed_dates else None
        )
        result["status"] = "ok"
        result["source_chain"].append(f"dragon_tiger:{source}")
        return result
