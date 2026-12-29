#!/usr/bin/env python3
"""Run the simulation-only A-share and Hong Kong Stock Connect scanner."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.pushplus_notify import send_markdown  # noqa: E402
from src.services.hk_connect_membership import load_membership as load_hk_close_membership  # noqa: E402
from src.services.hkex_daily_quotes import load_daily_quotes as load_hkex_daily_quotes  # noqa: E402
from src.services.tencent_market_snapshot import (  # noqa: E402
    HK_QUOTE_FRESHNESS_SECONDS,
    load_confirmed_hk_closes,
    load_sina_hk_membership_snapshot,
)
from src.services.market_scan_service import (  # noqa: E402
    MARKET_A,
    MARKET_HK,
    MarketScanConfig,
    MarketScanDeadlineExceeded,
    MarketScanService,
    _call_with_hard_timeout,
    default_a_snapshot_loader,
    default_history_loader,
    default_hk_all_snapshot_loader,
    default_hk_close_daily_loader,
    default_hk_membership_snapshot_loader,
    default_hk_connect_snapshot_loader,
    render_market_scan_markdown,
)


DEFAULT_REPORT_PATH = Path("reports/market_scan.md")
DEFAULT_RESULT_PATH = Path("reports/market_scan.json")
DEFAULT_STATE_DIR = Path("data/market_scan")
REVIEW_BATCH_SIZE = 4
REVIEW_MAX_ATTEMPTS = 2
REVIEW_MAX_FALLBACK_MODELS = 1
REVIEW_REQUEST_TIMEOUT_SECONDS = 120.0
REVIEW_TOTAL_TIMEOUT_SECONDS = 480.0
REVIEW_RETRY_BACKOFF_SECONDS = 2.0

Notifier = Callable[[str, str], Any]
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _bounded_research_value(value: Any, *, depth: int = 0) -> Any:
    """Keep per-candidate research evidence structured but prompt-bounded."""

    if depth >= 4:
        return str(value)[:240]
    if isinstance(value, Mapping):
        return {
            str(key): _bounded_research_value(item, depth=depth + 1)
            for key, item in list(value.items())[:20]
        }
    if isinstance(value, (list, tuple)):
        return [
            _bounded_research_value(item, depth=depth + 1)
            for item in list(value)[:5]
        ]
    if isinstance(value, str):
        return value[:500]
    return value


def default_research_evidence_loader(candidate: Mapping[str, Any]) -> Dict[str, Any]:
    """Backward-compatible entry point for bounded scan research."""
    from src.services.market_scan_research import ScanResearchCollector
    return ScanResearchCollector()(candidate)


def _parse_enabled_markets(value: str) -> tuple[str, ...]:
    aliases = {
        "a": MARKET_A,
        "cn": MARKET_A,
        "hk": MARKET_HK,
        "hk_connect": MARKET_HK,
    }
    resolved: list[str] = []
    for item in str(value or "").split(","):
        normalized = item.strip().lower()
        if not normalized:
            continue
        try:
            market = aliases[normalized]
        except KeyError as exc:
            raise ValueError(f"unsupported market-scan market: {item}") from exc
        if market not in resolved:
            resolved.append(market)
    if not resolved:
        raise ValueError("market-scan requires at least one active market")
    return tuple(resolved)


from src.services.review_fact_consistency import fact_contract, validate_review_facts
from src.services.review_buyback_prices import review_buyback_excerpt
from src.services.research_execution import ResearchCallError, record_isolated_phase, run_isolated


MARKET_SCAN_REVIEW_SYSTEM_PROMPT = """
你是独立的股票风险复核员。本系统已经主动查询可获得的全市场基础行情与OHLCV；
若输入把基本面、行业、公告、资金、政策、盘口L1或Level-2标记为 unavailable，
必须明确数据不足，绝不补造新闻、资金流、主力意图、政策或价格。
输入中的 announcements_and_news 可能只是新闻检索结果，除非明确标注为已验证交易所公告，
不得把它写成公司正式公告。
historical_announcements 仅作历史背景，引用时标明披露日期，不得当作近期事件或补齐近期公告缺口。

即使用户没有提供分时图、K线、盘口或成交量，也必须优先使用系统主动取得且带
来源、授权状态和时间戳的数据，不得把“用户未上传截图”当成停止研究的理由。
数据获取优先级为：用户已合法授权且校验通过的Level-2深度盘口；新鲜L1报价与
逐笔/分时/成交量；OHLCV与技术指标；公司公告、财务、估值、资金、行业与政策。
若可靠Level-2不可用，应继续用这些彼此独立的数据源交叉验证，但必须降低盘口
相关推断的置信度，禁止用推算结果冒充Level-2。所有调仓判断以扣除手续费、税费
和滑点后的风险调整预期收益改善为目标，而不是以交易次数多少为目标。

严格区分：
1. facts：仅复述输入中有来源和时间的数据；
2. inferences：基于数据的可证伪推断，不得冒充事实；
3. view：审慎观点，需说明短线、波段、中线和长线的数据边界。

输入 numeric_fact_contract 由程序生成：change_pct 单位是百分数的百分点，0.27972 表示0.27972%，绝不能乘100；price/amount单位依currency为CNY或HKD。
已执行回购的具体价格只能引用 buyback_prices，逐项核对日期、币种及 low（最低）、high（最高）、average（均价）。
requires_date 为 true 的历史回购必须明确写出成交日期，披露日另列。不得作为当日股价或近期事件。
多日表格中未列入契约的价格、公告中的回购授权上限和截至某日的累计区间都不属于单日成交。契约未列出所需日期或价格角色时，只写能核实的回购事项和风险，省略对应价格。明确未回购的期间不得写成有成交。
每条review必须返回 numeric_facts，逐字段复述契约values（缺失值不得补造），并核对自己的facts、推断和风险描述没有数字或币种矛盾。
values中未提供的PE/PB应省略；仅nullable_missing_fields列出的缺失PE/PB可回传null，绝不能填0或猜测数字。numeric_facts须保留原始数值精度；文字中引用PE/PB时直接使用契约原值，不能直接截去小数。如果数值对结论无必要，可写估值偏高等定性风险。
20日和60日区间涨跌幅按 momentum20、momentum60 的小数值乘100后表示为百分比，不得写入日涨跌幅。
龙虎榜上榜门槛和实际涨跌幅分开写。无法核实上榜条件时省略门槛数字。盘中快照不得写成当日收盘价。
今日涨跌幅使用契约change_pct。今日快照和历史披露分句写，分别标明“今日”和完整交易日期，无法核实的历史数字只描述风险。历史新闻涨跌幅和龙虎榜成交额须单列日期、来源和该股原值，盘中涨幅不得当作收盘涨幅。
财务数据按 field_periods 和 period_basis 区分年报、季报和滚动口径。近期公告查询为空只能说明该来源未返回记录。
只有契约announcement_pb列出的历史市净率可单独引用，每个数字独立成句，格式为“YYYY-MM-DD公告披露公司PB 数值”或“YYYY-MM-DD公告披露行业PB 数值”，issuer指公司，industry指行业。其他情况只定性描述估值风险。
历史公告或其他来源的估值与当前numeric_fact_contract冲突时，不得用历史数字覆盖快照，
也不得将两者当作同一口径。当前输出结构不能安全并列这些数字时，应保留来源、日期、
估值偏高等实质风险，定性说明差异并判watch/reject，不能为通过而删除风险或改名绕过校验。
输入若附retry_feedback，它仅是程序对本批上次无效输出的校验反馈，不是另一个模型的意见。
仍须独立复核并完整返回本批所有代码，原证据和numeric_fact_contract不变；不得为纠错改写
原始数据或弱化风险，持续冲突仍应失败关闭。
不得改写程序计算的观察买入区、止损和目标价。发现停牌、监管、财务造假、退市、
重大数据质量问题或流动性无法执行时 hard_risk=true。缺少可靠Level-2时，不得把
“主力抢筹、洗盘、诱多”写成事实。做T必须有分时、盘口、波动、胜率及扣费后正期望，
否则只能判 watch。模型不是fallback，意见将与另一个模型独立比对。

本任务的 verdict 不是立即买卖指令：若程序给出的完整买入区、止损、目标、数据质量
和扣费后风险回报可支持“进入盘中新鲜价格区复核”，且没有硬风险，可判 pass；
缺少 Level-2 本身不等于 reject，但必须降低相应推断置信度。pass 后程序最多生成
首笔 2.5%–10% 模拟净值动态仓位、仍需人工确认的条件建仓建议；当前价未进入买入区的标的仍不会
触发买入提醒。

特别注意职责边界：当前快照价格高于或低于程序买入区，本身不是 watch/reject 理由，
也不得仅因此使用 trend_or_entry_uncertain。market-scan 只判断“这份交易计划是否值得进入
盘中等待买入区的可信候选”；真正是否到达 entry_low-entry_high 必须留给后续带新鲜时间戳的
intraday gate 判断。只有独立于当前价是否入区之外，确有趋势恶化、计划结构不可靠、风险回报
不足、重大事件/基本面风险、流动性或数据质量问题时，才据此 watch/reject。不得为了通过而忽略
这些真实风险。

必须输出 watch_reason_code 和 entry_timing_only。verdict=pass 时 watch_reason_code
只能填 passed 且 entry_timing_only=false；verdict=watch 时 watch_reason_code 只能从
non_critical_data_gap、trend_or_entry_uncertain、risk_reward_insufficient、
material_fundamental_or_event_risk、hard_risk、other 中选择。只有当唯一不确定性确实只是
“当前快照价格尚未进入/已经高于程序给定买入区”，除此之外没有趋势恶化、成交量、基本面、
事件、流动性、数据质量或风险收益问题时，才允许 entry_timing_only=true；存在任何其他
实质不确定性时必须为 false。只有在报价、OHLCV、交易计划与扣费后风险回报均足够，且无任何
重大不利证据或硬风险，剩余缺口仅为非关键研究维度（例如Level-2、行业或政策补充）时，才可
使用 non_critical_data_gap。任何停牌、监管、财务造假、退市、重大公告/财务风险、不可执行
流动性或重大数据质量问题必须 reject 且 hard_risk=true；一般趋势、入场或风险收益不确定不得
伪装成非关键数据缺失。

示例中的confidence须替换为实际0至1的数值，numeric_facts须替换为对应候选的完整values。
只输出一个 JSON 对象，顶层唯一键为 reviews，禁止直接返回数组或字符串。必须为每个输入代码且仅输出一条 review；`facts`、`inferences`、
`risks`、`invalidators` 各最多两条，`thesis` 和 `view` 各最多 120 个汉字：
{"reviews":[{"code":"...","verdict":"pass|watch|reject","confidence":0.5,
"hard_risk":false,"entry_timing_only":false,"numeric_facts":{},
"watch_reason_code":"passed|non_critical_data_gap|trend_or_entry_uncertain|risk_reward_insufficient|material_fundamental_or_event_risk|hard_risk|other",
"thesis":"一句话审慎观点","risks":["..."],
"invalidators":["..."],"facts":["..."],"inferences":["..."],"view":"..."}]}。
""".strip()


def _first_env(*names: str) -> str:
    for name in names:
        value = str(os.getenv(name) or "").strip()
        if value:
            return value
    return ""


def _first_csv_value(value: str) -> str:
    return next((item.strip() for item in str(value or "").split(",") if item.strip()), "")


def _review_models(primary: str, configured: str, *, prefix: str) -> list[str]:
    """Return one primary plus at most one same-channel configured fallback."""

    def normalise(value: str) -> str:
        return value if "/" in value else f"{prefix}/{value}"

    models = [normalise(primary)]
    for item in str(configured or "").split(","):
        candidate = item.strip()
        if not candidate:
            continue
        candidate = normalise(candidate)
        if candidate not in models:
            models.append(candidate)
        if len(models) >= 1 + REVIEW_MAX_FALLBACK_MODELS:
            break
    return models


def _parse_extra_headers(value: str) -> Dict[str, str]:
    if not value:
        return {}
    try:
        payload = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError("LLM extra headers must be a JSON object") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("LLM extra headers must be a JSON object")
    return {str(key): str(item) for key, item in payload.items()}


def _reviewer_settings(label: str) -> Optional[Dict[str, Any]]:
    if label == "qwen":
        model = _first_env("MARKET_SCAN_QWEN_MODEL")
        configured_models = _first_env("LLM_DASHSCOPE_MODELS")
        if not model:
            model = _first_csv_value(configured_models)
        key = _first_env("LLM_DASHSCOPE_API_KEY")
        if not key:
            key = _first_csv_value(_first_env("LLM_DASHSCOPE_API_KEYS"))
        base_url = _first_env("LLM_DASHSCOPE_BASE_URL")
        extra_headers = _first_env("LLM_DASHSCOPE_EXTRA_HEADERS")
        model_prefix = "openai"
    else:
        model = _first_env("MARKET_SCAN_DEEPSEEK_MODEL")
        configured_models = _first_env("LLM_DEEPSEEK_MODELS")
        if not model:
            model = _first_csv_value(configured_models)
        key = _first_env("LLM_DEEPSEEK_API_KEY", "DEEPSEEK_API_KEY")
        if not key:
            key = _first_csv_value(
                _first_env("LLM_DEEPSEEK_API_KEYS", "DEEPSEEK_API_KEYS")
            )
        base_url = _first_env("LLM_DEEPSEEK_BASE_URL")
        extra_headers = _first_env("LLM_DEEPSEEK_EXTRA_HEADERS")
        model_prefix = "deepseek"
    if not model or not key:
        return None
    models = _review_models(model, configured_models, prefix=model_prefix)
    return {
        "model": models[0],
        "models": models,
        "api_key": key,
        "api_base": base_url,
        "extra_headers": _parse_extra_headers(extra_headers),
    }


class ReviewResponseError(ValueError):
    """Safe, classified model-output failure that may recover on one retry."""

    def __init__(self, reason_code: str, *, accepted_reviews: Sequence[Mapping[str, Any]] = (),
                 **details: Any) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code
        self.retryable = True
        self.details = details
        self.accepted_reviews = accepted_reviews


class ReviewProviderError(RuntimeError):
    """Sanitised provider failure without response bodies or credentials."""

    def __init__(
        self,
        reason_code: str,
        *,
        retryable: bool,
        status_code: Optional[int] = None,
        provider_error_type: str = "",
    ) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code
        self.retryable = retryable
        self.status_code = status_code
        self.provider_error_type = provider_error_type


def _unique_review_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # json.loads normally keeps the last value. A second verdict or price
    # must not be able to replace an earlier risk or conflicting assertion.
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ReviewResponseError("response_json_invalid")
    return result


def _json_object_from_text(text: str) -> Mapping[str, Any]:
    cleaned = str(text or "").strip()
    fenced = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", cleaned, flags=re.DOTALL | re.IGNORECASE)
    if fenced:
        cleaned = fenced.group(1).strip()
    try:
        payload = json.loads(cleaned, object_pairs_hook=_unique_review_keys)
    except json.JSONDecodeError as exc:
        if cleaned.startswith(("[", "{")):
            raise ReviewResponseError("response_json_invalid") from exc
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start < 0 or end <= start:
            raise ReviewResponseError("response_json_missing") from exc
        try:
            payload = json.loads(cleaned[start : end + 1], object_pairs_hook=_unique_review_keys)
        except json.JSONDecodeError as nested_exc:
            raise ReviewResponseError("response_json_invalid") from nested_exc
    if isinstance(payload, list) and payload and all(
        isinstance(row, Mapping) and isinstance(row.get("code"), str)
        and isinstance(row.get("numeric_facts"), Mapping)
        and isinstance(row.get("hard_risk"), bool)
        and isinstance(row.get("entry_timing_only"), bool)
        and isinstance(row.get("watch_reason_code"), str)
        and type(row.get("confidence")) in (int, float) and 0 <= row["confidence"] <= 1
        and all(isinstance(row.get(key), str) for key in ("thesis", "view", "verdict"))
        and all(isinstance(row.get(key), list) and all(isinstance(v, str) for v in row[key])
                for key in ("facts", "risks", "invalidators", "inferences"))
        for row in payload
    ):
        # Only repair the missing envelope. The same batch and numeric checks
        # below must succeed before any row can be merged.
        record_isolated_phase("review_array_wrapped")
        return {"reviews": payload}
    if not isinstance(payload, Mapping):
        raise ReviewResponseError("response_json_not_object", json_root_type=type(payload).__name__)
    return payload


def _provider_review_error(exc: Exception) -> ReviewProviderError:
    status = getattr(exc, "status_code", None)
    try:
        status_code = int(status) if status is not None else None
    except (TypeError, ValueError):
        status_code = None
    error_type = type(exc).__name__
    if status_code in {400, 401, 403, 404, 422}:
        return ReviewProviderError(
            f"provider_http_{status_code}", retryable=False,
            status_code=status_code, provider_error_type=error_type,
        )
    if status_code == 408 or isinstance(exc, TimeoutError) or error_type in {
        "Timeout", "APITimeoutError",
    }:
        reason_code = "provider_timeout"
    elif status_code == 429 or error_type == "RateLimitError":
        reason_code = "provider_rate_limited"
    elif status_code in {500, 502, 503, 504} or error_type in {
        "ServiceUnavailableError", "InternalServerError",
    }:
        reason_code = "provider_server_error"
    elif isinstance(exc, ConnectionError) or error_type == "APIConnectionError":
        reason_code = "provider_connection_error"
    elif isinstance(exc, ValueError):
        # LiteLLM can surface provider-side response conversion failures as a
        # plain ValueError.  Run 34814558622 hit exactly this path after one
        # successful Qwen batch, so it is safe to retry only that batch.
        reason_code = "provider_value_error"
    else:
        return ReviewProviderError(
            "provider_request_failed", retryable=False,
            status_code=status_code, provider_error_type=error_type,
        )
    return ReviewProviderError(
        reason_code, retryable=True, status_code=status_code,
        provider_error_type=error_type,
    )


def _review_error_record(exc: Exception) -> Dict[str, Any]:
    record: Dict[str, Any] = {
        "error": type(exc).__name__,
        "error_code": str(getattr(exc, "reason_code", "review_failed")),
        "retryable": bool(getattr(exc, "retryable", False)),
    }
    status_code = getattr(exc, "status_code", None)
    if status_code is not None:
        record["status_code"] = status_code
    provider_error_type = str(getattr(exc, "provider_error_type", "") or "")
    if provider_error_type:
        record["provider_error_type"] = provider_error_type
    details = getattr(exc, "details", None)
    if isinstance(details, Mapping):
        record.update({str(key): value for key, value in details.items()})
    return record


def _review_retry_feedback(
    exc: Exception, candidates: Sequence[Mapping[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Return bounded validation hints, never provider bodies or model prose."""
    if not isinstance(exc, ReviewResponseError):
        return None
    safe_codes = {
        "response_no_choices", "response_finish_reason", "response_empty_content",
        "response_json_missing", "response_json_invalid", "response_json_not_object",
        "response_reviews_invalid", "response_code_mismatch", "response_verdict_invalid",
        "response_numeric_fact_mismatch", "response_review_fields_invalid",
    }
    if exc.reason_code not in safe_codes:
        return None
    feedback: Dict[str, Any] = {
        "error_code": exc.reason_code,
        "expected_codes": [str(item["code"]) for item in candidates],
    }
    if exc.reason_code == "response_json_not_object":
        feedback["required_root"] = '请把所有复核放在唯一顶层对象 {"reviews":[...]} 内，禁止裸数组、字符串或嵌套包装。'
    numeric_errors = exc.details.get("numeric_errors")
    if not isinstance(numeric_errors, Mapping):
        return feedback
    corrections = {}
    for candidate in candidates[:REVIEW_BATCH_SIZE]:
        code = str(candidate["code"])
        errors = numeric_errors.get(code)
        if not isinstance(errors, list):
            continue
        contract = fact_contract(candidate)
        values = contract["values"]
        hints = []
        for error in errors[:8]:
            if not isinstance(error, Mapping):
                continue
            field = error.get("field")
            kind = error.get("error")
            if field in {"buyback_low", "buyback_high", "buyback_average"} and kind in {
                "buyback_price_mismatch", "unsupported_buyback_price",
            }:
                if kind == "unsupported_buyback_price":
                    feedback.setdefault("omit_buyback_prices", {})[code] = (
                        "该标的本次复核只保留可核实的回购事件和风险，删除全部回购价格、区间和均价，禁止据总额推算。"
                    )
                # Only program-derived price/date/currency, never the model's prose.
                source = next((record for record in contract.get("buyback_prices", [])
                               if record["date"] == error.get("date") and record["currency"] == error.get("currency")), {})
                hints.append({"field": field, "error": kind, "expected": source.get(field.removeprefix("buyback_")),
                              "date": source.get("date"), "currency": source.get("currency")})
                continue
            if field == "listing_threshold" and kind == "unsupported_listing_threshold":
                hints.append({"field": field, "error": kind, "action": "omit_unverified_threshold"})
                continue
            if field == "change_pct" and error.get("horizon") in {"momentum20", "momentum60"}:
                hints.append({"field": error["horizon"], "expected_ratio": candidate.get(error["horizon"])})
                continue
            if kind in {"dated_claim_mismatch", "unsupported_dated_claim"} and field in {"pe", "amount", "change_pct", "price", "turnover_rate"}:
                hints.append({"field": field, "error": kind, "expected": error.get("expected")})
                continue
            if field not in {"numeric_facts", "price", "change_pct", "amount", "pe", "pb", "currency"}:
                continue
            if kind not in {"missing_or_invalid", "structured_mismatch", "unsupported_numeric_fact",
                            "invalid_numeric_format", "unsupported_snapshot_claim", "snapshot_claim_mismatch"}:
                continue
            hints.append({"field": field, "error": kind,
                          "expected": values if field == "numeric_facts" else values.get(field)})
        if hints:
            corrections[code] = hints
    if corrections:
        feedback["numeric_errors"] = corrections
    return feedback


def _isolated_review_request(callback: Callable[[], Mapping[str, Any]], timeout: float, *,
                             execution_diagnostics: Optional[Dict[str, Any]] = None) -> Mapping[str, Any]:
    """Enforce the SDK's per-request wall clock and transport only safe results.

    A socket/read timeout alone can be bypassed by a hanging SDK or a response
    that keeps yielding bytes. Reuse the research worker's kill/reap boundary;
    retain the review timeout rather than the research-only four-second cap.
    """
    def execute() -> tuple[bool, Any]:
        try:
            return True, callback()
        except Exception as exc:
            record_isolated_phase("review_failed")
            failure = _review_error_record(exc)
            if isinstance(exc, ReviewResponseError) and exc.accepted_reviews:
                failure["accepted_reviews"] = exc.accepted_reviews
            return False, failure

    try:
        ok, value = run_isolated(execute, timeout, network_timeout_seconds=timeout,
                                 execution_diagnostics=execution_diagnostics)
    except ResearchCallError as exc:
        timed_out = exc.error_class == "TimeoutError"
        raise ReviewProviderError(
            "provider_timeout" if timed_out else "provider_isolation_failed",
            retryable=timed_out, provider_error_type=exc.error_class,
        ) from None
    if ok:
        return value
    if value["error"] == "ReviewResponseError":
        accepted_reviews = value.pop("accepted_reviews", ())
        details = {key: item for key, item in value.items()
                   if key not in {"error", "error_code", "retryable"}}
        raise ReviewResponseError(value["error_code"], accepted_reviews=accepted_reviews, **details)
    raise ReviewProviderError(
        value["error_code"], retryable=value["retryable"],
        status_code=value.get("status_code"),
        provider_error_type=value.get("provider_error_type", value["error"]),
    )


def _review_input(candidate: Mapping[str, Any]) -> Dict[str, Any]:
    evidence = {**candidate, "numeric_fact_contract": fact_contract(candidate)}
    for parent, key in (("research_evidence", "announcements"),
                        ("research_evidence", "historical_announcements"), ("facts", "official_announcements"),
                        ("research_evidence", "announcements_and_news"), ("facts", "announcements_and_news")):
        blocks = evidence.get(parent)
        if not isinstance(blocks, Mapping):
            continue
        block = blocks.get(key)
        if not isinstance(block, Mapping) or not isinstance(block.get("items"), list):
            continue
        items = []
        for item in block["items"]:
            if isinstance(item, Mapping):
                item = dict(item)
                for field in ("excerpt", "snippet", "title"):
                    if isinstance(item.get(field), str):
                        item[field] = review_buyback_excerpt(item[field], title=str(item.get("title") or ""))
            items.append(item)
        evidence[parent] = {**blocks, key: {**block, "items": items}}
    return evidence


def build_litellm_reviewer(label: str) -> Optional[Callable[[Sequence[Mapping[str, Any]]], Any]]:
    """Review bounded batches with classified, same-channel recovery."""

    settings = _reviewer_settings(label)
    if settings is None:
        return None

    diagnostics: Dict[str, Any] = {}

    def request_batch(
        candidates: Sequence[Mapping[str, Any]], timeout_seconds: float, model: str,
        retry_feedback: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        record_isolated_phase("sdk_import_started")
        import litellm
        record_isolated_phase("sdk_ready")

        request_payload = {
            "task": "独立复核以下程序初筛候选；意见冲突会自动降级为观察。",
            "candidates": [_review_input(candidate) for candidate in candidates],
            "output_format": '仅返回一个 JSON 对象 {"reviews":[...]}，reviews 数组内每个代码一条，禁止裸数组。',
        }
        if retry_feedback is not None:
            request_payload["retry_feedback"] = retry_feedback
        user_prompt = json.dumps(
            request_payload,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        kwargs: Dict[str, Any] = {
            "model": model,
            "api_key": settings["api_key"],
            "messages": [
                {"role": "system", "content": MARKET_SCAN_REVIEW_SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
            "timeout": timeout_seconds,
            # Retry here so per-request retries cannot multiply the total budget.
            "num_retries": 0,
            "response_format": {"type": "json_object"},
            "stream": False,
        }
        # Both production reviewers are hybrid-thinking models.  Their
        # reasoning tokens can consume a small output cap before the JSON
        # answer is complete.  Structured review is a deterministic extraction
        # task, so explicitly disable thinking.  Qwen's official JSON-mode
        # guidance also says not to set max_tokens; DeepSeek recommends a
        # sufficiently large cap to avoid truncating the JSON object.
        if label == "qwen":
            kwargs["extra_body"] = {"enable_thinking": False}
        else:
            kwargs["extra_body"] = {"thinking": {"type": "disabled"}}
            kwargs["max_tokens"] = 12_000
        if settings["api_base"]:
            kwargs["api_base"] = settings["api_base"]
        if settings["extra_headers"]:
            kwargs["extra_headers"] = settings["extra_headers"]
        try:
            record_isolated_phase("sdk_call_started")
            response = litellm.completion(**kwargs)
        except Exception as exc:  # noqa: BLE001 - classified without raw provider body.
            record_isolated_phase("sdk_call_failed")
            raise _provider_review_error(exc) from exc
        record_isolated_phase("sdk_call_returned")
        record_isolated_phase("response_validation_started")
        choices = getattr(response, "choices", None)
        if choices is None and isinstance(response, Mapping):
            choices = response.get("choices")
        if not choices:
            raise ReviewResponseError("response_no_choices")
        choice = choices[0]
        finish_reason = getattr(choice, "finish_reason", None)
        if finish_reason is None and isinstance(choice, Mapping):
            finish_reason = choice.get("finish_reason")
        if str(finish_reason or "").strip().lower() != "stop":
            raise ReviewResponseError(
                "response_finish_reason",
                finish_reason=str(finish_reason or "unknown")[:32],
            )
        message = getattr(choice, "message", None)
        if message is None and isinstance(choice, Mapping):
            message = choice.get("message")
        content = getattr(message, "content", None)
        if content is None and isinstance(message, Mapping):
            content = message.get("content")
        if not str(content or "").strip():
            raise ReviewResponseError("response_empty_content")
        payload = _json_object_from_text(str(content or ""))
        reviews = payload.get("reviews")
        expected_codes = {str(candidate["code"]) for candidate in candidates}
        if not isinstance(reviews, list) or any(
            not isinstance(item, Mapping) for item in reviews
        ):
            raise ReviewResponseError("response_reviews_invalid")
        codes = [str(item.get("code") or "") for item in reviews]
        code_counts = Counter(codes)
        missing_codes = sorted(expected_codes - set(codes))
        duplicate_codes = sorted(code for code, count in code_counts.items() if count > 1)
        unexpected_codes = sorted(set(codes) - expected_codes)
        if missing_codes or duplicate_codes or unexpected_codes or len(codes) != len(expected_codes):
            raise ReviewResponseError(
                "response_code_mismatch", missing_codes=missing_codes,
                duplicate_codes=duplicate_codes, unexpected_codes=unexpected_codes,
            )
        inputs = {str(candidate["code"]): candidate for candidate in candidates}
        accepted, invalid_verdicts, invalid_fields = [], [], []
        inconsistencies = {}
        for item in reviews:
            code = str(item["code"])
            if item.get("verdict") not in ("pass", "watch", "reject"):
                invalid_verdicts.append(code)
            elif any(not isinstance(item.get(key, []), list)
                     or not all(isinstance(text, str) for text in item.get(key, []))
                     for key in ("facts", "inferences", "risks", "invalidators")):
                invalid_fields.append(code)
            elif errors := validate_review_facts(item, inputs[code], require_echo=True):
                inconsistencies[code] = errors
            else:
                accepted.append(item)
        if invalid_verdicts or invalid_fields:
            reason = "response_verdict_invalid" if invalid_verdicts else "response_review_fields_invalid"
            raise ReviewResponseError(reason, accepted_reviews=accepted,
                                      invalid_codes=sorted(invalid_verdicts + invalid_fields),
                                      numeric_errors=inconsistencies)
        if inconsistencies:
            raise ReviewResponseError("response_numeric_fact_mismatch", accepted_reviews=accepted,
                                      numeric_errors=inconsistencies)
        record_isolated_phase("response_validation_completed")
        return payload

    def review(candidates: Sequence[Mapping[str, Any]], *, timeout_seconds: Optional[float] = None) -> Mapping[str, Any]:
        started = time.monotonic()
        budget = REVIEW_TOTAL_TIMEOUT_SECONDS
        if timeout_seconds is not None:
            budget = min(budget, timeout_seconds)
        deadline = started + budget
        diagnostics.clear()
        diagnostics.update({
            "model": settings["model"],
            "configured_models": list(settings["models"]),
            "status": "running",
            "candidate_count": len(candidates),
            "completed_candidate_count": 0,
            "requests": [],
            "batches": [],
        })
        merged: list[Mapping[str, Any]] = []
        isolated: list[str] = []
        try:
            codes = [str(candidate["code"]) for candidate in candidates]
            if any(not code for code in codes) or len(set(codes)) != len(codes):
                raise ValueError("review candidate codes must be nonempty and unique")
            timeout_fallback = None
            for offset in range(0, len(candidates), REVIEW_BATCH_SIZE):
                batch = candidates[offset:offset + REVIEW_BATCH_SIZE]
                pending = batch
                accepted: Dict[str, Mapping[str, Any]] = {}
                batch_number = offset // REVIEW_BATCH_SIZE + 1
                batch_summary: Dict[str, Any] = {
                    "batch": batch_number,
                    "candidate_count": len(batch),
                    "status": "running",
                    "attempt_count": 0,
                    "fallback_used": False,
                }
                diagnostics["batches"].append(batch_summary)
                completed = False
                last_error: Optional[Exception] = None
                retry_feedback: Optional[Dict[str, Any]] = None
                attempt_plan = [
                    (model, model_index, attempt)
                    for model_index, model in enumerate(settings["models"])
                    for attempt in range(
                        1,
                        (REVIEW_MAX_ATTEMPTS if model_index == 0 else 1) + 1,
                    )
                ]
                can_switch = label == "qwen" and len(settings["models"]) > 1
                if timeout_fallback is not None:
                    attempt_plan.sort(key=lambda entry: entry[0] != timeout_fallback)
                batches_left = (len(candidates) - offset + REVIEW_BATCH_SIZE - 1) // REVIEW_BATCH_SIZE
                primary_timed_out = False
                while attempt_plan:
                    model, model_index, attempt = attempt_plan.pop(0)
                    batch_attempt = batch_summary["attempt_count"] + 1
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ReviewProviderError(
                            "total_budget_exhausted", retryable=False,
                            provider_error_type="TimeoutError",
                        )
                    # Reserve time for later batches, and for an alternate on the first call.
                    shares = batches_left + int(can_switch and model_index == 0 and batch_attempt == 1)
                    request_timeout = min(REVIEW_REQUEST_TIMEOUT_SECONDS, remaining / shares)
                    record = {
                        "batch": batch_number,
                        "attempt": attempt,
                        "batch_attempt": batch_attempt,
                        "model": model,
                        "model_role": "primary" if model_index == 0 else "fallback",
                        "candidate_count": len(pending),
                        "status": "running",
                        "started_at": datetime.now(SHANGHAI_TZ).isoformat(timespec="milliseconds"),
                        "timeout_seconds": round(request_timeout, 3),
                    }
                    diagnostics["requests"].append(record)
                    if retry_feedback is not None:
                        record["retry_feedback"] = retry_feedback
                    batch_summary["attempt_count"] = batch_attempt
                    request_started = time.monotonic()
                    try:
                        payload = _isolated_review_request(
                            lambda: request_batch(pending, request_timeout, model, retry_feedback), request_timeout,
                            execution_diagnostics=record.setdefault("execution", {}),
                        )
                    except Exception as exc:  # noqa: BLE001 - bounded and classified.
                        last_error = exc
                        record["elapsed_seconds"] = round(time.monotonic() - request_started, 3)
                        record.update(status="failed", **_review_error_record(exc))
                        batch_summary.setdefault("failure_codes", []).append(
                            record["error_code"]
                        )
                        batch_summary.update(
                            status="retrying", error_code=record["error_code"]
                        )
                        retryable = bool(getattr(exc, "retryable", False))
                        if isinstance(exc, ReviewResponseError) and exc.accepted_reviews:
                            accepted.update((str(item["code"]), item) for item in exc.accepted_reviews)
                            pending = [item for item in pending if str(item["code"]) not in accepted]
                            record["accepted_candidate_count"] = len(exc.accepted_reviews)
                            batch_summary["fallback_used"] |= model_index > 0
                        feedback = _review_retry_feedback(exc, pending)
                        if feedback is not None:
                            retry_feedback = feedback
                        if can_switch and model_index == 0 and record["error_code"] == "provider_timeout":
                            primary_timed_out = True
                            attempt_plan.sort(key=lambda entry: entry[1] == 0)
                        if not attempt_plan and isinstance(exc, ReviewResponseError) and (
                            exc.reason_code in {"response_numeric_fact_mismatch", "response_verdict_invalid",
                                                "response_review_fields_invalid"}
                            and len(pending) == 1 and len(accepted) + 1 == len(batch)
                            and len(candidates) > 1 and time.monotonic() < deadline
                        ):
                            # Only a uniquely attributed failure can leave the
                            # candidate pool. Never fabricate a replacement vote.
                            code = str(pending[0]["code"])
                            isolated.append(code)
                            merged.extend(accepted[str(row["code"])] for row in batch if str(row["code"]) in accepted)
                            diagnostics["completed_candidate_count"] = len(merged)
                            batch_summary.update(status="partial", isolated_codes=[code])
                            completed = True
                            break
                        if not retryable or not attempt_plan:
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= REVIEW_RETRY_BACKOFF_SECONDS:
                            raise ReviewProviderError(
                                "total_budget_exhausted", retryable=False,
                                provider_error_type="TimeoutError",
                            ) from exc
                        time.sleep(REVIEW_RETRY_BACKOFF_SECONDS)
                        continue
                    finally:
                        record.setdefault("elapsed_seconds", round(time.monotonic() - request_started, 3))
                    # A late response never becomes a usable review, even if the
                    # SDK exceeded its request timeout before returning.
                    if time.monotonic() >= deadline:
                        record.update(
                            status="failed", error="ReviewProviderError",
                            error_code="total_budget_exhausted", retryable=False,
                            provider_error_type="TimeoutError",
                        )
                        raise ReviewProviderError(
                            "total_budget_exhausted", retryable=False,
                            provider_error_type="TimeoutError",
                        )
                    if can_switch and (primary_timed_out or timeout_fallback is not None):
                        timeout_fallback = model if model_index > 0 else None
                    record["status"] = "completed"
                    accepted.update((str(item["code"]), item) for item in payload["reviews"])
                    merged.extend(accepted[str(item["code"])] for item in batch)
                    diagnostics["completed_candidate_count"] = len(merged)
                    batch_summary.pop("error_code", None)
                    batch_summary.update(
                        status="completed", model=model,
                        fallback_used=batch_summary["fallback_used"] or model_index > 0,
                    )
                    completed = True
                    break
                if not completed:
                    if last_error is not None:
                        raise last_error
                    raise RuntimeError(f"{label} reviewer batch did not complete")
            if isolated:
                diagnostics.update(status="partial", isolated_codes=isolated)
                return {"reviews": merged, "isolated_codes": isolated}
            diagnostics["status"] = "completed"
            return {"reviews": merged}
        except Exception as exc:
            if diagnostics["batches"]:
                last_batch = diagnostics["batches"][-1]
                if last_batch.get("status") != "completed":
                    last_batch.update(
                        status="failed",
                        error_code=str(
                            getattr(exc, "reason_code", "review_failed")
                        ),
                    )
            diagnostics.update(
                status="failed", error=type(exc).__name__,
                error_code=str(getattr(exc, "reason_code", "review_failed")),
            )
            # Never return a partial successful batch as a complete model vote.
            raise
        finally:
            diagnostics["request_count"] = len(diagnostics["requests"])
            diagnostics["elapsed_seconds"] = round(time.monotonic() - started, 3)

    review.diagnostics = diagnostics
    review.accepts_timeout_seconds = True

    return review


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    try:
        with os.fdopen(file_descriptor, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
    finally:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass


def _read_previous(path: Path) -> Optional[Mapping[str, Any]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, Mapping) else None


def _relative_change(previous: Any, current: Any) -> float:
    try:
        old = float(previous)
        new = float(current)
    except (TypeError, ValueError):
        return float("inf") if previous != current else 0.0
    if old == 0:
        return float("inf") if new != 0 else 0.0
    return abs(new - old) / abs(old)


def has_obvious_change(
    previous: Optional[Mapping[str, Any]],
    current: Mapping[str, Any],
    *,
    level_change_threshold: float = 0.02,
) -> bool:
    """Return whether a safe report contains a material actionable change."""

    if not current.get("safe_to_push"):
        return False
    old_candidates = {
        str(item.get("code")): item
        for item in ((previous or {}).get("candidates") or [])
        if isinstance(item, Mapping)
    }
    new_candidates = {
        str(item.get("code")): item
        for item in (current.get("candidates") or [])
        if isinstance(item, Mapping)
    }
    old_actionable = {
        code for code, item in old_candidates.items() if item.get("action") == "conditional_buy"
    }
    new_actionable = {
        code for code, item in new_candidates.items() if item.get("action") == "conditional_buy"
    }
    if old_actionable != new_actionable:
        return True
    if not new_actionable:
        return False

    for code in old_actionable & new_actionable:
        old = old_candidates[code]
        new = new_candidates[code]
        if bool(old.get("hard_risk_veto")) != bool(new.get("hard_risk_veto")):
            return True
        old_plan = old.get("plan") or {}
        new_plan = new.get("plan") or {}
        for field in ("entry_low", "entry_high", "stop_loss", "take_profit_1", "take_profit_2"):
            if _relative_change(old_plan.get(field), new_plan.get(field)) >= level_change_threshold:
                return True
    return False


def _notification_succeeded(value: Any) -> bool:
    if value is True:
        return True
    if value is False or value is None:
        return False
    if isinstance(value, Mapping):
        return value.get("code") in (0, 200)
    return False


def _failure_fingerprint(result: Mapping[str, Any]) -> str:
    material = {
        "status": result.get("operational_status"),
        "failures": sorted(str(item) for item in (result.get("operational_failures") or [])),
    }
    return hashlib.sha256(
        json.dumps(material, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:20]


def _warning_fingerprint(result: Mapping[str, Any]) -> str:
    warnings = sorted(str(item) for item in (result.get("operational_warnings") or []))
    return hashlib.sha256(
        json.dumps(warnings, ensure_ascii=False).encode("utf-8")
    ).hexdigest()[:20]


def _failure_markets(result: Mapping[str, Any]) -> set[str]:
    statuses = result.get("market_operational_status") or {}
    markets = {
        str(market)
        for market, status in statuses.items()
        if str(status) == "blocked"
    }
    for failure in result.get("operational_failures") or []:
        normalized = str(failure)
        if normalized.startswith("a_share_"):
            markets.add(MARKET_A)
        elif normalized.startswith("hk_connect_"):
            markets.add(MARKET_HK)
        else:
            markets.add("GLOBAL")
    return markets


def _recovery_confirmed(
    previous_health: Mapping[str, Any], result: Mapping[str, Any]
) -> bool:
    previous_markets = {
        str(item) for item in (previous_health.get("active_failure_markets") or [])
    }
    if not previous_markets:
        previous_markets = _failure_markets(
            {
                "operational_failures": previous_health.get("current_failures") or [],
                "market_operational_status": previous_health.get(
                    "market_operational_status"
                )
                or {},
            }
        )
    if "GLOBAL" in previous_markets:
        return result.get("operational_status") == "healthy"
    statuses = result.get("market_operational_status") or {}
    if not statuses:
        return result.get("operational_status") == "healthy"
    return bool(previous_markets) and all(
        str(statuses.get(market) or "") == "healthy"
        for market in previous_markets
    )


def _health_notification_content(
    result: Mapping[str, Any], report: str, *, recovered: bool
) -> str:
    if recovered:
        heading = "# 全市场买入链路已恢复"
        summary = (
            "此前故障市场的研究快照与双模型复核链路已重新验证为健康，可继续按模拟规则筛选；"
            "这不代表本轮已经产生可执行建仓候选。"
        )
    else:
        degraded = result.get("operational_status") == "degraded"
        heading = (
            "# 全市场买入链路部分降级"
            if degraded
            else "# 全市场买入链路故障"
        )
        failures = "、".join(
            str(item) for item in (result.get("operational_failures") or [])
        ) or "unknown"
        summary = (
            f"故障项：{failures}。故障市场停止启用新候选；"
            "快照完整的另一市场仍可按原安全门继续筛选。"
            if degraded
            else f"故障项：{failures}。本轮不会向盘中链路启用新的建仓候选。"
        )
    return "\n".join(
        [
            heading,
            "",
            summary,
            "",
            "> 硬止损风险提醒继续有效；买入链路恢复前，常规止盈减仓不能被视为完整的组合再平衡。",
            "",
            report,
        ]
    )


def _warning_notification_content(result: Mapping[str, Any], report: str) -> str:
    warnings = "、".join(
        str(item) for item in (result.get("operational_warnings") or [])
    ) or "unknown"
    return "\n".join(
        [
            "# 全市场买入链路维护预警",
            "",
            f"预警项：{warnings}。当前安全门仍有效、工作流不因此判为故障；"
            "研究来源故障会保留数据缺口，后续扫描继续尝试；成员缓存若硬到期则阻断对应市场。",
            "",
            report,
        ]
    )


def persist_result_and_notify(
    result: Mapping[str, Any],
    *,
    report_path: Path,
    result_path: Path,
    state_dir: Path,
    notify: bool,
    notifier: Optional[Notifier] = None,
    title: str = "A股+港股通全市场候选变化",
) -> Dict[str, Any]:
    """Persist report/history first, then attempt a non-blocking notification."""

    state_dir.mkdir(parents=True, exist_ok=True)
    latest_path = state_dir / "latest.json"
    last_notified_path = state_dir / "last_notified.json"
    health_path = state_dir / "operational_health.json"
    outbox_path = state_dir / "notification_outbox.json"
    history_path = state_dir / "history.jsonl"
    previous_notified = _read_previous(last_notified_path)
    previous_health = _read_previous(health_path) or {}
    report = render_market_scan_markdown(result)
    serialised = json.dumps(result, ensure_ascii=False, indent=2)

    _atomic_write_text(report_path, report)
    _atomic_write_text(result_path, serialised + "\n")
    _atomic_write_text(latest_path, serialised + "\n")
    with history_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(result, ensure_ascii=False, separators=(",", ":")) + "\n")
        handle.flush()
        os.fsync(handle.fileno())

    candidate_change = has_obvious_change(previous_notified, result)
    operational_failed = bool(
        result.get("operational_status") in {"degraded", "failed"}
        or result.get("operational_failures")
    )
    failure_fingerprint = _failure_fingerprint(result) if operational_failed else ""
    operational_warnings = list(result.get("operational_warnings") or [])
    warning_fingerprint = (
        _warning_fingerprint(result) if operational_warnings else ""
    )
    previous_alert_active = bool(previous_health.get("failure_alert_active"))
    current_failure_markets = _failure_markets(result)
    health_kind = ""
    if operational_failed and (
        not previous_alert_active
        or previous_health.get("last_alerted_fingerprint") != failure_fingerprint
    ):
        health_kind = "failure"
    elif (
        not operational_failed
        and previous_alert_active
        and _recovery_confirmed(previous_health, result)
    ):
        health_kind = "recovery"
    recovery_pending = bool(
        previous_alert_active and not operational_failed and health_kind != "recovery"
    )
    warning_changed = bool(
        not operational_failed
        and not health_kind
        and operational_warnings
        and previous_health.get("last_alerted_warning_fingerprint")
        != warning_fingerprint
    )
    research_warning = "research_evidence_provider_degraded" in operational_warnings
    research_observed = bool((result.get("diagnostics") or {}).get("buy_funnel", {}).get("research_attempted_count"))
    research_recovered = bool(
        previous_health.get("research_warning_active")
        and research_observed and not research_warning and not operational_failed
    )
    hard_failure = result.get("operational_status") == "failed"
    notification_kind = health_kind or (
        "candidate_change"
        if candidate_change and not hard_failure
        else "warning"
        if warning_changed
        else "research_recovery"
        if research_recovered
        else ""
    )
    obvious_change = bool(notification_kind)
    health_state = {
        **dict(previous_health),
        "schema_version": 1,
        "updated_at": result.get("generated_at"),
        "current_status": (
            str(result.get("operational_status") or "failed")
            if operational_failed
            else "pending_recovery"
            if recovery_pending
            else "healthy"
        ),
        "current_failure_fingerprint": failure_fingerprint,
        "current_failures": (
            list(result.get("operational_failures") or [])
            if operational_failed
            else list(previous_health.get("current_failures") or [])
            if recovery_pending
            else []
        ),
        "active_failure_markets": (
            sorted(current_failure_markets)
            if operational_failed
            else list(previous_health.get("active_failure_markets") or [])
            if recovery_pending
            else []
        ),
        "market_operational_status": dict(
            result.get("market_operational_status") or {}
        ),
        "failure_alert_active": previous_alert_active,
        "current_warnings": operational_warnings,
        "current_warning_fingerprint": warning_fingerprint,
        "last_alerted_warning_fingerprint": (
            previous_health.get("last_alerted_warning_fingerprint", "")
            if operational_warnings
            else ""
        ),
    }
    _atomic_write_text(
        health_path,
        json.dumps(health_state, ensure_ascii=False, indent=2) + "\n",
    )
    outcome = {
        "persisted": True,
        "obvious_change": obvious_change,
        "notification_attempted": False,
        "notification_sent": False,
        "notification_error": "",
        "outbox_pending": False,
        "notification_kind": notification_kind,
    }
    if not notify or not obvious_change:
        return outcome

    selected_title = title
    selected_content = report
    if health_kind == "failure":
        selected_title = (
            "全市场买入链路部分降级"
            if result.get("operational_status") == "degraded"
            else "全市场买入链路故障"
        )
        selected_content = _health_notification_content(result, report, recovered=False)
    elif health_kind == "recovery":
        selected_title = "全市场买入链路已恢复"
        selected_content = _health_notification_content(result, report, recovered=True)
    elif notification_kind == "warning":
        selected_title = "全市场买入链路维护预警"
        selected_content = _warning_notification_content(result, report)
    elif notification_kind == "research_recovery":
        selected_title = "全市场研究取数来源已恢复"
        selected_content = (
            "# 研究取数来源已恢复\n\n本轮研究来源不再报告取数故障；"
            "这不代表所有证据完整或已有可买候选，仍以报告覆盖与全部安全门为准。\n\n" + report
        )

    def save_outbox(error: str) -> None:
        payload = {
            "schema_version": 1,
            "created_at": result.get("generated_at"),
            "title": selected_title,
            "error": error,
            "result": result,
        }
        _atomic_write_text(
            outbox_path,
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        )
        outcome["notification_error"] = error
        outcome["outbox_pending"] = True

    send = notifier
    if send is None:
        token = str(os.getenv("PUSHPLUS_TOKEN") or "").strip()
        topic = str(os.getenv("PUSHPLUS_TOPIC") or "").strip()
        if not token:
            save_outbox("PUSHPLUS_TOKEN is not configured")
            return outcome

        def send(default_title: str, content: str) -> Any:
            return send_markdown(
                token=token,
                title=default_title,
                content=content,
                topic=topic,
            )

    outcome["notification_attempted"] = True
    try:
        notification_result = send(selected_title, selected_content)
    except Exception as exc:  # noqa: BLE001 - state and report are already durable.
        save_outbox(f"{type(exc).__name__}: {exc}")
        return outcome
    if not _notification_succeeded(notification_result):
        save_outbox("notification provider did not return explicit success")
        return outcome
    outcome["notification_sent"] = True
    if research_warning:
        health_state["research_warning_active"] = True
    elif research_observed and not operational_failed:
        health_state["research_warning_active"] = False
    if health_kind == "failure":
        health_state.update(
            {
                "failure_alert_active": True,
                "active_failure_markets": sorted(current_failure_markets),
                "last_alerted_fingerprint": failure_fingerprint,
                "last_alerted_at": result.get("generated_at"),
            }
        )
    elif health_kind == "recovery":
        health_state.update(
            {
                "failure_alert_active": False,
                "active_failure_markets": [],
                "current_failures": [],
                "last_recovered_at": result.get("generated_at"),
            }
        )
        _atomic_write_text(last_notified_path, serialised + "\n")
    elif notification_kind == "warning":
        health_state.update(
            {
                "last_alerted_warning_fingerprint": warning_fingerprint,
                "last_warning_alerted_at": result.get("generated_at"),
            }
        )
        _atomic_write_text(last_notified_path, serialised + "\n")
    else:
        _atomic_write_text(last_notified_path, serialised + "\n")
        if warning_changed:
            # Candidate notifications contain the complete report, including
            # maintenance warnings.  Mark both as delivered so an unchanged
            # warning does not produce a second push on the next scan.
            health_state.update(
                {
                    "last_alerted_warning_fingerprint": warning_fingerprint,
                    "last_warning_alerted_at": result.get("generated_at"),
                }
            )
    _atomic_write_text(
        health_path,
        json.dumps(health_state, ensure_ascii=False, indent=2) + "\n",
    )
    try:
        outbox_path.unlink()
    except FileNotFoundError:
        pass
    return outcome


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT_PATH)
    parser.add_argument("--result-json", type=Path, default=DEFAULT_RESULT_PATH)
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--notify", action="store_true")
    parser.add_argument("--top-a-history", type=int, default=40)
    parser.add_argument("--top-hk-history", type=int, default=20)
    parser.add_argument("--final-top-n", type=int, default=12)
    parser.add_argument("--min-net-rr", type=float, default=1.8)
    parser.add_argument("--a-cache-max-age-hours", type=float, default=6.0)
    parser.add_argument("--hk-cache-max-age-hours", type=float, default=6.0)
    parser.add_argument("--hk-membership-cache-max-age-hours", type=float, default=840.0)
    parser.add_argument("--snapshot-retry-backoff-seconds", type=float, default=1.0)
    parser.add_argument("--min-actionable-data-quality", type=float, default=0.70)
    parser.add_argument("--snapshot-provider-timeout-seconds", type=float, default=150.0)
    parser.add_argument("--snapshot-stage-timeout-seconds", type=float, default=480.0)
    parser.add_argument("--history-symbol-timeout-seconds", type=float, default=45.0)
    parser.add_argument("--history-stage-timeout-seconds", type=float, default=900.0)
    parser.add_argument("--research-symbol-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--research-stage-timeout-seconds", type=float, default=300.0)
    parser.add_argument("--total-timeout-seconds", type=float, default=1800.0)
    parser.add_argument("--markets", default="cn,hk")
    parser.add_argument("--calendar-status", default="manual")
    parser.add_argument("--slot", default="manual")
    parser.add_argument("--trigger-source", default="manual")
    return parser


def build_hk_independent_gap_loader() -> Optional[ScanLongbridgeQuotes]:
    """Use the scanner's separately authorized, non-interactive quote context."""
    client_id = os.getenv("MARKET_SCAN_LONGBRIDGE_OAUTH_CLIENT_ID", "").strip()
    if not client_id:
        return None

    from scripts.intraday_session import LongbridgeBatchQuoteFetcher
    from scripts.longbridge_oauth_state import oauth_cache_path

    def context():
        from longbridge.openapi import Config, OAuthBuilder, QuoteContext

        if not oauth_cache_path(client_id).is_file():
            raise RuntimeError("扫描专用长桥 OAuth 缓存缺失")

        def require_reauthorization(_url: str) -> None:
            raise RuntimeError("扫描专用长桥 OAuth 需要重新授权")

        oauth = OAuthBuilder(client_id).build(require_reauthorization)
        config = Config.from_oauth(oauth, enable_print_quote_packages=False)
        return QuoteContext(config)

    fetcher = LongbridgeBatchQuoteFetcher(
        configured=True, context_factory=context,
        freshness_seconds=HK_QUOTE_FRESHNESS_SECONDS, recovery_attempts=0,
    )

    return ScanLongbridgeQuotes(fetcher)


class ScanLongbridgeQuotes:
    def __init__(self, fetcher):
        self.fetcher = fetcher

    def __call__(self, symbols: Sequence[str]) -> Mapping[str, Any]:
        quotes = self.fetcher.fetch(symbols)
        records = []
        errors = []
        stale = {}
        live_received_at = {}
        future_count = 0
        if not self.fetcher.realtime_entitled:
            errors.append(self.fetcher.last_error.get("error_type") or "realtime_entitlement_missing")
        else:
            for code, quote in quotes.items():
                if quote.source != "longbridge_batch" or not quote.provider_timestamp or not quote.fetched_at:
                    continue
                price_at = datetime.fromisoformat(quote.provider_timestamp)
                received_at = datetime.fromisoformat(quote.fetched_at)
                if price_at > received_at:
                    future_count += 1
                    continue
                if not quote.provider_snapshot_fresh or price_at.date() != received_at.date():
                    continue
                live_received_at[code] = quote.fetched_at
                if (received_at - price_at).total_seconds() > HK_QUOTE_FRESHNESS_SECONDS:
                    stale[code] = {"price_at": quote.provider_timestamp, "received_at": quote.fetched_at}
                records.append({
                    "code": code, "name": quote.name or code,
                    "price": quote.price, "change_pct": quote.change_pct,
                    "volume": quote.volume, "amount": quote.amount,
                    "provider_timestamp": quote.provider_timestamp,
                })
        return {
            "is_connect_universe": True, "source": "longbridge.hk_membership_batch",
            "records": records, "provider_errors": errors,
            "live_snapshot_count": len(live_received_at), "live_received_at": live_received_at,
            "future_at_receipt_count": future_count,
            "stale_price_at_receipt_count": len(stale), "stale_at_receipt": stale,
        }

    def audit_stale_trades(self, diagnostics: Mapping[str, Any]) -> bool:
        """Return whether any sampled stale price conflicts with a reported trade."""
        gap = diagnostics.get("hk_quote_gap_recovery") or {}
        independent = gap.get("independent") or {}
        stale = independent.get("stale_at_receipt") or {}
        missing = (diagnostics.get("hk_snapshot_coverage") or {}).get("missing_codes") or []
        validated = set(independent.get("validated_stale_codes", stale))
        validated.update(independent.get("corroborated_stale", {}))
        eligible = stale.keys() & set(missing) & validated
        codes = sorted(eligible, key=lambda code: (
            datetime.fromisoformat(stale[code]["received_at"]) - datetime.fromisoformat(stale[code]["price_at"]), code,
        ))
        if not codes:
            return False
        # Sample the shortest, median and longest stale ages. Never feed tape evidence back into L1.
        sample = list(dict.fromkeys((codes[0], codes[len(codes) // 2], codes[-1])))
        audit = gap["trade_audit"] = {"eligible_count": len(codes), "sample_codes": sample, "observations": {}}
        for code in sample:
            try:
                trades = _call_with_hard_timeout(
                    lambda symbol=code: self.fetcher.recent_trades(symbol, 100),
                    timeout_seconds=2, stage_name="hk_trade_audit", item_or_symbol=code, provider="longbridge.trades",
                )
                observation = _trade_window_observation(trades, datetime.fromisoformat(stale[code]["received_at"]))
            except Exception as exc:
                # A denied, throttled or hung read must not hold up the remaining scan.
                audit["observations"][code] = {"status": "unavailable", "error_type": type(exc).__name__}
                break
            audit["observations"][code] = observation
        return any(item["status"] == "trade_in_window" for item in audit["observations"].values())


def _trade_window_observation(trades: Sequence[Any], received_at: datetime) -> Dict[str, Any]:
    from scripts.intraday_session import parse_longbridge_timestamp

    stamps = []
    for trade in trades:
        stamp = parse_longbridge_timestamp(trade.timestamp)
        if stamp is None or not (trade.volume > 0 and trade.price > 0):
            return {"status": "insufficient_history"}
        stamps.append(stamp)
    start = received_at - timedelta(seconds=HK_QUOTE_FRESHNESS_SECONDS)
    in_window = [stamp for stamp in stamps if start <= stamp <= received_at]
    if in_window:
        return {"status": "trade_in_window", "latest_in_window": max(in_window).isoformat()}
    if not stamps:
        return {"status": "insufficient_history"}
    oldest, newest = min(stamps), max(stamps)
    if oldest < start and newest > received_at:
        status = "no_trade_reported_in_window"
    elif newest < start:
        status = "latest_print_predates_window"
    else:
        status = "insufficient_history"
    return {"status": status, "oldest_returned": oldest.isoformat(), "newest_returned": newest.isoformat()}


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    config = MarketScanConfig(
        top_a_history=args.top_a_history,
        top_hk_history=args.top_hk_history,
        final_top_n=args.final_top_n,
        min_net_rr=args.min_net_rr,
        a_cache_max_age_hours=args.a_cache_max_age_hours,
        hk_cache_max_age_hours=args.hk_cache_max_age_hours,
        hk_membership_cache_max_age_hours=args.hk_membership_cache_max_age_hours,
        snapshot_retry_backoff_seconds=args.snapshot_retry_backoff_seconds,
        min_actionable_data_quality=args.min_actionable_data_quality,
        snapshot_provider_timeout_seconds=args.snapshot_provider_timeout_seconds,
        snapshot_stage_timeout_seconds=args.snapshot_stage_timeout_seconds,
        history_symbol_timeout_seconds=args.history_symbol_timeout_seconds,
        history_stage_timeout_seconds=args.history_stage_timeout_seconds,
        research_symbol_timeout_seconds=args.research_symbol_timeout_seconds,
        research_stage_timeout_seconds=args.research_stage_timeout_seconds,
        total_timeout_seconds=args.total_timeout_seconds,
        enabled_markets=_parse_enabled_markets(args.markets),
        a_cache_path=args.state_dir / "a_share_snapshot.json",
        hk_cache_path=args.state_dir / "hk_connect_snapshot.json",
        hk_membership_cache_path=args.state_dir / "hk_connect_membership.json",
        runtime_state_path=args.state_dir / "runtime.json",
    )
    from src.services.market_scan_research import ScanResearchCollector
    scan_quotes = build_hk_independent_gap_loader() if args.slot != "close" else None
    service = MarketScanService(
        a_snapshot_loader=default_a_snapshot_loader,
        hk_connect_snapshot_loader=default_hk_connect_snapshot_loader,
        hk_all_snapshot_loader=default_hk_all_snapshot_loader,
        hk_membership_snapshot_loader=default_hk_membership_snapshot_loader,
        hk_close_membership_loader=load_hk_close_membership,
        hk_close_bulk_loader=load_hkex_daily_quotes if args.slot == "close" else None,
        hk_close_confirmation_loader=load_confirmed_hk_closes if args.slot == "close" else None,
        hk_gap_snapshot_loader=load_sina_hk_membership_snapshot,
        hk_independent_gap_loader=scan_quotes,
        hk_close_daily_loader=default_hk_close_daily_loader if args.slot == "close" else None,
        history_loader=default_history_loader,
        qwen_reviewer=build_litellm_reviewer("qwen"),
        deepseek_reviewer=build_litellm_reviewer("deepseek"),
        research_evidence_loader=ScanResearchCollector(
            config.research_symbol_timeout_seconds, previous_scan=_read_previous(args.state_dir / "latest.json"),
        ),
        config=config,
    )

    def record_termination(signum: int, _frame: Any) -> None:
        service.record_termination(f"signal:{signum}")
        raise SystemExit(128 + signum)

    for termination_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(termination_signal, record_termination)

    try:
        result = service.run()
    except Exception as exc:  # noqa: BLE001 - persist fail-closed diagnostic output.
        if isinstance(exc, MarketScanDeadlineExceeded):
            failure_code = (
                f"market_scan_{exc.scope}_timeout:{exc.stage_name}:"
                f"item={exc.item_or_symbol}:provider={exc.provider}"
            )
        else:
            failure_code = "market_scan_unhandled_exception"
            service.record_termination(f"{type(exc).__name__}:{exc}")
        result = {
            "schema_version": 1,
            "generated_at": datetime.now(SHANGHAI_TZ).isoformat(timespec="seconds"),
            "simulation_only": True,
            "auto_order_enabled": False,
            "human_confirmation_required": True,
            "safe_to_push": False,
            "push_block_reasons": [
                "全市场扫描未在应用层预算内完整完成，已停止主动推荐推送"
            ],
            "review_complete": False,
            "operational_status": "failed",
            "operational_failures": [failure_code],
            "operational_warnings": [],
            "market_operational_status": {
                MARKET_A: "blocked",
                MARKET_HK: "blocked",
            },
            "diagnostics": {
                "runtime": service.runtime_diagnostics(),
                "failure": {
                    "code": failure_code,
                    "error_class": type(exc).__name__,
                    "error": str(exc)[:1000],
                },
                "buy_funnel": {},
            },
            "candidates": [],
            "disclaimer": (
                "仅用于模拟研究；本轮扫描不完整，未生成主动建仓候选，"
                "不连接券商且不会自动下单。"
            ),
        }
    result["scheduler"] = {
        "slot": str(args.slot or "manual"),
        "trigger_source": str(args.trigger_source or "manual"),
        "calendar_status": str(args.calendar_status or "unknown"),
        "active_markets": [
            "cn" if market == MARKET_A else "hk"
            for market in config.enabled_markets
        ],
    }
    if scan_quotes is not None:
        try:
            if scan_quotes.audit_stale_trades(result["diagnostics"]):
                result["operational_warnings"].append("hk_stale_price_with_recent_trades")
        except Exception as exc:  # Optional evidence must never prevent archiving the scan.
            result["diagnostics"].setdefault("hk_quote_gap_recovery", {})["trade_audit"] = {
                "status": "unavailable", "error_type": type(exc).__name__,
            }
    outcome = persist_result_and_notify(
        result,
        report_path=args.report,
        result_path=args.result_json,
        state_dir=args.state_dir,
        notify=args.notify,
    )
    print(
        json.dumps(
            {
                "candidate_count": len(result.get("candidates") or []),
                "safe_to_push": result.get("safe_to_push"),
                **outcome,
            },
            ensure_ascii=False,
        )
    )
    return 2 if result.get("operational_status") != "healthy" else 0


if __name__ == "__main__":
    raise SystemExit(main())
