"""Deterministic numeric facts and fail-closed review consistency checks.

Percent fields are percentage points (0.27972 means 0.27972%, not 27.972%).
This checks structured assertions and directly labelled snapshot claims; it
does not claim to verify arbitrary prose or invent missing source facts.
"""
from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping

from src.services.market_scan_research import has_announcement_excerpt
from src.services.review_buyback_prices import buyback_price_errors, buyback_price_evidence


def numeric_facts(candidate: Mapping[str, Any]) -> dict:
    result = {}
    for field in ("price", "change_pct", "amount", "pe", "pb"):
        raw = candidate.get(field)
        if field in {"pe", "pb"} and not (isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw)):
            def mapping(value):
                return value if isinstance(value, Mapping) else {}
            research = mapping(candidate.get("research_evidence"))
            data = mapping(mapping(research.get("fundamentals")).get("data"))
            valuation = mapping(mapping(data.get("valuation")).get("data"))
            raw = valuation.get("pe_ratio" if field == "pe" else "pb_ratio")
        if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw):
            result[field] = raw
    if result:
        result["currency"] = "HKD" if str(candidate.get("code", "")).startswith("HK") else "CNY"
    return result


def fact_contract(candidate: Mapping[str, Any]) -> dict:
    values = numeric_facts(candidate)
    currency = values.get("currency", "")
    labels = {"price": "快照价", "change_pct": "日涨跌幅", "amount": "成交额", "pe": "PE", "pb": "PB"}
    rendered = []
    for field, value in values.items():
        if field == "currency":
            continue
        unit = "%" if field == "change_pct" else currency if field in {"price", "amount"} else "倍"
        rendered.append(f"{labels[field]} {value:g}{unit}")
    contract = {
        "values": values,
        "nullable_missing_fields": [field for field in ("pe", "pb") if field not in values],
        "units": {"price": currency, "amount": currency, "change_pct": "percentage_points", "pe": "multiple", "pb": "multiple"},
        "rendered": "；".join(rendered),
    }
    prices = buyback_price_evidence(candidate)
    if prices:
        contract["buyback_prices"] = prices
    facts = candidate.get("facts")
    if isinstance(facts, Mapping):
        cutoff = str(facts.get("snapshot_fetched_at") or facts.get("as_of") or "")[:10]
        disclosures = [{"date": day.isoformat(), "subject": key.removesuffix("_pb"), "pb": next(iter(values))}
                       for (key, day), values in _dated_evidence(candidate, cutoff).items()
                       if key in {"issuer_pb", "industry_pb"} and len(values) == 1]
        if disclosures:
            contract["announcement_pb"] = disclosures
    return contract


def _matches(field: str, expected: Any, observed: Any) -> bool:
    if isinstance(expected, str):
        return observed == expected
    if not isinstance(observed, (int, float)) or isinstance(observed, bool) or not math.isfinite(observed):
        return False
    # Structured echoes retain the existing tolerance; prose display precision
    # is handled separately and never substitutes for these source values.
    return math.isclose(expected, observed, rel_tol=1e-6, abs_tol=0.0051 if field != "amount" else 0.51)


# Consume the entire grouped token before validating its grouping. Otherwise
# "1,199,779,572" is silently read as 1, and malformed groups can match a prefix.
_NUMBER = r"[+-]?\d+(?:,\d+)*(?:\.\d+)?(?:[eE][+-]?\d+)?"
_VALID_NUMBER = re.compile(r"[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?(?:[eE][+-]?\d+)?")
_MULTIDAY_RETURN_PREFIX = re.compile(
    r"(?:连续|最近|近|过去)\s*(?:[2-9]|[1-9][0-9]+|[二三四五六七八九两]|"
    r"[一二三四五六七八九]?十[一二三四五六七八九]?)\s*(?:个?\s*交易)?\s*$"
)
# A bare "20日" can also be a calendar day. Only interpret scanner
# horizons as returns, never a suffix of a date, identifier or other number.
_MOMENTUM_WINDOW = re.compile(r"(?<![\dA-Za-z])(?P<days>20|60)\s*(?:个?\s*交易)?\s*$")
_CLAIMS = {
    "change_pct": rf"(?P<label>日(?:内)?(?:涨跌幅|涨幅|跌幅|涨跌)|日涨|日跌|当日涨跌幅|当日涨幅?|当日跌幅?|(?P<reported>涨跌幅|涨幅?|跌幅?))\s*(?:约|为|达|达到|了|：|:|=)?\s*(?P<number>{_NUMBER})\s*[%％]",
    "price": rf"(?:快照价|最新价|现价|当前股?价|收盘价?|收报|收)\s*(?:约|为|：|:|=)?\s*({_NUMBER})\s*(港元|港币|人民币|元|HKD|CNY)?",
    "turnover_rate": rf"换手率?\s*(?:为|约|达到?|：|:|=)?\s*({_NUMBER})\s*[%％]",
    "amount": rf"成交额\s*(?:约|为|：|:|=)?\s*({_NUMBER})\s*(亿|万)?\s*(港元|港币|人民币|元|HKD|CNY)?",
    "pe": rf"(?:(?<![A-Za-z])PE(?![A-Za-z])(?:\(TTM\))?|市盈率(?:\(TTM\))?)\s*(?:约|为|：|:|=)?\s*({_NUMBER})",
    "pb": rf"(?:(?<![A-Za-z])PB(?![A-Za-z])|市净率)\s*(?:约|为|：|:|=)?\s*({_NUMBER})",
}


def _stop_distance_context(prefix: str, candidate: Mapping[str, Any], currency: str) -> bool:
    """Recognize a distance label, checking any explicit stop against the plan."""
    context = re.search(
        rf"止损(?:价|位)?\s*(?:(?:约|为|：|:|=)?\s*(?P<stop>{_NUMBER})\s*"
        r"(?P<currency>港元|港币|人民币|元|HKD|CNY)?\s*)?距(?:离)?\s*$",
        prefix, flags=re.IGNORECASE,
    )
    if not context:
        return False
    literal = context.group("stop")
    if literal is None:
        return True
    plan = candidate.get("plan")
    stop = plan.get("stop_loss") if isinstance(plan, Mapping) else None
    if (not _VALID_NUMBER.fullmatch(literal)
            or not isinstance(stop, (int, float)) or isinstance(stop, bool)
            or not math.isfinite(stop) or stop <= 0
            or not _matches("price", stop, float(literal.replace(",", "")))):
        return False
    unit = context.group("currency")
    return not unit or ("HKD" if unit.lower() in {"港元", "港币", "hkd"} else "CNY") == currency


def _prose_matches(field: str, expected: float, observed: float, literal: str,
                   multiplier: float = 1) -> bool:
    """Compare a labelled claim at its printed precision, after unit conversion.

    Structured echoes still use _matches. A rounded sentence is not a new
    source value, and cannot replace the original input used by trading gates.
    """
    if not math.isfinite(observed):
        return False
    # A coarse zero (e.g. 0e308) must not erase a nonzero source value.
    # Retain the original small rounding allowance for literal zero.
    if observed == 0:
        return _matches(field, expected, observed)
    parts = literal.replace(",", "").lower().split("e")
    decimals = len(parts[0].split(".")[1]) if "." in parts[0] else 0
    try:
        exponent = int(parts[1]) if len(parts) == 2 else 0
    except ValueError:
        return False
    if not -308 <= exponent <= 308:
        return False
    rounding = 0.5 * (10.0 ** (exponent - decimals)) * multiplier
    if not math.isfinite(rounding):
        return False
    if expected * observed < 0:
        return False
    base = 0.51 if field == "amount" else 0.0051
    return math.isclose(expected, observed, rel_tol=1e-6,
                        abs_tol=max(base, rounding) + 1e-12)


def _relative_range(match: re.Match, prefix: str, suffix: str) -> bool:
    """A distance range with a final percent sign is not an absolute quote."""
    if not re.search(r"距(?:离)?\s*$", prefix) or not match[0].startswith(("现价", "当前价", "当前股价", "最新价")):
        return False
    if re.search(r"止损[^，。；;\n]{0,36}$", prefix):
        return False  # Never bypass an explicit stop's plan and currency checks.
    bounds = re.match(r"\s*[%％]?\s*[-~～至到–—]\s*(\d+(?:\.\d+)?)\s*[%％](?!\s*(?:元|港币|港元|人民币|HKD|CNY))",
                      suffix, re.I)
    return bool(bounds and re.fullmatch(r"\d+(?:\.\d+)?", match[1])
                and 0 <= float(match[1]) <= float(bounds[1]) <= 100)


_WIRE_QUOTE = (
    r"((?:盘中|早盘|午后)[涨跌](?:超)?\d+(?:\.\d+)?[%％][，,]\s*截至发稿[，,]?\s*"
    r"[涨跌]\d+(?:\.\d+)?[%％][，,]?\s*报\d+(?:\.\d+)?港元)[，,]\s*"
)


def _wire_quote_key(quote: str) -> str:
    return re.sub(r"[，,\s]", "", quote).replace("％", "%")


def _wire_turnover(item: Mapping, code: str, name: str, snapshot: str, records: dict) -> None:
    """Use only a dated, single-issuer HK dispatch, never the crawl timestamp."""
    if item.get("headline_only") or not item.get("source"):
        return
    try:
        published = datetime.fromisoformat(str(item.get("published_at") or ""))
        fetched = datetime.fromisoformat(snapshot)
    except ValueError:
        return
    if not published.tzinfo or not fetched.tzinfo or published > fetched:
        return
    if (published.utcoffset() != timedelta(hours=8)
            or not re.match(rf"^{re.escape(name)}[（(]{code[2:]}(?:\.HK)?[)）](?:盘中|早盘|午后)", str(item.get("title") or ""))):
        return
    lead = re.split(r"[。；;！？\n]", str(item.get("snippet") or ""), maxsplit=1)[0]
    trade = re.fullmatch(
        rf"(\d{{1,2}})月(\d{{1,2}})日[，,]\s*{re.escape(name)}"
        + _WIRE_QUOTE + r"成交额(\d+(?:\.\d+)?)(亿|万)?港元",
        lead.strip(),
    )
    if trade and (int(trade[1]), int(trade[2])) == (published.month, published.day):
        value = float(trade[4]) * {"亿": 1e8, "万": 1e4}.get(trade[5], 1)
        if 0 < value < math.inf:
            stamp = published.isoformat(timespec="minutes")[:16]
            key = ("wire_amount", (str(item["source"]), stamp))
            quote = _wire_quote_key(trade[3])
            records.setdefault(key, set()).add((quote, value))
            if "截至发稿" in quote:
                summary = quote.split("截至发稿", 1)[1]
                records.setdefault(("wire_summary", (str(item["source"]), published.date().isoformat(),
                                                     quote[:2], summary)), set()).add(value)


# Only admit source-specific figures with an identifiable issuer, date and unit.
# These values never replace numeric_facts in the required snapshot echo.
_ABNORMAL_WINDOW = (
    r"异常期间\s*(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日\s*至\s*"
    r"(?:(\d{4})年)?(?:(\d{1,2})月)?(\d{1,2})日?\s*[，,]?\s*(?:期间)?"
)


def _window_dates(match: re.Match, cutoff: str):
    y1, m1, d1, y2, m2, d2 = match.groups()[:6]
    try:
        current = date.fromisoformat(cutoff)
        end = date(int(y2 or current.year), int(m2 or m1), int(d2))
        if not y2 and end > current:
            end = end.replace(year=end.year - 1)
        start = date(int(y1 or end.year - (int(m1) > end.month)), int(m1), int(d1))
        if start < end <= current:
            return start, end
    except ValueError:
        pass
    return None


def _dated_evidence(candidate: Mapping[str, Any], cutoff: str) -> dict:
    facts = candidate.get("facts") or {}
    research = candidate.get("research_evidence") or {}
    if not isinstance(facts, Mapping) or not isinstance(research, Mapping):
        return {}
    code = str(candidate.get("code") or "")
    name = str(candidate.get("name") or "")
    offshore = bool(re.fullmatch(r"HK\d{5}", code))
    try:
        current = date.fromisoformat(cutoff)
    except ValueError:
        return {}
    if not name or not (offshore or re.fullmatch(r"\d{6}", code)):
        return {}
    records = {}
    for block, field in (("announcements", "pe"), ("announcements_and_news", "amount")):
        section = research.get(block)
        if not isinstance(section, Mapping):
            continue
        for item in section.get("items") or []:
            if not isinstance(item, Mapping):
                continue
            try:
                day = date.fromisoformat(str(item.get("published_date") or "")[:10])
            except ValueError:
                continue
            if (day <= current and offshore and block == "announcements_and_news"
                    and str(item.get("published_at") or "")[:10] == day.isoformat()):
                _wire_turnover(item, code, name, str(facts.get("snapshot_fetched_at") or ""), records)
            if day >= current:
                continue
            if offshore:
                # A multi-stock wire can quote many prices. Only use a named,
                # code-adjacent move in a timestamped intraday bulletin.
                if block != "announcements_and_news" or item.get("headline_only"):
                    continue
                try:
                    published = datetime.fromisoformat(str(item.get("published_at") or ""))
                except ValueError:
                    continue
                if not published.tzinfo or published.date() != day:
                    continue
                for sentence in re.split(r"[。；;！？\n]", str(item.get("snippet") or "")):
                    if not sentence.startswith("截至发稿") or re.search(r"\d+月\d+日|昨日|前日|收盘", sentence):
                        continue
                    for direction, number in re.findall(
                        rf"[，,、]\s*{re.escape(name)}\s*[(（]{code[2:]}\.HK[)）]\s*"
                        r"(涨|跌)(\d+(?:\.\d+)?)\s*[%％]", sentence,
                    ):
                        records.setdefault(("intraday_news", day), set()).add(
                            float(number) * (-1 if direction == "跌" else 1))
                continue
            if field == "pe":
                body = re.sub(r"\s+", "", str(item.get("excerpt") or ""))
                if not (has_announcement_excerpt(item) and re.search(rf"证券代码[:：]{code}(?!\d)", body)
                        and name in body and item.get("source") == "cninfo"):
                    continue
                if (re.findall(r"证券代码[:：](\d{6})", body) == [code]
                        and re.search(rf"证券简称[:：]{re.escape(name)}(?![A-Za-z0-9])", body)):
                    for subject, value in re.findall(
                        r"(?:^|[，,。；;：:])(?:本)?(公司所处行业|公司)(?:最新)?市净率为"
                        r"(\d{1,8}(?:\.\d{1,8})?)倍?(?=$|[，,。；;])", body,
                    ):
                        key = "issuer_pb" if subject == "公司" else "industry_pb"
                        records.setdefault((key, day), set()).add(float(value))
                values = re.findall(r"(?:本公司|公司股票价格)[^。；]{0,48}?[，,]动态市盈率(?:处于|为)"
                                    r"(\d+(?:\.\d+)?)倍", body)
                amounts = [float(v) for v in values]
            else:
                title = str(item.get("title") or "")
                # A dated issuer-led news headline is evidence of the report,
                # distinct from the current exchange snapshot.
                news = re.match(
                    rf"^(?:(\d{{4}})年)?(\d{{1,2}})月(\d{{1,2}})日\s*{re.escape(name)}"
                    r"(涨|跌)(?:幅)?\s*(\d+(?:\.\d+)?)\s*[%％](?=$|[\s，,。；;：:])",
                    title,
                )
                if news and (int(news[1] or day.year), int(news[2]), int(news[3])) == (day.year, day.month, day.day):
                    reported = float(news[5]) * (-1 if news[4] == "跌" else 1)
                    records.setdefault(("change_pct", day), set()).add(reported)
                # Intraday reports must name the issuer at the price and
                # carry the trading date in the text, not just the crawl date.
                snippet = str(item.get("snippet") or "")
                if re.findall(r"(?<!\d)\d{6}(?!\d)", title) == [code]:
                    dates = re.findall(r"(?<!\d)(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日", snippet)
                    if dates and all((int(y or day.year), int(m), int(d)) == (day.year, day.month, day.day)
                                     for y, m, d in dates):
                        for direction, number in re.findall(
                            rf"截至发稿[，,]\s*{re.escape(name)}股价报\d+(?:\.\d+)?元(?:/股)?"
                            r"[，,]\s*日(涨|跌)幅(?:达|为)?(\d+(?:\.\d+)?)\s*[%％]", snippet,
                        ):
                            records.setdefault(("intraday_news", day), set()).add(
                                float(number) * (-1 if direction == "跌" else 1))
                if not title.startswith(f"{name}{code}龙虎榜数据"):
                    continue
                disclosed = re.findall(r"交易所(\d{4})年(\d{1,2})月(\d{1,2})日公布", snippet)
                if (not disclosed or any(tuple(map(int, parts)) != (day.year, day.month, day.day)
                                         for parts in disclosed)):
                    continue
                for reason in re.finditer(
                    rf"{re.escape(name)}因(?:成为)?日(涨|跌)幅达到?(\d+(?:\.\d+)?)%的前\d+只证券上榜", snippet,
                ):
                    records.setdefault(("listing_" + reason[1], day), set()).add(float(reason[2]))
                for reason in re.finditer(
                    rf"{re.escape(name)}因(?:成为)?日换手率达到?(\d+(?:\.\d+)?)%的前\d+只证券上榜", snippet,
                ):
                    records.setdefault(("listing_turnover", day), set()).add(float(reason[1]))
                # Parse the issuer-led closing sentence, never unrelated
                # numbers elsewhere in a multi-issuer story.
                for row in re.finditer(
                    rf"{re.escape(name)}当日收报(?P<price>{_NUMBER})元(?P<tail>[^。；;！？\n]{{0,150}})", snippet,
                ):
                    if not _VALID_NUMBER.fullmatch(row["price"]):
                        continue
                    records.setdefault(("price", day), set()).add(float(row["price"].replace(",", "")))
                    for part in re.split(r"[，、]|,(?!\d)", row["tail"]):
                        metric = re.fullmatch(
                            rf"\s*(涨跌幅|涨幅|跌幅|成交额|换手率)\s*({_NUMBER})([%％]|[亿万]元?)\s*", part,
                        )
                        if not part.strip():
                            continue
                        if not metric:
                            if re.fullmatch(r"\s*偏离值[+-]?[\d.]+[%％]\s*", part):
                                continue
                            break  # Do not follow a change of subject.
                        if not _VALID_NUMBER.fullmatch(metric[2]):
                            break
                        label, literal, unit = metric.groups()
                        value = float(literal.replace(",", ""))
                        if label == "成交额" and unit[0] in "亿万":
                            kind = "amount"
                            value *= 1e8 if unit[0] == "亿" else 1e4
                        elif label != "成交额" and unit in "%％":
                            kind = "turnover_rate" if label == "换手率" else "change_pct"
                            if label == "跌幅":
                                value = -abs(value)
                        else:
                            continue
                        records.setdefault((kind, day), set()).add(value)
                        if kind == "change_pct":
                            records.setdefault(("closing_change", day), set()).add(value)
                    else:
                        # The immediately following period belongs to this issuer
                        # only when the entire closing sentence was recognized.
                        period = re.match(
                            r"。\s*" + _ABNORMAL_WINDOW + r"(涨幅|跌幅|涨跌幅)([+-]?\d+(?:\.\d+)?)%",
                            snippet[row.end():],
                        )
                        interval = _window_dates(period, day.isoformat()) if period else None
                        if interval and interval[1] == day:
                            change = float(period[8])
                            if period[7] == "跌幅":
                                change = -abs(change)
                            if period[7] != "涨幅" or change >= 0:
                                records.setdefault(("period_change", interval), set()).add(change)
                continue
            if amounts:
                records.setdefault((field, day), set()).update(amounts)
    return records


_SESSION_DATE = re.compile(
    r"(?<![\d.\-])(?:(?P<year>\d{4})[-年/])?(?P<month>\d{1,2})[-月/](?P<day>\d{1,2})(?!\d)日?|昨日|昨天"
)
_CURRENT = re.compile(r"今日|今天|当前|最新|快照|本次扫描|实时|现价")
_FOREIGN = re.compile(r"同行|行业|同业|板块|市场整体|另一|其他公司|其他股票|大盘|全市场|次日|翌日")
_REPORT = re.compile(r"新闻|报道|媒体|龙虎榜|东方财富|Choice数据|交易公开信息", re.I)


_LISTING_REASON = re.compile(
    r"(?:因(?:成为)?)?日[涨跌]幅达到?\s*\d+(?:\.\d+)?\s*[%％](?:的前\d+只证券)?(?:登上?|上)(?:龙虎榜|榜)"
)


def _closing_summary_label(field: str, prefix: str, match: re.Match,
                           candidate: Mapping[str, Any], records: dict) -> bool:
    """Short labels (收, 涨, 换手) are meaningful only inside a session summary."""
    if not re.fullmatch(r"\d{6}", str(candidate.get("code") or "")):
        return False
    clause = re.split(r"[。！？；;\n]", prefix)[-1]
    if field not in candidate and not any(k == field for k, _ in records):
        return False
    # A full daily label following an ISO date must behave like 月/日.
    # Keep ambiguous single characters (收、涨、跌) scoped to news.
    if (field == "price" and match[0].startswith(("收盘价", "收报", "收盘"))
            or field == "change_pct" and match["reported"] in {"涨跌幅", "涨幅", "跌幅"}):
        if re.search(r"(?:前一|上一|上个|前|昨|上周|上月|去年|目标|预计|预测)$", clause):
            return False
        if (_SESSION_DATE.search(clause) or _CURRENT.search(clause) or not clause.strip()
                or re.search(r"(?:当日|当天|该股|本股)$", clause)):
            return True
    if not _SESSION_DATE.search(clause) or not _REPORT.search(clause):
        return False
    if field == "price" and (not match[2] or prefix.endswith(("营", "回", "净"))):
        return False
    if field == "turnover_rate" and clause.endswith("后"):
        return False  # A subsequent period is not the session being reported.
    return bool(re.search(r"龙虎榜|交易公开信息|收(?:报|盘)?[\d.]+元|当日", clause + match[0]))


def _dated_values(field: str, prefix: str, records: dict, cutoff: str, suffix: str, *,
                  same_day: bool = False, code: str = "", currency: str = "") -> set[float] | None:
    """Resolve a metric in one dated clause. None means live, empty means unverified."""
    clause = re.split(r"[。！？；;\n]", prefix)[-1]
    if field == "change_pct" and "异常期间" in clause:
        period = re.search(_ABNORMAL_WINDOW + r"$", clause)
        if period:
            if (_FOREIGN.search(clause) or any(
                    token != code for token in re.findall(r"(?<![\d.])\d{6}(?!\d)", clause))):
                return set()
            return records.get(("period_change", _window_dates(period, cutoff)), set())
    if field == "amount" and code.startswith("HK"):
        historical = re.fullmatch(
            r"\s*(\d{4}-\d{2}-\d{2})([^（）()，,。；;\s]{1,30}?)新闻[：:]当日(早盘|午后|盘中)"
            r"([涨跌]\d+(?:\.\d+)?[%％]报\d+(?:\.\d+)?港元)[、，,]\s*", clause,
        )
        if historical:
            if (currency != "港元" or historical[1] >= cutoff or not re.match(
                    r"[（(]盘中快照[，,]非收盘数据[）)]", suffix)):
                return set()
            return records.get(("wire_summary", (historical[2], historical[1], historical[3],
                                                  _wire_quote_key(historical[4]))), set())
        summary = re.fullmatch(
            r"\s*([^（）()，,。；;\s]{1,30}?)(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})"
            r"新闻记录盘中([涨跌]\d+(?:\.\d+)?[%％]报\d+(?:\.\d+)?港元)[、，,]\s*", clause,
        )
        if summary:
            stamp = summary[2] + "T" + summary[3]
            values = records.get(("wire_amount", (summary[1], stamp)), set())
            if summary[2] != cutoff or len(values) != 1 or re.match(r"[，,]*\s*(?:为)?收盘", suffix):
                return set()
            quote, amount = next(iter(values))
            return {amount} if quote.endswith("截至发稿" + _wire_quote_key(summary[4])) else set()
        wire = re.search(
            r"新闻[（(]([^（）()，,。；;\s]{1,30}?)(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})[）)][：:]"
            r"\s*" + _WIRE_QUOTE + r"$", clause,
        )
        if wire:
            values = records.get(("wire_amount", (wire[1], wire[2])), set())
            if wire[2][:10] != cutoff or len(values) != 1:
                return set()
            quote, amount = next(iter(values))
            return {amount} if quote == _wire_quote_key(wire[3]) else set()
    dates = list(_SESSION_DATE.finditer(clause))
    if not dates:
        return None
    stamp = dates[-1]
    scope = clause[stamp.end():]
    if field == "pb" and "公告" in scope:
        # Resolve the immediate subject, not an earlier subject in the same sentence.
        normalized = re.sub(r"\s+", "", scope)
        subject = re.fullmatch(
            r"[，,：:]?(?:异常波动)?公告(?:披露|显示|指出|中)?[，,：:]?"
            r"(?:(?:本?公司|行业)(?:最新)?(?:市净率|PB)(?:为|约|[:：])?\d+(?:\.\d+)?倍?[，,])?"
            r"(本?公司所处行业|行业(?:平均)?|本?公司)(?:最新)?", normalized, re.I)
        if subject:
            if (not stamp["year"] or _FOREIGN.search(clause[:stamp.start()])
                    or re.match(r"\s*[%％元]", suffix)
                    or any(token != code for token in re.findall(r"(?<![\d.])\d{6}(?!\d)", clause))):
                return set()
            try:
                day = date(int(stamp["year"]), int(stamp["month"]), int(stamp["day"]))
            except ValueError:
                return set()
            key = "issuer_pb" if subject[1] in {"公司", "本公司"} else "industry_pb"
            return records.get((key, day), set())
        if not _CURRENT.search(scope):
            return set()
    if _CURRENT.search(scope) or clause.endswith("今"):
        return None
    if field in {"pe", "pb"}:
        if field != "pe" or not scope.endswith("动态") or "公告" not in scope:
            return None
    elif not (_REPORT.search(clause) or "收报" in scope or "收盘" in scope
              or not scope.strip(" ，,：:当日") or same_day):
        # A financial report date elsewhere in prose is not a trading session.
        return None
    if (_FOREIGN.search(clause) or any(
            token != code for token in re.findall(r"(?<![\d.])\d{6}(?!\d)", clause))):
        return set()
    try:
        current = date.fromisoformat(cutoff)
        if stamp[0] in {"昨日", "昨天"}:
            day = current - timedelta(days=1)
        else:
            day = date(int(stamp["year"] or current.year), int(stamp["month"]), int(stamp["day"]))
            if not stamp["year"] and day > current:
                day = day.replace(year=day.year - 1)
    except (ValueError, OverflowError):
        return set()
    if day == current and not field.startswith("listing_"):
        return None
    if day > current:
        return set()
    if field == "change_pct":
        attribution = clause + re.split(r"[。！？；;\n]", suffix, maxsplit=1)[0]
        scope = _LISTING_REASON.sub("", scope)
        if re.search(r"(?:涨跌幅|涨幅|跌幅|涨|跌)[+-]?[\d.]+[%％]", scope):
            return set()
        if not _REPORT.search(attribution):
            return set(records.get(("closing_change", day), ()))
    if field == "amount" and "成交额" in scope:
        return set()
    values = set(records.get((field, day), ()))
    if field == "change_pct" and same_day and not re.search(r"收盘|收报|收市|全天|尾盘", scope):
        values.update(records.get(("intraday_news", day), ()))
    return values


def validate_review_facts(review: Mapping[str, Any], candidate: Mapping[str, Any], *, require_echo: bool = False) -> list[dict]:
    expected = numeric_facts(candidate)
    errors = []
    echoed = review.get("numeric_facts")
    if expected and (require_echo or echoed is not None):
        if not isinstance(echoed, Mapping):
            errors.append({"field": "numeric_facts", "error": "missing_or_invalid"})
        else:
            for field, value in expected.items():
                if not _matches(field, value, echoed.get(field)):
                    errors.append({"field": field, "expected": value, "observed": echoed.get(field), "error": "structured_mismatch"})
            for field in set(echoed) - set(expected):
                if field in {"pe", "pb"} and echoed[field] is None:
                    continue
                errors.append({"field": field, "observed": echoed[field],
                               "error": "unsupported_numeric_fact"})
    texts = [(key, str(review.get(key) or "")) for key in ("thesis", "view")]
    for key in ("facts", "risks", "inferences", "invalidators"):
        values = review.get(key) or []
        texts.extend((key, value) for value in
                     ([values] if isinstance(values, str) else [str(value) for value in values]))
    facts = candidate.get("facts")
    as_of = str(facts.get("as_of") or facts.get("snapshot_fetched_at") or "") if isinstance(facts, Mapping) else ""
    cutoff = str(facts.get("snapshot_fetched_at") or as_of)[:10] if isinstance(facts, Mapping) else ""
    dated = _dated_evidence(candidate, cutoff)
    buyback_prices = buyback_price_evidence(candidate)
    for text_field, text in texts:
        errors.extend(buyback_price_errors(text, text_field, buyback_prices, as_of))
        for field, pattern in _CLAIMS.items():
            for match in re.finditer(pattern, text, flags=re.IGNORECASE):
                literal = match.group("number") if field == "change_pct" else match.group(1)
                context_start = max(0, match.start() - 120)
                prefix = text[context_start:match.start()]
                closing_price = field == "price" and match[0].startswith("收")
                supplemental = (closing_price or field == "turnover_rate"
                                or (field == "change_pct" and match["reported"]))
                if supplemental and not _closing_summary_label(field, prefix, match, candidate, dated):
                    continue
                if field == "change_pct" and prefix.endswith("昨") and match["label"].startswith("日"):
                    prefix += "日"
                context = {"text_field": text_field,
                           "claim_context": text[context_start:min(match.end() + 120, context_start + 480)]}
                if not _VALID_NUMBER.fullmatch(literal):
                    errors.append({"field": field, "error": "invalid_numeric_format",
                                   "claim": match.group(0), **context})
                    continue
                momentum_field = None
                if (field == "change_pct"
                        and match.group("label") in {"日涨", "日跌", "日涨幅", "日跌幅", "日涨跌幅", "日涨跌"}):
                    horizon = _MOMENTUM_WINDOW.search(prefix)
                    if re.search(_ABNORMAL_WINDOW + r"$", prefix):
                        pass  # The final 日 belongs to a calendar date, not a momentum horizon.
                    elif horizon and not re.search(
                            r"(?:月|年|[./\-]|第|截至|截止|于|周[一二三四五六日])\s*$", prefix[:horizon.start()]
                    ):
                        momentum_field = "momentum" + horizon["days"]
                    elif _MULTIDAY_RETURN_PREFIX.search(prefix):
                        continue  # Other explicit windows are outside the daily contract.
                if field in {"pe", "pb"}:
                    research_date = re.match(
                        r"(\d{4}-\d{2}-\d{2})\s*(?:[A-Za-z\u4e00-\u9fff]{2,12}口径研究估值|(?:研究|估值)(?:口径|日期|时点))",
                        text[match.start(1):match.start(1) + 32],
                    )
                    if research_date and literal == research_date.group(1)[:4]:
                        try:
                            date.fromisoformat(research_date.group(1))
                        except ValueError:
                            pass  # Invalid dates retain the numeric check.
                        else:
                            # A marked research date is not a PE/PB multiple;
                            # keep the original risk and all numeric checks.
                            continue
                if (field == "price" and not match.group(2)
                        and _relative_range(match, prefix, text[match.end():match.end() + 64])):
                    continue
                if (field == "price" and not match.group(2)
                        and re.match(r"[%％]", text[match.end():])
                        and _stop_distance_context(text[max(0, match.start() - 96):match.start()],
                                                   candidate, expected.get("currency", ""))):
                    # "止损距现价9.4%" is a relative distance, not a price.
                    # Keep the original risk; structured echoes and absolute
                    # price claims still use their existing checks.
                    continue
                if (field == "amount" and not match.group(2) and not match.group(3)
                        and re.search(r"(?:占|佔)(?:当日|當日|总|總)?\s*$",
                                      text[max(0, match.start() - 16):match.start()])
                        and re.match(r"[%％]", text[match.end():])):
                    # "占成交额6.29%" states a share, not a currency amount.
                    # It is outside the snapshot-amount contract; structured
                    # echoes and any absolute amount claims still get checked.
                    continue
                value = float(literal.replace(",", ""))
                # Explicit live price labels and momentum windows never
                # inherit a historical date from earlier text.
                sourced = None
                metric = field
                if field == "change_pct" and _LISTING_REASON.match(text, match.start()):
                    metric = "listing_" + match["label"][1]
                if (field == "turnover_rate" and re.search(r"因(?:成为)?日$", prefix)
                        and re.match(r"\s*换手率达", match[0])
                        and re.match(r"(?:的前\d+只证券)?上(?:龙虎榜|榜)", text[match.end():])):
                    metric = "listing_turnover"
                if not momentum_field and (field != "price" or closing_price):
                    sourced = _dated_values(
                        metric, prefix, dated, cutoff, text[match.end():match.end() + 52],
                        code=str(candidate.get("code") or ""),
                        currency=match[3] if field == "amount" else "",
                        same_day=field == "change_pct" and match.group("label").startswith("当日"),
                    )
                if metric != field:
                    if sourced != {value}:
                        errors.append({"field": "listing_threshold", "error": "unsupported_listing_threshold",
                                       "claim": match[0], **context})
                    continue
                if closing_price and sourced is None and isinstance(facts, Mapping):
                    stamp = str(facts.get("snapshot_fetched_at") or "")
                    if re.fullmatch(r"\d{6}", str(candidate.get("code", ""))) and "T" in stamp:
                        try:
                            captured = datetime.fromisoformat(stamp)
                            if captured.tzinfo:
                                captured = captured.astimezone(timezone(timedelta(hours=8)))
                            if captured.hour < 15:
                                sourced = set()  # A live quote cannot prove today's close.
                        except ValueError:
                            sourced = set()
                if sourced is not None and len(sourced) != 1:
                    errors.append({"field": field, "error": "unsupported_dated_claim",
                                   "claim": match.group(0), **context})
                    continue
                dated_value = next(iter(sourced)) if sourced else None
                reference = dated_value if dated_value is not None else expected.get(field)
                if field == "turnover_rate" and dated_value is None:
                    reference = candidate.get("turnover_rate")
                    if not isinstance(reference, (float, int)) or isinstance(reference, bool) or not math.isfinite(reference):
                        reference = None
                if momentum_field:
                    ratio = candidate.get(momentum_field)
                    reference = (ratio * 100 if isinstance(ratio, (int, float)) and not isinstance(ratio, bool)
                                 and math.isfinite(ratio) else None)
                    context["horizon"] = momentum_field
                if reference is None:
                    errors.append({"field": field, "observed": value,
                                   "error": "unsupported_snapshot_claim", "claim": match.group(0), **context})
                    continue
                direction = 0
                if field == "change_pct":
                    label = match.group("label")
                    if label in {"日跌", "日跌幅", "日内跌幅", "当日跌幅", "当日跌", "跌幅", "跌"}:
                        direction = -1
                        value = -abs(value)
                    elif label in {"日涨", "日涨幅", "日内涨幅", "当日涨幅", "当日涨", "涨幅", "涨"}:
                        direction = 1
                if field == "amount":
                    multiplier = {"亿": 1e8, "万": 1e4}.get(match.group(2), 1)
                    value *= multiplier
                    valid = _prose_matches(field, reference, value, literal, multiplier)
                    currency = match.group(3)
                else:
                    valid = _prose_matches(field, reference, value, literal)
                    if closing_price and "约" not in match[0]:
                        valid = valid and abs(reference - value) <= 0.0051
                    currency = match.group(2) if field == "price" else None
                if field == "change_pct" and direction:
                    if direction * reference < 0 or (direction > 0 and value < 0):
                        valid = False
                if currency:
                    currency = "HKD" if currency.lower() in {"港元", "港币", "hkd"} else "CNY"
                    if currency != expected.get("currency"):
                        valid = False
                if not valid:
                    errors.append({"field": field, "expected": reference, "observed": value,
                                   "error": "dated_claim_mismatch" if dated_value is not None else "snapshot_claim_mismatch", "claim": match.group(0), **context})
    return errors
