"""Verify labelled per-share prices of an issuer's reported daily repurchase."""
from __future__ import annotations

import math
import re
import unicodedata
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping
from urllib.parse import parse_qs, urlparse

from src.services.market_scan_research import has_announcement_excerpt
from src.services.research_evidence import announcement_document_url

_NUMBER = r"[+-]?\d+(?:,\d+)*(?:\.\d+)?(?:[eE][+-]?\d+)?"
_VALID_NUMBER = re.compile(r"[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?(?:[eE][+-]?\d+)?")
_CCY = r"HKD|港元|港币|CNY|RMB|人民币(?:元)?|USD|美元|元"
_PRICE_UNIT = rf"(?:[万亿]?(?:{_CCY})|[万亿%倍]|日元|欧元|(?-i:[A-Z]{{3}}))"
_SCALAR = re.compile(
    r"(?:(?P<high>(?:成交|回购|购回)价格?最高|最高(?:回购|购回|成交)?价(?:格)?|(?:价格?|区间)上限)"
    r"|(?P<low>(?:成交|回购|购回)价格?最低|最低(?:回购|购回|成交)?价(?:格)?|(?:价格?|区间)下限)"
    r"|(?P<average>均价|平均(?:回购|购回|成交)?价(?:格)?))"
    rf"\s*(?:约为|约|为|是|[:=])?\s*(?P<prefix>人民币|CNY|RMB|港币|HKD|USD|美元)?\s*(?P<value>{_NUMBER})\s*(?P<unit>{_PRICE_UNIT})?", re.I,
)
_RANGE = re.compile(
    rf"(?:价格(?:区间|范围)?|(?:回购|购回|成交)价(?:格)?(?:区间|范围)?|每股(?:价格?)?"
    rf"|以(?={_NUMBER}[^,。]{{0,48}}?(?:回购|购回)))"
    rf"\s*(?:约为|介于|介乎|为|在|从|约|[:=])?\s*\(?\s*(?P<low>{_NUMBER})\s*(?P<low_unit>{_PRICE_UNIT})?(?:/股)?"
    rf"\s*[-–—~～至到]\s*(?P<high>{_NUMBER})\s*(?P<high_unit>{_PRICE_UNIT})?(?:/股)?", re.I,
)
_DATE = re.compile(r"(?:(\d{4})年)?(\d{1,2})月(\d{1,2})[日号]?|(\d{4})-(\d{2})-(\d{2})")
_SHARES = re.compile(rf"(?:回购|购回)(?:了|股份|股票|公司股份)?\s*({_NUMBER})\s*([万亿]?)股")
_COST = re.compile(rf"(?:斥资|耗资|(?:回购)?总(?:代价|金额)|回购金额)\s*(?:为|达)?\s*(?:人民币|CNY|RMB)?\s*({_NUMBER})\s*([万亿]?)\s*({_CCY})", re.I)
_BUYBACK = re.compile(r"回购|购回")
_COMPLETION = re.compile(r"(?:完成|实施完毕)(?:股份|股票)?回购|回购[^。；]{0,24}(?:实施结果|实施完成|完成公告|实施完毕)")
_CUMULATIVE = re.compile(r"(?:截至|截止至?)(?=\s*\d)|累计")
_PLANNED = re.compile(r"(?:拟|计划|建议|假设|预计|打算|考虑)(?:以.{0,24}?)?(?:回购|购回)|(?:回购|购回)(?:授权|计划|方案|预案)")
# Separate a later plan from an already reported fill in the same sentence.
_BREAK = re.compile(r"[。！？!?；;\n]+|,(?=[^,]{0,20}(?:" + _PLANNED.pattern +
                    r"))|,(?=[^,]{0,12}(?:已于|实际|已经)[^,]{0,20}(?:回购|购回))")
_RELATIVE_DAY = re.compile(r"昨日|昨天|今日|今天|上周|上月|前日")
_OTHER_PRICE = re.compile(r"股价|股票(?:当日|日内|交易)|收盘价|目标价|买入区|止损|日内行情|当日行情|市场交易价|二级市场")
_FOLLOWUP = re.compile(r"^(?:其中|本次|其)?\s*(?:每股|最低|最高|平均|均价|回购价|成交价|价格区间|成交均价)")
_OTHER_SUBJECT = re.compile(r"子公司|母公司|控股股东|供应商|同行|竞争对手|其他公司|另(?:有|一家|据)|相比|分别|多家公司")
_ROLES = ("low", "high", "average")
_TRANSLATE = str.maketrans("購價幣萬億總為區間於約數額", "购价币万亿总为区间于约数额")
_FF305_SECTION = re.compile(r"B\.\s*(?:贖回|赎回)/购回股份\s*\([^\n]*尚未[註注][銷销][^\n]*\)")
_FF305_DATE = r"\d{4}年\d{1,2}月\d{1,2}日"
_FF305_EVENT = re.compile(
    rf"(\d+)\)\.\s*股份于({_FF305_DATE})购回但尚未[註注][銷销]"
    rf"\s*(?:變動|变动)日期\s*({_FF305_DATE})\s*"
)
_FF305_PRICE = re.compile(r"\s*[\d,]+\s+\d+(?:\.\d+)?\s*%\s+HKD\s+(\d+(?:\.\d+)?)\s*")
_MONTHLY_PENDING_ROWS = re.compile(
    rf"(^[ \t]*已[購购]回作[註注][銷销]但尚未[註注]\s*[銷销]的股份\s+"
    rf"{_FF305_DATE}\s+[\d,]+\s+)\d+(?:\.\d+)?([ \t]+(?:HKD|USD|CNY|RMB)\b)",
    re.M,
)


def _normalize(value: Any) -> str:
    return unicodedata.normalize("NFKC", str(value or "")).translate(_TRANSLATE)


def _currency(unit: str) -> str:
    if unit.upper() in {"HKD", "港元", "港币"}:
        return "HKD"
    if unit.upper() in {"USD", "美元"}:
        return "USD"
    if unit.upper() in {"CNY", "RMB", "人民币", "人民币元", "元"}:
        return "CNY"
    return ""


def _price(literal: str):
    if not _VALID_NUMBER.fullmatch(literal):
        return None
    try:
        price = Decimal(literal.replace(",", ""))
    except InvalidOperation:
        return None
    return price if price > 0 and -308 <= price.as_tuple().exponent <= 308 and math.isfinite(float(price)) else None


def _roles(sentence: str):
    # Expand the shared noun only within a coordinated price pair.
    sentence = re.sub(
        rf"((?:成交|回购|购回)价格?最[高低](?:为)?\s*(?:人民币|港币|HKD|CNY)?\s*{_NUMBER}\s*(?:{_PRICE_UNIT})?(?:/股)?\s*[、,]\s*)(最[高低])(?!价)",
        r"\1成交价\2", sentence,
    )
    for pattern in (_RANGE, _SCALAR):
        for match in pattern.finditer(sentence):
            # The last subject in this clause may be the market or a trade plan.
            prefix = sentence[:match.start()]
            prefix = _BUYBACK.split(prefix)[-1]
            aggregate = re.search(r"(?:多日|密集|历次|累计)(?:回购|购回)?(?:价格?)?$", sentence[:match.start()])
            if _OTHER_PRICE.search(prefix) or aggregate:
                continue
            if pattern is _RANGE:
                yield "low", match["low"], match["low_unit"] or match["high_unit"], match
                yield "high", match["high"], match["high_unit"] or match["low_unit"], match
            else:
                role = next(role for role in _ROLES if match[role])
                currency, unit = match["prefix"], match["unit"]
                if currency and unit and _currency(currency) != _currency(unit):
                    unit = "conflict"
                yield role, match["value"], unit or currency, match


def _execution_sentences(text: str):
    previous = False
    for part in _BREAK.split(text):
        sentence = part.strip()
        if not sentence:
            continue
        active = _BUYBACK.search(sentence) or (previous and _FOLLOWUP.match(sentence))
        previous = bool(active and not _PLANNED.search(sentence))
        if previous:
            yield sentence


def _date_parts(match: re.Match) -> tuple:
    y, m, d = match.group(1, 2, 3) if match[2] else match.group(4, 5, 6)
    return y, int(m), int(d)


def _day_of_source(text: str, published: str):
    try:
        publication = date.fromisoformat(published[:10])
    except ValueError:
        return None
    days = set()
    for match in _DATE.finditer(text):
        if re.match(r"\s*[电讯]", text[match.end():]):
            continue
        year, month, day = _date_parts(match)
        try:
            event = date(int(year or publication.year), month, day)
            if not year and publication.month == 1 and month == 12:
                event = event.replace(year=event.year - 1)
        except ValueError:
            return None
        days.add(event)
    if not days and re.search(r"(?:今日|当天)(?:公司)?(?:回购|购回)", text):
        days.add(publication)
    if len(days) == 1:
        event = days.pop()
        if event <= publication:
            return event.isoformat()
    return None


def _hk_disclosed_averages(text: str, published: str) -> list[tuple[str, float]]:
    """Read the date and price columns in a complete FF305 Part B page."""
    section = _FF305_SECTION.search(text)
    if not section or "FF305" not in text[:section.start()]:
        return []
    # A page footer separates Part B's heading from the continuation rows.
    page = text[section.end():].split("\f", 2)
    if len(page) < 2 or not re.fullmatch(r"\s*%?\s*(?:[\d,]+\s+)*第\s*\d+\s*頁\s*共\s*\d+\s*頁\s*v\s*[\d.]+\s*", page[0]):
        return []
    events, separator, cells = page[1].partition("FF305")
    if not separator:
        return []
    rows = cells.split("第", 1)
    if len(rows) != 2 or not re.fullmatch(r"\s*\d+\s*頁\s*共\s*\d+\s*頁\s*v\s*[\d.]+\s*", rows[1]):
        return []
    entries = list(_FF305_EVENT.finditer(events))
    prices = list(_FF305_PRICE.finditer(rows[0]))
    if (not entries or len(entries) != len(prices) or _FF305_EVENT.sub("", events).strip()
            or _FF305_PRICE.sub("", rows[0]).strip()):
        return []
    averages = []
    for ordinal, (entry, price) in enumerate(zip(entries, prices), 1):
        day = _day_of_source(entry[2], published)
        value = _price(price[1])
        if (not day or value is None or int(entry[1]) != ordinal or entry[2] != entry[3]
                or (averages and day <= averages[-1][0])):
            return []
        # FF305 Note 4 calls for the volume-weighted price per share.
        averages.append((day, float(value)))
    return averages


def _issuer_news(title: str, name: str, code: str) -> bool:
    # Match the actual subject before the event, not a supplier or a name
    # appearing in the article's market comparison.
    subject = re.sub(r"-(?:W|SW|B|S|R)$", "", name, flags=re.I)
    names = [re.escape(v) for v in (name, subject) if v]
    if code:
        names.append(r"(?:HK)?" + re.escape(code) + r"(?!\d)")
    if not names:
        return False
    listing = rf"(?:\s*\(\s*(?:HK)?{re.escape(code)}(?:\.HK|\.SH|\.SZ)?\s*\))?" if code else ""
    prefix = re.match(r"^(?:" + "|".join(names) + ")" + listing, title, re.I)
    if not prefix or not _BUYBACK.search(title):
        return False
    lead = _BUYBACK.split(title[prefix.end():], maxsplit=1)[0]
    return bool(re.fullmatch(
        r"(?:[\s:,\d./年月日号万亿元]|HKD|港元|港币|美元|人民币|于|在港交所|公告|当日|今日|"
        r"连续|累计|再次|已|共|斥资|耗资|合计|以|每股|至|-)*", lead, re.I))


def _historical_fill(item, block, candidate):
    """Admit only a dated execution in a verified issuer PDF, never its plan or totals."""
    query = block.get("query")
    code = str(candidate.get("code") or "")
    if (block.get("evidence_type") != "historical_context_only" or not isinstance(query, Mapping)
            or query.get("symbol") != code or not re.fullmatch(r"\d{6}", code)
            or not query.get("org_id") or item.get("source") != "cninfo" or item.get("body_status")
            or not re.fullmatch(r"[a-f0-9]{64}", str(item.get("document_sha256") or ""))):
        return
    try:
        published = item["published_date"]
        day = date.fromisoformat(published[:10])
        link = item["url"]
        parts = urlparse(link)
        facts = candidate.get("facts") or {}
        cutoff = str(facts.get("snapshot_fetched_at") or facts.get("as_of") or "")[:10]
        if (parts.hostname != "www.cninfo.com.cn" or parts.path != "/new/disclosure/detail"
                or parse_qs(parts.query).get("orgId") != [query["org_id"]]
                or announcement_document_url(link, code, published) != item.get("document_source")
                or not date.fromisoformat(query["from"]) <= day <= date.fromisoformat(query["to"])
                or day > date.fromisoformat(cutoff)):
            return
    except (KeyError, ValueError, TypeError, AttributeError):
        return
    body = re.sub(r"\s+", "", _normalize(item["excerpt"]))
    for sentence in re.split("[。;!?]", body):
        if (_BUYBACK.search(sentence) and _DATE.search(sentence) and _SHARES.search(sentence)
                and not (_PLANNED.search(sentence) or _CUMULATIVE.search(sentence)
                         or _OTHER_SUBJECT.search(sentence) or _COMPLETION.search(sentence))):
            yield sentence


def _evidence_rows(candidate):
    research = candidate.get("research_evidence")
    if not isinstance(research, Mapping):
        return
    code = str(candidate.get("code") or "").removeprefix("HK")
    name = _normalize(candidate.get("name")).strip()
    for block, official in (("announcements_and_news", False), ("announcements", True),
                            ("historical_announcements", True)):
        data = research.get(block)
        if not isinstance(data, Mapping) or not isinstance(data.get("items"), (list, tuple)):
            continue
        for item in data["items"]:
            if not isinstance(item, Mapping):
                continue
            title = _normalize(item.get("title"))
            if official:
                if not has_announcement_excerpt(item):
                    continue
                if block == "historical_announcements":
                    if _BUYBACK.search(title) and not (_PLANNED.search(title) or _COMPLETION.search(title)):
                        for fill in _historical_fill(item, data, candidate):
                            yield True, fill, item["published_date"], True
                    continue
                body = _normalize(item["excerpt"])
            else:
                if not _issuer_news(title, name, code):
                    continue
                body = _normalize(item.get("snippet"))
                # A clearly different subject in a summary cannot supply this
                # issuer's prices. Keep the issuer-led headline on its own.
                tickers = re.findall(r"\((?:HK)?(\d{5,6})(?:\.(?:HK|SH|SZ))?\)", body, re.I)
                if (_OTHER_SUBJECT.search(body) or any(t != code for t in tickers)
                        or not ((name and name in body) or (code and code in tickers)
                                or re.match(r"(?:\d{1,4}[年月日号,-])+\s*(?:,\s*)?(?:本?公司|本集团)|^(?:本?公司|本集团)", body))):
                    body = ""
            if not _PLANNED.search(title):
                yield official, title + "\n" + body, str(item.get("published_date") or ""), False


def _magnitude(match: re.Match) -> float:
    value = _price(match[1])
    return float(value) * {"": 1, "万": 1e4, "亿": 1e8}[match[2]] if value else 0


def buyback_price_evidence(candidate: Mapping[str, Any]) -> list[dict]:
    observations = defaultdict(lambda: defaultdict(set))
    historical = set()
    for official, text, published, background in _evidence_rows(candidate):
        if not _BUYBACK.search(text):
            continue
        # A completion disclosure covers the whole programme. Its publication
        # date must never stand in for the date of a single execution.
        if _COMPLETION.search(text):
            continue
        if official and str(candidate.get("code", "")).startswith("HK"):
            for day, average in _hk_disclosed_averages(text, published):
                observations[day, "HKD"]["average", True].add(average)
        day = _day_of_source(text, published)
        if not official and not day and str(candidate.get("code", "")).startswith("HK"):
            # A dispatch can lead with its publication date. Bind only a
            # separate dated fill in the issuer's body, never the dateline.
            headline, _, body = text.partition("\n")
            if not _DATE.search(headline):
                lead = re.match(r"^(?:\d{4}年)?\d{1,2}月\d{1,2}日[，,]\s*", body)
                if lead and _day_of_source(lead[0], published) == published[:10]:
                    fill = body[lead.end():]
                    if re.search(r"\d{1,2}月\d{1,2}日,?(?:公司)?(?:斥资|耗资|回购|购回)", fill):
                        day = _day_of_source(fill, published)
                        text = fill
        if official and not day and not background and re.fullmatch(r"\d{6}", str(candidate.get("code", ""))):
            # Only use an explicit issuer execution, never the board approval
            # or signature date of a multi-date mainland disclosure.
            body = re.sub(r"\s+", "", text.partition("\n")[2])
            executions = [
                part for part in re.split(r"[。；;]", body)
                if re.search(r"\d{4}年\d{1,2}月\d{1,2}日,?本?公司首次通过[^,]{0,64}回购(?:公司)?股份[\d,]+股", part)
                and not (_PLANNED.search(part) or _CUMULATIVE.search(part) or _OTHER_SUBJECT.search(part))
            ]
            if len(executions) == 1:
                text = executions[0]
                day = _day_of_source(text, published)
        currencies = {_currency(c) for c in re.findall(_CCY, text, re.I) if c != "元"}
        if not currencies and not str(candidate.get("code", "")).startswith("HK") and "元" in text:
            currencies.add("CNY")
        if not day or len(currencies) != 1:
            continue
        key = day, currencies.pop()
        if background:
            if key[1] != "CNY":
                continue
            historical.add(key)
        if official:
            # PDF line breaks are layout, not separate execution clauses.
            text = re.sub(r"(?<=[\u3400-\u9fff])\n(?=[\u3400-\u9fff])", "", text).replace("\n", " ")
        for sentence in _execution_sentences(text):
            if _CUMULATIVE.search(sentence):
                continue
            for role, literal, unit, _ in _roles(sentence):
                value = _price(literal)
                if value is not None and (not unit or unit == "元" or _currency(unit) == key[1]):
                    observations[key][role, official].add(float(value))
            shares, costs = list(_SHARES.finditer(sentence)), list(_COST.finditer(sentence))
            if len(shares) == len(costs) == 1 and not re.search(r"授权|约|逾|超过|近\d", sentence):
                quantity, cost = _magnitude(shares[0]), _magnitude(costs[0])
                if quantity > 0 and cost > 0 and math.isfinite(cost / quantity):
                    observations[key]["derived_average", official].add(cost / quantity)
    rows = []
    for (day, currency), values in sorted(observations.items()):
        row = {"date": day, "currency": currency}
        if (day, currency) in historical:
            row["requires_date"] = True
        for role in _ROLES:
            # Resolve competing sources at equal priority conservatively.
            keys = [(role, True), (role, False)]
            if role == "average":
                keys += [("derived_average", True), ("derived_average", False)]
            for key in keys:
                known = values.get(key)
                if known:
                    if len(known) == 1:
                        row[role] = next(iter(known))
                    break
        if "low" in row and "high" in row and row["low"] > row["high"]:
            continue
        if "average" in row and (row.get("low", 0) > row["average"] + 0.005
                                 or row.get("high", math.inf) < row["average"] - 0.005):
            row.pop("average")
        rows.append(row)
    return rows


def review_buyback_excerpt(excerpt: str, *, title: str = "") -> str:
    """Keep dated events while removing prices outside the daily review contract."""
    def mask(body: str) -> str:
        return _SCALAR.sub(lambda price: price[0].replace(price["value"], "〔累计价〕", 1),
                           _RANGE.sub("价格区间〔累计价〕", body))

    def redact(paragraph: re.Match) -> str:
        body = paragraph[0]
        if not _BUYBACK.search(_normalize(body).replace("\n", "")):
            return body
        return mask(body)

    if _COMPLETION.search(_normalize(title + "\n" + excerpt).replace("\n", "")):
        # Limit masking to repurchase clauses. Unrelated trading prices and
        # the original evidence must remain available for risk assessment.
        return re.sub(r"[^。！？；]+", lambda m: (
            mask(m[0]) if not _OTHER_PRICE.search(m[0]) and
            (_BUYBACK.search(m[0]) or _FOLLOWUP.match(m[0].strip()) or
             re.match(r"\s*(?:其中)?(?:最[高低]成交价|成交价区间)", m[0]))
            else m[0]
        ), excerpt)

    # Supplied PDF paragraphs can wrap midword or midlabel. Leave other
    # sentences and the original archived disclosure untouched.
    result = re.sub(r"(?:截至|截止至?|累计)\s*\d[^。！？；]*?(?=[。！？；]|\Z)", redact, excerpt)
    if re.search(r"(?:月[報报]表|每月[證证]券[變变][動动][確确][認认])", result):
        result = _MONTHLY_PENDING_ROWS.sub(r"\g<1>〔历史回购价〕\2", result)
    return result


def buyback_price_errors(text: str, field: str, records: list[dict], as_of: str = "") -> list[dict]:
    errors = []
    context_day = None
    for sentence in _execution_sentences(_normalize(text)):
        dates = list(_DATE.finditer(sentence))
        if _BUYBACK.search(sentence):
            context_day = None
        for role, literal, unit, match in _roles(sentence):
            previous_dates = [d for d in dates if d.end() <= match.start()]
            day = previous_dates[-1] if previous_dates else context_day
            eligible = records
            if day:
                year, month, n = _date_parts(day)
                eligible = [r for r in eligible if r["date"].endswith(f"-{month:02d}-{n:02d}")
                            and (not year or r["date"][:4] == year)]
            elif dates:
                eligible = []  # A later date can belong to a different event.
            elif relative := _RELATIVE_DAY.search(sentence):
                eligible = []
                offsets = {"昨日": 1, "昨天": 1, "今日": 0, "今天": 0, "前日": 2}
                if relative[0] in offsets and as_of:
                    try:
                        event = date.fromisoformat(as_of[:10]) - timedelta(days=offsets[relative[0]])
                    except (ValueError, OverflowError):
                        pass
                    else:
                        eligible = [r for r in records if r["date"] == event.isoformat()]
            if not day:
                eligible = [r for r in eligible if not r.get("requires_date")]
            if unit and unit != "元":
                eligible = [r for r in eligible if _currency(unit) == r["currency"]]
            source = eligible[0] if len(eligible) == 1 else {}
            expected = source.get(role)
            price = _price(literal)
            observed = float(price) if price is not None else None
            # Coarse rounding must not turn an execution limit into a different
            # price (e.g. 17.80 into 18). Derived averages allow display rounding.
            if expected is not None and price is not None:
                precision = price.as_tuple().exponent
                if role in ("low", "high"):
                    precision = min(precision, -2)
                if math.isclose(expected, observed, rel_tol=0, abs_tol=0.5 * 10.0 ** precision + 1e-12):
                    continue
            errors.append({
                "field": "buyback_" + role, "text_field": field, "claim": match[0],
                "claim_context": sentence[max(0, match.start() - 100):match.end() + 36],
                "error": "buyback_price_mismatch" if expected is not None else "unsupported_buyback_price",
                "expected": expected, "observed": observed, "date": source.get("date"), "currency": source.get("currency"),
            })
        if dates:
            context_day = dates[-1]
    return errors
