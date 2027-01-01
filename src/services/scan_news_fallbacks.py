"""Issuer news used when the configured search has no direct evidence."""
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse
from xml.etree import ElementTree
from zoneinfo import ZoneInfo
import logging
import re
import time
import unicodedata

import requests

from src.services.research_execution import run_isolated
from src.search_service import SearchResponse, SearchResult, SearchService

logger = logging.getLogger(__name__)


def eastmoney_news(keyword):
    import akshare as ak
    frame = ak.stock_news_em(symbol=keyword)
    return [SearchResult(title=str(row.get("新闻标题") or ""), snippet=str(row.get("新闻内容") or ""),
                         url=str(row.get("新闻链接") or ""), source=str(row.get("文章来源") or "Eastmoney"),
                         published_date=str(row.get("发布时间") or "")) for row in frame.to_dict("records")]


def rss_headlines(name, code, now, days):
    first = now.date() - timedelta(days=max(1, days))
    numeric_code = code.removeprefix("HK")
    query = f'"{name}" OR "{numeric_code}" after:{first} before:{now.date() + timedelta(days=1)}'
    params = {"q": query, "hl": "zh-CN", "gl": "CN", "ceid": "CN:zh-Hans"}
    with requests.get("https://news.google.com/rss/search", params=params, stream=True,
                      timeout=(2, 3), allow_redirects=False) as response:
        response.raise_for_status()
        data = bytearray()
        for part in response.iter_content(16384):
            data.extend(part)
            if len(data) > 512 * 1024:
                raise ValueError("oversized news feed")
    if b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():
        raise ValueError("invalid news feed")
    root = ElementTree.fromstring(bytes(data).decode("utf-8-sig"))
    if root.tag != "rss" or root.find("channel") is None:
        raise ValueError("unexpected news feed")
    results = []
    for item in root.findall("./channel/item")[:100]:
        source = (item.findtext("source") or "").strip()
        title = (item.findtext("title") or "").removesuffix(f" - {source}").strip()
        link = item.findtext("link") or ""
        try:
            when = parsedate_to_datetime(item.findtext("pubDate") or "")
        except (ValueError, TypeError, OverflowError):
            when = None
        results.append(SearchResult(title=title, snippet="", url=link, source=source,
                                    published_date=when.isoformat() if when and when.tzinfo else ""))
    return results


def _headline_issue(title, code, first_date, today):
    if re.search(r"股价行情[_|]|_讨论_资讯|股吧[_（(]|股票行情走势[_|]", title):
        return "quote_page"
    if not re.search(r"龙虎榜|换手率|收报|成交额|成交量|股价|现价|下跌|上涨|涨幅|跌幅|融资净|融券|收盘|涨停|跌停|[涨跌](?:超|近|逾|约|达)?\s*\d+(?:\.\d+)?[%％]", title):
        return ""
    listings = re.findall(r"[（(]\s*(?:HK|SH|SZ|BJ)?(\d{5,6})(?:\.(?:HK|SH|SZ|BJ))?\s*[）)]", title, re.I)
    listings.extend(re.findall(r"(?<!\d)(\d{5,6})\.(?:HK|SH|SZ|BJ)(?![A-Za-z])", title, re.I))
    if listings and set(listings) != {code.removeprefix("HK")}:
        return "other_listing_quote"
    # A publication timestamp can be fresh even when the quoted event is not.
    event = re.search(r"(?<!\d)(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日", title)
    if event:
        year, month, day = event.groups()
        try:
            when = today.replace(year=int(year or today.year), month=int(month), day=int(day))
            if not year and when > today and today.month == 1 and when.month == 12:
                when = when.replace(year=today.year - 1)
        except ValueError:
            return "invalid_event_date"
        if not first_date <= when <= today:
            return "outside_event_window"
    return ""


def listing_news(item, code, name, first_date, today):
    """Keep an independently stated issuer event apart from another listing's price."""
    # A sibling listing's opening sentence can leave unscoped prices behind.
    if re.fullmatch(r"[036][0-9]{5}", code):
        issuer = re.sub(r"[ＡA]$", "", name or "").strip()
        text = unicodedata.normalize("NFKC", f"{item.title}\n{item.snippet or ''}")
        sibling = (re.search(r"(?:\(|股票代码[: ]*|证券代码[: ]*|SZ|SH)(?:200|900)\d{3}(?!\d)", text, re.I)
                   or (issuer and re.search(re.escape(issuer) + r"\s*(?:B(?![A-Za-z])|(?:200|900)\d{3}(?!\d))",
                                            text, re.I)))
        if sibling and re.search(r"龙虎榜|收报|收盘|成交额|换手率|涨跌幅|[涨跌](?:幅|停|超|\d)", text):
            return None, "other_listing_quote"
    issue = _headline_issue(item.title, code, first_date, today)
    if issue == "other_listing_quote" and name:
        prefix, marker, _ = item.title.partition(name)
        prefix = prefix.strip(" ，,。|")
        if (marker and re.search(r"担保|收购|回购|授信|增持|减持|分红", prefix)
                and not re.search(r"[涨跌]|股价|现价|收盘", prefix)
                and name in (item.snippet or "")):
            item = replace(item, title=f"{name}：{prefix}")
            issue = _headline_issue(item.title, code, first_date, today)
    if issue:
        return None, issue
    if item.snippet:
        # Do not turn a rejected multi-stock roundup into a direct headline
        # by erasing the only evidence of its mixed subjects.
        sentences = re.split(r"(?<=[。！？；\n])", item.snippet)
        kept = [line for line in sentences
                if _headline_issue(line, code, first_date, today) != "other_listing_quote"]
        if len(kept) != len(sentences):
            if not "".join(kept).strip():
                return None, "other_listing_quote"
            item = replace(item, snippet="".join(kept))
    return item, ""


def filter_close_listings(results, code, name, now, days):
    """Apply the same market separation before formatting primary search results."""
    seen = set()
    filtered = {}
    for dimension, response in results.items():
        if not response or not response.success:
            continue
        kept = []
        for item in response.results:
            clean, _ = listing_news(item, code, name, now.date() - timedelta(days=max(days, 1) - 1), now.date())
            if clean and (not clean.url or clean.url not in seen):
                seen.add(clean.url)
                kept.append(clean)
        if kept:
            filtered[dimension] = replace(response, results=kept)
    return filtered


def admit_news(items, provider, code, name, now, days):
    first_date = now.date() - timedelta(days=max(1, days) - 1)
    rejected = Counter()
    candidates = []
    seen = set()
    times = {}
    for item in items:
        parsed = urlparse(item.url)
        if parsed.scheme not in {"https", "http"} or not parsed.hostname or not item.title.strip():
            rejected["invalid_article"] += 1
            continue
        if provider == "GoogleNewsRSS":
            # The feed is a headline index. Its HTML description contains links to other stories.
            if (parsed.hostname != "news.google.com" or not parsed.path.startswith("/rss/articles/")
                    or not item.source or not any(term in item.title for term in
                    SearchService._company_identity_terms(name) if not term.isdigit())):
                rejected["no_issuer_headline"] += 1
                continue
            if (re.search(r"实盘记录|持仓日记|盈亏公开|一周大事|多股|股涨停榜|持仓曝光", item.title)
                    or (code.startswith("HK") and re.search(r"融资净|融券|大宗交易|龙虎榜|北向资金", item.title))):
                rejected["market_or_portfolio_context"] += 1
                continue
        try:
            stamp = datetime.fromisoformat(str(item.published_date).replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
            stamp = stamp.astimezone(now.tzinfo)
        except (ValueError, TypeError):
            rejected["invalid_date"] += 1
            continue
        if stamp > now or stamp.date() < first_date:
            rejected["future" if stamp > now else "stale"] += 1
            continue
        item, issue = listing_news(item, code, name, first_date, now.date())
        if issue:
            rejected[issue] += 1
            continue
        if item.url in seen:
            rejected["duplicate"] += 1
            continue
        seen.add(item.url)
        times[item.url] = stamp.isoformat()
        candidates.append(item)
    response = SearchResponse(code, candidates, provider, success=True)
    ranked = SearchService._rank_news_response(response, stock_code=code, stock_name=name,
                                              prefer_chinese=True, max_results=len(candidates), log_scope=code)
    filtered = SearchService._filter_ranked_news_for_context(ranked, log_scope=code)
    rejected["low_quality_or_irrelevant"] += len(candidates) - len(filtered.results)
    direct = [r for r in filtered.results if r.relevance_category == SearchService._DIRECT_NEWS_CATEGORY]
    rejected["not_direct"] += len(filtered.results) - len(direct)
    unique = {}
    for item in direct:
        title = re.sub(r"\s+", "", item.title)
        title = title.removesuffix("_主力研究")
        if title in unique:
            rejected["duplicate_title"] += 1
            if unique[title].snippet or not item.snippet:
                continue
        unique[title] = item
    direct = list(unique.values())
    rejected["result_limit"] += max(0, len(direct) - 3)
    selected = [{"title": r.title, "snippet": r.snippet[:500], "url": r.url, "source": r.source,
                 "published_date": times[r.url][:10], "published_at": times[r.url],
                 "headline_only": not bool(r.snippet)} for r in direct[:3]]
    return selected, {"received": len(items), "admitted": len(selected),
                      "rejected": {reason: count for reason, count in rejected.items() if count}}


def issuer_news_sources(code, stock_name, now, days):
    """The scan and the close report use the same issuer queries in the same order."""
    terms = SearchService._company_identity_terms(stock_name)
    issuer = terms[-1] if terms else code.removeprefix("HK")
    keyword = issuer if code.startswith("HK") else code
    sources = [
        ("Eastmoney", f"eastmoney:news:{code}", lambda: eastmoney_news(keyword)),
    ]
    if issuer != keyword and not issuer.isdigit():
        sources.append(("EastmoneyName", f"eastmoney:issuer_news:{code}",
                        lambda: eastmoney_news(issuer)))
    sources.append(("GoogleNewsRSS", f"google:issuer_news:{code}:{now.date()}",
                    lambda: rss_headlines(issuer, code, now, days)))
    return sources


def fetch_close_news(code, stock_name, now, days, timeout):
    """Bound the entire issuer lookup, including time reserved for an alternative source."""
    deadline = time.monotonic() + min(8.0, timeout)
    sources = issuer_news_sources(code, stock_name, now, days)
    for index, (provider, key, fetch) in enumerate(sources):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            budget = remaining / 2 if index < len(sources) - 1 else remaining
            rows = run_isolated(fetch, budget)
            items, counts = admit_news(rows, provider, code, stock_name, now, days)
            logger.info("[%s] 收盘新闻 %s %s", code, provider, counts)
            if items:
                return SearchResponse(key, [
                    SearchResult(title=item["title"], snippet=item["snippet"], url=item["url"],
                                 source=item["source"], published_date=item["published_at"],
                                 relevance_category=SearchService._DIRECT_NEWS_CATEGORY)
                    for item in items
                ], provider)
        except Exception as exc:
            logger.warning("[%s] 收盘新闻 %s 失败 %s", code, provider, getattr(exc, "error_class", type(exc).__name__))
    return None
