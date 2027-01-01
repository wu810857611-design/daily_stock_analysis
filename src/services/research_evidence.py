"""Conservative parsing for symbol-scoped research fallbacks, never entry quotes."""
from __future__ import annotations

import io
import hashlib
import json
import math
import re
import unicodedata
from itertools import islice
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from zoneinfo import ZoneInfo

import pandas as pd

from src.services.research_execution import record_isolated_phase


_OFFICIAL_MAX_BYTES = 2 * 1024 * 1024
SZSE_ANNOUNCEMENT_HOST = "disc.static.szse.cn"
_SZSE_PDF_PATH = re.compile(
    r"/disc/disk[0-9]{2}/finalpage/(?P<date>[0-9]{4}-[0-9]{2}-[0-9]{2})/"
    r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\.pdf", re.I,
)


def szse_stock_code(code: str) -> bool:
    return re.fullmatch(r"(?:00[0-3]|30[01])[0-9]{3}", code) is not None


def _official_body(response: Any, kind: str) -> bytearray:
    """Keep the original decoded-body cap; reject known oversized identity bodies early."""
    record_isolated_phase("official_headers_received")
    status = response.status_code
    if isinstance(status, int) and not isinstance(status, bool) and 100 <= status <= 599:
        record_isolated_phase(f"official_http_status_{status}")
    response.raise_for_status()
    if status != 200:
        raise AnnouncementEvidenceError(
            "announcement_index_redirect_or_non_json" if kind == "index"
            else "announcement_redirect_or_non_document")
    headers = getattr(response, "headers", {})
    length = str(headers.get("Content-Length", "")).strip()
    # Content-Length describes the encoded representation and is ignored with
    # Transfer-Encoding. Do not apply a decoded-file limit to either case.
    if (not headers.get("Transfer-Encoding")
            and str(headers.get("Content-Encoding", "")).strip().lower() in {"", "identity"}
            and re.fullmatch(r"[0-9]{1,20}", length)
            and int(length) > _OFFICIAL_MAX_BYTES):
        record_isolated_phase("official_declared_size_rejected")
        raise AnnouncementEvidenceError(f"announcement_{kind}_too_large")
    record_isolated_phase("official_body_read_started")
    raw = bytearray()
    for chunk in response.iter_content(32768):
        raw.extend(chunk)
        if len(raw) > _OFFICIAL_MAX_BYTES:
            record_isolated_phase("official_streamed_size_rejected")
            raise AnnouncementEvidenceError(f"announcement_{kind}_too_large")
    record_isolated_phase("official_body_read_completed")
    return raw


class AnnouncementEvidenceError(ValueError):
    """Stable, public guard reason retained across the isolated worker."""

    def __init__(self, reason: str, diagnostics: dict | None = None) -> None:
        self.error_class = reason
        self.evidence_diagnostics = diagnostics or {}
        super().__init__(reason)


def _cninfo_json(url: str, data: dict | None = None, *, expected_type: type = dict) -> Any:
    """Read one official HTTPS response; the caller also enforces a killable deadline."""
    import requests

    method = requests.get if data is None else requests.post
    kwargs = {} if data is None else {"data": data}
    record_isolated_phase("official_request_started")
    with method(url, headers={"Referer": "https://www.cninfo.com.cn/"},
                stream=True, timeout=(2, 4), allow_redirects=False, **kwargs) as response:
        raw = _official_body(response, "index")
    record_isolated_phase("official_json_decode_started")
    try:
        result = json.loads(raw)
    except (ValueError, UnicodeError):
        raise AnnouncementEvidenceError("announcement_index_invalid_json") from None
    if not isinstance(result, expected_type):
        raise AnnouncementEvidenceError("announcement_index_invalid_payload")
    record_isolated_phase("official_json_decode_completed")
    return result


def cninfo_issuer(code: str) -> str:
    """Resolve one exact A/H issuer without downloading the entire code map."""
    offshore = code.startswith("HK")
    identity = code[2:] if offshore else code
    category = "港股" if offshore else "A股"
    if not re.fullmatch(r"[0-9]{5}" if offshore else r"[0-9]{6}", identity):
        raise AnnouncementEvidenceError("announcement_query_identity_invalid")
    rows = _cninfo_json("https://www.cninfo.com.cn/new/information/topSearch/query",
                       {"keyWord": identity, "maxNum": "10"}, expected_type=list)
    if len(rows) > 10 or any(not isinstance(row, dict) for row in rows):
        raise AnnouncementEvidenceError("announcement_issuer_lookup_invalid_payload")
    identities = set()
    for row in rows:
        # A suggestion match, company name or another security category is
        # insufficient. HK02331 and A-share 002331 must never be confused.
        if str(row.get("code") or "") != identity or row.get("category") != category:
            continue
        org_id = str(row.get("orgId") or "")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", org_id):
            raise AnnouncementEvidenceError("announcement_issuer_lookup_invalid_identity")
        identities.add(org_id)
    if len(identities) > 1:
        raise AnnouncementEvidenceError("announcement_issuer_identity_ambiguous")
    if not identities:
        raise AnnouncementEvidenceError("announcement_issuer_lookup_no_exact_match")
    return next(iter(identities))


def cninfo_issuers(offshore: bool) -> dict[str, str]:
    """Resolve exact official code/orgId pairs, including the HK issuer map."""
    market = "hke" if offshore else "szse"
    payload = _cninfo_json(f"https://www.cninfo.com.cn/new/data/{market}_stock.json")
    rows = payload.get("stockList")
    if not isinstance(rows, list) or not rows:
        raise AnnouncementEvidenceError("announcement_issuer_map_invalid_payload")
    result = {}
    width = 5 if offshore else 6
    for row in rows:
        if not isinstance(row, dict):
            continue
        code, org = str(row.get("code") or ""), str(row.get("orgId") or "")
        if not re.fullmatch(rf"[0-9]{{{width}}}", code) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", org):
            continue
        if code in result and result[code] != org:
            raise AnnouncementEvidenceError("announcement_issuer_identity_ambiguous")
        result[code] = org
    if not result:
        raise AnnouncementEvidenceError("announcement_issuer_map_invalid_payload")
    return result


def cninfo_announcement_index(code: str, org_id: str, now: datetime, max_age_days: int) -> dict:
    """Fetch the latest single page for one verified issuer, without duplicate pagination.

    This is an index sample, never complete announcement coverage. Keep the
    provider's count and pagination flag so a truncated result stays explicit.
    """
    offshore = code.startswith("HK")
    identity = code[2:] if offshore else code
    if (not re.fullmatch(r"[0-9]{5}" if offshore else r"[0-9]{6}", identity)
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", org_id)):
        raise AnnouncementEvidenceError("announcement_query_identity_invalid")
    start = (now - timedelta(days=max_age_days)).date().isoformat()
    end = now.date().isoformat()
    url = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
    query = {"pageNum": "1", "pageSize": "30", "column": "hke" if offshore else "szse",
             "tabName": "fulltext", "plate": "", "stock": f"{identity},{org_id}",
             "searchkey": "", "secid": "", "category": "", "trade": "",
             "seDate": f"{start}~{end}", "sortName": "time", "sortType": "desc", "isHLtitle": "false"}
    payload = _cninfo_json(url, query)
    rows, total = payload.get("announcements"), payload.get("totalAnnouncement")
    if isinstance(total, str) and re.fullmatch(r"[0-9]{1,10}", total):
        total = int(total)
    if (isinstance(total, bool) or not isinstance(total, int) or total < 0
            or (rows is not None and not isinstance(rows, list))
            or (total > 0 and not rows) or len(rows or []) > min(30, total)):
        raise AnnouncementEvidenceError("announcement_index_invalid_payload")
    result = []
    for row in rows or []:
        if not isinstance(row, dict):
            raise AnnouncementEvidenceError("announcement_index_invalid_payload")
        try:
            stamp = row["announcementTime"]
            if isinstance(stamp, bool) or not isinstance(stamp, (int, float)) or not math.isfinite(stamp):
                raise ValueError
            published = datetime.fromtimestamp(stamp / 1000, ZoneInfo("Asia/Shanghai")).isoformat()
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            published = ""
        link = "https://www.cninfo.com.cn/new/disclosure/detail?" + urlencode({
            "stockCode": str(row.get("secCode") or ""),
            "announcementId": str(row.get("announcementId") or ""),
            "orgId": str(row.get("orgId") or ""), "announcementTime": published[:10],
        })
        result.append({"代码": row.get("secCode"), "公告标题": row.get("announcementTitle"),
                       "公告时间": published, "公告链接": link,
                       "orgId": row.get("orgId")})
    return {"rows": result, "query": {"source": url, "symbol": code, "org_id": org_id,
            "from": start, "to": end, "page": 1, "page_size": 30,
            "total_announcements": total, "returned_rows": len(result),
            "has_more": bool(payload.get("hasMore")) or total > len(result),
            "coverage": "latest_page_sample"}}


def szse_announcement_index(code: str, now: datetime, max_age_days: int) -> dict:
    """Use Shenzhen's official code-scoped index with an exchange-hosted PDF."""
    import requests

    if not szse_stock_code(code):
        raise AnnouncementEvidenceError("announcement_query_identity_invalid")
    start = (now - timedelta(days=max_age_days)).date().isoformat()
    end = now.date().isoformat()
    url = "https://www.szse.cn/api/disc/announcement/annList"
    params = {"seDate": [start, end], "channelCode": ["listedNotice_disc"],
              "stock": [code], "pageSize": 30, "pageNum": 1}
    record_isolated_phase("official_request_started")
    with requests.post(url, json=params, headers={"Referer": "https://www.szse.cn/",
                       "User-Agent": "Mozilla/5.0"}, stream=True, timeout=(5, 6),
                       allow_redirects=False) as response:
        raw = _official_body(response, "index")
    try:
        payload = json.loads(raw)
        rows, total = payload["data"], payload["announceCount"]
        if (isinstance(total, bool) or not isinstance(total, int) or total < 0
                or not isinstance(rows, list) or len(rows) > min(total, 30)
                or (total and not rows)):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise AnnouncementEvidenceError("announcement_index_invalid_payload") from None
    result = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        attachment = _SZSE_PDF_PATH.fullmatch(str(row.get("attachPath") or ""))
        published = str(row.get("publishTime") or "")
        try:
            published_day = datetime.fromisoformat(published).date().isoformat()
        except ValueError:
            continue
        if (row.get("secCode") != [code] or not attachment or attachment["date"] != published_day
                or not start <= published_day <= end or not str(row.get("title") or "").strip()):
            continue
        result.append({"代码": code, "公告标题": row.get("title"), "公告时间": published,
                       "公告链接": f"https://{SZSE_ANNOUNCEMENT_HOST}{attachment[0]}"})
    return {"rows": result, "query": {"source": url, "symbol": code, "from": start, "to": end,
            "page": 1, "page_size": 30, "total_announcements": total, "returned_rows": len(result),
            "has_more": total > len(rows), "coverage": "latest_page_sample"}}


def hk_period_evidence(code: str, now: datetime) -> dict:
    """Join the latest HK indicators and cash flow only on the same issuer and period."""
    import akshare as ak

    if not re.fullmatch(r"HK[0-9]{5}", code):
        return {}
    symbol = code[2:]
    frame = ak.stock_financial_hk_analysis_indicator_em(symbol=symbol, indicator="报告期")
    if frame is None or frame.empty:
        return {}
    rows = frame[(frame["SECUCODE"] == symbol + ".HK") & (frame["SECURITY_CODE"] == symbol)]
    dates = pd.to_datetime(rows["REPORT_DATE"], errors="coerce")
    latest = dates[dates.dt.date <= now.date()].max()
    matched = rows[dates == latest]
    if len(matched) != 1:
        return {}
    row = matched.iloc[0]
    org = str(row["ORG_CODE"])
    start = pd.to_datetime(row["START_DATE"], errors="coerce")
    currency = {"人民币": "CNY", "港元": "HKD", "美元": "USD", "CNY": "CNY", "HKD": "HKD",
                "USD": "USD"}.get(row["CURRENCY"])
    if (not org.isdigit() or not currency or pd.isna(start) or start >= latest
            or row["DATE_TYPE_CODE"] not in {"001", "002"}):
        return {}
    cash = ak.stock_financial_hk_report_em(symbol=symbol, indicator="现金流量表", period="报告期")
    matches = cash[(cash["证券代码"] == symbol + ".HK") & (cash["股票代码"] == symbol)
                   & (cash["机构代码"].astype(str) == org) & (cash["报告期类型代码"] == row["DATE_TYPE_CODE"])
                   & (pd.to_datetime(cash["报告期"], errors="coerce") == latest)
                   & (pd.to_datetime(cash["START_DATE"], errors="coerce") == start)
                   & (cash["项目代码"] == "003999") & (cash["项目名称"] == "经营业务现金净额")]
    if len(matches) != 1:
        return {}
    # Percentages here are already in percentage points, never fractions.
    amounts = {"revenue": row["OPERATE_INCOME"], "net_profit_parent": row["HOLDER_PROFIT"],
               "operating_cash_flow": matches.iloc[0]["金额"], "roe": row["ROE_AVG"]}
    growth = {"revenue_yoy": row["OPERATE_INCOME_YOY"], "net_profit_yoy": row["HOLDER_PROFIT_YOY"]}
    if not all(pd.api.types.is_number(v) and not isinstance(v, bool) and math.isfinite(v)
               for v in (*amounts.values(), *growth.values())):
        return {}
    margin = row.get("GROSS_PROFIT_RATIO")
    if pd.api.types.is_number(margin) and not isinstance(margin, bool) and math.isfinite(margin):
        growth["gross_margin"] = float(margin)
    day = latest.date().isoformat()
    basis = "annual_statement" if row["DATE_TYPE_CODE"] == "001" else "interim_statement"
    report = {key: float(value) for key, value in amounts.items()}
    report.update(currency=currency, report_date=day, period_start=start.date().isoformat(),
                  period_basis=dict.fromkeys(amounts, basis), field_periods=dict.fromkeys(amounts, day))
    return {"earnings": {"financial_report": report},
            "growth": {**{key: float(value) for key, value in growth.items()}, "roe": report["roe"],
                       "field_periods": dict.fromkeys((*growth, "roe"), day)},
            "source_chain": ["akshare:stock_financial_hk_analysis_indicator_em",
                             "akshare:stock_financial_hk_report_em"]}


def recent_valuation(frame: Any, now: datetime, max_age_days: int, fields: dict[str, str]) -> dict:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return {}
    date_col = next((key for key in ("数据日期", "date") if key in frame.columns), None)
    if not date_col:
        return {}
    dates = pd.to_datetime(frame[date_col], errors="coerce", utc=True)
    # These endpoints publish trading dates rather than intraday timestamps.
    valid = dates.notna() & (dates.dt.date <= now.date()) & (
        dates.dt.date >= (now - timedelta(days=max_age_days)).date()
    )
    if not valid.any():
        return {}
    latest = dates[valid].idxmax()
    row = frame.loc[latest]
    values = {}
    for field, column in fields.items():
        try:
            value = float(row[column])
            if math.isfinite(value):
                values[field] = value
        except (KeyError, TypeError, ValueError):
            pass
    return {"data": values, "as_of": dates.loc[latest].date().isoformat()} if values else {}


def announcement_document_url(url: str, code: str, published_date: str) -> str:
    """Map a verified CNInfo index to its HTTPS document without fetching HTML.

    AkShare returns HTTP detail links, not PDFs. Only the exact official detail
    route is converted; its symbol and publication date must match the admitted
    index row. A missing document still fails closed in the existing PDF reader.
    """
    parsed = urlparse(url)
    if parsed.hostname != "www.cninfo.com.cn" or parsed.path != "/new/disclosure/detail":
        return url
    if (parsed.scheme not in {"http", "https"} or parsed.username or parsed.password
            or parsed.port not in (None, 80 if parsed.scheme == "http" else 443)
            or parsed.fragment):
        raise AnnouncementEvidenceError("untrusted_announcement_index")
    query = parse_qs(parsed.query, keep_blank_values=True)
    if any(len(query.get(key, [])) != 1 for key in ("stockCode", "announcementId", "announcementTime")):
        raise AnnouncementEvidenceError("invalid_announcement_index_parameters")
    identity = code[2:] if code.startswith("HK") else code
    announcement_id = query["announcementId"][0]
    date_text = query["announcementTime"][0]
    if query["stockCode"][0] != identity or not re.fullmatch(r"[0-9]{1,20}", announcement_id):
        raise AnnouncementEvidenceError("announcement_index_identity_mismatch")
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?: [0-9]{2}:[0-9]{2}:[0-9]{2})?", date_text):
        raise AnnouncementEvidenceError("invalid_announcement_index_date")
    try:
        document_date = datetime.fromisoformat(date_text).date()
        published = datetime.fromisoformat(published_date)
    except ValueError:
        raise AnnouncementEvidenceError("invalid_announcement_index_date") from None
    if published.tzinfo is not None:
        published = published.astimezone(ZoneInfo("Asia/Shanghai"))
    if document_date != published.date():
        raise AnnouncementEvidenceError("announcement_index_date_mismatch")
    return f"https://static.cninfo.com.cn/finalpage/{document_date.isoformat()}/{announcement_id}.PDF"


def _adobe_cid_without_unicode(page: Any) -> str | None:
    """Recognize a declared standard CID collection, never infer from garbled text."""
    def resolve(value: Any) -> Any:
        return value.get_object() if hasattr(value, "get_object") else value

    resources = resolve(page.get("/Resources", {})) if isinstance(page, dict) else {}
    for reference in resolve(resources.get("/Font", {})).values():
        font = resolve(reference)
        if (font.get("/Subtype") != "/Type0" or font.get("/Encoding") != "/Identity-H"
                or font.get("/ToUnicode") is not None):
            continue
        for reference in font.get("/DescendantFonts", []):
            collection = resolve(resolve(reference).get("/CIDSystemInfo", {}))
            ordering = collection.get("/Ordering")
            if collection.get("/Registry") == "Adobe" and ordering in ("GB1", "CNS1"):
                return ordering
    return None


def _adobe_cid_excerpt(data: bytes) -> str:
    """Decode the standard font map within the same page, text and worker bounds."""
    from pdfminer.converter import TextConverter
    from pdfminer.layout import LAParams
    from pdfminer.pdfinterp import PDFPageInterpreter, PDFResourceManager
    from pdfminer.pdfpage import PDFPage

    class PageText(io.StringIO):
        def write(self, value: str) -> int:
            return super().write(value[:max(0, 10000 - self.tell())])

    manager = PDFResourceManager(caching=False)
    parts = []
    for page in PDFPage.get_pages(io.BytesIO(data), maxpages=3, caching=False, check_extractable=True):
        output = PageText()
        with TextConverter(manager, output, laparams=LAParams()) as converter:
            PDFPageInterpreter(manager, converter).process_page(page)
        parts.append(output.getvalue())
    return "\n".join(parts)


def _issuer_title_matches_header(title: str, text: str, code: str) -> bool:
    """Use only an exact issuer heading from the verified mainland index."""
    if not re.fullmatch(r"\d{6}", code):
        return False
    title = "".join(title.split())
    issuer = re.match(r"([\u4e00-\u9fff]{2,32}?股份有限公司)(?=\d{4}年|关于|公告|[:：])", title)
    if not issuer:
        return False
    # A mention of another firm in the body, or conflicting security codes,
    # must never establish the issuer of the document.
    header = "".join(text[:600].split())
    codes = re.findall(r"(?:证券|股票)代码[:：]?(\d{6})(?!\d)", header)
    return (not set(codes).difference({code})
            and re.match(r"^\d{0,3}" + re.escape(title), header) is not None)


def announcement_excerpt(url: str, code: str, name: str, *, index_title: str = "") -> dict:
    """Read a bounded excerpt only from a validated official PDF URL.

    Caller supplies a killable deadline. No redirects, unlimited reads, or
    scanned-document guesses; an excerpt is explicitly not a full review.
    """
    import requests
    from pypdf import PdfReader

    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in {
        "static.cninfo.com.cn", "www.cninfo.com.cn", "www.hkexnews.hk", "www.sse.com.cn", SZSE_ANNOUNCEMENT_HOST
    } or parsed.username or parsed.password or parsed.port not in (None, 443):
        raise AnnouncementEvidenceError("untrusted_announcement_document")
    if parsed.hostname == "www.sse.com.cn" and (
        not re.fullmatch(r"6[0-9]{5}", code) or not _SSE_DOCUMENT.fullmatch(parsed.path)
        or parsed.query or parsed.fragment
    ):
        raise AnnouncementEvidenceError("untrusted_announcement_document")
    if parsed.hostname == SZSE_ANNOUNCEMENT_HOST and (
        not _SZSE_PDF_PATH.fullmatch(parsed.path) or parsed.query or parsed.fragment
    ):
        raise AnnouncementEvidenceError("untrusted_announcement_document")
    record_isolated_phase("official_request_started")
    timeout = (4, 4) if parsed.hostname == SZSE_ANNOUNCEMENT_HOST else (1.5, 2)
    with requests.get(url, stream=True, timeout=timeout, allow_redirects=False) as response:
        data = _official_body(response, "document")
        if not data.startswith(b"%PDF"):
            raise AnnouncementEvidenceError("announcement_not_pdf")
    record_isolated_phase("official_pdf_parse_started")
    reader = PdfReader(io.BytesIO(data))
    pages = list(islice(reader.pages, 3))
    record_isolated_phase("official_pdf_parse_completed")
    record_isolated_phase("official_pdf_text_started")
    collection = next((declared for page in pages
                       if (declared := _adobe_cid_without_unicode(page))), None)
    if collection:
        text = _adobe_cid_excerpt(bytes(data))
        text_extractor = f"pdfminer.six_adobe_{collection.lower()}"
    else:
        text = "\n".join((page.extract_text() or "")[:10000] for page in pages)
        text_extractor = "pypdf"
    record_isolated_phase("official_pdf_text_completed")
    compact = "".join(text.split())
    evidence = {"document_source": url, "document_sha256": hashlib.sha256(data).hexdigest(),
                "document_bytes": len(data), "extracted_characters": len(compact),
                "header_excerpt": text[:1600], "text_extractor": text_extractor}
    identity = code[2:] if code.startswith("HK") else code
    identity_present = bool(re.search(
        rf"(?<![A-Za-z0-9]){re.escape(identity)}(?![A-Za-z0-9])", compact
    )) or bool(name and name in compact)
    if parsed.hostname == "www.sse.com.cn":
        identity_present = set(re.findall(r"(?:证券|股票)代码[:：]?([0-9]{6})(?![0-9])", compact[:600])) == {code}
    if code.startswith("HK") and re.fullmatch(r"[0-9]{5}", identity):
        # HK issuer headers commonly omit leading zeroes. PDF embedded fonts
        # can corrupt the surrounding label, so admit a short code-only header
        # line, never an arbitrary number inside prose, a price or a date.
        short_code = str(int(identity))
        header_code = re.compile(
            rf"[^0-9\u4e00-\u9fff]{{0,24}}(?<![A-Za-z0-9])0*{short_code}"
            rf"(?![A-Za-z0-9])[^0-9A-Za-z\u4e00-\u9fff]{{0,8}}"
        )
        identity_present = identity_present or any(
            header_code.fullmatch(line.strip()) for line in text[:1600].splitlines()
            if not re.search(r"[A-Za-z]{2,}", line)
        )
        # A labelled issuer header is also unambiguous when its code omits
        # leading zeroes; never admit an arbitrary number in body prose.
        labelled_code = re.compile(
            rf"(?m)^[ \t]*\(?[ \t]*(?:股份|股票)[ \t]*代[號号码碼][ \t]*:?[ \t]*"
            rf"0{{0,{5 - len(short_code)}}}{short_code}(?:\.HK)?(?![A-Za-z0-9.])", re.IGNORECASE
        )
        identity_present = identity_present or bool(labelled_code.search(
            unicodedata.normalize("NFKC", text[:1600])))
    if len(compact) < 80:
        raise AnnouncementEvidenceError("announcement_document_text_missing", evidence)
    if not identity_present and not _issuer_title_matches_header(index_title, text, code):
        raise AnnouncementEvidenceError("announcement_document_identity_mismatch", evidence)
    return {"excerpt": text[:2000], "document_source": url,
            "extraction": "official_pdf_first_three_pages", "document_bytes": len(data),
            "text_extractor": text_extractor, "document_sha256": evidence["document_sha256"],
            "content_reviewed": False, "body_excerpt_available": True}


_SSE_DOCUMENT = re.compile(r"/disclosure/listedinfo/announcement/(?:c/)?(?:new/)?(\d{4}-\d{2}-\d{2})/[\w.-]+\.pdf", re.I)
_HK_DOCUMENT = re.compile(r"/listedco/listconews/sehk/\d{4}/\d{4}/\d+(?:_[ce])?\.pdf", re.I)


def _exchange_json(url, params, referer, *, callback=False):
    import requests

    record_isolated_phase("official_request_started")
    with requests.get(url, params=params, headers={"Referer": referer}, stream=True,
                      timeout=(2, 3), allow_redirects=False) as response:
        raw = _official_body(response, "index").decode("utf-8-sig").strip()
    if callback:
        wrapped = re.fullmatch(r"callback\((.*)\);?", raw, re.S)
        if wrapped:
            raw = wrapped[1]
    return json.loads(raw)


def _hkex_stock_id(payload, target):
    rows = payload.get("stockInfo") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        record_isolated_phase("hkex_missing_stock_info")
        raise AnnouncementEvidenceError("announcement_hkex_prefix_schema")
    if rows and not any(isinstance(row, dict) and any(k in row for k in ("c", "stockCode", "STOCK_CODE"))
                        for row in rows):
        record_isolated_phase("hkex_missing_stock_code")
        raise AnnouncementEvidenceError("announcement_hkex_prefix_schema")
    ids = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_codes = [str(row[key]).strip() for key in ("c", "stockCode", "STOCK_CODE") if key in row]
        codes = {value.zfill(5) if re.fullmatch(r"[0-9]{1,5}", value) else "" for value in raw_codes}
        if target not in codes:
            continue
        identifiers = {str(row[key]).strip() for key in ("i", "stockId", "STOCK_ID") if key in row}
        if codes != {target} or len(identifiers) != 1:
            raise AnnouncementEvidenceError("announcement_hkex_identity_invalid")
        ids.update(identifiers)
    if len(ids) != 1 or not re.fullmatch(r"[1-9][0-9]*", next(iter(ids))):
        raise AnnouncementEvidenceError("announcement_issuer_not_found")
    return ids.pop()


def hkex_active_directory():
    """Cache only official code and identifier aliases, retaining conflicts."""
    record_isolated_phase("hkex_active_list")
    data = _exchange_json("https://www1.hkexnews.hk/ncms/script/eds/activestock_sehk_c.json",
                          {}, "https://www1.hkexnews.hk/search/titlesearch.xhtml?lang=zh")
    rows = data.get("stockInfo") if isinstance(data, dict) else data
    directory = {}
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            identity = {k: row[k] for k in ("c", "stockCode", "STOCK_CODE", "i", "stockId", "STOCK_ID")
                        if k in row}
            for key in ("c", "stockCode", "STOCK_CODE"):
                value = str(identity.get(key, "")).strip()
                if re.fullmatch(r"[0-9]{1,5}", value):
                    directory.setdefault(value.zfill(5), []).append(identity)
    if not directory:
        raise AnnouncementEvidenceError("announcement_hkex_prefix_schema")
    return directory


def _hkex_issuer(target, root, referer, *, prefix_only=False):
    import requests

    try:
        record_isolated_phase("hkex_prefix")
        prefix = _exchange_json(root + "prefix.do", {
            "callback": "callback", "lang": "ZH", "type": "A", "name": target, "market": "SEHK"
        }, referer, callback=True)
        return _hkex_stock_id(prefix, target)
    except AnnouncementEvidenceError as exc:
        if exc.error_class != "announcement_hkex_prefix_schema":
            raise
    except (requests.Timeout, requests.ConnectionError, json.JSONDecodeError):
        pass
    if prefix_only:
        raise AnnouncementEvidenceError("announcement_hkex_prefix_unavailable")
    return _hkex_stock_id(hkex_active_directory().get(target, []), target)


def exchange_announcement_index(code: str, now: datetime, max_age_days: int, *, hk_directory=None) -> dict:
    """Direct first-page fallback. Never infer HKEX's internal stock ID from a ticker."""
    start = (now - timedelta(days=max_age_days)).date()
    end = now.date()
    rows = []
    if re.fullmatch(r"HK[0-9]{5}", code):
        target = code[2:]
        root = "https://www1.hkexnews.hk/search/"
        referer = root + "titlesearch.xhtml?lang=zh"
        if hk_directory is None:
            stock_id = _hkex_issuer(target, root, referer)
        elif target in hk_directory:
            stock_id = _hkex_stock_id(hk_directory[target], target)
        else:
            stock_id = _hkex_issuer(target, root, referer, prefix_only=True)
        record_isolated_phase("hkex_title_search")
        url = root + "titleSearchServlet.do"
        page = _exchange_json(url, {
            "sortDir": "0", "sortByOptions": "DateTime", "category": "0", "market": "SEHK",
            "stockId": stock_id, "documentType": "-1", "from": start.strftime("%Y%m%d"),
            "to": end.strftime("%Y%m%d"), "title": "", "searchType": "1", "lang": "ZH", "rowRange": "30",
        }, referer)
        if not isinstance(page, dict) or "result" not in page:
            record_isolated_phase("hkex_missing_result")
            raise AnnouncementEvidenceError("announcement_hkex_index_schema")
        if "recordCnt" not in page:
            record_isolated_phase("hkex_missing_count")
            raise AnnouncementEvidenceError("announcement_hkex_index_schema")
        entries = json.loads(page["result"]) if isinstance(page["result"], str) else page["result"]
        total = page["recordCnt"]
        if not isinstance(entries, list):
            raise AnnouncementEvidenceError("announcement_hkex_index_schema")
        for item in entries:
            if not isinstance(item, dict) or not isinstance(item.get("FILE_LINK"), str):
                continue
            path = item["FILE_LINK"]
            ticker = str(item.get("STOCK_CODE", "")).strip()
            if (not _HK_DOCUMENT.fullmatch(path) or not re.fullmatch(r"[0-9]{1,5}", ticker)
                    or ticker.zfill(5) != target):
                continue
            try:
                stamp = datetime.strptime(str(item.get("DATE_TIME", "")).strip(), "%d/%m/%Y %H:%M")
            except ValueError:
                continue
            if (start <= stamp.date() <= end and stamp <= now.replace(tzinfo=None)
                    and f"/{stamp:%Y/%m%d}/" in path and item.get("TITLE")):
                rows.append({"代码": target, "公告标题": item["TITLE"], "公告时间": stamp.isoformat(),
                             "公告链接": "https://www.hkexnews.hk" + path})
    elif re.fullmatch(r"6[0-9]{5}", code):
        url = "https://query.sse.com.cn/security/stock/queryCompanyBulletinNew.do"
        page = _exchange_json(url, {
            "productId": code, "reportType": "ALL", "securityType": "0101,120100,020100,020200,120200",
            "beginDate": start.isoformat(), "endDate": end.isoformat(), "isPagination": "true",
            "pageHelp.pageSize": 30, "pageHelp.pageNo": 1, "pageHelp.beginPage": 1, "pageHelp.endPage": 1,
        }, "https://www.sse.com.cn/disclosure/listedinfo/announcement/")
        total = page["pageHelp"]["total"]
        entries = page["result"]
        for item in entries:
            path = item.get("URL", "")
            match = _SSE_DOCUMENT.fullmatch(path)
            if not match or item.get("SECURITY_CODE") != code or not item.get("TITLE"):
                continue
            day = datetime.fromisoformat(item["SSEDATE"]).date()
            if start <= day <= end and match[1] == day.isoformat():
                rows.append({"代码": code, "公告标题": item["TITLE"], "公告时间": day.isoformat(),
                             "公告链接": "https://www.sse.com.cn" + path})
    else:
        raise AnnouncementEvidenceError("announcement_query_identity_invalid")
    if isinstance(total, str) and re.fullmatch(r"[0-9]{1,10}", total):
        total = int(total)
    if (not isinstance(entries, list) or type(total) is not int or total < 0 or len(entries) > min(total, 30)
            or (total and not rows)):
        raise AnnouncementEvidenceError("announcement_index_invalid_payload")
    return {"rows": rows, "query": {"source": url, "symbol": code, "from": start.isoformat(),
            "to": end.isoformat(), "page": 1, "page_size": 30, "total_announcements": total,
            "returned_rows": len(rows), "has_more": total > len(entries), "coverage": "latest_page_sample"}}
