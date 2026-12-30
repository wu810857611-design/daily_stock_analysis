"""Current southbound stock eligibility from the Shanghai and Shenzhen exchanges."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from io import BytesIO
import re

import requests


SOURCE = "sse.szse.eligible_stocks"
SZ_PARAMS = {"CATALOGID": "SGT_GGTBDQD", "TABKEY": "tab1"}


def _fetch(url, params, referer, *, binary=False):
    # Retry only the failed leg. Do not accept a stale date or partial roster.
    for attempt in range(2):
        try:
            response = requests.get(url, params=params, headers={"Referer": referer},
                                    timeout=(3, 6), allow_redirects=False)
            break
        except (requests.ConnectionError, requests.Timeout):
            if attempt:
                raise
    response.raise_for_status()
    if response.status_code != 200:
        raise ValueError("unexpected roster response")
    return response.content if binary else response.json()


def parse_membership(shanghai, shenzhen, workbook: bytes | None, trade_date: date) -> set[str]:
    """Accept a complete same-day roster; Shenzhen's export lacks security types."""
    day = trade_date.isoformat()
    table, = (item for item in shenzhen if item["metadata"]["tabkey"] == "tab1")
    meta = table["metadata"]
    if meta["catalogid"] != SZ_PARAMS["CATALOGID"] or meta["subname"] != day:
        raise ValueError("Shenzhen eligible list date or catalog mismatch")
    first_page = [row["zqdm"] for row in table["data"]]
    try:
        codes = first_page if workbook is None else _export_codes(meta, workbook)
    except ImportError:
        # A complete JSON roster can stand alone, a truncated page cannot.
        codes = first_page
    if (not first_page or len(codes) != meta["recordcount"] or len(codes) != len(set(codes))
            or codes[:len(first_page)] != first_page):
        raise ValueError("incomplete Shenzhen eligible list")
    kinds = (_published_types(shanghai, trade_date, codes) if isinstance(shanghai, bytes)
             else _security_types(shanghai, day))
    if not set(codes).issubset(kinds):
        raise ValueError("missing security type for Shenzhen-only constituent")
    stocks = {"HK" + code for code, kind in kinds.items() if kind == "股票"}
    if not stocks:
        raise ValueError("empty eligible stock list")
    return stocks


def _security_types(shanghai, day):
    rows = shanghai["result"]
    page = shanghai["pageHelp"]
    if not rows or page["pageCount"] != 1 or page["pageNo"] != 1 or page["total"] != len(rows):
        raise ValueError("incomplete Shanghai eligible list")
    kinds = {}
    for row in rows:
        code = row["SECURITY_CODE"]
        kind = row["SECURITY_TYPE"]
        if (row["UPDATE_DATE"] != day or row["TRADE_FLAG"] != "1" or
                not re.fullmatch(r"[0-9]{5}", code) or code in kinds or kind not in {"股票", "ETF"}):
            raise ValueError("unverified Shanghai eligible security")
        kinds[code] = kind
    return kinds


def _export_codes(meta, workbook):
    from openpyxl import load_workbook

    book = load_workbook(BytesIO(workbook), read_only=True)
    try:
        sheet = book[meta["name"]]
        # The published XLSX sometimes declares its used range as A1 only.
        sheet.reset_dimensions()
        values = iter(sheet.values)
        if next(values)[:3] != ("证券代码", "中文简称", "英文简称"):
            raise ValueError("Shenzhen eligible list schema mismatch")
        codes = [row[0] for row in values]
    finally:
        book.close()
    return codes


def _published_types(page, trade_date, sz_codes):
    """Accept the exchange's published table only if both stock lists agree in full."""
    from lxml import html

    document = html.fromstring(page.decode("utf-8-sig"))
    dates = set(re.findall(r"更新日期[：:]\s*(\d{4}-\d{2}-\d{2})", document.text_content()))
    if dates != {trade_date.isoformat()}:
        raise ValueError("unverified published list date")
    for table in document.xpath("//table"):
        rows = [["".join(cell.text_content().split()) for cell in tr.xpath("./th|./td")]
                for tr in table.xpath(".//tr")]
        if not rows or rows[0] != ["证券代码", "英文简称", "中文简称(参考)", "品种"]:
            continue
        kinds = {}
        for row in rows[1:]:
            if (len(row) != 4 or not re.fullmatch(r"[0-9]{5}", row[0]) or row[0] in kinds
                    or row[3] not in {"股票", "ETF"}):
                raise ValueError("invalid published list row")
            kinds[row[0]] = row[3]
        if set(kinds) != set(sz_codes):
            raise ValueError("published lists disagree")
        return kinds
    raise ValueError("published list unavailable")


def load_membership(trade_date: date) -> set[str]:
    sse = "https://www.sse.com.cn/services/hkexsc/disclo/eligible/"
    szse = "https://www.szse.cn/szhk/hkbussiness/underlylist/"
    endpoint = "https://www.szse.cn/api/report/ShowReport"
    with ThreadPoolExecutor(max_workers=3) as pool:
        shanghai = pool.submit(_fetch, "https://query.sse.com.cn/commonQuery.do", {
            "sqlId": "COMMON_SSE_JYFW_HGT_XXPL_BDZQQD_L", "isPagination": "true",
            "pageHelp.pageSize": 1000, "pageHelp.pageNo": 1}, sse)
        shenzhen = pool.submit(_fetch, endpoint + "/data", {**SZ_PARAMS, "SHOWTYPE": "JSON", "PAGESIZE": 1000,
                                                            "PAGENO": 1}, szse)
        workbook = pool.submit(_fetch, endpoint, {**SZ_PARAMS, "SHOWTYPE": "xlsx"}, szse, binary=True)
        sz = shenzhen.result()
        try:
            sh = shanghai.result()
        except requests.RequestException:
            # Keep the same date/count/type gates on an independent public
            # exchange host. An incomplete rendered page must not shrink coverage.
            sh = _fetch("https://star.sse.com.cn/services/hkexsc/disclo/eligible/", {}, sse, binary=True)
        try:
            binary = workbook.result()
        except requests.RequestException:
            # parse_membership requires JSON row count == declared total.
            binary = None
        return parse_membership(sh, sz, binary, trade_date)
