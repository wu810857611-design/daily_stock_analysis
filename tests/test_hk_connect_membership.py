from datetime import date
from io import BytesIO

from openpyxl import Workbook
import pytest

from src.services.hk_connect_membership import parse_membership


@pytest.mark.parametrize("fault", ["", "partial", "older", "future", "sz_only", "truncated", "duplicate"])
def test_official_eligible_stock_roster(fault):
    day = date(2026, 11, 25)
    codes = ["00123", "02800"]
    rows = [{"SECURITY_CODE": code, "SECURITY_TYPE": kind, "UPDATE_DATE": day.isoformat(),
             "TRADE_FLAG": "1"} for code, kind in zip(codes, ["股票", "ETF"])]
    sh = {"result": rows, "pageHelp": {"pageCount": 1, "pageNo": 1, "total": len(rows)}}
    sz = [{"data": [{"zqdm": c} for c in codes], "metadata": {"name": "港股通标的证券名单",
           "tabkey": "tab1", "catalogid": "SGT_GGTBDQD", "subname": day.isoformat(),
           "recordcount": len(codes)}}]
    if fault == "partial":
        sh["pageHelp"]["pageCount"] = 2
    if fault == "older":
        rows[0]["UPDATE_DATE"] = "2026-11-24"
    if fault == "future":
        sz[0]["metadata"]["subname"] = "2026-11-26"
    if fault == "sz_only":
        codes[0] = sz[0]["data"][0]["zqdm"] = "00999"
    if fault == "truncated":
        codes.pop()
    if fault == "duplicate":
        codes[1] = codes[0]
    book = Workbook()
    book.active.title = "港股通标的证券名单"
    book.active.append(["证券代码", "中文简称", "英文简称"])
    for code in codes:
        book.active.append([code, "中文", "EN"])
    stream = BytesIO()
    book.save(stream)
    if fault:
        with pytest.raises(ValueError):
            parse_membership(sh, sz, stream.getvalue(), day)
    else:
        assert parse_membership(sh, sz, stream.getvalue(), day) == {"HK00123"}


def test_alternate_published_table_requires_complete_same_day_cross_check():
    day = date(2026, 12, 29)
    page = """更新日期：2026-12-29<table>
    <tr><th>证券代码</th><th>英文简称</th><th>中文简称(参考)</th><th>品种</th></tr>
    <tr><td>01440</td><td>SH</td><td>公司</td><td>股票</td></tr>
    <tr><td>02800</td><td>ETF</td><td>基金</td><td>ETF</td></tr></table>"""
    sz = [{"data": [{"zqdm": c} for c in ["01440", "02800"]], "metadata": {
        "tabkey": "tab1", "catalogid": "SGT_GGTBDQD", "subname": day.isoformat(), "recordcount": 2}}]
    assert parse_membership(page.encode(), sz, None, day) == {"HK01440"}
    for bad in [page.replace("12-29", "12-28"), page.replace("01440", "02963"),
                page.replace("股票", "?"), page.split("<tr><td>02800")[0]]:
        with pytest.raises(ValueError):
            parse_membership(bad.encode(), sz, None, day)
    sz[0]["data"].pop()
    with pytest.raises(ValueError):
        parse_membership(page.encode(), sz, None, day)
