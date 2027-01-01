"""Bounded exchange-calendar compatibility for releases predating SSE notices."""
from datetime import date
from functools import lru_cache


@lru_cache(maxsize=1)
def _shanghai_2027():
    import pandas as pd
    from exchange_calendars.exchange_calendar_xshg import XSHGExchangeCalendar

    # Shanghai Stock Exchange 2026-12-23, weekday closures only.
    # https://www.sse.com.cn/disclosure/announcement/general/c/c_20261223_10841920.shtml
    holidays = pd.to_datetime([
        "2027-01-01", "2027-02-05", "2027-02-08", "2027-02-09", "2027-02-10",
        "2027-02-11", "2027-02-12", "2027-04-05", "2027-05-03", "2027-05-04",
        "2027-05-05", "2027-06-09", "2027-09-15", "2027-10-01", "2027-10-04",
        "2027-10-05", "2027-10-06", "2027-10-07",
    ])

    class ExtendedShanghai(XSHGExchangeCalendar):
        @classmethod
        def precomputed_holidays(cls):
            return super().precomputed_holidays().union(holidays)

    # Include the previous year so the first pre-open resolves to Dec 31.
    return ExtendedShanghai(start="2026-01-01", end="2027-12-31")


def calendar_for_day(cal, day: date):
    """Prefer the installed calendar. Never extend another market or unknown year."""
    if (day.year == 2027 and getattr(cal, "name", None) == "XSHG"
            and cal.last_session.date() < date(2027, 1, 1)):
        return _shanghai_2027()
    return cal
