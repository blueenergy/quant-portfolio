"""Trading calendar and PIT index membership for sleeves.

The old sleeves used ``stock_scores.distinct("score_date")`` as the calendar
and ``stock_scores.index_codes`` as the universe. Both are scoring-service
derivatives. This module reads the raw authorities instead:

* ``quant_data.trade_calendar`` (field ``trade_date``) ∩ ``volume_price``
  dates for the calendar;
* ``quant_data.index_constituents`` for point-in-time members, using
  ``portfolio.construction.load_index_universe_symbols_asof`` — the existing
  both-date rule (weight and update dates at/before the as-of date).
"""
from __future__ import annotations

from typing import Any, List, Sequence

import pandas as pd

from portfolio.calendar import normalize_date
from portfolio.construction import load_index_universe_symbols_asof

CALENDAR_COLLECTION = "trade_calendar"
PRICES_COLLECTION = "volume_price"
CONSTITUENTS_COLLECTION = "index_constituents"


def load_trade_dates(data_db: Any, start_date: str, end_date: str) -> List[str]:
    """Open SSE sessions in the window that also have ``volume_price`` rows."""
    calendar = data_db[CALENDAR_COLLECTION].distinct(
        "trade_date",
        {
            "exchange": "SSE",
            "is_open": {"$in": [1, "1"]},
            "trade_date": {"$gte": start_date, "$lte": end_date},
        },
    )
    prices = data_db[PRICES_COLLECTION].distinct(
        "trade_date",
        {"trade_date": {"$gte": start_date, "$lte": end_date}},
    )
    calendar_dates = {normalize_date(day) for day in calendar if normalize_date(day)}
    price_dates = {normalize_date(day) for day in prices if normalize_date(day)}
    if not calendar_dates:
        raise ValueError(
            f"trade_calendar returned no open SSE dates in {start_date}..{end_date}"
        )
    return sorted(calendar_dates & price_dates)


def trading_calendar(data_db: Any) -> List[str]:
    """All locally available open sessions, ascending."""
    return load_trade_dates(data_db, "19900101", "20991231")


def load_pit_members(data_db: Any, index_code: str, as_of: str) -> List[str]:
    """PIT members of ``index_code`` on ``as_of`` (both-date snapshot rule)."""
    return load_index_universe_symbols_asof(data_db, index_code, as_of)


def membership_frame(
    data_db: Any,
    index_code: str,
    dates: Sequence[str],
) -> pd.DataFrame:
    """Long ``(score_date, symbol)`` frame for the given dates."""
    rows = [
        (date, symbol)
        for date in dates
        for symbol in load_pit_members(data_db, index_code, date)
    ]
    return pd.DataFrame(rows, columns=["score_date", "symbol"])


def grid_of(cal: Sequence[str], start: str, end: str, step: int) -> List[str]:
    """Every ``step``-th trading day in ``[start, end]``."""
    return [date for date in cal if start <= date <= end][:: max(1, step)]


__all__ = [
    "CALENDAR_COLLECTION",
    "CONSTITUENTS_COLLECTION",
    "PRICES_COLLECTION",
    "grid_of",
    "load_pit_members",
    "load_trade_dates",
    "membership_frame",
    "trading_calendar",
]
