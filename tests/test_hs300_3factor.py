"""Selection tests for the hs300 3-factor sleeve."""

from __future__ import annotations

import numpy as np
import mongomock
import pandas as pd

from sleeve import hs300_3factor as hs


def _synthetic_history(n: int = 300) -> pd.DataFrame:
    dates = pd.date_range("2024-01-01", periods=n, freq="B").strftime("%Y%m%d")
    close = 100.0 * (1.001 ** np.arange(n))
    high = close * 1.01
    return pd.DataFrame({"trade_date": dates, "high": high, "close": close})


def test_compute_symbol_factors_shapes():
    frame = _synthetic_history(300)
    out = hs.compute_symbol_factors(frame)
    assert len(out) == 300
    # The last row has all three factors defined after a 300-session history.
    last = out.iloc[-1]
    assert np.isfinite(last["ma120_20d_slope"])
    assert np.isfinite(last["vol90"])
    assert np.isfinite(last["dist_high250"])
    # vol90 is a return std of a geometric series: small but positive.
    assert last["vol90"] > 0
    # A monotonically rising series sits at its 250d high -> distance ~ 0.
    assert last["dist_high250"] <= 0.01


def test_composite_flips_volatility():
    frame = pd.DataFrame(
        {
            "ma120_20d_slope": [0.1, 0.1, 0.1],
            "vol90": [0.1, 0.3, 0.5],
            "dist_high250": [-0.01, -0.01, -0.01],
        }
    )
    score = hs.composite_score(frame)
    # Higher volatility is worse: the low-vol row must score highest.
    assert score.iloc[0] > score.iloc[1] > score.iloc[2]


def test_select_ranks_members_by_composite():
    db = mongomock.MongoClient().db
    # 8 symbols so top_n is satisfied; one with a much stronger trend.
    dates = pd.date_range("2024-01-01", periods=300, freq="B").strftime("%Y%m%d")
    symbols = [f"{i:06d}.SZ" for i in range(1, 9)]
    for i, symbol in enumerate(symbols):
        if i == 7:
            # strongest trend, low noise -> tops slope, low-vol and distance factors
            close = 100.0 * (1.002) ** np.arange(300)
            high = close * 1.005
        else:
            # flat noise around 100 -> middling, and each differs by phase
            rng = np.random.default_rng(i)
            close = 100.0 + np.cumsum(rng.normal(0.0, 0.5, 300))
            high = close * 1.02
        rows = [
            {
                "symbol": symbol,
                "trade_date": day,
                "open": float(close[j]),
                "high": float(high[j]),
                "low": float(close[j] * 0.99),
                "close": float(close[j]),
            }
            for j, day in enumerate(dates)
        ]
        db["volume_price"].insert_many(rows)

    db["index_constituents"].insert_many(
        [
            {
                "index_code": "hs300",
                "weight_trade_date": "20240101",
                "update_date": "20240101",
                "symbol": symbol,
            }
            for symbol in symbols
        ]
    )

    date = dates[-1]
    candidates, top = hs.select(db, date, members=symbols)
    assert len(candidates) == 8
    assert top is not None
    assert len(top) == 8
    # The strongest-trend symbol must rank first.
    assert top.iloc[0]["symbol"] == symbols[-1]


# ---- conditional (event-driven) sleeve -------------------------------------

from sleeve import hs300_3factor_conditional as cond


def _panel_for(symbol, slope, dist, vol, open_, high, close):
    return pd.DataFrame(
        [
            {
                "symbol": symbol,
                "ma120_20d_slope": slope,
                "dist_high250": dist,
                "vol90": vol,
                "open": open_,
                "high": high,
                "close": close,
                "trade_date": "20250106",
            }
        ]
    )


def test_update_state_new_buy_at_next_open():
    # First run: no previous record -> candidate fills the empty slots.
    panel = _panel_for("A", 0.01, -0.01, 0.2, 100.0, 101.0, 100.5)
    state = cond.update_state(None, "20250106", panel)
    assert state["holdings"] == ["A"]
    assert state["new_buys"] == ["A"]
    assert state["positions"] == {}  # bought at next open; no cost basis yet


def test_update_state_books_new_buy_at_open():
    prev = {
        "holdings": ["A"],
        "positions": {},
        "new_buys": ["A"],
    }
    panel = _panel_for("A", 0.01, -0.01, 0.2, 100.0, 101.0, 100.5)
    state = cond.update_state(prev, "20250107", panel)
    assert "A" in state["positions"]
    assert state["positions"]["A"]["buy_price"] == 100.0
    assert state["positions"]["A"]["days_held"] == 0
    assert state["holdings"] == ["A"]


def test_update_state_take_profit_on_high_touch():
    prev = {
        "holdings": ["A"],
        "positions": {"A": {"buy_price": 100.0, "buy_date": "20250106", "days_held": 1}},
    }
    # high 109.5 >= 100 * 1.09 -> take profit sells A; then a candidate B fills.
    panel = pd.DataFrame(
        [
            {"symbol": "A", "ma120_20d_slope": 0.01, "dist_high250": -0.01, "vol90": 0.2,
             "open": 100.0, "high": 109.5, "close": 108.0, "trade_date": "20250107"},
            {"symbol": "B", "ma120_20d_slope": 0.01, "dist_high250": -0.03, "vol90": 0.3,
             "open": 50.0, "high": 51.0, "close": 50.5, "trade_date": "20250107"},
        ]
    )
    state = cond.update_state(prev, "20250107", panel)
    assert "A" not in state["positions"]
    assert state["new_buys"] == ["B"]


def test_update_state_max_hold_and_slope_exit():
    prev = {
        "holdings": ["A", "B"],
        "positions": {
            "A": {"buy_price": 100.0, "buy_date": "20250106", "days_held": 29},
            "B": {"buy_price": 50.0, "buy_date": "20250106", "days_held": 5},
        },
    }
    panel = pd.DataFrame(
        [
            {"symbol": "A", "ma120_20d_slope": 0.01, "dist_high250": -0.01, "vol90": 0.2,
             "open": 100.0, "high": 101.0, "close": 100.0, "trade_date": "20250107"},
            {"symbol": "B", "ma120_20d_slope": -0.002, "dist_high250": -0.01, "vol90": 0.3,
             "open": 50.0, "high": 51.0, "close": 50.0, "trade_date": "20250107"},
        ]
    )
    state = cond.update_state(prev, "20250107", panel)
    # A hits 30 days held (29 -> 30), B hits slope <= -0.0015; both sold.
    assert state["positions"] == {}


def test_update_state_buy_filters_and_vol_ranking():
    prev = None
    rows = [
        {"symbol": "LOWVOL", "ma120_20d_slope": 0.005, "dist_high250": -0.05, "vol90": 0.1,
         "open": 10.0, "high": 11.0, "close": 10.5, "trade_date": "20250107"},
        {"symbol": "HIVOL", "ma120_20d_slope": 0.005, "dist_high250": -0.05, "vol90": 0.5,
         "open": 10.0, "high": 11.0, "close": 10.5, "trade_date": "20250107"},
        {"symbol": "NOSLOPE", "ma120_20d_slope": 0.001, "dist_high250": -0.05, "vol90": 0.1,
         "open": 10.0, "high": 11.0, "close": 10.5, "trade_date": "20250107"},
        {"symbol": "NODIST", "ma120_20d_slope": 0.005, "dist_high250": -0.3, "vol90": 0.1,
         "open": 10.0, "high": 11.0, "close": 10.5, "trade_date": "20250107"},
    ]
    panel = pd.DataFrame(rows)
    state = cond.update_state(prev, "20250107", panel)
    assert state["new_buys"] == ["LOWVOL", "HIVOL"]  # filtered + vol ascending
