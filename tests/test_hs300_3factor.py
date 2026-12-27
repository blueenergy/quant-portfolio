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
