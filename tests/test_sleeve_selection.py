"""Pure-selection tests for the migrated sleeves."""

from __future__ import annotations

import mongomock
import pandas as pd

from sleeve import dividend_lowturn as dividend
from sleeve import quality_lowrisk as quality


def test_quality_rank_and_versioned_ids():
    panel = pd.DataFrame(
        {
            "symbol": list("ABCDEF"),
            "rev_yoy": [10.0, 5.0, 1.0, -1.0, 8.0, 3.0],
            "rev_yoy_std": [1.0, 2.0, 3.0, 4.0, 1.0, 2.0],
            "roe": [10.0, 9.0, 8.0, 7.0, 6.0, 5.0],
            "volatility_20d": [0.1, 0.2, 0.3, 0.4, 0.1, 0.2],
            "turnover_20d": [1.0, 2.0, 3.0, 4.0, 1.0, 2.0],
        }
    )
    pool = quality.pool_of(panel)
    # rev_yoy > 0 excludes D; median std=2 keeps A,B,E,F; median roe=7.5
    # keeps A,B,C; the intersection is A,B.
    assert set(pool.symbol) == {"A", "B"}
    ranked = quality.rank_pool(pool)
    assert len(ranked) == len(pool)

    assert quality.record_id("20240102", "fm1") == "quality_lowrisk_v1:20240102"
    assert quality.record_id("20240102", "fm2") == "quality_lowrisk_v1:fm2:20240102"
    assert quality.model_id_for("fm1") == "sleeve-quality-lowrisk-v1"
    assert quality.model_id_for("fm2") == "sleeve-quality-lowrisk-v2"


def test_dividend_select_prefers_high_yield_low_turnover():
    db = mongomock.MongoClient().db
    rows = []
    for index in range(30):
        rows.append(
            {
                "ts_code": f"{index:06d}.SZ",
                "trade_date": "20240102",
                "dv_ttm": 1.0 + index,
                "turnover_rate": 30.0 - index,
            }
        )
    db["financial_daily_basic"].insert_many(rows)

    candidates, top = dividend.select(
        db, "20240102", members=[row["ts_code"] for row in rows]
    )

    assert len(candidates) == 30
    assert top is not None
    assert len(top) == dividend.TOP_N
    # Highest dividend and lowest turnover both point at the last row.
    assert "000029.SZ" in set(top.symbol)
