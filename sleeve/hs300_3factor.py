"""``hs300_3factor`` — three-factor hs300 sleeve (price-only, no panel).

Factors (all strictly backward from the signal date, on hfq prices):

* ``ma120_20d_slope = MA120[t] / MA120[t-20] - 1``   — higher is better
* ``vol90 = std(daily returns over 90 sessions)``     — lower is better
* ``dist_high250 = close / rolling250max(high) - 1``  — higher is better

Composite: cross-sectional percentile rank of each factor within the PIT
hs300 members on the signal date, vol90 flipped (``1 - rank``), equal-weighted
mean of the available ranks. Top 8 equal weight, next-open execution.

The sleeve publishes a single ranking (``model_id = sleeve-hs300-3f-v1``) that
two paper activations consume with different rebalance cadences (10d / 20d):
the ranking is daily, the activation's ``rebalance_days`` decides when the
book actually rotates.

Universe is point-in-time hs300 (``index_constituents`` both-date rule) via
``sleeve.universe``; prices are hfq (``stock_adj_factor`` + ``apply_adjustment``).
"""
from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd
from pymongo import UpdateOne

from sleeve.universe import load_pit_members

MODEL_ID = "sleeve-hs300-3f-v1"
MODEL_TYPE = "sleeve"
SLEEVE_ID = "hs300_3factor_v1"
TOP_N = 8
UNIVERSE_INDEX = "hs300"

PREDICTIONS_DB = os.getenv("QUANT_ML_DB", "quant_ml")
PREDICTIONS = "model_predictions"
COLLECTION = "sleeve_shadow"

#: Sessions of history needed before the first factor value (250d high window).
WARMUP_SESSIONS = 260
#: Rolling parameters of the three factors.
MA_WINDOW = 120
MA_SLOPE_LAG = 20
VOL_WINDOW = 90
HIGH_WINDOW = 250
#: A factor needs this many observations inside its window to count.
MIN_OBS = {"ma_slope": 120, "vol": 60, "dist": 200}

_FACTOR_COLUMNS = ("ma120_20d_slope", "vol90", "dist_high250")


def _load_symbol_history(
    data_db: Any,
    symbol: str,
    start_date: str,
    end_date: str,
) -> Optional[pd.DataFrame]:
    """hfq open/close history for one symbol in ``[start_date, end_date]``."""
    rows = list(
        data_db["volume_price"]
        .find(
            {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}},
            {"_id": 0, "trade_date": 1, "open": 1, "high": 1, "low": 1, "close": 1},
        )
        .sort("trade_date", 1)
    )
    if not rows:
        return None
    frame = pd.DataFrame(rows).drop_duplicates(subset=["trade_date"], keep="last")
    factors = list(
        data_db["stock_adj_factor"].find(
            {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}},
            {"_id": 0, "trade_date": 1, "adj_factor": 1},
        )
    )
    if factors:
        factor_frame = pd.DataFrame(factors).drop_duplicates(
            subset=["trade_date"], keep="last"
        )
        frame = frame.merge(factor_frame, on="trade_date", how="left")
        frame["adj_factor"] = frame["adj_factor"].ffill().bfill()
    else:
        frame["adj_factor"] = pd.NA
    from stock_data_access.prices import apply_adjustment

    adjusted = apply_adjustment(frame, adjust="hfq")
    adjusted["close"] = pd.to_numeric(adjusted["close"], errors="coerce")
    adjusted["high"] = pd.to_numeric(adjusted["high"], errors="coerce")
    adjusted = adjusted[adjusted["close"] > 0]
    return adjusted[["trade_date", "high", "close"]].reset_index(drop=True)


def compute_symbol_factors(frame: pd.DataFrame) -> pd.DataFrame:
    """Attach the three factor columns to one symbol's date-sorted hfq frame."""
    out = frame.copy()
    close = pd.to_numeric(out["close"], errors="coerce")
    ma = close.rolling(MA_WINDOW, min_periods=MIN_OBS["ma_slope"]).mean()
    out["ma120_20d_slope"] = ma / ma.shift(MA_SLOPE_LAG) - 1.0
    ret = close.pct_change()
    out["vol90"] = ret.rolling(VOL_WINDOW, min_periods=MIN_OBS["vol"]).std(ddof=1)
    high_max = pd.to_numeric(out["high"], errors="coerce").rolling(
        HIGH_WINDOW, min_periods=MIN_OBS["dist"]
    ).max()
    out["dist_high250"] = close / high_max - 1.0
    return out


def composite_score(frame: pd.DataFrame) -> pd.Series:
    """Cross-sectional composite of the three factors on one date.

    Each factor is percentile-ranked across the frame; ``vol90`` is flipped so
    lower volatility scores higher. The mean of available ranks is used; a row
    with no valid factor stays NaN.
    """
    frame = frame.copy()
    for column in _FACTOR_COLUMNS:
        frame[column] = pd.to_numeric(frame.get(column), errors="coerce")
    ranks = pd.DataFrame(index=frame.index)
    ranks["slope"] = frame["ma120_20d_slope"].rank(pct=True)
    ranks["vol_inv"] = 1.0 - frame["vol90"].rank(pct=True)
    ranks["dist"] = frame["dist_high250"].rank(pct=True)
    return ranks.mean(axis=1)


def select(
    data_db: Any,
    date: str,
    members: Optional[Sequence[str]] = None,
):
    """Return ``(candidates, top)`` for one signal date, or ``(empty, None)``."""
    if members is None:
        members = load_pit_members(data_db, UNIVERSE_INDEX, date)
    members = sorted(set(members))
    if not members:
        return pd.DataFrame(), None

    start = _warmup_start(data_db, date)
    frames = []
    for symbol in members:
        try:
            history = _load_symbol_history(data_db, symbol, start, date)
        except Exception:
            history = None
        if history is None or history.empty:
            continue
        history["symbol"] = symbol
        frames.append(history)
    if not frames:
        return pd.DataFrame(), None

    panel = pd.concat(frames, ignore_index=True)
    panel = panel.sort_values(["symbol", "trade_date"]).reset_index(drop=True)
    parts = []
    for symbol, group in panel.groupby("symbol", sort=False):
        part = compute_symbol_factors(group.reset_index(drop=True))
        part["symbol"] = symbol
        parts.append(part)
    panel = pd.concat(parts, ignore_index=True)
    day = panel[panel["trade_date"] == date].copy()
    day["composite_3f"] = composite_score(day)
    day = day.dropna(subset=["composite_3f"])
    if len(day) < TOP_N:
        return day, None
    top = day.nlargest(TOP_N, "composite_3f")
    return day, top


def _warmup_start(data_db: Any, date: str) -> str:
    """Calendar start covering WARMUP_SESSIONS sessions before ``date``."""
    dates = data_db["volume_price"].distinct(
        "trade_date", {"trade_date": {"$lte": date}}
    )
    ordered = sorted(str(item) for item in dates if item)
    if not ordered:
        return date
    index = max(0, len(ordered) - 1 - WARMUP_SESSIONS)
    return ordered[index]


def record_of(date: str, candidates: pd.DataFrame, top: pd.DataFrame) -> dict:
    return {
        "_id": f"{SLEEVE_ID}:{date}",
        "sleeve_id": SLEEVE_ID,
        "rebalance_date": date,
        "universe_index": UNIVERSE_INDEX,
        "universe_source": "index_constituents",
        "holdings": top.sort_values("composite_3f", ascending=False).symbol.tolist(),
        "weights": {
            symbol: round(1.0 / len(top), 6)
            for symbol in top.sort_values("composite_3f", ascending=False).symbol
        },
        "pool_size": int(len(candidates)),
        "diagnostics": {
            "median_composite": float(top["composite_3f"].median()),
            "median_vol90": float(top["vol90"].median()),
        },
        "status": "paper",
    }


def run(
    app_db: Any,
    data_db: Any,
    dates: Sequence[str],
    *,
    dry_run: bool = False,
):
    docs = []
    for date in dates:
        candidates, top = select(data_db, date)
        if top is None:
            continue
        doc = record_of(date, candidates, top)
        if not dry_run:
            app_db[COLLECTION].update_one({"_id": doc["_id"]}, {"$set": doc}, upsert=True)
        docs.append(doc)
    return len(docs), docs


def prediction_ops(records, now=None, trade_date=None):
    stamp = (now or pd.Timestamp.now(tz="UTC")).strftime("%Y-%m-%d %H:%M:%S.%f")
    ops = []
    for record in records:
        n = len(record["holdings"])
        published = trade_date or record["rebalance_date"]
        for rank, symbol in enumerate(record["holdings"]):
            key = {"model_id": MODEL_ID, "trade_date": published, "ts_code": symbol}
            ops.append(
                UpdateOne(
                    key,
                    {
                        "$set": {
                            **key,
                            "model_type": MODEL_TYPE,
                            "score": round(1.0 - rank / max(n, 1), 6),
                            "index_code": UNIVERSE_INDEX,
                            "rebalance_date": record["rebalance_date"],
                            "snapshot_id": f"{SLEEVE_ID}@{record['rebalance_date']}",
                            "source_job_id": f"{SLEEVE_ID}:{record['rebalance_date']}",
                            "shadow": True,
                            "created_at": stamp,
                        }
                    },
                    upsert=True,
                )
            )
    return ops


def latest_record(db: Any, as_of: str):
    return db[COLLECTION].find_one(
        {"sleeve_id": SLEEVE_ID, "rebalance_date": {"$lte": as_of}},
        sort=[("rebalance_date", -1)],
    )


def publish_daily(db: Any, client: Any, trade_date: str):
    record = latest_record(db, trade_date)
    if not record:
        return {"n": 0, "reason": "no rebalance at or before date"}
    result = client[PREDICTIONS_DB][PREDICTIONS].bulk_write(
        prediction_ops([record], trade_date=trade_date), ordered=False
    )
    return {
        "n": len(record["holdings"]),
        "upserted": result.upserted_count,
        "rebalance_date": record["rebalance_date"],
    }


__all__ = [
    "COLLECTION",
    "HIGH_WINDOW",
    "MA_SLOPE_LAG",
    "MA_WINDOW",
    "MODEL_ID",
    "MODEL_TYPE",
    "MIN_OBS",
    "PREDICTIONS",
    "PREDICTIONS_DB",
    "SLEEVE_ID",
    "TOP_N",
    "UNIVERSE_INDEX",
    "VOL_WINDOW",
    "WARMUP_SESSIONS",
    "composite_score",
    "compute_symbol_factors",
    "latest_record",
    "prediction_ops",
    "publish_daily",
    "record_of",
    "run",
    "select",
]
