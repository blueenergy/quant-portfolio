"""``dividend_lowturn_v1`` — hs300 high-dividend + low-turnover sleeve.

Backtest (exploratory, not pre-registered): 2015-04 ~ 2026-11, top30 equal
weight, 60-trading-day rebalance, 27bp cost -> ann 8.72%, vol 18.45%, Sharpe
0.47, MDD -37.3%, 28% turnover per rebalance. Correlation to
quality_lowrisk_v1: 0.670 raw / 0.668 excess, i.e. genuinely complementary.

The rule reproduces the test exactly: rank(dv_ttm, pct) * 0.6 +
rank(-turnover_rate, pct) * 0.4 on hs300 members, top 30. ``turnover_rate`` is
the same-day value from financial_daily_basic, NOT a 20-day mean -- the test
used the same-day field and the two are not interchangeable.

Universe and calendar now come from ``index_constituents`` / ``trade_calendar``
instead of ``stock_scores``. The sleeve does not use ``factor_panel``: its two
inputs are raw daily-basic fields.

Publishes into quant_ml.model_predictions so quant-portfolio's existing
model-score path consumes it with no change on that side.
"""
from __future__ import annotations

import os
from typing import Any, Dict, Optional, Sequence

import pandas as pd
from pymongo import UpdateOne

from sleeve.universe import grid_of, load_pit_members, trading_calendar

MODEL_ID = "sleeve-dividend-lowturn-v1"
MODEL_TYPE = "sleeve"
SLEEVE_ID = "dividend_lowturn_v1"
TOP_N = 30
STEP = 60
UNIVERSE_INDEX = "hs300"

PREDICTIONS_DB = os.getenv("QUANT_ML_DB", "quant_ml")
PREDICTIONS = "model_predictions"
COLLECTION = "sleeve_shadow"


def select(
    data_db: Any,
    date: str,
    members: Optional[Sequence[str]] = None,
):
    """Return (candidates, top) for one date, or (empty, None).

    ``members`` is injectable so the parity tool can compare the old
    ``stock_scores.index_codes`` universe with the PIT universe on the same
    daily-basic data.
    """
    if members is None:
        members = load_pit_members(data_db, UNIVERSE_INDEX, date)
    members = set(members)
    if not members:
        return pd.DataFrame(), None
    rows = list(
        data_db["financial_daily_basic"].find(
            {"trade_date": date, "ts_code": {"$in": list(members)}},
            {"_id": 0, "ts_code": 1, "dv_ttm": 1, "turnover_rate": 1},
        )
    )
    if not rows:
        return pd.DataFrame(), None
    frame = pd.DataFrame(rows).rename(columns={"ts_code": "symbol"})
    frame["dv"] = pd.to_numeric(frame.dv_ttm, errors="coerce")
    frame["turn"] = pd.to_numeric(frame.turnover_rate, errors="coerce")
    frame = frame.dropna(subset=["dv", "turn"])
    frame = frame[frame.dv > 0]
    if len(frame) < TOP_N:
        return frame, None
    score = frame.dv.rank(pct=True) * 0.6 + (-frame.turn).rank(pct=True) * 0.4
    top = frame.assign(_r=score).nlargest(TOP_N, "_r")
    return frame, top


def record_of(date: str, candidates: pd.DataFrame, top: pd.DataFrame) -> dict:
    return {
        "_id": f"{SLEEVE_ID}:{date}",
        "sleeve_id": SLEEVE_ID,
        "rebalance_date": date,
        "universe_index": UNIVERSE_INDEX,
        "universe_source": "index_constituents",
        "holdings": top.symbol.tolist(),
        "weights": {symbol: round(1.0 / TOP_N, 6) for symbol in top.symbol},
        "pool_size": int(len(candidates)),
        "diagnostics": {
            "median_dv_ttm": float(top.dv.median()),
            "median_turnover_rate": float(top.turn.median()),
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
        members = load_pit_members(data_db, UNIVERSE_INDEX, date)
        candidates, top = select(data_db, date, members)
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


def backfill_daily(
    db: Any,
    client: Any,
    dates: Sequence[str],
    batch_size: int = 5000,
    dry_run: bool = False,
):
    records = list(db[COLLECTION].find({"sleeve_id": SLEEVE_ID}).sort("rebalance_date", 1))
    if not records or not dates:
        return {"dates": 0, "docs": 0}
    ops, written, used, pointer = [], 0, 0, 0
    for date in dates:
        while pointer + 1 < len(records) and records[pointer + 1]["rebalance_date"] <= date:
            pointer += 1
        if records[pointer]["rebalance_date"] > date:
            continue
        ops.extend(prediction_ops([records[pointer]], trade_date=date))
        used += 1
        if len(ops) >= batch_size:
            if not dry_run:
                client[PREDICTIONS_DB][PREDICTIONS].bulk_write(ops, ordered=False)
            written += len(ops)
            ops = []
    if ops:
        if not dry_run:
            client[PREDICTIONS_DB][PREDICTIONS].bulk_write(ops, ordered=False)
        written += len(ops)
    return {"dates": used, "docs": written, "dry_run": dry_run}


__all__ = [
    "COLLECTION",
    "MODEL_ID",
    "MODEL_TYPE",
    "PREDICTIONS",
    "PREDICTIONS_DB",
    "SLEEVE_ID",
    "STEP",
    "TOP_N",
    "UNIVERSE_INDEX",
    "backfill_daily",
    "grid_of",
    "latest_record",
    "prediction_ops",
    "publish_daily",
    "record_of",
    "run",
    "select",
    "trading_calendar",
]
