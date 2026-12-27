"""``hs300_3factor_conditional`` — event-driven hs300 sleeve (platform original rules).

Rules reproduced from the platform's strategy page (2020-01-01 .. 2026-12-15):

* universe: PIT hs300 members (``quant_data.index_constituents``), hfq prices
* baskets: up to 8 names, equal weight
* buy filter: ``ma120_20d_slope >= 0.003`` and ``dist_high250 >= -0.2``
  (``dist_high250`` is close / rolling-250-day max of **close** - 1)
* buy ranking: ``vol90`` ascending (lower volatility is better), fill free slots
* sell: take profit +9% vs buy price (intraday high touch), hold 30 trading
  days, ``ma120_20d_slope <= -0.0015``, ``dist_high250 <= -0.2``
* execution: signal at close T, fill at T+1 open

The producer is stateful: each daily ``sleeve_shadow`` record carries the book
state (``positions``: symbol -> buy_price/buy_date/days_held). On each run it
(a) books yesterday's target as executed at today's open (buy price = open),
(b) applies today's close-based sell rules, (c) fills free slots from today's
buy candidates, (d) publishes today's target to ``model_predictions`` for the
paper plan of the next session.

This is a *paper-only* standalone sleeve and is not a clone of the fixed-cadence
``hs300_3factor`` sleeve: that one rebalances on a fixed schedule, this one
re-evaluates every day and exits on conditions.
"""
from __future__ import annotations

import math
import os
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd
from pymongo import UpdateOne

from sleeve.universe import load_pit_members

MODEL_ID = "sleeve-hs300-3f-cond-v1"
MODEL_TYPE = "sleeve"
SLEEVE_ID = "hs300_3factor_conditional_v1"
MAX_POSITIONS = 8
UNIVERSE_INDEX = "hs300"

PREDICTIONS_DB = os.getenv("QUANT_ML_DB", "quant_ml")
PREDICTIONS = "model_predictions"
COLLECTION = "sleeve_shadow"

WARMUP_SESSIONS = 260
MA_WINDOW = 120
MA_SLOPE_LAG = 20
VOL_WINDOW = 90
HIGH_WINDOW = 250
MIN_OBS = {"ma_slope": 120, "vol": 60, "dist": 200}

BUY_SLOPE_MIN = 0.003
BUY_DIST_MIN = -0.2
SELL_SLOPE_MAX = -0.0015
SELL_DIST_MAX = -0.2
TAKE_PROFIT = 0.09
MAX_HOLD_DAYS = 30

_FACTOR_COLUMNS = ("ma120_20d_slope", "vol90", "dist_high250")


def _load_symbol_history(
    data_db: Any,
    symbol: str,
    start_date: str,
    end_date: str,
) -> Optional[pd.DataFrame]:
    rows = list(
        data_db["volume_price"]
        .find(
            {"symbol": symbol, "trade_date": {"$gte": start_date, "$lte": end_date}},
            {"_id": 0, "trade_date": 1, "open": 1, "high": 1, "close": 1},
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
    for column in ("open", "high", "close"):
        adjusted[column] = pd.to_numeric(adjusted[column], errors="coerce")
    adjusted = adjusted[adjusted["close"] > 0]
    return adjusted[["trade_date", "open", "high", "close"]].reset_index(drop=True)


def compute_symbol_factors(frame: pd.DataFrame) -> pd.DataFrame:
    """Attach the three factor columns (same definitions as the fixed sleeve)."""
    out = frame.copy()
    close = pd.to_numeric(out["close"], errors="coerce")
    ma = close.rolling(MA_WINDOW, min_periods=MIN_OBS["ma_slope"]).mean()
    out["ma120_20d_slope"] = ma / ma.shift(MA_SLOPE_LAG) - 1.0
    ret = close.pct_change()
    out["vol90"] = ret.rolling(VOL_WINDOW, min_periods=MIN_OBS["vol"]).std(ddof=1)
    high_max = close.rolling(HIGH_WINDOW, min_periods=MIN_OBS["dist"]).max()
    out["dist_high250"] = close / high_max - 1.0
    return out


def _warmup_start(data_db: Any, date: str) -> str:
    dates = data_db["volume_price"].distinct(
        "trade_date", {"trade_date": {"$lte": date}}
    )
    ordered = sorted(str(item) for item in dates if item)
    if not ordered:
        return date
    index = max(0, len(ordered) - 1 - WARMUP_SESSIONS)
    return ordered[index]


def factor_panel(data_db: Any, date: str, members: Optional[Sequence[str]] = None) -> pd.DataFrame:
    """Today's factor values for every PIT member; one row per symbol."""
    if members is None:
        members = load_pit_members(data_db, UNIVERSE_INDEX, date)
    members = sorted(set(members))
    if not members:
        return pd.DataFrame(columns=["symbol", *_FACTOR_COLUMNS, "open", "high", "close"])
    start = _warmup_start(data_db, date)
    parts = []
    for symbol in members:
        try:
            history = _load_symbol_history(data_db, symbol, start, date)
        except Exception:
            history = None
        if history is None or history.empty:
            continue
        part = compute_symbol_factors(history)
        today = part[part["trade_date"] == date]
        if today.empty:
            continue
        row = today.iloc[-1].to_dict()
        row["symbol"] = symbol
        parts.append(row)
    if not parts:
        return pd.DataFrame(columns=["symbol", *_FACTOR_COLUMNS, "open", "high", "close"])
    return pd.DataFrame(parts)


def _latest_previous_record(db: Any, date: str):
    return db[COLLECTION].find_one(
        {"sleeve_id": SLEEVE_ID, "rebalance_date": {"$lt": date}},
        sort=[("rebalance_date", -1)],
    )


def _previous_trading_date(data_db: Any, date: str) -> Optional[str]:
    dates = data_db["volume_price"].distinct(
        "trade_date", {"trade_date": {"$lte": date}}
    )
    ordered = sorted(str(item) for item in dates if item)
    prior = [d for d in ordered if d < date]
    return prior[-1] if prior else None


def update_state(
    previous_record: Optional[dict],
    today: str,
    panel: pd.DataFrame,
) -> Dict[str, Any]:
    """Advance the book one session and return today's target.

    ``previous_record`` is yesterday's sleeve record; ``panel`` is today's
    factor cross-section (one row per symbol, with today's open/high/close).

    Return ``{"holdings": [...], "positions": {...}, "new_buys": [...]}``:

    * ``positions`` — names actually in the book with a cost basis (bought at
      an open already) and their ``days_held``.
    * ``holdings`` — today's target for the next open: ``positions`` plus
      today's newly selected names.
    * ``new_buys`` — names chosen at today's close (executed at the next open).

    Steps:
    1. Recover yesterday's target (``holdings``). Yesterday's *new buys* become
       today's ``positions`` at today's open price. Names that were already in
       yesterday's ``positions`` keep cost and increment days.
    2. Apply today's close-based sell rules (take-profit on today's high touch,
       max-hold, slope/dist exits).
    3. Fill free slots from today's buy candidates ranked by ``vol90`` asc.
       These are ``new_buys`` — they carry no cost basis until the next open.
    """
    prev_positions = (previous_record or {}).get("positions") or {}
    if not isinstance(prev_positions, dict):
        prev_positions = {}
    prev_targets = list((previous_record or {}).get("holdings") or [])
    by_symbol = panel.set_index("symbol") if not panel.empty else panel

    # 1) positions actually held after today's open: yesterday's target that
    #    exists in today's panel. Cost basis comes from yesterday's positions
    #    or, when new, from today's open.
    positions: Dict[str, Dict[str, Any]] = {}
    for symbol in prev_targets:
        if symbol not in by_symbol.index:
            continue
        row = by_symbol.loc[symbol]
        open_price = _to_float(row.get("open"))
        old = prev_positions.get(symbol) or {}
        if old.get("buy_price"):
            buy_price = float(old["buy_price"])
            days_held = int(old.get("days_held") or 0) + 1
            buy_date = old.get("buy_date")
        else:
            # executed at today's open
            if open_price is None or open_price <= 0:
                continue
            buy_price = open_price
            days_held = 0
            buy_date = today
        positions[symbol] = {
            "buy_price": buy_price,
            "buy_date": buy_date,
            "days_held": days_held,
            "last_price": _to_float(row.get("close")),
        }

    # 2) sell rules at today's close.
    sold_today: set = set()
    for symbol in list(positions.keys()):
        row = by_symbol.loc[symbol]
        pos = positions[symbol]
        high = _to_float(row.get("high"))
        slope = _to_float(row.get("ma120_20d_slope"))
        dist = _to_float(row.get("dist_high250"))
        reason = None
        if high is not None and high >= pos["buy_price"] * (1.0 + TAKE_PROFIT):
            reason = "take_profit"
        if reason is None and slope is not None and slope <= SELL_SLOPE_MAX:
            reason = "slope_exit"
        if reason is None and dist is not None and dist <= SELL_DIST_MAX:
            reason = "dist_exit"
        if reason is None and pos["days_held"] >= MAX_HOLD_DAYS:
            reason = "max_hold"
        if reason is not None:
            positions.pop(symbol)
            sold_today.add(symbol)

    # 3) buy candidates: pass the buy filters, rank by vol90 ascending.
    #    A name sold at today's close is not re-bought the same session, so the
    #    paper book actually realises the exit instead of netting a zero-size
    #    round trip back to the same holding.
    slots = MAX_POSITIONS - len(positions)
    new_buys: List[str] = []
    if slots > 0 and not panel.empty:
        candidates = []
        for _, row in panel.iterrows():
            symbol = row["symbol"]
            if symbol in positions or symbol in sold_today:
                continue
            slope = _to_float(row.get("ma120_20d_slope"))
            dist = _to_float(row.get("dist_high250"))
            vol = _to_float(row.get("vol90"))
            if slope is None or dist is None or vol is None:
                continue
            if slope < BUY_SLOPE_MIN or dist < BUY_DIST_MIN:
                continue
            candidates.append((symbol, vol))
        candidates.sort(key=lambda item: item[1])
        new_buys = [symbol for symbol, _ in candidates[:slots]]

    holdings = list(positions.keys()) + list(new_buys)
    return {"holdings": holdings, "positions": positions, "new_buys": new_buys}


def record_of(
    date: str,
    state: Dict[str, Any],
    panel: pd.DataFrame,
) -> dict:
    holdings = list(state["holdings"])
    positions = state["positions"]
    return {
        "_id": f"{SLEEVE_ID}:{date}",
        "sleeve_id": SLEEVE_ID,
        "rebalance_date": date,
        "universe_index": UNIVERSE_INDEX,
        "universe_source": "index_constituents",
        "holdings": holdings,
        "new_buys": list(state.get("new_buys") or []),
        "weights": {
            symbol: round(1.0 / len(holdings), 6) for symbol in holdings
        },
        "positions": {
            symbol: {
                "buy_price": round(float(pos["buy_price"]), 6),
                "buy_date": pos.get("buy_date"),
                "days_held": int(pos.get("days_held") or 0),
            }
            for symbol, pos in positions.items()
        },
        "pool_size": int(len(panel)),
        "diagnostics": {
            "n_positions": len(holdings),
            "n_new_buys": len(state.get("new_buys") or []),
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
    """Advance the stateful book and write the shadow record for each date."""
    docs = []
    for date in dates:
        previous = _latest_previous_record(app_db, date)
        panel = factor_panel(data_db, date)
        state = update_state(previous, date, panel)
        doc = record_of(date, state, panel)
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
    """Publish today's target holdings for the paper plan of the next session."""
    record = latest_record(db, trade_date)
    if not record:
        return {"n": 0, "reason": "no record at or before date"}
    result = client[PREDICTIONS_DB][PREDICTIONS].bulk_write(
        prediction_ops([record], trade_date=trade_date), ordered=False
    )
    return {
        "n": len(record["holdings"]),
        "upserted": result.upserted_count,
        "rebalance_date": record["rebalance_date"],
        "holdings": record["holdings"],
    }


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


__all__ = [
    "BUY_DIST_MIN",
    "BUY_SLOPE_MIN",
    "COLLECTION",
    "HIGH_WINDOW",
    "MA_SLOPE_LAG",
    "MA_WINDOW",
    "MAX_HOLD_DAYS",
    "MAX_POSITIONS",
    "MIN_OBS",
    "MODEL_ID",
    "MODEL_TYPE",
    "PREDICTIONS",
    "PREDICTIONS_DB",
    "SELL_DIST_MAX",
    "SELL_SLOPE_MAX",
    "SLEEVE_ID",
    "TAKE_PROFIT",
    "UNIVERSE_INDEX",
    "VOL_WINDOW",
    "WARMUP_SESSIONS",
    "compute_symbol_factors",
    "factor_panel",
    "latest_record",
    "prediction_ops",
    "publish_daily",
    "record_of",
    "run",
    "update_state",
]
