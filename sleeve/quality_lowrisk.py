"""``quality_lowrisk_v1`` — sleeve definition and shadow ledger.

Pre-registration: llm-wiki projects/trading/research/quality-lowrisk-sleeve-spec-2026-11-20.

Pool   : ``rev_yoy > 0`` and ``rev_yoy_std <= median`` and ``roe >= median``
Ranker : ``0.5 * rank(-volatility_20d) + 0.5 * rank(-turnover_20d)``, in-pool
Basket : top 20 equal weight, every 20 trading days, next-open execution

Nothing here trades. It writes target holdings into ``finance.sleeve_shadow``;
a separate decision (not made) would turn them into orders.

``factor_version`` is explicit. ``fm1`` keeps the legacy ``sleeve_id:date``
record id and model id; ``fm2`` uses a versioned record id and a v2 model id so
the two panels can run side by side without overwriting each other.

Parameters are frozen for the shadow period. Changing any of ``TOP_N``,
``POOL_*`` or ``RANK_*`` invalidates the pre-registration and needs a new
sleeve id, not an edit to this one.
"""
from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd
from pymongo import UpdateOne

from sleeve.universe import grid_of, membership_frame, trading_calendar

SLEEVE_ID = "quality_lowrisk_v1"
TOP_N = 20
# How much of the ranking to publish. A buffered basket can only keep a held
# name while it is still inside the model pool, so the pool must be wider than
# any basket that consumes it: publishing only TOP_N made holding_buffer_n a
# no-op (every name was inside the band by construction).
PUBLISH_N = 60
STEP = 20
COLLECTION = "sleeve_shadow"
UNIVERSE_INDEX = "csi1000"

POOL_FACTORS = ("rev_yoy", "rev_yoy_std", "roe")
RANK_FACTORS = ("volatility_20d", "turnover_20d")
NEEDED = POOL_FACTORS + RANK_FACTORS

FACTOR_VERSION_FM1 = "fm1"
FACTOR_VERSION_FM2 = "fm2"
MODEL_ID_FM1 = "sleeve-quality-lowrisk-v1"
MODEL_ID_FM2 = "sleeve-quality-lowrisk-v2"
MODEL_TYPE = "sleeve"

PREDICTIONS_DB = os.getenv("QUANT_ML_DB", "quant_ml")
PREDICTIONS = "model_predictions"


def record_id(date: str, factor_version: str = FACTOR_VERSION_FM1) -> str:
    """fm1 keeps the legacy id; fm2 is versioned so the two cannot collide."""
    if factor_version == FACTOR_VERSION_FM1:
        return f"{SLEEVE_ID}:{date}"
    return f"{SLEEVE_ID}:{factor_version}:{date}"


def model_id_for(factor_version: str) -> str:
    return MODEL_ID_FM2 if factor_version == FACTOR_VERSION_FM2 else MODEL_ID_FM1


def _panel_range(date: str, factor_version: str) -> Tuple[str, str]:
    prefix = f"{factor_version}:" if factor_version == FACTOR_VERSION_FM2 else ""
    return f"{prefix}{date}:", f"{prefix}{date};"


def load_panel(
    db: Any,
    dates: Sequence[str],
    factor_version: str = FACTOR_VERSION_FM1,
) -> pd.DataFrame:
    """Factor values for the requested panel version.

    The ``_id`` ranges are version-aware: fm1 is ``date:symbol`` and fm2 is
    ``fm2:date:symbol``.
    """
    rows = []
    for date in dates:
        lower, upper = _panel_range(date, factor_version)
        for doc in db["factor_panel"].find(
            {"_id": {"$gte": lower, "$lt": upper}, "factor_version": factor_version},
            {"_id": 0, "score_date": 1, "symbol": 1, "values": 1},
        ):
            values = doc.get("values") or {}
            record = {"score_date": doc["score_date"], "symbol": doc["symbol"]}
            record.update({key: values.get(key) for key in NEEDED})
            rows.append(record)
    return pd.DataFrame(rows)


def pool_of(g: pd.DataFrame) -> pd.DataFrame:
    """Quality filter. Medians are cross-sectional *within the date*."""
    return g[
        (g.rev_yoy > 0)
        & (g.rev_yoy_std <= g.rev_yoy_std.median())
        & (g.roe >= g.roe.median())
    ]


def rank_pool(p: pd.DataFrame) -> pd.Series:
    return 0.5 * (-p.volatility_20d).rank(pct=True) + 0.5 * (
        -p.turnover_20d
    ).rank(pct=True)


def select(g: pd.DataFrame):
    """Return (pool, holdings, ranked) for one date.

    ``holdings`` is the basket the sleeve would hold; ``ranked`` is the wider
    published ranking a buffered consumer needs to keep names the basket would
    otherwise drop.
    """
    p = pool_of(g)
    if len(p) < TOP_N:
        return p, None, None
    score = rank_pool(p)
    ordered = p.assign(_s=score).nlargest(min(PUBLISH_N, len(p)), "_s")
    return p, ordered.head(TOP_N), ordered.symbol


def record_of(
    date: str,
    pool: pd.DataFrame,
    top: pd.DataFrame,
    ranked: Optional[pd.Series] = None,
    factor_version: str = FACTOR_VERSION_FM1,
) -> dict:
    return {
        "_id": record_id(date, factor_version),
        "sleeve_id": SLEEVE_ID,
        "rebalance_date": date,
        "factor_version": factor_version,
        "universe": UNIVERSE_INDEX,
        "universe_source": "index_constituents",
        "holdings": top.symbol.tolist(),
        "ranked": (ranked if ranked is not None else top.symbol).tolist(),
        "weights": {symbol: round(1.0 / TOP_N, 6) for symbol in top.symbol},
        "pool_size": int(len(pool)),
        "diagnostics": {
            "median_rev_yoy_std": float(pool.rev_yoy_std.median()),
            "median_roe": float(pool.roe.median()),
            "mean_volatility_20d": float(top.volatility_20d.mean()),
            "mean_turnover_20d": float(top.turnover_20d.mean()),
        },
        "status": "shadow",
    }


def run(
    app_db: Any,
    data_db: Any,
    dates: Sequence[str],
    *,
    universe_index: str = UNIVERSE_INDEX,
    factor_version: str = FACTOR_VERSION_FM1,
    dry_run: bool = False,
):
    """Compute and (unless ``dry_run``) write the sleeve for ``dates``."""
    membership = membership_frame(data_db, universe_index, dates)
    panel = load_panel(app_db, dates, factor_version)
    if panel.empty or membership.empty:
        return {"n": 0}, []
    panel = panel.merge(membership, on=["score_date", "symbol"], how="inner")

    docs = []
    for date in dates:
        g = panel[panel.score_date == date].dropna(subset=list(NEEDED))
        if len(g) < TOP_N * 2:
            continue
        pool, top, ranked = select(g)
        if top is None:
            continue
        docs.append(record_of(date, pool, top, ranked=ranked, factor_version=factor_version))
    if dry_run:
        return {"n": 0, "dry_run": True, "would_write": len(docs)}, docs
    return write(app_db, docs), docs


def write(db: Any, docs: Sequence[dict]) -> dict:
    if not docs:
        return {"n": 0}
    ops = [UpdateOne({"_id": doc["_id"]}, {"$set": doc}, upsert=True) for doc in docs]
    result = db[COLLECTION].bulk_write(ops, ordered=False)
    return {
        "n": len(docs),
        "upserted": result.upserted_count,
        "modified": result.modified_count,
    }


# ---------------- model_predictions adapter ----------------
#
# The sleeve is consumed as a model, not as a score: publishing into
# ``quant_ml.model_predictions`` lets quant-portfolio's existing
# ``load_model_score_frame`` read it with no code change, and inherits the
# shadow/promotion lifecycle. See the vault decision note
# architecture-decision-sleeves-not-scores-2026-11-20.


def prediction_ops(records, now=None, trade_date=None):
    """One prediction per holding, score decreasing with rank.

    ``select_portfolio`` takes the highest scores, so a strategy configured with
    ``top_n = TOP_N`` reproduces the basket exactly. A larger ``top_n`` simply
    takes all of them; a smaller one truncates by rank, which is why the ranking
    order matters and is preserved here.

    ``trade_date`` publishes the same basket under another date. The sleeve only
    picks on rebalance days, but every other model in ``model_predictions``
    writes daily and the dashboard reads one date at a time; without a daily
    row a sleeve shows up as "no data" and its dates never line up with the
    ML models' for comparison. ``rebalance_date`` on each row keeps the
    distinction honest.
    """
    stamp = (now or pd.Timestamp.now(tz="UTC")).strftime("%Y-%m-%d %H:%M:%S.%f")
    ops = []
    for rec in records:
        factor_version = rec.get("factor_version", FACTOR_VERSION_FM1)
        model_id = model_id_for(factor_version)
        ordered = rec.get("ranked") or rec["holdings"]
        n = len(ordered)
        published = trade_date or rec["rebalance_date"]
        for rank, symbol in enumerate(ordered):
            key = {"model_id": model_id, "trade_date": published, "ts_code": symbol}
            doc = {
                **key,
                "model_type": MODEL_TYPE,
                "score": round(1.0 - rank / max(n, 1), 6),
                "index_code": UNIVERSE_INDEX,
                "factor_version": factor_version,
                "rebalance_date": rec["rebalance_date"],
                "snapshot_id": f"{SLEEVE_ID}@{rec['rebalance_date']}",
                "source_job_id": f"{SLEEVE_ID}:{rec['rebalance_date']}",
                "shadow": True,
                "created_at": stamp,
            }
            ops.append(UpdateOne(key, {"$set": doc}, upsert=True))
    return ops


def latest_record(db: Any, as_of: str, factor_version: str = FACTOR_VERSION_FM1):
    """The most recent rebalance at or before ``as_of`` for one panel version."""
    query: Dict[str, Any] = {
        "sleeve_id": SLEEVE_ID,
        "rebalance_date": {"$lte": as_of},
    }
    if factor_version == FACTOR_VERSION_FM1:
        # Legacy fm1 records predate the field; treat them as fm1.
        query["$or"] = [
            {"factor_version": FACTOR_VERSION_FM1},
            {"factor_version": {"$exists": False}},
        ]
    else:
        query["factor_version"] = factor_version
    return db[COLLECTION].find_one(query, sort=[("rebalance_date", -1)])


def publish_daily(
    db: Any,
    client: Any,
    trade_date: str,
    *,
    factor_version: str = FACTOR_VERSION_FM1,
) -> dict:
    """Publish the standing basket under ``trade_date``."""
    record = latest_record(db, trade_date, factor_version)
    if not record:
        return {"n": 0, "reason": "no rebalance at or before date"}
    result = client[PREDICTIONS_DB][PREDICTIONS].bulk_write(
        prediction_ops([record], trade_date=trade_date), ordered=False
    )
    return {
        "n": len(record["holdings"]),
        "upserted": result.upserted_count,
        "modified": result.modified_count,
        "rebalance_date": record["rebalance_date"],
    }


def backfill_daily(
    db: Any,
    client: Any,
    dates: Sequence[str],
    *,
    factor_version: str = FACTOR_VERSION_FM1,
    batch_size: int = 5000,
    dry_run: bool = False,
) -> dict:
    """Publish the standing basket on every date in ``dates``."""
    query: Dict[str, Any] = {"sleeve_id": SLEEVE_ID}
    if factor_version == FACTOR_VERSION_FM2:
        query["factor_version"] = factor_version
    records = list(db[COLLECTION].find(query).sort("rebalance_date", 1))
    if not records or not dates:
        return {"dates": 0, "docs": 0}
    ops, written, used = [], 0, 0
    pointer = 0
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


def write_predictions(client: Any, records: Sequence[dict]) -> dict:
    if not records:
        return {"n": 0}
    ops = prediction_ops(records)
    result = client[PREDICTIONS_DB][PREDICTIONS].bulk_write(ops, ordered=False)
    return {
        "n": len(ops),
        "upserted": result.upserted_count,
        "modified": result.modified_count,
    }


__all__ = [
    "COLLECTION",
    "FACTOR_VERSION_FM1",
    "FACTOR_VERSION_FM2",
    "MODEL_ID_FM1",
    "MODEL_ID_FM2",
    "NEEDED",
    "POOL_FACTORS",
    "PUBLISH_N",
    "RANK_FACTORS",
    "SLEEVE_ID",
    "STEP",
    "TOP_N",
    "UNIVERSE_INDEX",
    "backfill_daily",
    "grid_of",
    "latest_record",
    "load_panel",
    "model_id_for",
    "prediction_ops",
    "publish_daily",
    "record_id",
    "record_of",
    "run",
    "select",
    "trading_calendar",
    "write",
    "write_predictions",
]
