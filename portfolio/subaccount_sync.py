"""Apply live/manual fills from ``finance.trade_executions`` to subaccount positions.

Dual-write step (3b). Instead of touching the four places that write
``trade_executions`` (trader fills, external-manual-record, the off-cycle
correction tool, the trading-record manual entry), one scanner reads the
collection and replays new fills into ``portfolio_subaccount_positions`` with
an idempotency key of ``(subaccount_id, order_id)``.

Enabled per subaccount by the caller: only subaccount ids in ``enabled`` (or
the subaccount table's ``sync_enabled`` rows) are written. The first rollout
is 967 only.

Whitelist source: the ``portfolio_subaccounts.status`` of ``enabled_sync`` is
not used because ``status`` means the subaccount is live; the sync whitelist
is an explicit ``sync_enabled`` flag on the subaccount doc (default false), so
onboarding a new subaccount is a DB flag flip, not an env edit + redeploy.
``SUBACCOUNT_SYNC_ENABLED`` remains as a fallback when no row is flagged.

Resolution of a fill's subaccount, in order:
  1. ``trade_executions.subaccount_id`` (trading_manual manual entry);
  2. ``book_attribution[].params_hash`` -> subaccounts.legacy_params_hash;
  3. ``plan_id`` -> portfolio_trade_plans.subaccount_id;
  4. ``plan_id`` -> plan.params_hash -> subaccounts.legacy_params_hash.
No match => unowned fill, left alone (not written to any subaccount).
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

log = logging.getLogger(__name__)

APPLIED_COLLECTION = "portfolio_subaccount_position_applies"
CHECKPOINT_ID = "subaccount_position_sync"
FILL_STATUSES = {"filled", "partial_filled", "partially_filled", "executed"}

# Every run also re-scans this window regardless of the checkpoint. A broker fill
# stamped before the checkpoint but written after it (late deal report, replayed
# status) would otherwise be skipped forever; the (subaccount, order_id)
# idempotency key makes the rescan safe.
RESCAN_WINDOW_SECONDS = 3 * 24 * 3600


def enabled_subaccounts(collections=None) -> List[str]:
    """Subaccount ids whose positions the sync may write.

    Order: explicit ``enabled`` argument (caller) > ``sync_enabled`` flag on
    ``portfolio_subaccounts`` > ``SUBACCOUNT_SYNC_ENABLED`` env list (legacy).
    """
    if collections is not None:
        coll = getattr(collections, "subaccounts", None)
        if coll is not None:
            flagged = sorted(
                str(row.get("subaccount_id") or "")
                for row in coll.find({"sync_enabled": True}, {"_id": 0, "subaccount_id": 1})
                if row.get("subaccount_id")
            )
            if flagged:
                return flagged
    raw = str(os.getenv("SUBACCOUNT_SYNC_ENABLED") or "").strip()
    if not raw:
        return []
    return sorted({part.strip() for part in raw.split(",") if part.strip()})


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _ts(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    return 0.0


def _subaccount_by_hash(collections) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for row in collections.subaccounts.find({}, {"_id": 0, "subaccount_id": 1, "legacy_params_hash": 1}):
        sid = str(row.get("subaccount_id") or "")
        ph = str(row.get("legacy_params_hash") or "")
        if sid and ph:
            mapping[ph] = sid
    return mapping


def resolve_subaccount(
    execution: Dict[str, Any],
    *,
    plans_by_id: Dict[str, Dict[str, Any]],
    hash_to_subaccount: Dict[str, str],
) -> Optional[str]:
    """Which subaccount a fill belongs to, or None when it is unowned."""
    direct = str(execution.get("subaccount_id") or "").strip()
    if direct:
        return direct
    for entry in execution.get("book_attribution") or []:
        if isinstance(entry, dict):
            sid = hash_to_subaccount.get(str(entry.get("params_hash") or ""))
            if sid:
                return sid
    plan = plans_by_id.get(str(execution.get("plan_id") or ""))
    if plan:
        sid = str(plan.get("subaccount_id") or "").strip()
        if sid:
            return sid
        sid = hash_to_subaccount.get(str(plan.get("params_hash") or ""))
        if sid:
            return sid
    return None


def _app_db(collections):
    return getattr(collections, "app_db", None)


def _load_checkpoint(collections, app_db=None) -> float:
    doc = (app_db if app_db is not None else _app_db(collections))[APPLIED_COLLECTION].find_one({"_id": CHECKPOINT_ID})
    return _float((doc or {}).get("checkpoint_ts"), 0.0)


def _save_checkpoint(collections, value: float, app_db=None) -> None:
    (app_db if app_db is not None else _app_db(collections))[APPLIED_COLLECTION].update_one(
        {"_id": CHECKPOINT_ID},
        {"$set": {"checkpoint_ts": value, "updated_at": datetime.utcnow()}},
        upsert=True,
    )


def _already_applied(collections, subaccount_id: str, order_id: str, app_db=None) -> bool:
    return bool(
        (app_db if app_db is not None else _app_db(collections))[APPLIED_COLLECTION].find_one(
            {"_id": f"{subaccount_id}:{order_id}", "subaccount_id": subaccount_id, "order_id": order_id},
            {"_id": 1},
        )
    )


def _mark_applied(collections, *, subaccount_id: str, order_id: str, execution: Dict[str, Any], app_db=None) -> None:
    (app_db if app_db is not None else _app_db(collections))[APPLIED_COLLECTION].update_one(
        {"_id": f"{subaccount_id}:{order_id}"},
        {
            "$set": {
                "subaccount_id": subaccount_id,
                "order_id": order_id,
                "symbol": execution.get("symbol"),
                "action": execution.get("action") or execution.get("side"),
                "filled_size": execution.get("filled_size") or execution.get("filled_qty"),
                "filled_price": execution.get("filled_price") or execution.get("avg_price"),
                "applied_at": datetime.utcnow(),
            }
        },
        upsert=True,
    )


def _apply_fill(collections, subaccount_id: str, execution: Dict[str, Any]) -> Dict[str, Any]:
    """Upsert one fill into portfolio_subaccount_positions."""
    symbol = str(execution.get("symbol") or "").strip()
    side = str(execution.get("action") or execution.get("side") or "").strip().lower()
    size = _int(execution.get("filled_size") or execution.get("filled_qty") or execution.get("quantity"))
    price = _float(
        execution.get("filled_price") or execution.get("avg_price") or execution.get("avg_cost")
    )
    existing = collections.subaccount_positions.find_one(
        {"subaccount_id": subaccount_id, "symbol": symbol}, {"_id": 0}
    )
    cur_shares = _int((existing or {}).get("shares"))
    cur_cost = _float((existing or {}).get("avg_cost"))
    if side == "buy":
        new_shares = cur_shares + size
        new_cost = ((cur_shares * cur_cost) + (size * price)) / new_shares if new_shares > 0 else 0.0
    elif side == "sell":
        new_shares = max(0, cur_shares - size)
        new_cost = cur_cost if new_shares > 0 else 0.0
    else:
        return {"skipped": f"unknown side {side!r}"}
    updated_by = {
        "trading_manual": "external_manual",
        "manual_entry": "external_manual",
        "offcycle_correction": "fill",
    }.get(str(execution.get("source") or ""), "fill")
    collections.subaccount_positions.update_one(
        {"subaccount_id": subaccount_id, "symbol": symbol},
        {
            "$set": {
                "subaccount_id": subaccount_id,
                "symbol": symbol,
                "shares": new_shares,
                "avg_cost": round(new_cost, 4),
                "updated_at": datetime.utcnow(),
                "updated_by": updated_by,
            }
        },
        upsert=True,
    )
    return {"shares": new_shares, "avg_cost": round(new_cost, 4)}


def sync_subaccount_positions(
    collections,
    app_db=None,
    *,
    enabled: Optional[Iterable[str]] = None,
    since_ts: Optional[float] = None,
    rescan_window_seconds: Optional[float] = RESCAN_WINDOW_SECONDS,
) -> Dict[str, Any]:
    """Replay new fill rows into subaccount positions.

    ``enabled`` overrides the env list; pass ``["sa_967400d3"]`` to scope the
    first rollout. Rows are read from ``min(checkpoint, now - rescan_window)``
    so a fill whose timestamp predates the checkpoint but was written after it
    is still applied (idempotency keeps the replay safe). Returns a small audit
    dict.
    """
    enabled_ids = sorted(set(enabled if enabled is not None else enabled_subaccounts(collections)))
    if not enabled_ids:
        return {"enabled": [], "applied": 0, "skipped": "no subaccounts enabled"}
    if app_db is None:
        app_db = _app_db(collections)
    if app_db is None:
        from portfolio.db import get_app_db

        app_db = get_app_db()

    checkpoint = _load_checkpoint(collections, app_db) if since_ts is None else float(since_ts)
    read_from = checkpoint
    if rescan_window_seconds and rescan_window_seconds > 0:
        read_from = min(checkpoint, time.time() - float(rescan_window_seconds))
    hash_to_sid = _subaccount_by_hash(collections)
    executions = list(
        app_db["trade_executions"].find(
            {"mode": {"$in": ["live", "manual"]}, "timestamp": {"$gt": read_from}},
            {"_id": 0},
        )
    )
    plan_ids = sorted({str(row.get("plan_id") or "") for row in executions if row.get("plan_id")})
    plans_by_id: Dict[str, Dict[str, Any]] = {}
    if plan_ids:
        for row in collections.trade_plans.find(
            {"plan_id": {"$in": plan_ids}},
            {"_id": 0, "plan_id": 1, "subaccount_id": 1, "params_hash": 1},
        ):
            plans_by_id[str(row.get("plan_id"))] = row

    applied = 0
    skipped_status = 0
    unowned = 0
    max_ts = checkpoint
    for execution in sorted(executions, key=lambda row: _ts(row.get("timestamp"))):
        status = str(execution.get("status") or "").strip().lower()
        if status not in FILL_STATUSES:
            skipped_status += 1
            continue
        if _int(execution.get("filled_size") or execution.get("filled_qty")) <= 0:
            skipped_status += 1
            continue
        sid = resolve_subaccount(execution, plans_by_id=plans_by_id, hash_to_subaccount=hash_to_sid)
        if sid not in enabled_ids:
            unowned += 1
            continue
        order_id = str(execution.get("order_id") or "")
        if order_id and _already_applied(collections, sid, order_id, app_db):
            max_ts = max(max_ts, _ts(execution.get("timestamp")))
            continue
        result = _apply_fill(collections, sid, execution)
        if "skipped" in result:
            log.warning("subaccount sync skip %s: %s", order_id, result["skipped"])
            continue
        if order_id:
            _mark_applied(collections, subaccount_id=sid, order_id=order_id, execution=execution, app_db=app_db)
        applied += 1
        max_ts = max(max_ts, _ts(execution.get("timestamp")))

    # Advance past every row examined, including skipped/unowned ones so they are
    # not re-read forever (the idempotency key still protects enabled subaccounts).
    for execution in executions:
        max_ts = max(max_ts, _ts(execution.get("timestamp")))
    if max_ts > checkpoint:
        _save_checkpoint(collections, max_ts, app_db)
    return {
        "enabled": enabled_ids,
        "checkpoint_before": checkpoint,
        "read_from": read_from,
        "checkpoint_after": max_ts,
        "applied": applied,
        "skipped_status": skipped_status,
        "unowned": unowned,
    }
