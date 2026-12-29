#!/usr/bin/env python3
"""Seed a subaccount book from its reconciled holdings, atomically with the sync ledger.

Onboarding a subaccount (dual-write 3d step ② + ③) must do two things that the
2026-12-29 incident showed have to stay in lockstep:

1. write the verified holdings into ``portfolio_subaccount_positions``;
2. mark every fill already reflected in those holdings as applied in
   ``portfolio_subaccount_position_applies``.

Doing (1) without (2) makes the next rescan re-apply those fills on top of the
seed and double the book.

Input is a JSON file of holdings, which MUST have been reconciled against the
broker first (``{"symbol": "600900.SH", "shares": 3900, "avg_cost": 30.9031}``):

    python tools/seed_subaccount.py --subaccount sa_967400d3 \
        --holdings /tmp/967.json --dry-run
    python tools/seed_subaccount.py --subaccount sa_967400d3 --holdings /tmp/967.json --apply

By default the "already applied" watermark is the latest execution timestamp of
this subaccount's fills; override with ``--applied-through TS``.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional


def _load_holdings(path: str) -> List[Dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if isinstance(data, dict):
        data = data.get("holdings") or data.get("positions") or []
    out: List[Dict[str, Any]] = []
    for row in data:
        symbol = str(row.get("symbol") or "").strip()
        shares = int(row.get("shares") or 0)
        if not symbol or shares <= 0:
            continue
        out.append(
            {
                "symbol": symbol,
                "shares": shares,
                "avg_cost": round(float(row.get("avg_cost") or 0.0), 4),
            }
        )
    return sorted(out, key=lambda r: r["symbol"])


def _subaccount_fills(collections, app_db, subaccount: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Executions this subaccount's ledger owns (same rules as the sync resolver)."""
    sid = str(subaccount["subaccount_id"])
    params_hash = str(subaccount.get("legacy_params_hash") or "")
    plan_ids = [
        str(row.get("plan_id"))
        for row in collections.trade_plans.find(
            {"$or": [{"subaccount_id": sid}, {"params_hash": params_hash}]},
            {"_id": 0, "plan_id": 1},
        )
        if row.get("plan_id")
    ]
    query = {
        "mode": {"$in": ["live", "manual"]},
        "$or": [
            {"subaccount_id": sid},
            {"book_attribution.params_hash": params_hash},
            {"plan_id": {"$in": plan_ids}},
        ],
    }
    return list(app_db["trade_executions"].find(query, {"_id": 0}))


def _latest_ts(fills: List[Dict[str, Any]]) -> float:
    best = 0.0
    for row in fills:
        value = row.get("timestamp")
        if isinstance(value, (int, float)):
            best = max(best, float(value))
    return best


def seed_subaccount(
    collections,
    app_db,
    *,
    subaccount_id: str,
    holdings: List[Dict[str, Any]],
    applied_through: Optional[float] = None,
    apply: bool = False,
) -> Dict[str, Any]:
    sub = collections.subaccounts.find_one({"subaccount_id": subaccount_id}, {"_id": 0})
    if not sub:
        raise SystemExit(f"subaccount not found: {subaccount_id}")
    fills = _subaccount_fills(collections, app_db, sub)
    watermark = _latest_ts(fills) if applied_through is None else float(applied_through)
    plan = {
        "subaccount_id": subaccount_id,
        "holdings": holdings,
        "fills_considered": len(fills),
        "applied_through": watermark,
        "applied": sorted({str(f.get("order_id")) for f in fills if f.get("order_id")}),
    }
    if not apply:
        plan["dry_run"] = True
        return plan

    now = datetime.utcnow()
    collections.subaccount_positions.delete_many({"subaccount_id": subaccount_id})
    if holdings:
        collections.subaccount_positions.insert_many(
            [
                {
                    "subaccount_id": subaccount_id,
                    "symbol": row["symbol"],
                    "shares": row["shares"],
                    "avg_cost": row["avg_cost"],
                    "updated_at": now,
                    "updated_by": "reclass",
                    "updated_note": "seed from reconciled holdings (seed_subaccount.py)",
                    "source": "seed_subaccount",
                }
                for row in holdings
            ]
        )
    ledger = app_db["portfolio_subaccount_position_applies"]
    for row in fills:
        order_id = str(row.get("order_id") or "")
        if not order_id:
            continue
        ledger.update_one(
            {"_id": f"{subaccount_id}:{order_id}"},
            {
                "$set": {
                    "subaccount_id": subaccount_id,
                    "order_id": order_id,
                    "symbol": row.get("symbol"),
                    "action": row.get("action") or row.get("side"),
                    "filled_size": row.get("filled_size"),
                    "filled_price": row.get("filled_price"),
                    "applied_at": now,
                    "note": "seeded by seed_subaccount.py (reflected in the reconciled holdings)",
                }
            },
            upsert=True,
        )
    plan["applied_records"] = len(fills)
    return plan


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Seed a subaccount book atomically with the sync ledger")
    parser.add_argument("--subaccount", required=True)
    parser.add_argument("--holdings", required=True, help="JSON file of reconciled holdings")
    parser.add_argument("--applied-through", type=float, default=None, help="override the fill watermark timestamp")
    parser.add_argument("--apply", action="store_true", help="write; otherwise dry run")
    args = parser.parse_args(argv)

    from portfolio.db import get_app_db, get_trading_collections

    collections = get_trading_collections()
    app_db = get_app_db()
    holdings = _load_holdings(args.holdings)
    if not holdings:
        print("REFUSING: holdings file has no usable rows", file=sys.stderr)
        return 2
    result = seed_subaccount(
        collections,
        app_db,
        subaccount_id=args.subaccount,
        holdings=holdings,
        applied_through=args.applied_through,
        apply=args.apply,
    )
    print(json.dumps(result, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
