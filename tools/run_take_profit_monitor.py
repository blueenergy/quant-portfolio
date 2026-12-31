#!/usr/bin/env python3
"""Run the daily take-profit scan for every lineage that has it enabled.

Cron (quant-portfolio, Asia/Shanghai)::

    15:40  python tools/run_take_profit_monitor.py

The scan is idempotent per (lineage, base_date): re-running it after the
run row exists is a no-op, and the sell plan it creates is reused rather than
duplicated. Paper books get the plan auto-approved (``auto_shadow``) and the
regular paper executor fills it at the next open; live books follow the
lineage's ``live_execution_mode``.

    python tools/run_take_profit_monitor.py --date 20261231 --dry-run
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List

from portfolio.calendar import latest_trading_date_on_or_before, normalize_date
from portfolio.db import get_data_db, get_trading_collections
from portfolio.take_profit_monitor import run_take_profit_monitor


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the take-profit monitor once.")
    parser.add_argument("--date", default=None, help="base date YYYYMMDD (default: latest trading day)")
    parser.add_argument("--dry-run", action="store_true", help="scan only, do not write a sell plan")
    parser.add_argument("--json", action="store_true", help="print machine-readable summary")
    parser.add_argument("--only-hash", default=None, help="restrict to one params_hash")
    return parser.parse_args()


def _enabled_lineages(collections, only_hash: str = None) -> List[Dict[str, Any]]:
    query: Dict[str, Any] = {"take_profit_pct": {"$nin": [None, 0]}, "paused": {"$ne": True}}
    if only_hash:
        query["params_hash"] = only_hash
    return list(
        collections.lineage_controls.find(
            query,
            {
                "_id": 0,
                "strategy_template_id": 1,
                "params_hash": 1,
                "user_id": 1,
                "execution_venue": 1,
                "take_profit_pct": 1,
            },
        )
    )


def main() -> int:
    args = _parse_args()
    collections = get_trading_collections()
    data_db = get_data_db()
    base_date = normalize_date(args.date) if args.date else latest_trading_date_on_or_before(
        data_db, normalize_date(None) or ""
    )
    if not base_date:
        print("no trading date resolved", file=sys.stderr)
        return 2

    rows = _enabled_lineages(collections, args.only_hash)
    results = []
    for control in rows:
        try:
            out = run_take_profit_monitor(
                collections,
                data_db,
                strategy_template_id=str(control.get("strategy_template_id") or ""),
                params_hash=str(control.get("params_hash") or ""),
                user_id=str(control.get("user_id") or ""),
                base_date=base_date,
                generate_sell_plan=not args.dry_run,
            )
        except Exception as exc:  # noqa: BLE001
            out = {"error": str(exc)}
        results.append({**control, "result": out})

    if args.json:
        print(json.dumps(results, ensure_ascii=False, default=str, indent=1))
    else:
        for row in results:
            res = row.get("result") or {}
            if res.get("error"):
                print(f"[FAIL] {row.get('params_hash')} {res['error']}")
            elif res.get("skipped"):
                print(f"[skip] {row.get('params_hash')} {res.get('reason')}")
            else:
                trig = res.get("triggered_symbols") or []
                print(
                    f"[ok] {row.get('params_hash')} checked={res.get('positions_checked')} "
                    f"triggered={len(trig)} plan={res.get('sell_plan_id')}"
                )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
