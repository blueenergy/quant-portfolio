#!/usr/bin/env python3
"""Daily reconcile: subaccount position table vs the replayed live snapshot.

Dual-write step 3c. The two books answer the same question from different
sources:

* ``portfolio_subaccount_positions`` -- written by ``sync_subaccount_positions``
  from ``finance.trade_executions`` (idempotent, whitelist-scoped);
* ``portfolio_live_snapshots.positions`` -- replayed from the lineage bundle
  (signals + executions + book_attribution).

While both are maintained they must agree; a diff means one path missed or
double-counted a fill. Read-only: prints a JSON report and exits non-zero when
an enabled subaccount differs, so a cron job / watcher can alert.

Usage:
    python tools/subaccount_reconcile.py               # all enabled subaccounts
    python tools/subaccount_reconcile.py --subaccount sa_967400d3
    python tools/subaccount_reconcile.py --json        # machine-readable only
"""

from __future__ import annotations

import argparse
import json
import os
import sys


def _enabled_from_env() -> list[str]:
    raw = str(os.getenv("SUBACCOUNT_SYNC_ENABLED") or "").strip()
    return sorted({part.strip() for part in raw.split(",") if part.strip()})


def _live_snapshots(collections):
    coll = getattr(collections, "live_snapshots", None)
    if coll is not None:
        return coll
    from portfolio.db import get_trading_db

    return get_trading_db()["portfolio_live_snapshots"]


def _shares_by_symbol(rows) -> dict[str, int]:
    out: dict[str, int] = {}
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        shares = int(row.get("shares") or 0)
        if symbol and shares > 0:
            out[symbol] = shares
    return out


def reconcile_one(collections, subaccount: dict) -> dict:
    sid = str(subaccount.get("subaccount_id") or "")
    params_hash = str(subaccount.get("legacy_params_hash") or "")
    table = _shares_by_symbol(
        collections.subaccount_positions.find({"subaccount_id": sid}, {"_id": 0, "symbol": 1, "shares": 1})
    )
    snapshot = _live_snapshots(collections).find_one(
        {"params_hash": params_hash}, {"_id": 0, "positions": 1}
    ) or {}
    replayed = _shares_by_symbol(snapshot.get("positions") or [])
    symbols = sorted(set(table) | set(replayed))
    diffs = [
        {"symbol": s, "table": table.get(s, 0), "snapshot": replayed.get(s, 0), "diff": table.get(s, 0) - replayed.get(s, 0)}
        for s in symbols
        if table.get(s, 0) != replayed.get(s, 0)
    ]
    return {
        "subaccount_id": sid,
        "legacy_params_hash": params_hash,
        "ok": not diffs,
        "table_positions": len(table),
        "snapshot_positions": len(replayed),
        "diffs": diffs,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile subaccount positions with the live snapshot")
    parser.add_argument("--subaccount", action="append", default=None, help="subaccount_id (repeatable); default: SUBACCOUNT_SYNC_ENABLED")
    parser.add_argument("--json", action="store_true", help="print only the JSON report")
    parser.add_argument("--alert", action="store_true", help="send a DingTalk alert on DIFF")
    args = parser.parse_args(argv)

    from portfolio.db import get_trading_collections

    collections = get_trading_collections()
    wanted = sorted(set(args.subaccount or _enabled_from_env()))
    if not wanted:
        report = {"enabled": [], "results": [], "ok": True, "note": "no subaccounts enabled"}
    else:
        subs = list(
            collections.subaccounts.find(
                {"subaccount_id": {"$in": wanted}}, {"_id": 0, "subaccount_id": 1, "legacy_params_hash": 1}
            )
        )
        missing = sorted(set(wanted) - {str(s.get("subaccount_id")) for s in subs})
        results = [reconcile_one(collections, sub) for sub in subs]
        report = {
            "enabled": wanted,
            "missing_subaccounts": missing,
            "results": results,
            "ok": not missing and all(r["ok"] for r in results),
        }

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=1))
    else:
        print(f"enabled: {report.get('enabled')}")
        for res in report.get("results", []):
            status = "OK" if res["ok"] else "DIFF"
            print(f"[{status}] {res['subaccount_id']} table={res['table_positions']} snapshot={res['snapshot_positions']}")
            for d in res["diffs"]:
                print(f"    {d['symbol']}: table={d['table']} snapshot={d['snapshot']} diff={d['diff']:+d}")
        if report.get("missing_subaccounts"):
            print(f"missing subaccounts: {report['missing_subaccounts']}")
        print("RESULT:", "OK" if report.get("ok") else "DIFF")
    if args.alert and not report.get("ok"):
        try:
            from observability.alerts import send_ops_alert

            lines = []
            for res in report.get("results", []):
                if res["ok"]:
                    continue
                lines.append(f"- `{res['subaccount_id']}` table={res['table_positions']} snapshot={res['snapshot_positions']}")
                for d in res["diffs"]:
                    lines.append(f"   {d['symbol']}: table={d['table']} snapshot={d['snapshot']} diff={d['diff']:+d}")
            if report.get("missing_subaccounts"):
                lines.append(f"- missing: {report['missing_subaccounts']}")
            send_ops_alert("子账户持仓对账不一致", lines or ["no detail"])
        except Exception:  # noqa: BLE001 - alerting must not change the exit code
            pass
    return 0 if report.get("ok") else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
