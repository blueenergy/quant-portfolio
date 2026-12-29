"""Place/cancel off-cycle live orders on a QMT shared-memory account.

Used for account corrections that are not strategy signals (e.g. liquidating a
paper-only lineage that was published live by mistake). Orders are placed
through the same ``QmtShmBroker`` the live trader uses, so they show up in the
brokerage account and in ``finance.trade_executions`` like any other order;
they never create ``trade_signals`` and never touch a lineage ledger.

Safety:
  * requires ``--confirm`` (dry-run otherwise);
  * refuses anything that is not a live limit SALE for a symbol listed in
    ``--symbols SYMBOL:SHARES``;
  * the QMT gateway config must be the writable admin channel for the account,
    not the per-trader channel (that one serves signals and must stay reserved).

Usage (inside the quant-portfolio container, which has the shm client):
    python tools/offcycle_live_order.py --account 62129066 \
        --config /tmp/config.qmt_shm_gj_sim.admin.json \
        --remark-prefix fix-0667f7f6 --symbols 600018.SH:19400,... --confirm
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from typing import Any, Dict, List, Tuple

from pymongo import MongoClient


_SHIM_BROKER = None


def _load_broker(config_path: str, account_id: str):
    global _SHIM_BROKER
    if _SHIM_BROKER is not None:
        return _SHIM_BROKER
    from quant_trader.broker_qmt_shm import QmtShmBroker  # type: ignore

    with open(config_path, "r", encoding="utf-8") as fh:
        cfg = json.load(fh)
    shm_config = dict(cfg.get("qmt_shm") or cfg)
    if str(shm_config.get("account_id") or "") != str(account_id):
        raise SystemExit(f"config account_id={shm_config.get('account_id')} != --account {account_id}")
    if not shm_config.get("allow_orders"):
        raise SystemExit("refusing: qmt_shm.allow_orders is false in the config")
    _SHIM_BROKER = QmtShmBroker(str(account_id), shm_config=shm_config)
    return _SHIM_BROKER


def _parse_symbols(raw: List[str]) -> List[Tuple[str, int]]:
    out: List[Tuple[str, int]] = []
    for item in raw:
        sym, _, shares = item.partition(":")
        sym = sym.strip()
        try:
            qty = int(shares)
        except ValueError:
            raise SystemExit(f"bad --symbols entry {item!r}; expected SYMBOL:SHARES")
        if not sym or qty <= 0:
            raise SystemExit(f"bad --symbols entry {item!r}")
        out.append((sym, qty))
    return out


def _account() -> Dict[str, Any]:
    client = MongoClient(os.environ["MONGO_URI"])
    return client[os.environ.get("MONGO_DB", "finance")]


def _positions(app, securities_account_id: str, symbols: List[str]) -> Dict[str, Dict[str, Any]]:
    return {
        row["symbol"]: row
        for row in app["trader_positions"].find(
            {"securities_account_id": securities_account_id, "symbol": {"$in": symbols}},
            {"_id": 0, "symbol": 1, "qty": 1, "can_use_volume": 1},
        )
    }


def _reference_price(broker, symbol: str) -> float:
    positions = broker.query_positions() or {}
    for code, row in positions.items():
        if str(code) == symbol or str(code).replace(".SH", "").replace(".SZ", "") == symbol.split(".")[0]:
            return float(row.get("last_price") or row.get("market_price") or 0.0)
    return 0.0


def build_correction_signals(
    *,
    account_id: str,
    securities_account_id: str,
    broker,
    pairs: List[Tuple[str, int]],
    remark_prefix: str,
    user_id: str | None,
    slip_pct: float = 0.01,
) -> List[Dict[str, Any]]:
    now = datetime.now()
    stamp = now.strftime("%Y%m%d%H%M%S")
    signals = []
    for idx, (symbol, shares) in enumerate(pairs):
        ref = _reference_price(broker, symbol)
        signals.append(
            {
                "order_id": f"{remark_prefix}-{stamp}-{idx}-{symbol}",
                "user_id": user_id,
                "securities_account_id": securities_account_id,
                "account_id": account_id,
                "broker": getattr(broker, "broker_name", "qmt_shm"),
                "mode": "live",
                "is_executable": True,
                "source": "offcycle_correction",
                "symbol": symbol,
                "action": "sell",
                "size": shares,
                "order_type": "limit",
                "price": round(ref * (1.0 - slip_pct), 2) if ref > 0 else 0.0,
                "execution_phase": "sell",
                "strategy": "offcycle_correction",
                "plan_id": None,
                "params_hash": None,
                "remark": f"{remark_prefix}-{idx}",
            }
        )
    return signals


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account", required=True, help="QMT account_id, e.g. 62129066")
    parser.add_argument("--securities-account-id", required=True, help="finance.securities_accounts._id")
    parser.add_argument("--config", required=True, help="writable qmt_shm admin config json")
    parser.add_argument("--symbols", nargs="+", required=True, metavar="SYMBOL:SHARES")
    parser.add_argument("--remark-prefix", required=True)
    parser.add_argument("--user-id", default=None)
    parser.add_argument("--confirm", action="store_true")
    args = parser.parse_args(argv)

    pairs = _parse_symbols(args.symbols)
    broker = _load_broker(args.config, args.account)
    app = _account()
    positions = _positions(app, args.securities_account_id, [s for s, _ in pairs])

    rows = []
    blocked = []
    for symbol, shares in pairs:
        pos = positions.get(symbol) or {}
        can_use = int(pos.get("can_use_volume") or 0)
        held = int(pos.get("qty") or 0)
        ok = shares <= can_use
        rows.append({"symbol": symbol, "sell": shares, "held": held, "can_use": can_use, "ok": ok})
        if not ok:
            blocked.append(symbol)
    for row in rows:
        print(json.dumps(row))
    if blocked:
        print(f"REFUSING: sell exceeds can_use_volume for {blocked}")
        return 2
    if not args.confirm:
        print("dry run; pass --confirm to place")
        return 0

    signals = build_correction_signals(
        account_id=args.account,
        securities_account_id=args.securities_account_id,
        broker=broker,
        pairs=pairs,
        remark_prefix=args.remark_prefix,
        user_id=args.user_id,
    )
    if any(sig["price"] <= 0 for sig in signals):
        missing = [sig["symbol"] for sig in signals if sig["price"] <= 0]
        print(f"REFUSING: no live reference price for {missing}")
        return 2
    placed = []
    for sig in signals:
        try:
            broker_id = broker.place_order(sig)
            doc = {
                "order_id": sig["order_id"],
                "symbol": sig["symbol"],
                "action": "sell",
                "size": sig["size"],
                "target_price": sig["price"],
                "securities_account_id": sig["securities_account_id"],
                "account_id": sig["account_id"],
                "broker": sig["broker"],
                "mode": "live",
                "source": "offcycle_correction",
                "status": "submitted",
                "qmt_order_id": broker_id,
                "remark": sig["remark"],
                "user_id": sig["user_id"],
                "timestamp": __import__("time").time(),
                "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            app["trade_executions"].insert_one(doc)
            placed.append({"symbol": sig["symbol"], "order_id": sig["order_id"], "broker_id": broker_id})
        except Exception as exc:  # noqa: BLE001
            placed.append({"symbol": sig["symbol"], "order_id": sig["order_id"], "error": str(exc)})
    for row in placed:
        print(json.dumps(row))
    return 0 if all("error" not in row for row in placed) else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
