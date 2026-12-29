"""Place off-cycle live orders on a QMT shared-memory account (account-side correction).

Used for account corrections that are not strategy signals, e.g. liquidating a
paper-only lineage that was published live by mistake. Orders go through the
same ``QmtShmBroker`` the live trader uses (gateway ``place`` action -> QMT
``passorder``). They create no ``trade_signals`` and touch no lineage ledger.
Submitted orders are recorded in ``finance.trade_executions`` with
``source=offcycle_correction``.

Runs where ``quant_trader`` is importable (Windows trader host, Python 3.11);
the portfolio container does not ship the shm client.

Safety:
  * dry run unless ``--confirm``;
  * only SELL orders are allowed, with ``--market`` or an explicit ``--limit-price-PCT``;
  * shares are checked against the live broker ``can_use_volume`` snapshot (and
    against ``finance.trader_positions`` when the broker snapshot lacks a row);
  * the config's ``qmt_shm.allow_orders`` must be true and its account must match.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Tuple


def _parse_symbols(raw: List[str]) -> List[Tuple[str, int]]:
    out: List[Tuple[str, int]] = []
    for item in raw:
        sym, _, shares = item.partition(":")
        try:
            qty = int(shares)
        except ValueError:
            raise SystemExit(f"bad --symbols entry {item!r}; expected SYMBOL:SHARES")
        if not sym or qty <= 0:
            raise SystemExit(f"bad --symbols entry {item!r}")
        out.append((sym.strip(), qty))
    return out


def _load_broker(config_path: str, account_id: str):
    from quant_trader.broker_qmt_shm import QmtShmBroker  # type: ignore

    with open(config_path, "r", encoding="utf-8") as fh:
        cfg = json.load(fh)
    shm_config = dict(cfg.get("qmt_shm") or cfg)
    if str(shm_config.get("account_id") or "") != str(account_id):
        raise SystemExit(f"config account_id={shm_config.get('account_id')} != --account {account_id}")
    if not shm_config.get("allow_orders"):
        raise SystemExit("refusing: qmt_shm.allow_orders is false in the config")
    return QmtShmBroker(str(account_id), shm_config=shm_config), shm_config


def _mongo_app():
    from pymongo import MongoClient

    client = MongoClient(
        os.environ.get("MONGO_URI")
        or "mongodb://admin:changeme@127.0.0.1:27017/?authSource=admin&directConnection=true"
    )
    return client[os.environ.get("MONGO_DB", "finance")]


def _can_use_from_broker(broker, symbol: str) -> int | None:
    positions = broker.query_positions() or {}
    base = symbol.split(".")[0]
    for code, row in positions.items():
        if str(code).split(".")[0] == base:
            return int(row.get("can_use_volume") or 0)
    return None


def _can_use_from_db(app, securities_account_id: str, symbol: str) -> int | None:
    row = app["trader_positions"].find_one(
        {"securities_account_id": securities_account_id, "symbol": symbol},
        {"_id": 0, "qty": 1, "can_use_volume": 1},
    )
    if not row:
        return None
    return int(row.get("can_use_volume") or 0)


def collect_fills(broker, order_ids_by_broker, *, poll_seconds: float = 10.0):
    """Collect broker deal rows for the given broker order ids, keyed by original order_id.

    A submitted order is not necessarily a filled one, and the gateway's deal
    rows carry a ``side``/``side_code`` that is not the trade direction (see
    ``shm_deals_archive.normalize_deal``); callers take only quantity/price and
    keep the order's own ``action`` as the direction.
    """
    wanted = {str(bid): oid for bid, oid in order_ids_by_broker.items() if bid}
    found: Dict[str, Dict[str, Dict[str, Any]]] = {}
    deadline = time.time() + poll_seconds
    while wanted and time.time() < deadline:
        for row in broker.query_deals_raw() or []:
            bid = str(row.get("order_id") or "")
            oid = wanted.get(bid)
            if not oid:
                continue
            found.setdefault(oid, {})[str(row.get("trade_id") or "")] = row
        wanted = {bid: oid for bid, oid in wanted.items() if oid not in found}
        if wanted:
            time.sleep(1.0)
    return {oid: list(rows.values()) for oid, rows in found.items()}


def summarize_fills(fills):
    volume = sum(int(row.get("volume") or 0) for row in fills)
    amount = sum(
        float(row.get("amount") or 0.0) or int(row.get("volume") or 0) * float(row.get("price") or 0.0)
        for row in fills
    )
    times = [str(row.get("trade_time") or "") for row in fills if row.get("trade_time")]
    return {
        "filled_size": volume,
        "filled_price": round(amount / volume, 4) if volume else 0.0,
        "filled_at": max(times) if times else None,
        "fills": [
            {
                "trade_id": row.get("trade_id"),
                "price": float(row.get("price") or 0.0),
                "volume": int(row.get("volume") or 0),
                "trade_time": row.get("trade_time"),
            }
            for row in fills
        ],
    }


def _build_signal(
    *,
    idx: int,
    symbol: str,
    shares: int,
    stamp: str,
    remark_prefix: str,
    account_id: str,
    securities_account_id: str,
    broker_name: str,
    user_id: str | None,
    limit_price: float | None,
) -> Dict[str, Any]:
    signal = {
        "order_id": f"{remark_prefix}-{stamp}-{idx}",
        "user_id": user_id,
        "securities_account_id": securities_account_id,
        "account_id": account_id,
        "broker": broker_name,
        "mode": "live",
        "is_executable": True,
        "source": "offcycle_correction",
        "symbol": symbol,
        "action": "SELL",
        "size": shares,
        "order_type": "limit" if limit_price else "market",
        "strategy": "offcycle_correction",
        "remark": f"{remark_prefix}-{stamp}-{idx}",
    }
    if limit_price:
        signal["price"] = float(limit_price)
    return signal


def _expected_size(pairs, symbol: str) -> int:
    for sym, shares in pairs:
        if sym == symbol:
            return int(shares)
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account", required=True, help="QMT account_id, e.g. 62129066")
    parser.add_argument("--securities-account-id", required=True)
    parser.add_argument("--config", required=True, help="writable qmt_shm config json (generated_configs)")
    parser.add_argument("--symbols", nargs="+", required=True, metavar="SYMBOL:SHARES")
    parser.add_argument("--remark-prefix", required=True)
    parser.add_argument("--user-id", default=None)
    parser.add_argument("--market", action="store_true", help="market order (gateway PRICE_TYPE_LATEST)")
    parser.add_argument(
        "--limit-offset-pct",
        type=float,
        default=None,
        help="limit price = last price * (1 - pct/100); mutually exclusive with --market",
    )
    parser.add_argument("--confirm", action="store_true")
    args = parser.parse_args(argv)

    pairs = _parse_symbols(args.symbols)
    broker, shm_config = _load_broker(args.config, args.account)
    app = _mongo_app()

    rows = []
    blocked = []
    for symbol, shares in pairs:
        can_use = _can_use_from_broker(broker, symbol)
        source = "broker"
        if can_use is None:
            can_use = _can_use_from_db(app, args.securities_account_id, symbol)
            source = "trader_positions"
        can_use = int(can_use or 0)
        ok = shares <= can_use
        rows.append({"symbol": symbol, "sell": shares, "can_use": can_use, "source": source, "ok": ok})
        if not ok:
            blocked.append(symbol)
    for row in rows:
        print(json.dumps(row))
    if blocked:
        print(f"REFUSING: sell exceeds can_use_volume for {blocked}")
        broker.close()
        return 2
    if not args.confirm:
        print("dry run; pass --confirm to place")
        broker.close()
        return 0
    if not args.market and args.limit_offset_pct is None:
        print("REFUSING: pass --market or --limit-offset-pct")
        broker.close()
        return 2

    positions = broker.query_positions() or {}
    last_by_symbol: Dict[str, float] = {}
    for code, row in positions.items():
        last_by_symbol[str(code).split(".")[0]] = float(row.get("last_price") or 0.0)

    stamp = datetime.now().strftime("%Y%m%d%H%M%S")
    results = []
    for idx, (symbol, shares) in enumerate(pairs):
        limit_price = None
        if not args.market:
            last = last_by_symbol.get(symbol.split(".")[0]) or 0.0
            if last <= 0:
                results.append({"symbol": symbol, "error": "no last price for limit order"})
                continue
            limit_price = round(last * (1.0 - float(args.limit_offset_pct) / 100.0), 2)
        signal = _build_signal(
            idx=idx,
            symbol=symbol,
            shares=shares,
            stamp=stamp,
            remark_prefix=args.remark_prefix,
            account_id=args.account,
            securities_account_id=args.securities_account_id,
            broker_name=str(shm_config.get("broker") or "qmt_shm"),
            user_id=args.user_id,
            limit_price=limit_price,
        )
        try:
            broker_id = broker.place_order(signal)
        except Exception as exc:  # noqa: BLE001
            results.append({"symbol": symbol, "order_id": signal["order_id"], "error": str(exc)})
            continue
        app["trade_executions"].insert_one(
            {
                "order_id": signal["order_id"],
                "symbol": symbol,
                "action": "sell",
                "size": shares,
                "filled_size": 0,
                "filled_price": 0.0,
                "target_price": limit_price or 0.0,
                "order_type": signal["order_type"],
                "status": "submitted",
                "qmt_order_id": broker_id,
                "broker_order_id": broker_id,
                "securities_account_id": args.securities_account_id,
                "account_id": args.account,
                "broker": signal["broker"],
                "mode": "live",
                "source": "offcycle_correction",
                "remark": signal["remark"],
                "order_remark": signal["remark"],
                "user_id": args.user_id,
                "timestamp": time.time(),
                "ingested_at": time.time(),
                "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
        results.append({"symbol": symbol, "order_id": signal["order_id"], "broker_id": broker_id})
    # Backfill real fills now instead of leaving every row "submitted": the next
    # run would otherwise treat these shares as still held.
    fills_by_order = collect_fills(
        broker,
        {str(row["broker_id"]): row["order_id"] for row in results if row.get("broker_id")},
        poll_seconds=10.0,
    )
    for row in results:
        fills = fills_by_order.get(str(row.get("order_id"))) or []
        if not fills:
            continue
        summary = summarize_fills(fills)
        app["trade_executions"].update_one(
            {"order_id": row["order_id"]},
            {
                "$set": {
                    **summary,
                    "status": "filled" if summary["filled_size"] >= _expected_size(pairs, row["symbol"]) else "partial",
                    "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }
            },
        )
        row.update({k: summary[k] for k in ("filled_size", "filled_price")})
    broker.close()
    for row in results:
        print(json.dumps(row))
    return 0 if all("error" not in row for row in results) else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
