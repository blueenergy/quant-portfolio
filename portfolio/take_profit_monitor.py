"""Daily take-profit monitor for paper/live portfolio lineages.

Symmetric to ``portfolio.trailing_stop`` but triggered on the *upside*: a
position whose latest close is at or above ``cost_basis * (1 + pct)`` is sold
in full at the next open.

Why this exists: the take-profit that ``portfolio.take_profit`` persists into a
plan snapshot is an *intraday* QMT conditional order — it only ever fires for
live venues, because ``quantTrader`` arms it after a BUY fills. Paper books
fill from plan items at the next open and never see that order, so a paper
lineage with ``take_profit_pct`` set would silently simulate "hold to
rebalance".

This monitor closes that gap: it turns take-profit into an ordinary sell plan
(``plan_type=take_profit_sell``) that the paper executor picks up like any
other plan, and it takes the same code path for live venues so both books
measure the same rule.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional

from pymongo import DESCENDING

from portfolio.calendar import next_trading_date, normalize_date
from portfolio.constants import (
    AUTO_PAPER_APPROVE_REVIEWER,
    PAPER_EXECUTION_MODE_AUTO_SHADOW,
    PAPER_EXECUTION_MODE_MANUAL_REVIEW,
    RECORD_KIND_TRADE_PLAN,
)
from portfolio.db import TradingCollections, ensure_trading_indexes
from portfolio.lineage import get_lineage_control, latest_position_snapshot
from portfolio.strategies import build_user_plan_id, load_strategy_config, strategy_display_name
from portfolio.take_profit import (
    LINEAGE_TAKE_PROFIT_FIELD,
    resolve_take_profit_pct_for_lineage,
)

TAKE_PROFIT_PLAN_TYPE = "take_profit_sell"
TAKE_PROFIT_ORIGIN = "take_profit_monitor"

#: A price within this fraction of the trigger is treated as already there.
_PRICE_EPS = 1e-9


def _to_float(value: Any) -> Optional[float]:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if numeric <= 0:
        return None
    return numeric


def check_take_profit_position(
    *,
    symbol: str,
    shares: int,
    cost_basis: Optional[float],
    close: Optional[float],
    take_profit_pct: float,
) -> Dict[str, Any]:
    """Evaluate one position. Pure function so it is trivially testable."""
    base = _to_float(cost_basis)
    mark = _to_float(close)
    if shares <= 0:
        return {"symbol": symbol, "triggered": False, "skipped_reason": "no_shares"}
    if base is None:
        return {"symbol": symbol, "triggered": False, "skipped_reason": "missing_cost_basis"}
    if mark is None:
        return {"symbol": symbol, "triggered": False, "skipped_reason": "missing_price"}
    target = base * (1.0 + take_profit_pct)
    gain = mark / base - 1.0
    return {
        "symbol": symbol,
        "triggered": mark + _PRICE_EPS >= target,
        "shares": shares,
        "cost_basis": base,
        "close": mark,
        "target_price": target,
        "gain_pct": gain,
        "distance_to_target_pct": (mark - target) / target if target else None,
        "skipped_reason": None,
    }


def run_take_profit_monitor(
    collections: TradingCollections,
    data_db,
    *,
    strategy_template_id: str,
    params_hash: str,
    user_id: str,
    base_date: str,
    params_override: Optional[Dict[str, Any]] = None,
    generate_sell_plan: bool = True,
) -> Dict[str, Any]:
    """Arm take-profit limit orders for every paper position (one run per day).

    This mirrors the live QMT conditional order: a sell limit at
    ``cost_basis * (1 + pct)`` that fills when the price touches it. Live
    already arms that order in ``quantTrader`` right after the BUY fills, so
    this monitor only runs for **paper** venues — otherwise a live book would
    get a second, duplicate sell plan.
    """
    ensure_trading_indexes(collections)
    base_date = normalize_date(base_date) or base_date
    control = get_lineage_control(collections, strategy_template_id, params_hash, user_id) or {}
    if str(control.get("execution_venue") or "paper") != "paper":
        return {"skipped": True, "reason": "live_venue_uses_qmt_conditional"}

    existing = collections.take_profit_runs.find_one(
        {
            "strategy_template_id": strategy_template_id,
            "params_hash": params_hash,
            "user_id": user_id,
            "base_date": base_date,
            "status": {"$in": ["completed", "armed"]},
        },
        {"_id": 0, "run_id": 1},
    )
    if existing:
        return {"skipped": True, "reason": "run_exists", "run_id": existing.get("run_id")}

    take_profit_pct = resolve_take_profit_pct_for_lineage(
        collections, strategy_template_id, params_hash, user_id
    )
    if take_profit_pct is None:
        return {"skipped": True, "reason": "take_profit_disabled"}

    snapshot = latest_position_snapshot(
        collections,
        strategy_template_id,
        base_date,
        user_id=user_id,
        params_hash=params_hash,
    )
    positions = [row for row in (snapshot.get("positions") or []) if int(row.get("shares", 0) or 0) > 0]
    if not positions:
        return {"skipped": True, "reason": "no_positions"}

    armed: List[Dict[str, Any]] = []
    skipped_reasons: Dict[str, str] = {}
    for row in positions:
        symbol = str(row.get("symbol") or "")
        if not symbol:
            continue
        cost = _to_float(row.get("cost_basis"))
        if cost is None:
            skipped_reasons[symbol] = "missing_cost_basis"
            continue
        armed.append(
            {
                "symbol": symbol,
                "name": row.get("name", ""),
                "industry": row.get("industry", ""),
                "shares": int(row.get("shares", 0) or 0),
                "cost_basis": cost,
                "limit_price": round(cost * (1.0 + take_profit_pct), 2),
            }
        )

    now = datetime.utcnow()
    run_doc: Dict[str, Any] = {
        "run_id": str(uuid.uuid4()),
        "strategy_template_id": strategy_template_id,
        "params_hash": params_hash,
        "user_id": user_id,
        "params_override": dict(params_override or {}),
        "base_date": base_date,
        "take_profit_pct": take_profit_pct,
        "positions_checked": len(positions),
        "armed_symbols": [item["symbol"] for item in armed],
        "skipped_reasons": skipped_reasons,
        "status": "armed" if (generate_sell_plan and armed) else "completed",
        "sell_plan_id": None,
        "created_at": now,
        "updated_at": now,
    }
    collections.take_profit_runs.insert_one(dict(run_doc))
    if not generate_sell_plan or not armed:
        return run_doc

    config = dict(load_strategy_config(collections, strategy_template_id))
    try:
        plan_doc = generate_take_profit_sell_plan(
            collections,
            data_db,
            run_doc=run_doc,
            armed=armed,
            config=config,
        )
    except Exception as exc:  # noqa: BLE001
        collections.take_profit_runs.update_one(
            {"run_id": run_doc["run_id"]},
            {"$set": {"status": "failed", "error_message": str(exc), "updated_at": datetime.utcnow()}},
        )
        raise
    collections.take_profit_runs.update_one(
        {"run_id": run_doc["run_id"]},
        {"$set": {"status": "completed", "sell_plan_id": plan_doc.get("plan_id"), "updated_at": datetime.utcnow()}},
    )
    run_doc["sell_plan_id"] = plan_doc.get("plan_id")
    run_doc["status"] = "completed"
    return run_doc


def _rebalance_sell_symbols(
    collections: TradingCollections,
    *,
    strategy_template_id: str,
    params_hash: str,
    user_id: str,
    execute_date: str,
) -> set:
    """Names a same-day rebalance plans to sell; the limit order must not touch them."""
    plans = list(
        collections.trade_plans.find(
            {
                "strategy_template_id": strategy_template_id,
                "params_hash": params_hash,
                "user_id": user_id,
                "plan_type": "rebalance",
                "execute_date": execute_date,
            },
            {"_id": 0, "plan_id": 1},
        )
    )
    plan_ids = [str(plan.get("plan_id")) for plan in plans if plan.get("plan_id")]
    if not plan_ids:
        return set()
    rows = collections.trade_plan_items.find(
        {"plan_id": {"$in": plan_ids}},
        {"_id": 0, "symbol": 1, "delta_shares": 1},
    )
    return {str(row.get("symbol")) for row in rows if int(row.get("delta_shares", 0) or 0) < 0}


def generate_take_profit_sell_plan(
    collections: TradingCollections,
    data_db,
    *,
    run_doc: Mapping[str, Any],
    armed: Any,
    config: Mapping[str, Any],
) -> Dict[str, Any]:
    """Materialise the armed limits as a limit sell plan for the next session."""
    base_date = normalize_date(run_doc.get("base_date")) or str(run_doc.get("base_date") or "")
    strategy_template_id = str(run_doc.get("strategy_template_id") or "")
    params_hash = str(run_doc.get("params_hash") or "")
    user_id = str(run_doc.get("user_id") or "")
    execute_date = next_trading_date(data_db, base_date)
    if not execute_date:
        raise ValueError(f"No next trading date after {base_date} for take-profit sell plan")

    existing = collections.trade_plans.find_one(
        {
            "strategy_template_id": strategy_template_id,
            "params_hash": params_hash,
            "user_id": user_id,
            "base_date": base_date,
            "plan_type": TAKE_PROFIT_PLAN_TYPE,
            "origin": TAKE_PROFIT_ORIGIN,
        },
        {"_id": 0, "plan_id": 1},
    )
    if existing:
        existing_plan_id = str(existing.get("plan_id") or "")
        if existing_plan_id and collections.trade_plan_items.count_documents({"plan_id": existing_plan_id}) > 0:
            return existing
        if existing_plan_id:
            collections.trade_plans.delete_one({"plan_id": existing_plan_id})
            collections.trade_plan_items.delete_many({"plan_id": existing_plan_id})

    skip = _rebalance_sell_symbols(
        collections,
        strategy_template_id=strategy_template_id,
        params_hash=params_hash,
        user_id=user_id,
        execute_date=execute_date,
    )
    armed_rows = [row for row in armed if str(row.get("symbol")) not in skip and int(row.get("shares", 0) or 0) > 0]
    if not armed_rows:
        raise ValueError("take-profit sell plan has no armable positions")

    template = dict(load_strategy_config(collections, strategy_template_id))
    plan_id = (
        f"{build_user_plan_id(strategy_template_id, base_date, user_id, params_hash)}"
        f"_takeprofit_{uuid.uuid4().hex[:6]}"
    )
    now = datetime.utcnow()
    items: List[Dict[str, Any]] = []
    notional = 0.0
    for rank, row in enumerate(sorted(armed_rows, key=lambda r: str(r.get("symbol"))), start=1):
        shares = int(row.get("shares", 0) or 0)
        limit_price = float(row.get("limit_price") or 0)
        notional += shares * limit_price
        items.append(
            {
                "plan_id": plan_id,
                "user_id": user_id,
                "rank": rank,
                "symbol": str(row.get("symbol")),
                "name": row.get("name", ""),
                "industry": row.get("industry", ""),
                "action": "sell",
                "current_shares": shares,
                "target_shares": 0,
                "delta_shares": -shares,
                "estimated_price": limit_price,
                "limit_price": limit_price,
                "price_trade_date": base_date,
                "blockers": [],
            }
        )

    paper_execution_mode = str(config.get("paper_execution_mode") or PAPER_EXECUTION_MODE_MANUAL_REVIEW)
    auto_shadow = paper_execution_mode == PAPER_EXECUTION_MODE_AUTO_SHADOW
    plan_doc = {
        "plan_id": plan_id,
        "strategy_template_id": strategy_template_id,
        "params_hash": params_hash,
        "user_id": user_id,
        "preset_id": run_doc.get("preset_id"),
        "params_override": dict(run_doc.get("params_override") or {}),
        "strategy_name": strategy_display_name(template, strategy_template_id),
        "base_date": base_date,
        "execute_date": execute_date,
        "plan_type": TAKE_PROFIT_PLAN_TYPE,
        "record_kind": RECORD_KIND_TRADE_PLAN,
        "origin": TAKE_PROFIT_ORIGIN,
        "take_profit_run_id": run_doc.get("run_id"),
        "take_profit_pct": run_doc.get("take_profit_pct"),
        "is_rebalance_day": False,
        "trading_enabled": True,
        "executable": True,
        "non_executable_reason": None,
        "paper_execution_mode": paper_execution_mode,
        "status": "generated",
        "reviewer": None,
        "approved_at": None,
        "params_snapshot": {
            **dict(config),
            LINEAGE_TAKE_PROFIT_FIELD: run_doc.get("take_profit_pct"),
        },
        "summary": {
            "selected_count": len(items),
            "buy_count": 0,
            "sell_count": len(items),
            "hold_count": 0,
            "estimated_sell_amount": notional,
            "estimated_turnover": 0.0,
            "take_profit_armed_symbols": [item["symbol"] for item in items],
            "take_profit_skipped_rebalance_sells": sorted(skip),
            "limit_order": True,
        },
        "created_at": now,
        "updated_at": now,
    }
    collections.trade_plans.insert_one(plan_doc)
    try:
        collections.trade_plan_items.insert_many(items)
        status = "approved" if auto_shadow else "needs_review"
        update: Dict[str, Any] = {"status": status, "updated_at": datetime.utcnow()}
        if auto_shadow:
            update["reviewer"] = AUTO_PAPER_APPROVE_REVIEWER
            update["approved_at"] = datetime.utcnow()
        collections.trade_plans.update_one({"plan_id": plan_id}, {"$set": update})
        plan_doc.update(update)
    except Exception:
        collections.trade_plan_items.delete_many({"plan_id": plan_id})
        collections.trade_plans.delete_one({"plan_id": plan_id})
        raise
    return plan_doc


def latest_take_profit_run(
    collections: TradingCollections,
    *,
    strategy_template_id: str,
    params_hash: str,
    user_id: str,
) -> Optional[Dict[str, Any]]:
    return collections.take_profit_runs.find_one(
        {
            "strategy_template_id": strategy_template_id,
            "params_hash": params_hash,
            "user_id": user_id,
        },
        {"_id": 0},
        sort=[("base_date", DESCENDING)],
    )
