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
    AUTO_LIVE_APPROVE_REVIEWER,
    AUTO_PAPER_APPROVE_REVIEWER,
    LIVE_EXECUTION_MODE_AUTO_PUBLISH,
    LIVE_EXECUTION_MODE_MANUAL_REVIEW,
    PAPER_EXECUTION_MODE_AUTO_SHADOW,
    PAPER_EXECUTION_MODE_MANUAL_REVIEW,
    RECORD_KIND_TRADE_PLAN,
)
from portfolio.db import TradingCollections, ensure_trading_indexes
from portfolio.lineage import get_lineage_control, latest_position_snapshot
from portfolio.market_data import latest_close_prices_on_or_before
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
    price_fetcher: Optional[Any] = None,
    generate_sell_plan: bool = True,
) -> Dict[str, Any]:
    """Daily, idempotent take-profit scan for one lineage."""
    ensure_trading_indexes(collections)
    base_date = normalize_date(base_date) or base_date
    existing = collections.take_profit_runs.find_one(
        {
            "strategy_template_id": strategy_template_id,
            "params_hash": params_hash,
            "user_id": user_id,
            "base_date": base_date,
            "status": "completed",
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

    symbols = [str(row.get("symbol") or "") for row in positions if row.get("symbol")]
    if price_fetcher is not None:
        close_prices, price_dates = price_fetcher(data_db, symbols, base_date)
    else:
        close_prices, price_dates = latest_close_prices_on_or_before(data_db, symbols, base_date)

    items: List[Dict[str, Any]] = []
    triggered: List[str] = []
    for row in positions:
        symbol = str(row.get("symbol") or "")
        if not symbol:
            continue
        result = check_take_profit_position(
            symbol=symbol,
            shares=int(row.get("shares", 0) or 0),
            cost_basis=row.get("cost_basis"),
            close=close_prices.get(symbol),
            take_profit_pct=take_profit_pct,
        )
        result["name"] = row.get("name", "")
        result["industry"] = row.get("industry", "")
        result["price_trade_date"] = price_dates.get(symbol)
        items.append(result)
        if result.get("triggered"):
            triggered.append(symbol)

    now = datetime.utcnow()
    run_doc: Dict[str, Any] = {
        "run_id": str(uuid.uuid4()),
        "strategy_template_id": strategy_template_id,
        "params_hash": params_hash,
        "user_id": user_id,
        "params_override": dict(params_override or {}),
        "base_date": base_date,
        "take_profit_pct": take_profit_pct,
        "positions_checked": len(items),
        "triggered_symbols": triggered,
        "checked": items,
        "status": "completed" if not generate_sell_plan or not triggered else "running",
        "sell_plan_id": None,
        "created_at": now,
        "updated_at": now,
    }
    collections.take_profit_runs.insert_one(dict(run_doc))
    if not generate_sell_plan or not triggered:
        return run_doc

    config = dict(load_strategy_config(collections, strategy_template_id))
    try:
        plan_doc = generate_take_profit_sell_plan(
            collections,
            data_db,
            run_doc=run_doc,
            positions=positions,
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
        {
            "$set": {
                "status": "completed",
                "sell_plan_id": plan_doc.get("plan_id"),
                "updated_at": datetime.utcnow(),
            }
        },
    )
    run_doc["sell_plan_id"] = plan_doc.get("plan_id")
    run_doc["status"] = "completed"
    return run_doc


def generate_take_profit_sell_plan(
    collections: TradingCollections,
    data_db,
    *,
    run_doc: Mapping[str, Any],
    positions: Any,
    config: Mapping[str, Any],
) -> Dict[str, Any]:
    """Materialise the triggered sells as a normal sell plan (next open)."""
    base_date = normalize_date(run_doc.get("base_date")) or str(run_doc.get("base_date") or "")
    strategy_template_id = str(run_doc.get("strategy_template_id") or "")
    params_hash = str(run_doc.get("params_hash") or "")
    user_id = str(run_doc.get("user_id") or "")
    triggered = {str(symbol) for symbol in (run_doc.get("triggered_symbols") or []) if symbol}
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
        item_count = (
            collections.trade_plan_items.count_documents({"plan_id": existing_plan_id})
            if existing_plan_id
            else 0
        )
        if item_count > 0:
            return existing
        if existing_plan_id:
            collections.trade_plans.delete_one({"plan_id": existing_plan_id})
            collections.trade_plan_items.delete_many({"plan_id": existing_plan_id})

    position_by_symbol = {str(row.get("symbol")): row for row in positions if row.get("symbol")}
    symbols = sorted(triggered)
    close_prices, price_dates = latest_close_prices_on_or_before(data_db, symbols, base_date)
    template = dict(load_strategy_config(collections, strategy_template_id))
    plan_id = (
        f"{build_user_plan_id(strategy_template_id, base_date, user_id, params_hash)}"
        f"_takeprofit_{uuid.uuid4().hex[:6]}"
    )
    now = datetime.utcnow()
    items: List[Dict[str, Any]] = []
    sell_amount = 0.0
    for rank, symbol in enumerate(symbols, start=1):
        pos = position_by_symbol.get(symbol) or {}
        shares = int(pos.get("shares", 0) or 0)
        if shares <= 0:
            continue
        price = close_prices.get(symbol)
        amount = shares * float(price or 0)
        sell_amount += amount
        items.append(
            {
                "plan_id": plan_id,
                "user_id": user_id,
                "rank": rank,
                "symbol": symbol,
                "name": pos.get("name", ""),
                "industry": pos.get("industry", ""),
                "action": "sell",
                "current_shares": shares,
                "target_shares": 0,
                "delta_shares": -shares,
                "estimated_price": price,
                "price_trade_date": price_dates.get(symbol),
                "blockers": [],
            }
        )
    if not items:
        raise ValueError("take-profit sell plan has no sellable positions")

    paper_execution_mode = str(config.get("paper_execution_mode") or PAPER_EXECUTION_MODE_MANUAL_REVIEW)
    auto_shadow = paper_execution_mode == PAPER_EXECUTION_MODE_AUTO_SHADOW
    control = get_lineage_control(collections, strategy_template_id, params_hash, user_id)
    live_execution_mode = str(
        control.get("live_execution_mode")
        or config.get("live_execution_mode")
        or LIVE_EXECUTION_MODE_MANUAL_REVIEW
    )
    live_auto_publish = (
        str(control.get("execution_venue") or "") == "live"
        and not bool(control.get("paused"))
        and live_execution_mode == LIVE_EXECUTION_MODE_AUTO_PUBLISH
    )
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
        "live_execution_mode": live_execution_mode,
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
            "estimated_sell_amount": sell_amount,
            "estimated_turnover": sell_amount,
            "take_profit_triggered_symbols": symbols,
        },
        "created_at": now,
        "updated_at": now,
    }
    collections.trade_plans.insert_one(plan_doc)
    try:
        collections.trade_plan_items.insert_many(items)
        final_status = "approved" if (auto_shadow or live_auto_publish) else "needs_review"
        status_update: Dict[str, Any] = {"status": final_status, "updated_at": datetime.utcnow()}
        if auto_shadow:
            status_update["reviewer"] = AUTO_PAPER_APPROVE_REVIEWER
            status_update["approved_at"] = datetime.utcnow()
        elif live_auto_publish:
            status_update["reviewer"] = AUTO_LIVE_APPROVE_REVIEWER
            status_update["approved_at"] = datetime.utcnow()
        collections.trade_plans.update_one({"plan_id": plan_id}, {"$set": status_update})
        plan_doc.update(status_update)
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
