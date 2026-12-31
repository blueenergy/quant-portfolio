"""Lineage controls, position snapshots, and capital baseline resolution."""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

from pymongo import DESCENDING

from portfolio.db import TradingCollections
from portfolio.market_data import latest_close_prices_on_or_before

log = logging.getLogger(__name__)


def _filled_quantity_from_signal(row: Dict[str, Any]) -> float:
    for key in ("filled_qty", "filled_size", "filled_quantity"):
        raw = row.get(key)
        if raw is None:
            continue
        try:
            qty = float(raw)
        except (TypeError, ValueError):
            continue
        if qty > 0:
            return qty
    return 1.0 if str(row.get("status") or "").lower() == "filled" else 0.0


def latest_position_snapshot(
    collections: TradingCollections,
    strategy_template_id: str,
    before_or_on: Optional[str] = None,
    user_id: Optional[str] = None,
    params_hash: Optional[str] = None,
    exclude_plan_id: Optional[str] = None,
) -> Dict[str, Any]:
    query: Dict[str, Any] = {"strategy_template_id": strategy_template_id}
    if user_id:
        query["user_id"] = user_id
    if params_hash:
        query["params_hash"] = params_hash
    if exclude_plan_id:
        query["plan_id"] = {"$ne": exclude_plan_id}
    if before_or_on:
        query["as_of_date"] = {"$lte": before_or_on}
    return collections.paper_positions.find_one(query, sort=[("as_of_date", DESCENDING)], projection={"_id": 0}) or {}


def latest_lineage_position_snapshot(
    collections: TradingCollections,
    plan: Dict[str, Any],
    before_or_on: Optional[str] = None,
    exclude_current_plan: bool = True,
) -> Dict[str, Any]:
    strategy_template_id = plan.get("strategy_template_id")
    params_hash = plan.get("params_hash")
    user_id = plan.get("user_id")
    plan_id = plan.get("plan_id")
    plan_ids: List[str] = []
    if params_hash:
        plan_query: Dict[str, Any] = {
            "strategy_template_id": strategy_template_id,
            "params_hash": params_hash,
        }
        if user_id:
            plan_query["user_id"] = user_id
        plan_ids = [str(row.get("plan_id")) for row in collections.trade_plans.find(plan_query, {"_id": 0, "plan_id": 1}) if row.get("plan_id")]
    if plan_id and str(plan_id) not in plan_ids:
        plan_ids.append(str(plan_id))

    candidates: List[Dict[str, Any]] = []
    if params_hash:
        snapshot = latest_position_snapshot(
            collections,
            str(strategy_template_id),
            before_or_on,
            user_id=user_id,
            params_hash=params_hash,
            exclude_plan_id=plan_id if exclude_current_plan else None,
        )
        if snapshot:
            candidates.append(snapshot)
    legacy_query: Dict[str, Any] = {"strategy_template_id": strategy_template_id, "plan_id": {"$in": plan_ids}}
    if user_id:
        legacy_query["user_id"] = user_id
    if plan_id and exclude_current_plan:
        legacy_query["plan_id"] = {"$in": [pid for pid in plan_ids if pid != plan_id]}
    if before_or_on:
        legacy_query["as_of_date"] = {"$lte": before_or_on}
    candidates.extend(collections.paper_positions.find(legacy_query, {"_id": 0}))
    if exclude_current_plan:
        candidates = [row for row in candidates if row.get("plan_id") != plan_id]
    if params_hash:
        # Never inherit from a snapshot that explicitly belongs to a different
        # lineage. ``params_hash is None`` snapshots are tolerated only because
        # legacy_query already scoped them to this lineage's plan_ids.
        lineage_ids = set(plan_ids)
        candidates = [row for row in candidates if (row.get("params_hash") in (None, params_hash)) or (str(row.get("plan_id")) in lineage_ids)]
    candidates.sort(key=lambda row: str(row.get("as_of_date") or ""), reverse=True)
    return candidates[0] if candidates else {}


def latest_plan_position_snapshot(
    collections: TradingCollections,
    plan_id: str,
    before_or_on: Optional[str] = None,
    user_id: Optional[str] = None,
) -> Dict[str, Any]:
    query: Dict[str, Any] = {"plan_id": plan_id}
    if user_id:
        query["user_id"] = user_id
    if before_or_on:
        query["as_of_date"] = {"$lte": before_or_on}
    return collections.paper_positions.find_one(query, sort=[("as_of_date", DESCENDING)], projection={"_id": 0}) or {}


def position_map(snapshot: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    return {row.get("symbol"): row for row in snapshot.get("positions", []) if row.get("symbol")}


def _int_value(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _symbol_key(value: Any) -> str:
    return str(value or "").split(".", 1)[0]


def _account_position_qty(pos: Dict[str, Any]) -> int:
    for field in ("qty", "quantity", "volume", "shares", "current_volume", "total_volume"):
        if pos.get(field) is not None:
            return _int_value(pos.get(field))
    return 0


def _account_positions_by_symbol(app_db, *, user_id: Optional[str], securities_account_id: str) -> Tuple[Dict[str, int], bool]:
    if not user_id or not securities_account_id:
        return {}, False
    rows = list(
        app_db["trader_positions"].find(
            {"user_id": user_id, "securities_account_id": securities_account_id},
            {
                "_id": 0,
                "symbol": 1,
                "qty": 1,
                "quantity": 1,
                "volume": 1,
                "shares": 1,
                "current_volume": 1,
                "total_volume": 1,
            },
        )
    )
    positions: Dict[str, int] = {}
    for row in rows:
        key = _symbol_key(row.get("symbol"))
        if not key:
            continue
        positions[key] = positions.get(key, 0) + max(0, _account_position_qty(row))
    return positions, bool(rows)


# Reuse the same staleness window the live-equity account snapshotter uses so a
# disconnected / not-yet-synced broker account never silently seeds a plan with
# wrong carried state. Overridable via env for ops.


LIVE_BASELINE_STALE_SECONDS = int(os.getenv("PORTFOLIO_LIVE_BASELINE_STALE_SECONDS", str(6 * 60 * 60)))


CAPITAL_BASIS_ACCOUNT_EQUITY = "account_equity"


CAPITAL_BASIS_ROLLING_PAPER = "rolling_paper"


CAPITAL_BASIS_FIXED_NOTIONAL = "fixed_notional"


CAPITAL_BASIS_OPTIONS = (
    CAPITAL_BASIS_ACCOUNT_EQUITY,
    CAPITAL_BASIS_ROLLING_PAPER,
    CAPITAL_BASIS_FIXED_NOTIONAL,
)


class CapitalBaselineError(ValueError):
    """Raised when a live capital baseline cannot be trusted (e.g. account not synced).

    The plan generation worker surfaces ``str(exc)`` as the task ``error_message``;
    messages here start with ``account_not_synced`` so operators can filter them.
    """


def _lineage_plan_ids(cols: TradingCollections, plan_meta: Dict[str, Any]) -> List[str]:
    """All plan_ids sharing this (strategy_template_id, params_hash, user_id) lineage."""
    strategy_template_id = plan_meta.get("strategy_template_id")
    params_hash = plan_meta.get("params_hash")
    user_id = plan_meta.get("user_id")
    plan_id = plan_meta.get("plan_id")
    ids: set = set()
    if params_hash:
        query: Dict[str, Any] = {"strategy_template_id": strategy_template_id, "params_hash": params_hash}
        if user_id:
            query["user_id"] = user_id
        for row in cols.trade_plans.find(query, {"_id": 0, "plan_id": 1}):
            if row.get("plan_id"):
                ids.add(str(row["plan_id"]))
    if plan_id:
        ids.add(str(plan_id))
    return sorted(ids)


def _lineage_has_live_signals(app_db, cols: TradingCollections, plan_meta: Dict[str, Any]) -> bool:
    plan_ids = _lineage_plan_ids(cols, plan_meta)
    if not plan_ids:
        return False
    return bool(app_db["trade_signals"].find_one({"plan_id": {"$in": plan_ids}, "mode": "live"}))


def _plan_has_live_signals(app_db, *, plan_id: str, user_id: Optional[str] = None) -> bool:
    query: Dict[str, Any] = {"plan_id": plan_id, "mode": "live"}
    if user_id:
        query["user_id"] = user_id
    return bool(app_db["trade_signals"].find_one(query, {"_id": 0, "plan_id": 1}))


_UNFILLED_TERMINAL_STATUSES = {"cancelled", "canceled", "rejected", "failed", "expired"}
_NON_FILL_STATUSES = _UNFILLED_TERMINAL_STATUSES | {
    "pending",
    "submitted",
    "accepted",
    "partially_submitted",
    "retry",
    "waiting",
}


def _execution_fill_quantity(execution: Dict[str, Any]) -> float:
    """Filled quantity for one execution row; 0 when it never filled.

    An explicit ``filled_size``/``filled_qty`` key wins even when it is 0: a
    cancelled order carries ``size`` (the ordered quantity) next to
    ``filled_size: 0``, and falling back to ``size`` inflated the replayed book
    with shares that were never bought (2026-12-31: phantom 002827 3400 and
    688048 368 from cancelled orders). ``quantity``/``size`` are only read for
    legacy rows that predate the fill fields, and never for a non-fill status.
    """
    for key in ("filled_size", "filled_qty"):
        if execution.get(key) is not None:
            try:
                return float(execution[key])
            except (TypeError, ValueError):
                continue
    status = str(execution.get("status") or "").strip().lower()
    if status in _NON_FILL_STATUSES:
        return 0.0
    try:
        return float(execution.get("quantity") or execution.get("size") or 0)
    except (TypeError, ValueError):
        return 0.0


def _lineage_has_live_fills(app_db, cols: TradingCollections, plan_meta: Dict[str, Any]) -> bool:
    """True when the lineage has at least one live fill in trade_executions."""
    plan_ids = _lineage_plan_ids(cols, plan_meta)
    if not plan_ids:
        return False
    user_id = plan_meta.get("user_id")
    signals = list(app_db["trade_signals"].find({"plan_id": {"$in": plan_ids}, "mode": "live"}))
    if user_id:
        signals = [row for row in signals if row.get("user_id") in (None, user_id)]
    order_ids = [row.get("order_id") for row in signals if row.get("order_id")]
    if not order_ids:
        return False
    executions = list(app_db["trade_executions"].find({"order_id": {"$in": order_ids}}))
    if user_id:
        executions = [row for row in executions if row.get("user_id") in (None, user_id)]
    return any(_execution_fill_quantity(row) > 0 for row in executions)


def _group_executions_by_order(executions: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One representative execution per order_id (latest timestamp wins).

    Mirrors ``quantFinance.services.trade_ledger.group_executions_by_order`` so the
    generator's combo-scoped reconstruction matches the live-equity service口径.
    """
    grouped: Dict[str, Dict[str, Any]] = {}
    for doc in executions:
        order_id = doc.get("order_id") or str(doc.get("_id"))
        current = grouped.get(order_id)
        if (not current) or (doc.get("timestamp", 0) > current.get("timestamp", 0)):
            grouped[order_id] = doc
    return list(grouped.values())


def _reconstruct_symbol_position(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Weighted-average-cost replay for one symbol; returns net qty, avg cost, cash flow.

    ``cash_flow`` is the signed change to combo cash: BUY consumes price*qty+fee,
    SELL adds price*qty-fee. Matches ``compute_realized_pnl_for_group`` field
    handling (filled_size / filled_price / total_fee fallbacks).
    """
    sorted_trades = sorted(trades, key=lambda t: t.get("timestamp", 0))
    qty = 0
    avg_cost = 0.0
    cash_flow = 0.0
    name = ""
    industry = ""
    for trade in sorted_trades:
        side = (trade.get("side") or trade.get("action") or "").upper()
        if side not in ("BUY", "SELL"):
            continue
        raw_qty = _execution_fill_quantity(trade)
        raw_price = (
            trade.get("filled_price") or trade.get("traded_price") or trade.get("avg_price") or trade.get("price") or trade.get("target_price") or 0.0
        )
        raw_fee = trade.get("total_fee") if trade.get("total_fee") is not None else (trade.get("commission", 0.0) or 0.0)
        try:
            filled_qty = int(raw_qty)
            price = float(raw_price)
            fee = float(raw_fee or 0.0)
        except (TypeError, ValueError):
            continue
        if not filled_qty or not price:
            continue
        name = trade.get("name") or name
        industry = trade.get("industry") or industry
        if side == "BUY":
            total_cost = avg_cost * qty + price * filled_qty + fee
            qty += filled_qty
            if qty > 0:
                avg_cost = total_cost / qty
            cash_flow -= price * filled_qty + fee
        else:  # SELL
            sell_qty = min(filled_qty, qty) if qty > 0 else 0
            qty -= sell_qty
            cash_flow += price * filled_qty - fee
            if qty <= 0:
                qty = 0
                avg_cost = 0.0
    return {
        "net_quantity": qty,
        "avg_cost": round(avg_cost, 4) if qty > 0 else 0.0,
        "cash_flow": cash_flow,
        "name": name,
        "industry": industry,
    }


def _snapshot_age_seconds(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)):
        return time.time() - float(value)
    if isinstance(value, datetime):
        base = datetime.utcnow() if value.tzinfo is None else datetime.now(value.tzinfo)
        return (base - value).total_seconds()
    return None


def _lineage_live_signals(app_db, cols: TradingCollections, plan_meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Live ``trade_signals`` belonging to this lineage (param-scoped, never account-scoped)."""
    user_id = plan_meta.get("user_id")
    plan_ids = _lineage_plan_ids(cols, plan_meta)
    if not plan_ids:
        return []
    signals = list(app_db["trade_signals"].find({"plan_id": {"$in": plan_ids}, "mode": "live"}))
    if user_id:
        signals = [row for row in signals if row.get("user_id") in (None, user_id)]
    return signals


def _live_lineage_securities_account_id(app_db, cols: TradingCollections, plan_meta: Dict[str, Any]) -> Optional[str]:
    account_ids = sorted(
        {str(row.get("securities_account_id")) for row in _lineage_live_signals(app_db, cols, plan_meta) if row.get("securities_account_id")}
    )
    return account_ids[0] if account_ids else None


def _live_lineage_executions(app_db, cols: TradingCollections, plan_meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Live fills belonging to this lineage, including attributed off-cycle ones.

    Signals only cover fills the lineage itself issued. Corrections recorded
    through ``book_attribution`` (off-cycle sells, external manual records,
    re-classed buys) carry no signal, and the replay used to drop them: 0667's
    12-29 liquidation stayed in its book, and any manual fix on a live
    subaccount would have been invisible to plan generation. The API's snapshot
    path folds these in since 08fbb0c; this mirrors it.
    """
    signals = _lineage_live_signals(app_db, cols, plan_meta)
    order_ids = [row.get("order_id") for row in signals if row.get("order_id")]
    user_id = plan_meta.get("user_id")
    executions: List[Dict[str, Any]] = []
    if order_ids:
        executions = list(app_db["trade_executions"].find({"order_id": {"$in": order_ids}}))
        if user_id:
            executions = [row for row in executions if row.get("user_id") in (None, user_id)]
    params_hash = str(plan_meta.get("params_hash") or "")
    if params_hash:
        attributed = list(
            app_db["trade_executions"].find({"book_attribution.params_hash": params_hash})
        )
        if user_id:
            attributed = [row for row in attributed if row.get("user_id") in (None, user_id)]
        if attributed:
            executions = _merge_attributed_executions(executions, attributed, params_hash)
    return executions


def _attribution_entry(execution: Dict[str, Any], params_hash: str) -> Optional[Dict[str, Any]]:
    for entry in execution.get("book_attribution") or []:
        if isinstance(entry, dict) and str(entry.get("params_hash") or "") == params_hash:
            return entry
    return None


def _merge_attributed_executions(
    executions: List[Dict[str, Any]],
    attributed: List[Dict[str, Any]],
    params_hash: str,
) -> List[Dict[str, Any]]:
    """Fold ``book_attribution`` fills into the lineage's replay input.

    A fill the lineage issued keeps one row, clipped to its attributed size; a
    fill issued elsewhere becomes a synthetic row under ``<order>#book:<hash>``
    so ``_group_executions_by_order`` never merges it with the account-level
    order. Rows already carrying that synthetic id are skipped, so re-running
    over an already-merged list cannot double count.
    """
    if not attributed or not params_hash:
        return executions
    out = list(executions)
    by_order = {str(row.get("order_id") or ""): row for row in out if row.get("order_id")}
    seen: set = set()
    for execution in attributed:
        order_id = str(execution.get("order_id") or "")
        synthetic_id = f"{order_id}#book:{params_hash}" if order_id else ""
        if synthetic_id and synthetic_id in by_order:
            continue
        if order_id and order_id in seen:
            continue
        if order_id:
            seen.add(order_id)
        entry = _attribution_entry(execution, params_hash)
        if entry is None:
            continue
        try:
            # ``shares`` is the key the 2026-12-29 manual backfills used.
            size = int(entry.get("filled_size") or entry.get("size") or entry.get("shares") or 0)
        except (TypeError, ValueError):
            size = 0
        if size <= 0:
            continue
        if order_id and order_id in by_order:
            row = dict(by_order[order_id])
            row["filled_size"] = size
            row["filled_qty"] = size
            row["quantity"] = size
            by_order[order_id] = row
            for index, existing in enumerate(out):
                if str(existing.get("order_id") or "") == order_id:
                    out[index] = row
                    break
            continue
        symbol = str(execution.get("symbol") or "")
        if not symbol:
            continue
        synthetic = dict(execution)
        synthetic.update(
            {
                "order_id": synthetic_id or f"attr:{params_hash}:{symbol}:{execution.get('timestamp')}",
                "original_order_id": order_id or None,
                "plan_id": str(entry.get("lineage_plan_id") or execution.get("plan_id") or ""),
                "book_attribution": [dict(entry)],
                "filled_size": size,
                "filled_qty": size,
                "quantity": size,
            }
        )
        if synthetic.get("filled_price") is None:
            synthetic["filled_price"] = synthetic.get("avg_price") or synthetic.get("price")
        out.append(synthetic)
    return out


def _replay_live_lineage_positions(
    executions: List[Dict[str, Any]], initial_capital: float
) -> Tuple[Dict[str, Dict[str, Any]], float]:
    """Weighted-average-cost book from the lineage's own live fills; returns (positions, cash)."""
    by_symbol: Dict[str, List[Dict[str, Any]]] = {}
    for row in _group_executions_by_order(executions):
        symbol = row.get("symbol")
        if symbol:
            by_symbol.setdefault(str(symbol), []).append(row)

    positions: Dict[str, Dict[str, Any]] = {}
    cash = float(initial_capital)
    for symbol, trades in by_symbol.items():
        recon = _reconstruct_symbol_position(trades)
        cash += recon["cash_flow"]
        shares = int(recon["net_quantity"])
        if shares > 0:
            positions[symbol] = {
                "symbol": symbol,
                "name": recon.get("name", ""),
                "industry": recon.get("industry", ""),
                "shares": shares,
                "cost_basis": recon["avg_cost"],
            }
    return positions, cash


def _drop_untracked_account_positions(
    positions: Dict[str, Dict[str, Any]], account_positions: Dict[str, int]
) -> List[str]:
    """Drop/clip replayed positions the brokerage account no longer holds.

    Returns the adjusted symbols. Used where cash is not reconciled against the
    account (fixed_notional), so a manual sell must not turn into a phantom
    holding that the next plan sizes against.
    """
    adjusted: List[str] = []
    for symbol in list(positions.keys()):
        account_current = account_positions.get(_symbol_key(symbol), 0)
        system_shares = int(positions[symbol].get("shares", 0) or 0)
        if account_current <= 0:
            positions.pop(symbol, None)
            adjusted.append(symbol)
        elif account_current < system_shares:
            positions[symbol]["shares"] = account_current
            positions[symbol]["account_current_shares"] = account_current
            adjusted.append(symbol)
    return adjusted


def subaccount_positions_for_plan(
    cols: TradingCollections,
    plan_meta: Dict[str, Any],
) -> Optional[Dict[str, Dict[str, Any]]]:
    """Positions recorded in ``portfolio_subaccount_positions`` for this lineage.

    Returns ``None`` when the lineage has no subaccount row or the row is not
    ``sync_enabled`` -- the caller then falls back to replaying executions.
    Once a subaccount is onboarded (seeded from broker-verified holdings and
    kept current by ``subaccount_sync``), the table is the authoritative book:
    replay only knows fills it has a signal or attribution for, while the table
    also carries re-classed and manual-carried shares.
    """
    subaccounts = getattr(cols, "subaccounts", None)
    positions_coll = getattr(cols, "subaccount_positions", None)
    if subaccounts is None or positions_coll is None:
        return None
    params_hash = str(plan_meta.get("params_hash") or "")
    subaccount_id = str(plan_meta.get("subaccount_id") or "").strip()
    query: Dict[str, Any] = (
        {"subaccount_id": subaccount_id} if subaccount_id else {"legacy_params_hash": params_hash}
    )
    row = subaccounts.find_one(query, {"_id": 0, "subaccount_id": 1, "sync_enabled": 1})
    if not row or not row.get("sync_enabled"):
        return None
    positions: Dict[str, Dict[str, Any]] = {}
    for pos in positions_coll.find({"subaccount_id": row["subaccount_id"]}, {"_id": 0}):
        symbol = str(pos.get("symbol") or "").strip()
        shares = int(pos.get("shares") or 0)
        if symbol and shares > 0:
            positions[symbol] = {
                "symbol": symbol,
                "name": pos.get("name") or "",
                "industry": pos.get("industry") or "",
                "shares": shares,
                "cost_basis": float(pos.get("avg_cost") or 0.0),
                "source": "subaccount_positions",
            }
    return positions


def reconstruct_live_lineage_baseline(
    app_db,
    data_db,
    cols: TradingCollections,
    *,
    plan_meta: Dict[str, Any],
    base_date: str,
    initial_capital: float,
    stale_seconds: int = LIVE_BASELINE_STALE_SECONDS,
    allow_stale_account: bool = False,
) -> Dict[str, Any]:
    """Combo-scoped rolling baseline from the lineage's own live executions.

    Equity/cash/positions are derived purely from ``initial_capital`` + every live
    fill in this (strategy, params_hash, user) lineage + current close prices, so
    other strategies or manual holdings in the same brokerage account never leak
    in. The brokerage account snapshot is used only as a freshness gate: if there
    is carried live state but the account has no fresh ``trader_accounts`` snapshot,
    the default is to raise ``CapitalBaselineError``.

    ``allow_stale_account=True`` downgrades a stale/missing snapshot to an
    advisory baseline: plan generation still succeeds from the execution ledger,
    but the caller must mark the plan non-executable until a fresh snapshot
    arrives. Execution readiness is a separate gate from plan generation.
    """
    user_id = plan_meta.get("user_id")
    securities_account_id = _live_lineage_securities_account_id(app_db, cols, plan_meta)
    executions = _live_lineage_executions(app_db, cols, plan_meta)

    baseline_synced_at = None
    baseline_stale = False
    baseline_error = None
    if executions:
        if not securities_account_id:
            message = "account_not_synced: live executions without securities_account_id"
            if not allow_stale_account:
                raise CapitalBaselineError(message)
            baseline_stale = True
            baseline_error = message
        else:
            account = app_db["trader_accounts"].find_one(
                {"user_id": user_id, "securities_account_id": securities_account_id},
                sort=[("synced_at", -1)],
            )
            if not account:
                message = f"account_not_synced: no trader_accounts snapshot for {securities_account_id}"
                if not allow_stale_account:
                    raise CapitalBaselineError(message)
                baseline_stale = True
                baseline_error = message
            else:
                age = _snapshot_age_seconds(account.get("synced_at"))
                if age is None or age > stale_seconds:
                    message = (
                        f"account_not_synced: snapshot stale for {securities_account_id} "
                        f"(age={age})"
                    )
                    if not allow_stale_account:
                        raise CapitalBaselineError(message)
                    baseline_stale = True
                    baseline_error = message
                else:
                    baseline_synced_at = account.get("synced_at")

    positions, cash = _replay_live_lineage_positions(executions, initial_capital)
    table_positions = subaccount_positions_for_plan(cols, plan_meta)
    positions_source = "replay"
    if table_positions is not None:
        # Subaccount table is authoritative for the book; cash stays from the
        # execution replay until the table carries it (design: positions first).
        mismatch = sorted(
            symbol
            for symbol in set(positions) | set(table_positions)
            if int(positions.get(symbol, {}).get("shares") or 0)
            != int(table_positions.get(symbol, {}).get("shares") or 0)
        )
        if mismatch:
            log.warning(
                "subaccount positions != replay for %s: %s",
                plan_meta.get("params_hash"),
                mismatch[:10],
            )
        positions = table_positions
        positions_source = "subaccount_positions"

    account_positions_synced = False
    account_position_adjusted_symbols: List[str] = []
    if securities_account_id and not baseline_stale:
        account_positions, account_positions_synced = _account_positions_by_symbol(
            app_db,
            user_id=user_id,
            securities_account_id=securities_account_id,
        )
        if account_positions_synced:
            account_position_adjusted_symbols = _drop_untracked_account_positions(positions, account_positions)

    symbols = list(positions.keys())
    mark_prices, _ = latest_close_prices_on_or_before(data_db, symbols, base_date) if symbols else ({}, {})
    market_value = 0.0
    for symbol, pos in positions.items():
        price = mark_prices.get(symbol) or float(pos.get("cost_basis") or 0.0)
        pos["mark_price"] = price
        market_value += int(pos["shares"]) * price
    equity = cash + market_value

    return {
        "positions": positions,
        "cash": cash,
        "equity": equity,
        "capital_basis": CAPITAL_BASIS_ACCOUNT_EQUITY,
        "source": "live_lineage_reconstruction" if executions else "initial_capital",
        "securities_account_id": securities_account_id,
        "baseline_synced_at": baseline_synced_at,
        "baseline_stale": baseline_stale,
        "baseline_error": baseline_error,
        "account_positions_synced": account_positions_synced,
        "account_position_adjusted_symbols": sorted(set(account_position_adjusted_symbols)),
        "positions_source": positions_source,
    }


def resolve_capital_baseline(
    cols: TradingCollections,
    app_db,
    data_db,
    *,
    plan_meta: Dict[str, Any],
    base_date: str,
    config: Dict[str, Any],
    allow_stale_account: bool = False,
) -> Dict[str, Any]:
    """Resolve the capital baseline (equity / cash / positions) for plan sizing.

    Modes:
      - ``account_equity``  : combo-scoped rolling equity from live executions
                              (default when unset).
      - ``rolling_paper``   : inherit the paper-trading lineage snapshot
                              (opt-in via ``capital_basis``).
      - ``fixed_notional``  : size every period against a fixed ``initial_capital``
                              while still carrying lineage positions for sell/hold.

    ``capital_basis`` is read from ``config`` (preset / params_override) and is
    intentionally not part of ``params_hash`` so switching it never forks the plan
    lineage.
    """
    initial_capital = float(config.get("initial_capital", 1_000_000.0) or 1_000_000.0)
    requested = str(config.get("capital_basis") or "").strip().lower() or None
    if requested and requested not in CAPITAL_BASIS_OPTIONS:
        raise ValueError(f"unsupported capital_basis: {requested}")

    mode = requested or CAPITAL_BASIS_ACCOUNT_EQUITY

    if mode == CAPITAL_BASIS_ACCOUNT_EQUITY:
        return reconstruct_live_lineage_baseline(
            app_db,
            data_db,
            cols,
            plan_meta=plan_meta,
            base_date=base_date,
            initial_capital=initial_capital,
            allow_stale_account=allow_stale_account,
        )

    paper_snapshot = latest_lineage_position_snapshot(cols, plan_meta, base_date, exclude_current_plan=False)

    if mode == CAPITAL_BASIS_FIXED_NOTIONAL:
        # fixed_notional sizes against initial_capital but must still see the
        # lineage's *actual* book: a live lineage (fixed_notional + live
        # execution) has no paper snapshot, so carrying the empty one made the
        # daily plan buy every target again instead of diffing the account.
        securities_account_id = _live_lineage_securities_account_id(app_db, cols, plan_meta)
        carried = position_map(paper_snapshot)
        account_positions_synced = False
        adjusted: List[str] = []
        positions_source = "replay"
        if not carried:
            table_positions = subaccount_positions_for_plan(cols, plan_meta)
            if table_positions is not None:
                carried = table_positions
                positions_source = "subaccount_positions"
        if not carried and securities_account_id:
            executions = _live_lineage_executions(app_db, cols, plan_meta)
            if executions:
                carried, _ = _replay_live_lineage_positions(executions, 0.0)
                tracked, account_positions_synced = _account_positions_by_symbol(
                    app_db,
                    user_id=plan_meta.get("user_id"),
                    securities_account_id=securities_account_id,
                )
                if account_positions_synced:
                    adjusted = _drop_untracked_account_positions(carried, tracked)
        return {
            "positions": carried,
            "cash": initial_capital,
            "equity": initial_capital,
            "capital_basis": CAPITAL_BASIS_FIXED_NOTIONAL,
            "source": "fixed_notional_positions" if carried else "fixed_notional",
            "positions_source": positions_source,
            "securities_account_id": securities_account_id,
            "baseline_synced_at": None,
            "account_positions_synced": account_positions_synced,
            "account_position_adjusted_symbols": sorted(set(adjusted)),
        }

    return {
        "positions": position_map(paper_snapshot),
        "cash": float(paper_snapshot.get("cash", initial_capital)),
        "equity": float(paper_snapshot.get("equity", initial_capital)),
        "capital_basis": CAPITAL_BASIS_ROLLING_PAPER,
        "source": "paper_snapshot" if paper_snapshot else "initial_capital",
        "securities_account_id": None,
        "baseline_synced_at": None,
    }


def _lineage_control_key(strategy_template_id: str, params_hash: str, user_id: Optional[str]) -> Dict[str, Any]:
    return {
        "strategy_template_id": strategy_template_id,
        "params_hash": params_hash,
        "user_id": user_id,
    }


def get_lineage_control(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
) -> Dict[str, Any]:
    doc = collections.lineage_controls.find_one(
        _lineage_control_key(strategy_template_id, params_hash, user_id),
        {"_id": 0},
    )
    if doc:
        return doc
    return {
        "strategy_template_id": strategy_template_id,
        "params_hash": params_hash,
        "user_id": user_id,
        "paused": False,
        "excluded_symbols": [],
    }


def is_lineage_paused(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
) -> bool:
    return bool(get_lineage_control(collections, strategy_template_id, params_hash, user_id).get("paused"))


def get_lineage_excluded_symbols(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
) -> List[str]:
    doc = get_lineage_control(collections, strategy_template_id, params_hash, user_id)
    return sorted({str(s) for s in (doc.get("excluded_symbols") or []) if s})


def pause_lineage(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
    *,
    reason: str = "manual_liquidation",
    paused_by: Optional[str] = None,
) -> Dict[str, Any]:
    now = datetime.utcnow()
    key = _lineage_control_key(strategy_template_id, params_hash, user_id)
    collections.lineage_controls.update_one(
        key,
        {
            "$set": {
                **key,
                "paused": True,
                "paused_at": now,
                "paused_by": paused_by,
                "paused_reason": reason,
                "updated_at": now,
            },
            "$unset": {"resumed_at": ""},
        },
        upsert=True,
    )
    return get_lineage_control(collections, strategy_template_id, params_hash, user_id)


def resume_lineage(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
    *,
    resumed_by: Optional[str] = None,
) -> Dict[str, Any]:
    now = datetime.utcnow()
    key = _lineage_control_key(strategy_template_id, params_hash, user_id)
    collections.lineage_controls.update_one(
        key,
        {
            "$set": {
                **key,
                "paused": False,
                "resumed_at": now,
                "resumed_by": resumed_by,
                "updated_at": now,
            },
            "$unset": {"paused_at": "", "paused_by": "", "paused_reason": ""},
        },
        upsert=True,
    )
    return get_lineage_control(collections, strategy_template_id, params_hash, user_id)


def add_excluded_symbols(
    collections: TradingCollections,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
    symbols: Iterable[str],
) -> Dict[str, Any]:
    incoming = sorted({str(s) for s in symbols if s})
    if not incoming:
        return get_lineage_control(collections, strategy_template_id, params_hash, user_id)
    now = datetime.utcnow()
    key = _lineage_control_key(strategy_template_id, params_hash, user_id)
    existing = get_lineage_excluded_symbols(collections, strategy_template_id, params_hash, user_id)
    merged = sorted(set(existing) | set(incoming))
    collections.lineage_controls.update_one(
        key,
        {"$set": {**key, "excluded_symbols": merged, "updated_at": now}, "$setOnInsert": {"paused": False}},
        upsert=True,
    )
    return get_lineage_control(collections, strategy_template_id, params_hash, user_id)


def apply_manual_plan_lineage_effects(
    collections: TradingCollections,
    plan: Dict[str, Any],
    *,
    final_positions: Optional[Iterable[Dict[str, Any]]] = None,
    acted_by: Optional[str] = None,
    pause_on_empty: bool = True,
) -> Dict[str, Any]:
    """After a manual plan executes, pause an emptied lineage and/or extend exclusions.

    ``pause_on_empty`` should only be true once the positions are *settled*: paper
    execution fills synchronously at the simulated open so it can pause immediately,
    but live signal *publishing* does not imply fills, so callers pass
    ``pause_on_empty=False`` and only the (harmless, forward-looking) exclusion is
    applied at publish time. Pausing a live lineage that still holds an unfilled
    position would wrongly stop daily maintenance of a real, risk-bearing book.
    """
    if str(plan.get("origin") or "") != "manual":
        return {}
    strategy_template_id = str(plan.get("strategy_template_id") or "")
    params_hash = str(plan.get("params_hash") or "")
    user_id = plan.get("user_id")
    effects: Dict[str, Any] = {}
    if plan.get("exclude_after"):
        symbols = [str(s) for s in (plan.get("manual_exclude_symbols") or []) if s]
        if symbols:
            effects["excluded"] = add_excluded_symbols(collections, strategy_template_id, params_hash, user_id, symbols)
    if not pause_on_empty:
        return effects
    positions = list(final_positions or [])
    holding_count = sum(1 for row in positions if int(row.get("shares", 0) or 0) > 0)
    if holding_count == 0:
        effects["paused"] = pause_lineage(
            collections,
            strategy_template_id,
            params_hash,
            user_id,
            reason="manual_liquidation",
            paused_by=acted_by,
        )
    return effects
