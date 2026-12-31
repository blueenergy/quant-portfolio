"""Replay rules for a lineage's live book (plan-generation baseline)."""

import mongomock

from portfolio.lineage import (
    _execution_fill_quantity,
    _live_lineage_executions,
    _merge_attributed_executions,
    _replay_live_lineage_positions,
)


class _Cols:
    def __init__(self, db):
        self.trade_plans = db["portfolio_trade_plans"]


def _cols(plan_ids=("p-1",), params_hash="h1"):
    db = mongomock.MongoClient()["quant_trading"]
    db["portfolio_trade_plans"].insert_many(
        [{"plan_id": pid, "params_hash": params_hash, "strategy_template_id": "st"} for pid in plan_ids]
    )
    return _Cols(db)


META = {"plan_id": "p-1", "strategy_template_id": "st", "params_hash": "h1", "user_id": "u1"}


def test_cancelled_order_with_size_is_not_a_fill():
    """filled_size=0 next to size=1700 is a cancelled order, not 1700 shares."""
    assert _execution_fill_quantity({"filled_size": 0, "size": 1700, "status": "cancelled"}) == 0
    assert _execution_fill_quantity({"filled_size": 0, "filled_qty": 0, "size": 368, "status": "filled"}) == 0


def test_legacy_row_without_fill_fields_still_counts():
    assert _execution_fill_quantity({"quantity": 500, "status": "filled"}) == 500
    assert _execution_fill_quantity({"size": 500}) == 500
    assert _execution_fill_quantity({"size": 500, "status": "rejected"}) == 0


def test_phantom_position_from_cancelled_orders_is_not_replayed():
    executions = [
        {"order_id": "o1", "symbol": "002827.SZ", "action": "buy", "filled_size": 0, "size": 1700,
         "status": "cancelled", "timestamp": 1},
        {"order_id": "o2", "symbol": "002827.SZ", "action": "buy", "filled_size": 0, "size": 1700,
         "status": "cancelled", "timestamp": 2},
        {"order_id": "o3", "symbol": "600900.SH", "action": "buy", "filled_size": 3900,
         "filled_price": 30.9, "status": "filled", "timestamp": 3},
    ]
    positions, cash = _replay_live_lineage_positions(executions, 1_000_000)
    assert "002827.SZ" not in positions
    assert positions["600900.SH"]["shares"] == 3900
    assert cash == 1_000_000 - 3900 * 30.9


def test_attributed_fill_without_signal_debits_the_book():
    """0667's off-cycle liquidation carries book_attribution but no signal."""
    app = mongomock.MongoClient()["finance"]
    app["trade_signals"].insert_one({"order_id": "sig-1", "plan_id": "p-1", "mode": "live",
                                     "action": "buy", "size": 1000, "user_id": "u1"})
    app["trade_executions"].insert_many(
        [
            {"order_id": "sig-1", "user_id": "u1", "symbol": "600900.SH", "action": "buy",
             "filled_size": 1000, "filled_price": 30.0, "status": "filled", "timestamp": 1},
            {"order_id": "fix-sell-1", "user_id": "u1", "symbol": "600900.SH", "action": "sell",
             "filled_size": 1000, "filled_price": 31.0, "status": "filled", "timestamp": 2,
             "book_attribution": [{"params_hash": "h1", "filled_size": 1000}]},
        ]
    )
    executions = _live_lineage_executions(app, _cols(), META)
    assert {row["order_id"] for row in executions} == {"sig-1", "fix-sell-1#book:h1"}
    positions, _ = _replay_live_lineage_positions(executions, 0.0)
    assert "600900.SH" not in positions


def test_attributed_fill_on_own_order_is_clipped_not_duplicated():
    executions = [
        {"order_id": "o1", "symbol": "600900.SH", "action": "sell", "filled_size": 1000,
         "filled_price": 31.0, "status": "filled", "timestamp": 1},
    ]
    attributed = [
        {"order_id": "o1", "symbol": "600900.SH", "action": "sell", "filled_size": 1000,
         "filled_price": 31.0, "status": "filled", "timestamp": 1,
         "book_attribution": [{"params_hash": "h1", "filled_size": 400}]},
    ]
    merged = _merge_attributed_executions(executions, attributed, "h1")
    assert len(merged) == 1
    assert merged[0]["filled_size"] == 400


def test_merge_is_idempotent_on_synthetic_rows():
    executions = []
    attributed = [
        {"order_id": "fix-1", "symbol": "600900.SH", "action": "sell", "filled_size": 100,
         "filled_price": 31.0, "status": "filled", "timestamp": 1,
         "book_attribution": [{"params_hash": "h1", "filled_size": 100}]},
    ]
    once = _merge_attributed_executions(executions, attributed, "h1")
    twice = _merge_attributed_executions(once, attributed, "h1")
    assert len(once) == len(twice) == 1


class _SubCols(_Cols):
    def __init__(self, db, subaccounts=None, positions=None):
        super().__init__(db)
        self.subaccounts = db["portfolio_subaccounts"]
        self.subaccount_positions = db["portfolio_subaccount_positions"]
        if subaccounts:
            db["portfolio_subaccounts"].insert_many(subaccounts)
        if positions:
            db["portfolio_subaccount_positions"].insert_many(positions)


def test_subaccount_positions_win_over_replay():
    """sync_enabled subaccount: the table is authoritative for the book."""
    from portfolio.lineage import subaccount_positions_for_plan

    db = mongomock.MongoClient()["quant_trading"]
    cols = _SubCols(
        db,
        subaccounts=[{"subaccount_id": "sa_a", "legacy_params_hash": "h1", "sync_enabled": True}],
        positions=[
            {"subaccount_id": "sa_a", "symbol": "600900.SH", "shares": 3900, "avg_cost": 30.9},
            {"subaccount_id": "sa_a", "symbol": "600019.SH", "shares": 0, "avg_cost": 0.0},
        ],
    )
    out = subaccount_positions_for_plan(cols, {"params_hash": "h1", "user_id": "u1"})
    assert set(out) == {"600900.SH"}
    assert out["600900.SH"]["shares"] == 3900
    assert out["600900.SH"]["source"] == "subaccount_positions"


def test_subaccount_not_enabled_falls_back_to_replay():
    from portfolio.lineage import subaccount_positions_for_plan

    db = mongomock.MongoClient()["quant_trading"]
    cols = _SubCols(
        db,
        subaccounts=[{"subaccount_id": "sa_b", "legacy_params_hash": "h1"}],
        positions=[{"subaccount_id": "sa_b", "symbol": "600900.SH", "shares": 100, "avg_cost": 1.0}],
    )
    assert subaccount_positions_for_plan(cols, {"params_hash": "h1"}) is None


def test_subaccount_resolved_by_subaccount_id_when_present():
    from portfolio.lineage import subaccount_positions_for_plan

    db = mongomock.MongoClient()["quant_trading"]
    cols = _SubCols(
        db,
        subaccounts=[{"subaccount_id": "sa_c", "legacy_params_hash": "other", "sync_enabled": True}],
        positions=[{"subaccount_id": "sa_c", "symbol": "000001.SZ", "shares": 10000, "avg_cost": 12.0}],
    )
    out = subaccount_positions_for_plan(cols, {"subaccount_id": "sa_c", "params_hash": "h1"})
    assert out["000001.SZ"]["shares"] == 10000
