"""Tests for seed_subaccount (onboarding a subaccount book atomically)."""

import mongomock

from tools.seed_subaccount import seed_subaccount


class _Cols:
    def __init__(self, db):
        self.subaccounts = db["portfolio_subaccounts"]
        self.subaccount_positions = db["portfolio_subaccount_positions"]
        self.trade_plans = db["portfolio_trade_plans"]


def _setup():
    db = mongomock.MongoClient()["quant_trading"]
    fin = mongomock.MongoClient()["finance"]
    db["portfolio_subaccounts"].insert_one(
        {"subaccount_id": "sa_967400d3", "legacy_params_hash": "967400d3b7e4"}
    )
    db["portfolio_trade_plans"].insert_one({"plan_id": "p-967", "params_hash": "967400d3b7e4"})
    fin["trade_executions"].insert_many(
        [
            {"order_id": "o1", "mode": "live", "timestamp": 100.0, "plan_id": "p-967", "symbol": "600900.SH"},
            {"order_id": "o2", "mode": "live", "timestamp": 200.0, "plan_id": "p-967", "symbol": "600019.SH"},
            {"order_id": "o-other", "mode": "live", "timestamp": 900.0, "plan_id": "p-x", "symbol": "600519.SH"},
        ]
    )
    return _Cols(db), fin


def test_dry_run_reports_without_writing():
    cols, fin = _setup()
    holdings = [{"symbol": "600900.SH", "shares": 3900, "avg_cost": 30.9}]
    out = seed_subaccount(cols, fin, subaccount_id="sa_967400d3", holdings=holdings, apply=False)
    assert out["dry_run"] is True
    assert out["applied_through"] == 200.0
    assert out["applied"] == ["o1", "o2"]
    assert cols.subaccount_positions.count_documents({}) == 0
    assert fin["portfolio_subaccount_position_applies"].count_documents({}) == 0


def test_apply_writes_positions_and_marks_fills_applied():
    cols, fin = _setup()
    holdings = [{"symbol": "600900.SH", "shares": 3900, "avg_cost": 30.9}]
    out = seed_subaccount(cols, fin, subaccount_id="sa_967400d3", holdings=holdings, apply=True)
    assert out["applied_records"] == 2
    rows = list(cols.subaccount_positions.find({"subaccount_id": "sa_967400d3"}))
    assert [(r["symbol"], r["shares"]) for r in rows] == [("600900.SH", 3900)]
    marks = list(fin["portfolio_subaccount_position_applies"].find({}))
    assert sorted(m["_id"] for m in marks) == ["sa_967400d3:o1", "sa_967400d3:o2"]
    # the other lineage's fill is not touched
    assert fin["portfolio_subaccount_position_applies"].find_one({"_id": "sa_967400d3:o-other"}) is None


def test_apply_replaces_existing_positions_for_that_subaccount_only():
    cols, fin = _setup()
    cols.subaccount_positions.insert_many(
        [
            {"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 1},
            {"subaccount_id": "sa_other", "symbol": "600519.SH", "shares": 5},
        ]
    )
    seed_subaccount(
        cols,
        fin,
        subaccount_id="sa_967400d3",
        holdings=[{"symbol": "600019.SH", "shares": 20700, "avg_cost": 5.9}],
        apply=True,
    )
    assert cols.subaccount_positions.count_documents({"subaccount_id": "sa_967400d3"}) == 1
    assert cols.subaccount_positions.count_documents({"subaccount_id": "sa_other"}) == 1
