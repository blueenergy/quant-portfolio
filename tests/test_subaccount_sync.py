"""Tests for the subaccount position sync (dual-write step 3b)."""

import mongomock
import pytest

from portfolio.subaccount_sync import resolve_subaccount, sync_subaccount_positions


@pytest.fixture
def collections():
    class _Cols:
        def __init__(self, db):
            self.trade_plans = db["portfolio_trade_plans"]
            self.subaccounts = db["portfolio_subaccounts"]
            self.subaccount_positions = db["portfolio_subaccount_positions"]

    client = mongomock.MongoClient()
    trading = client["quant_trading"]
    finance = client["finance"]
    trading["portfolio_subaccounts"].insert_many(
        [
            {"subaccount_id": "sa_967400d3", "legacy_params_hash": "967400d3b7e4", "status": "disabled"},
            {"subaccount_id": "sa_other", "legacy_params_hash": "otherhash000", "status": "disabled"},
        ]
    )
    trading["portfolio_trade_plans"].insert_one(
        {
            "plan_id": "p-967",
            "subaccount_id": "sa_967400d3",
            "params_hash": "967400d3b7e4",
        }
    )
    return _Cols(trading), finance


def _fill(order_id, symbol, action, size, price, ts, **extra):
    doc = {
        "order_id": order_id,
        "mode": "live",
        "status": "filled",
        "symbol": symbol,
        "action": action,
        "filled_size": size,
        "filled_price": price,
        "timestamp": ts,
    }
    doc.update(extra)
    return doc


def test_resolve_subaccount_by_plan_id_and_hash():
    plans = {"p-967": {"subaccount_id": "sa_967400d3", "params_hash": "967400d3b7e4"}}
    hashes = {"967400d3b7e4": "sa_967400d3"}
    assert resolve_subaccount({"plan_id": "p-967"}, plans_by_id=plans, hash_to_subaccount=hashes) == "sa_967400d3"
    assert (
        resolve_subaccount({"plan_id": "p-unknown", "params_hash": "967400d3b7e4"}, plans_by_id=plans, hash_to_subaccount=hashes)
        is None
    )
    assert (
        resolve_subaccount({"book_attribution": [{"params_hash": "967400d3b7e4"}]}, plans_by_id=plans, hash_to_subaccount=hashes)
        == "sa_967400d3"
    )
    assert resolve_subaccount({"subaccount_id": "sa_other"}, plans_by_id=plans, hash_to_subaccount=hashes) == "sa_other"
    assert resolve_subaccount({"symbol": "x"}, plans_by_id=plans, hash_to_subaccount=hashes) is None


def test_sync_applies_buy_and_sell_and_is_idempotent(collections):
    cols, fin = collections
    cols.subaccount_positions.insert_one(
        {"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 3900, "avg_cost": 30.0}
    )
    fin["trade_executions"].insert_many(
        [
            _fill("o-buy", "600900.SH", "buy", 100, 40.0, 100.0, plan_id="p-967"),
            _fill("o-sell", "600900.SH", "sell", 200, 50.0, 101.0, plan_id="p-967"),
            _fill("o-cancel", "600900.SH", "buy", 0, 0.0, 102.0, plan_id="p-967", status="cancelled"),
            _fill("o-unowned", "600519.SH", "buy", 100, 100.0, 103.0),
        ]
    )
    result = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=0)
    assert result["applied"] == 2
    assert result["unowned"] == 1
    row = cols.subaccount_positions.find_one({"subaccount_id": "sa_967400d3", "symbol": "600900.SH"})
    assert row["shares"] == 3800
    # weighted: (3900*30 + 100*40)/4000 = 30.25; sell keeps cost
    assert row["avg_cost"] == pytest.approx(30.25, abs=1e-4)
    # unowned symbol is not written
    assert cols.subaccount_positions.find_one({"symbol": "600519.SH"}) is None

    # replaying the same fills must not double-apply
    again = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=0)
    assert again["applied"] == 0
    row = cols.subaccount_positions.find_one({"subaccount_id": "sa_967400d3", "symbol": "600900.SH"})
    assert row["shares"] == 3800


def test_sync_respects_enabled_whitelist_and_checkpoint(collections):
    cols, fin = collections
    fin["trade_executions"].insert_many(
        [
            _fill("o1", "600900.SH", "buy", 100, 30.0, 500.0, plan_id="p-967"),
            _fill("o2", "600019.SH", "buy", 100, 5.0, 501.0, book_attribution=[{"params_hash": "otherhash000"}]),
        ]
    )
    result = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=0)
    assert result["applied"] == 1
    assert cols.subaccount_positions.find_one({"subaccount_id": "sa_other"}) is None
    # checkpoint advanced past both rows: a second run without new data is a no-op
    again = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=0)
    assert again["applied"] == 0
    assert again["checkpoint_before"] == pytest.approx(501.0)


def test_sync_explicit_since_ts_replays_from_scratch(collections):
    cols, fin = collections
    fin["trade_executions"].insert_one(_fill("o1", "600900.SH", "buy", 100, 30.0, 10.0, plan_id="p-967"))
    result = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], since_ts=0.0, rescan_window_seconds=0)
    assert result["applied"] == 1


def test_rescan_window_picks_up_fill_stamped_before_checkpoint(collections):
    """A fill whose timestamp predates the checkpoint but was written after it is applied."""
    import portfolio.subaccount_sync as sync_mod

    cols, fin = collections
    # Control the clock so "now - window" sits before the backdated fill.
    clock = {"now": 10_000.0}
    original = sync_mod.time.time
    sync_mod.time.time = lambda: clock["now"]
    try:
        fin["trade_executions"].insert_one(_fill("o-late", "600900.SH", "buy", 100, 30.0, 9_900.0, plan_id="p-967"))
        first = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=0)
        assert first["applied"] == 1
        # Stamped before the checkpoint (broker fill time), written later.
        fin["trade_executions"].insert_one(_fill("o-backdated", "600019.SH", "buy", 200, 5.0, 9_500.0, plan_id="p-967"))
        clock["now"] = 10_100.0
        result = sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=3600)
        assert result["applied"] == 1
        assert result["read_from"] < first["checkpoint_after"]
        row = cols.subaccount_positions.find_one({"subaccount_id": "sa_967400d3", "symbol": "600019.SH"})
        assert row["shares"] == 200
        # Re-running with the same window does not double apply.
        assert sync_subaccount_positions(cols, fin, enabled=["sa_967400d3"], rescan_window_seconds=3600)["applied"] == 0
    finally:
        sync_mod.time.time = original


def test_sync_enabled_flag_on_subaccount_overrides_env(collections, monkeypatch):
    """The DB flag ``sync_enabled`` is the whitelist; env is only a fallback."""
    from portfolio.subaccount_sync import enabled_subaccounts

    cols, _ = collections
    monkeypatch.setenv("SUBACCOUNT_SYNC_ENABLED", "sa_other")
    # no row flagged -> env fallback
    assert enabled_subaccounts(cols) == ["sa_other"]
    cols.subaccounts.update_one({"subaccount_id": "sa_967400d3"}, {"$set": {"sync_enabled": True}})
    # flagged row wins over env
    assert enabled_subaccounts(cols) == ["sa_967400d3"]
