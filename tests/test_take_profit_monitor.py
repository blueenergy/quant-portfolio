"""Unit tests for the paper take-profit monitor and limit-fill execution."""

from __future__ import annotations

from portfolio.paper import _limit_sell_fill_price, apply_paper_trade_plan
from portfolio.take_profit_monitor import check_take_profit_position, run_take_profit_monitor
from tests.test_portfolio_trading import _setup_dbs

TEMPLATE = "growth_cycle_index_enhanced"


# ---------------------------------------------------------------- helpers


def test_limit_fill_at_open_when_gapped_above():
    price, source = _limit_sell_fill_price(15.0, open_price=16.2, high_price=16.5)
    assert (price, source) == (16.2, "open")


def test_limit_fill_at_limit_when_touched_intraday():
    price, source = _limit_sell_fill_price(15.0, open_price=14.0, high_price=15.5)
    assert (price, source) == (15.0, "limit")


def test_limit_unfilled_when_high_below_limit():
    price, source = _limit_sell_fill_price(15.0, open_price=14.0, high_price=14.9)
    assert price is None
    assert source == "limit_not_touched"


def test_limit_missing_bar():
    price, source = _limit_sell_fill_price(15.0, open_price=None, high_price=None)
    assert price is None
    assert source == "missing_price"


def test_check_take_profit_position_still_reference():
    hit = check_take_profit_position(
        symbol="600000.SH", shares=1000, cost_basis=10.0, close=11.5, take_profit_pct=0.15
    )
    assert hit["triggered"] is True


# ---------------------------------------------------------------- monitor


def _seed_lineage(cols, *, venue: str = "paper", tp=0.15, positions=None):
    cols.lineage_controls.docs.append(
        {
            "strategy_template_id": TEMPLATE,
            "params_hash": "hash-tp",
            "user_id": "user-1",
            "execution_venue": venue,
            "paused": False,
            "take_profit_pct": tp,
        }
    )
    cols.paper_positions.docs.append(
        {
            "strategy_template_id": TEMPLATE,
            "params_hash": "hash-tp",
            "user_id": "user-1",
            "as_of_date": "20250106",
            "cash": 1000.0,
            "positions": positions
            or [
                {"symbol": "000001", "name": "A", "shares": 100, "cost_basis": 10.0},
                {"symbol": "000002", "name": "B", "shares": 200, "cost_basis": 5.0},
            ],
        }
    )


def test_monitor_arms_limits_for_every_position():
    _app_db, data_db, cols = _setup_dbs()
    _seed_lineage(cols)

    result = run_take_profit_monitor(
        cols,
        data_db,
        strategy_template_id=TEMPLATE,
        params_hash="hash-tp",
        user_id="user-1",
        base_date="20250106",
    )

    assert result["armed_symbols"] == ["000001", "000002"]
    plan = cols.trade_plans.find_one({"plan_id": result["sell_plan_id"]})
    assert plan["plan_type"] == "take_profit_sell"
    assert plan["execute_date"] == "20250107"
    items = list(cols.trade_plan_items.find({"plan_id": result["sell_plan_id"]}))
    limits = {item["symbol"]: item["limit_price"] for item in items}
    assert limits == {"000001": 11.5, "000002": 5.75}
    assert all(item["delta_shares"] < 0 for item in items)


def test_monitor_skips_live_venue():
    _app_db, data_db, cols = _setup_dbs()
    _seed_lineage(cols, venue="live")

    result = run_take_profit_monitor(
        cols,
        data_db,
        strategy_template_id=TEMPLATE,
        params_hash="hash-tp",
        user_id="user-1",
        base_date="20250106",
    )

    assert result["skipped"] is True
    assert result["reason"] == "live_venue_uses_qmt_conditional"


def test_monitor_is_idempotent_per_day():
    _app_db, data_db, cols = _setup_dbs()
    _seed_lineage(cols)

    first = run_take_profit_monitor(
        cols, data_db, strategy_template_id=TEMPLATE, params_hash="hash-tp",
        user_id="user-1", base_date="20250106",
    )
    second = run_take_profit_monitor(
        cols, data_db, strategy_template_id=TEMPLATE, params_hash="hash-tp",
        user_id="user-1", base_date="20250106",
    )
    assert first["sell_plan_id"]
    assert second["skipped"] is True


def test_monitor_excludes_symbols_a_same_day_rebalance_sells():
    _app_db, data_db, cols = _setup_dbs()
    _seed_lineage(cols)
    cols.trade_plans.docs.append(
        {
            "plan_id": "reb-1",
            "strategy_template_id": TEMPLATE,
            "params_hash": "hash-tp",
            "user_id": "user-1",
            "plan_type": "rebalance",
            "execute_date": "20250107",
            "status": "approved",
        }
    )
    cols.trade_plan_items.docs.append(
        {"plan_id": "reb-1", "symbol": "000002", "delta_shares": -200}
    )

    result = run_take_profit_monitor(
        cols, data_db, strategy_template_id=TEMPLATE, params_hash="hash-tp",
        user_id="user-1", base_date="20250106",
    )

    items = list(cols.trade_plan_items.find({"plan_id": result["sell_plan_id"]}))
    assert [item["symbol"] for item in items] == ["000001"]


# ---------------------------------------------------------------- execution


def _seed_limit_plan(cols, *, execute_date="20250107", limits=None):
    plan_id = f"tp-{execute_date}"
    cols.trade_plans.docs.append(
        {
            "plan_id": plan_id,
            "strategy_template_id": TEMPLATE,
            "params_hash": "hash-exec",
            "user_id": "user-1",
            "plan_type": "take_profit_sell",
            "status": "approved",
            "base_date": "20250106",
            "execute_date": execute_date,
            "params_snapshot": {"initial_capital": 100000.0},
        }
    )
    for symbol, limit in (limits or {}).items():
        cols.trade_plan_items.docs.append(
            {
                "plan_id": plan_id,
                "symbol": symbol,
                "action": "sell",
                "current_shares": 100,
                "target_shares": 0,
                "delta_shares": -100,
                "estimated_price": limit,
                "limit_price": limit,
                "rank": 1,
            }
        )
    return plan_id


def _seed_exec_positions(cols):
    cols.paper_positions.docs.append(
        {
            "strategy_template_id": TEMPLATE,
            "params_hash": "hash-exec",
            "user_id": "user-1",
            "as_of_date": "20250106",
            "cash": 0.0,
            "positions": [
                {"symbol": "AAA", "name": "A", "shares": 100, "cost_basis": 10.0},
                {"symbol": "BBB", "name": "B", "shares": 100, "cost_basis": 10.0},
            ],
        }
    )


def _add_bars(data_db, date, rows):
    for symbol, bar in rows.items():
        data_db["volume_price"].docs.append({"symbol": symbol, "trade_date": date, **bar})


def test_limit_plan_fills_gap_and_touch_and_keeps_untouched():
    _app_db, data_db, cols = _setup_dbs()
    _seed_exec_positions(cols)
    _add_bars(
        data_db,
        "20250107",
        {
            "AAA": {"open": 12.0, "high": 12.3, "close": 12.1},   # gap above 11.5
            "BBB": {"open": 10.5, "high": 11.8, "close": 11.0},   # touches 11.5 intraday
        },
    )
    plan_id = _seed_limit_plan(cols, limits={"AAA": 11.5, "BBB": 11.5})

    applied = apply_paper_trade_plan(plan_id=plan_id, trading_collections=cols, data_db=data_db)

    execs = {row["symbol"]: row for row in cols.paper_executions.find({"plan_id": plan_id})}
    assert execs["AAA"]["price"] == 12.0 and execs["AAA"]["price_source"] == "open"
    assert execs["BBB"]["price"] == 11.5 and execs["BBB"]["price_source"] == "limit"
    assert applied["status"] == "executed_paper"
    snapshot = cols.paper_positions.find_one({"plan_id": plan_id})
    assert snapshot["positions"] == []
    assert snapshot["cash"] == 100 * 12.0 + 100 * 11.5


def test_limit_plan_all_untouched_expires_without_snapshot():
    _app_db, data_db, cols = _setup_dbs()
    _seed_exec_positions(cols)
    _add_bars(
        data_db,
        "20250107",
        {
            "AAA": {"open": 10.2, "high": 10.4, "close": 10.3},
            "BBB": {"open": 10.1, "high": 10.2, "close": 10.2},
        },
    )
    plan_id = _seed_limit_plan(cols, limits={"AAA": 11.5, "BBB": 11.5})

    applied = apply_paper_trade_plan(plan_id=plan_id, trading_collections=cols, data_db=data_db)

    assert applied["status"] == "expired_no_fill"
    assert applied["position_snapshot"] is None
    assert cols.paper_positions.find_one({"plan_id": plan_id}) is None
    execs = list(cols.paper_executions.find({"plan_id": plan_id}))
    assert len(execs) == 2
    assert all(row["action"] == "unfilled" for row in execs)
