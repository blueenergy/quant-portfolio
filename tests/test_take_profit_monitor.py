"""Unit tests for the paper take-profit monitor."""

from __future__ import annotations

from portfolio.take_profit_monitor import check_take_profit_position


def test_triggers_at_or_above_target():
    hit = check_take_profit_position(
        symbol="600000.SH", shares=1000, cost_basis=10.0, close=11.5, take_profit_pct=0.15
    )
    assert hit["triggered"] is True
    assert hit["target_price"] == 11.5
    assert abs(hit["gain_pct"] - 0.15) < 1e-9


def test_holds_below_target():
    miss = check_take_profit_position(
        symbol="600000.SH", shares=1000, cost_basis=10.0, close=11.49, take_profit_pct=0.15
    )
    assert miss["triggered"] is False
    assert miss["skipped_reason"] is None


def test_missing_cost_basis_is_skipped():
    out = check_take_profit_position(
        symbol="600000.SH", shares=1000, cost_basis=None, close=12.0, take_profit_pct=0.15
    )
    assert out["triggered"] is False
    assert out["skipped_reason"] == "missing_cost_basis"


def test_missing_price_is_skipped():
    out = check_take_profit_position(
        symbol="600000.SH", shares=1000, cost_basis=10.0, close=None, take_profit_pct=0.15
    )
    assert out["triggered"] is False
    assert out["skipped_reason"] == "missing_price"


def test_no_shares_is_skipped():
    out = check_take_profit_position(
        symbol="600000.SH", shares=0, cost_basis=10.0, close=20.0, take_profit_pct=0.15
    )
    assert out["triggered"] is False
    assert out["skipped_reason"] == "no_shares"
