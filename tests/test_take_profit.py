"""Unit tests for the intraday take-profit lineage setting."""

from __future__ import annotations

from portfolio.take_profit import (
    LINEAGE_TAKE_PROFIT_FIELD,
    resolve_take_profit_pct,
    resolve_take_profit_pct_for_lineage,
    take_profit_pct_for_snapshot,
)
from shared.strategies import plan_params_hash


def test_resolve_take_profit_pct():
    assert resolve_take_profit_pct({"take_profit_pct": 0.09}) == 0.09
    assert resolve_take_profit_pct({"take_profit_pct": 0}) is None
    assert resolve_take_profit_pct({"take_profit_pct": None}) is None
    assert resolve_take_profit_pct({}) is None


def test_take_profit_pct_for_snapshot_uses_resolved_value():
    assert take_profit_pct_for_snapshot(0.09) == {LINEAGE_TAKE_PROFIT_FIELD: 0.09}
    # Explicit disable must not fall back to a preset value elsewhere.
    assert take_profit_pct_for_snapshot(None) == {LINEAGE_TAKE_PROFIT_FIELD: None}


def test_plan_params_hash_ignores_take_profit_pct():
    base = {
        "universe_index": "hs300",
        "top_n": 8,
        "rebalance_days": 20,
        "construction_mode": "top_n",
    }
    assert plan_params_hash({**base, "take_profit_pct": 0.09}) == plan_params_hash(base)
    assert plan_params_hash({**base, "take_profit_pct": None}) == plan_params_hash(base)


class _Controls:
    def __init__(self, doc=None):
        self.doc = doc

    def find_one(self, query, projection=None):
        return dict(self.doc or {})


class _Collections:
    def __init__(self, doc=None):
        self.lineage_controls = _Controls(doc)


def test_resolve_take_profit_pct_for_lineage_controls_override_config():
    cols = _Collections({"take_profit_pct": 0.12})
    assert resolve_take_profit_pct_for_lineage(
        cols, "growth_cycle_index_enhanced", "h", "u", config={"take_profit_pct": 0.09}
    ) == 0.12
    # Explicit null on the control disables even when the config carries a pct.
    cols = _Collections({"take_profit_pct": None})
    assert resolve_take_profit_pct_for_lineage(
        cols, "growth_cycle_index_enhanced", "h", "u", config={"take_profit_pct": 0.09}
    ) is None
    # No setting on the control -> fall back to the config/preset value.
    cols = _Collections({})
    assert resolve_take_profit_pct_for_lineage(
        cols, "growth_cycle_index_enhanced", "h", "u", config={"take_profit_pct": 0.09}
    ) == 0.09
