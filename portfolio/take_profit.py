"""Intraday take-profit lineage setting for live/paper portfolio plans.

``take_profit_pct`` is an operational toggle (excluded from ``PLAN_PARAM_KEYS``
so toggling it never forks the plan/position lineage).  Its authoritative
runtime value lives on ``portfolio_lineage_controls``; the resolved value is
persisted into ``plan.params_snapshot`` so the signal publisher
(``quantFinance.services.live_trade_signals``) can derive an absolute
``take_profit_price`` for BUY signals.  The trader arms a QMT conditional sell
at that price once the shares are sellable (T+1).
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from portfolio.lineage import _lineage_control_key


LINEAGE_TAKE_PROFIT_FIELD = "take_profit_pct"


def resolve_take_profit_pct(params: Mapping[str, Any]) -> Optional[float]:
    raw = params.get(LINEAGE_TAKE_PROFIT_FIELD)
    if raw in (None, ""):
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    return value


def lineage_has_explicit_take_profit_setting(control: Optional[Mapping[str, Any]]) -> bool:
    return control is not None and LINEAGE_TAKE_PROFIT_FIELD in control


def resolve_take_profit_pct_for_lineage(
    collections: Any,
    strategy_template_id: str,
    params_hash: str,
    user_id: Optional[str],
    config: Optional[Mapping[str, Any]] = None,
) -> Optional[float]:
    """Resolve take-profit pct for a lineage (controls override preset/snapshot)."""
    control = collections.lineage_controls.find_one(
        _lineage_control_key(strategy_template_id, params_hash, user_id),
        {"_id": 0, LINEAGE_TAKE_PROFIT_FIELD: 1},
    )
    if lineage_has_explicit_take_profit_setting(control):
        return resolve_take_profit_pct(control or {})
    if config is not None:
        return resolve_take_profit_pct(config)
    return None


def take_profit_pct_for_snapshot(resolved_take_profit_pct: Optional[float]) -> Dict[str, Any]:
    """Persist the lineage-resolved pct (None = disabled / unset)."""
    return {LINEAGE_TAKE_PROFIT_FIELD: resolved_take_profit_pct}
