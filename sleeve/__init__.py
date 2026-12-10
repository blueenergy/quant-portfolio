"""Sleeve construction: universe + pool + ranking + rebalance clock.

A sleeve is a pre-registered portfolio construction. It writes target holdings
into ``finance.sleeve_shadow`` and publishes them as a model into
``quant_ml.model_predictions``; it never places orders.

The panel source is explicit (``factor_version`` for the quality sleeve), so
fm1 and fm2 can run side by side during the migration. The universe and
calendar come from ``trade_calendar`` + point-in-time ``index_constituents``,
not from ``finance.stock_scores``.
"""
