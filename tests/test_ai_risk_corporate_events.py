"""Tests for the corporate-announcement event check in the AI risk pass."""

from __future__ import annotations

import os
import sys
from contextlib import ExitStack
from unittest.mock import patch

current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.insert(0, parent_dir)


class _Cursor:
    def __init__(self, rows):
        self.rows = rows

    def __iter__(self):
        return iter(self.rows)


class _Collection:
    def __init__(self, rows):
        self.rows = rows

    def find(self, query, projection=None):
        rows = []
        for doc in self.rows:
            if doc.get("ts_code") != query.get("ts_code"):
                continue
            rng = query.get("ann_date") or {}
            if doc.get("ann_date", "") < rng.get("$gte", ""):
                continue
            if doc.get("ann_date", "") > rng.get("$lte", "99999999"):
                continue
            if doc.get("event_type") not in (query.get("event_type") or {}).get("$in", []):
                continue
            if doc.get("importance", 0) < (query.get("importance") or {}).get("$gte", 0):
                continue
            rows.append(doc)
        return _Cursor(rows)


class _DB(dict):
    pass


def _db(rows):
    return _DB({"corporate_announcements": _Collection(rows)})


def _doc(event_type, title, *, importance=4, direction="利空", ann_date="20261203"):
    return {
        "ts_code": "600114.SH",
        "event_type": event_type,
        "event_label": event_type,
        "title": title,
        "direction": direction,
        "importance": importance,
        "ann_date": ann_date,
        "url": "https://example.com/ann",
        "announcement_id": "AN202612031832344530",
    }


def test_penalty_is_high():
    from portfolio.ai_risk_review import check_corporate_events

    findings = check_corporate_events(_db([_doc("penalty", "关于收到立案告知书的公告")]), "600114.SH", "20261204")
    assert len(findings) == 1
    assert findings[0].severity == "high"
    assert findings[0].code == "corporate_penalty"


def test_earnings_forecast_only_negative():
    from portfolio.ai_risk_review import check_corporate_events

    bad = check_corporate_events(
        _db([_doc("earnings_forecast", "2026年度业绩预亏公告", direction="利空")]),
        "600114.SH",
        "20261204",
    )
    assert bad and bad[0].severity == "medium"

    good = check_corporate_events(
        _db([_doc("earnings_forecast", "2026年度业绩预增公告", direction="利好")]),
        "600114.SH",
        "20261204",
    )
    assert good == []


def test_restructuring_termination_is_high():
    from portfolio.ai_risk_review import check_corporate_events

    findings = check_corporate_events(
        _db([_doc("restructuring", "关于终止重大资产重组的公告", direction="利好")]),
        "600114.SH",
        "20261204",
    )
    assert findings and findings[0].severity == "high"
    assert findings[0].title == "公告事件：重组终止/失败"


def test_controller_reduction_bumps_to_medium():
    from portfolio.ai_risk_review import check_corporate_events

    findings = check_corporate_events(
        _db([_doc("decrease", "控股股东减持计划公告", importance=3)]),
        "600114.SH",
        "20261204",
    )
    assert findings and findings[0].severity == "medium"


def test_old_event_outside_lookback_is_ignored():
    from portfolio.ai_risk_review import check_corporate_events

    findings = check_corporate_events(
        _db([_doc("penalty", "关于收到处罚决定书的公告", ann_date="20260801")]),
        "600114.SH",
        "20261204",
    )
    assert findings == []


def test_review_symbol_includes_corporate_event():
    from portfolio.ai_risk_review import review_symbol

    db = _db([_doc("penalty", "关于收到立案告知书的公告")])
    with ExitStack() as stack:
        for name in (
            "check_recent_surge",
            "check_high_volatility",
            "check_distribution_at_highs",
            "check_share_unlock",
            "check_holder_reduction",
        ):
            stack.enter_context(patch(f"portfolio.ai_risk_review.{name}", return_value=[]))
        risk = review_symbol(db, "600114.SH", "20261204")

    assert risk["severity"] == "high"
    assert "公告事件：处罚/立案" in risk["reasons"]
    assert "corporate_announcements" in risk["sources"]
    assert risk["recommend_replace"] is True


def test_missing_collection_is_noop():
    from portfolio.ai_risk_review import check_corporate_events

    assert check_corporate_events(_DB({}), "600114.SH", "20261204") == []
