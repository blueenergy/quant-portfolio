"""Tests for the sleeve calendar and PIT membership helpers."""

from __future__ import annotations

import mongomock

from sleeve.universe import grid_of, load_pit_members, load_trade_dates, membership_frame


def test_load_trade_dates_intersects_calendar_and_prices():
    db = mongomock.MongoClient().db
    db["trade_calendar"].insert_many(
        [
            {"exchange": "SSE", "trade_date": "20240102", "is_open": "1"},
            {"exchange": "SSE", "trade_date": "20240103", "is_open": "1"},
            {"exchange": "SSE", "trade_date": "20240104", "is_open": "0"},
        ]
    )
    db["volume_price"].insert_many(
        [
            {"symbol": "000001.SZ", "trade_date": "20240102"},
            {"symbol": "000001.SZ", "trade_date": "20240103"},
        ]
    )

    assert load_trade_dates(db, "20240101", "20240131") == ["20240102", "20240103"]


def test_load_pit_members_requires_both_snapshot_dates():
    db = mongomock.MongoClient().db
    db["index_constituents"].insert_many(
        [
            {
                "index_code": "csi1000",
                "weight_trade_date": "20231229",
                "update_date": "20231229",
                "symbol": "A",
            },
            {
                "index_code": "csi1000",
                "weight_trade_date": "20240131",
                "update_date": "20240201",
                "symbol": "B",
            },
        ]
    )

    # The January snapshot is not usable on 20240131 because it was published
    # on 20240201; the prior snapshot remains in force.
    assert load_pit_members(db, "csi1000", "20240131") == ["A"]
    assert load_pit_members(db, "csi1000", "20240201") == ["B"]


def test_membership_frame_and_grid():
    db = mongomock.MongoClient().db
    db["index_constituents"].insert_many(
        [
            {
                "index_code": "csi1000",
                "weight_trade_date": "20231229",
                "update_date": "20231229",
                "symbol": symbol,
            }
            for symbol in ("A", "B")
        ]
    )

    frame = membership_frame(db, "csi1000", ["20240102", "20240103"])
    assert len(frame) == 4
    assert set(frame.columns) == {"score_date", "symbol"}
    assert grid_of(["20240102", "20240103", "20240104", "20240105"], "20240102", "20240105", 2) == [
        "20240102",
        "20240104",
    ]


def test_load_trade_dates_rejects_a_missing_calendar():
    db = mongomock.MongoClient().db
    db["volume_price"].insert_one({"symbol": "000001.SZ", "trade_date": "20240102"})

    try:
        load_trade_dates(db, "20240101", "20240131")
    except ValueError as exc:
        assert "trade_calendar" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("a missing trade_calendar must not fall back silently")
