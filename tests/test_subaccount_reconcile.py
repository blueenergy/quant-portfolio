"""Tests for the subaccount position reconcile (dual-write step 3c)."""

import mongomock

from tools.subaccount_reconcile import reconcile_one


class _Cols:
    def __init__(self, db):
        self.subaccount_positions = db["portfolio_subaccount_positions"]
        self.live_snapshots = db["portfolio_live_snapshots"]


def _setup(table_rows, snapshot_rows):
    db = mongomock.MongoClient()["quant_trading"]
    db["portfolio_subaccount_positions"].insert_many(table_rows)
    db["portfolio_live_snapshots"].insert_one(
        {"params_hash": "967400d3b7e4", "positions": snapshot_rows}
    )
    return _Cols(db)


SUB = {"subaccount_id": "sa_967400d3", "legacy_params_hash": "967400d3b7e4"}


def test_matching_books_are_ok():
    cols = _setup(
        [{"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 3900}],
        [{"symbol": "600900.SH", "shares": 3900}, {"symbol": "000001.SZ", "shares": 0}],
    )
    result = reconcile_one(cols, SUB)
    assert result["ok"] is True
    assert result["diffs"] == []
    assert result["table_positions"] == 1
    assert result["snapshot_positions"] == 1


def test_share_difference_is_reported():
    cols = _setup(
        [{"subaccount_id": "sa_967400d3", "symbol": "600019.SH", "shares": 20700}],
        [{"symbol": "600019.SH", "shares": 20300}],
    )
    result = reconcile_one(cols, SUB)
    assert result["ok"] is False
    assert result["diffs"] == [{"symbol": "600019.SH", "table": 20700, "snapshot": 20300, "diff": 400}]


def test_symbol_missing_on_one_side_is_reported():
    cols = _setup(
        [{"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 3900}],
        [{"symbol": "600036.SH", "shares": 2700}],
    )
    result = reconcile_one(cols, SUB)
    diffs = {d["symbol"]: d for d in result["diffs"]}
    assert set(diffs) == {"600900.SH", "600036.SH"}
    assert diffs["600900.SH"]["snapshot"] == 0
    assert diffs["600036.SH"]["table"] == 0


def test_other_subaccount_rows_are_ignored():
    cols = _setup(
        [
            {"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 3900},
            {"subaccount_id": "sa_other", "symbol": "600519.SH", "shares": 100},
        ],
        [{"symbol": "600900.SH", "shares": 3900}],
    )
    assert reconcile_one(cols, SUB)["ok"] is True


def test_send_ops_alert_is_a_noop_without_webhook(monkeypatch):
    """Alert helper never raises and reports False when unconfigured."""
    from observability.alerts import send_ops_alert

    monkeypatch.delenv("OPS_DINGTALK_WEBHOOK_URL", raising=False)
    assert send_ops_alert("title", ["line"]) is False


def test_reconcile_ok_flag_drives_exit_code_contract():
    """The ``ok`` flag is what the cron relies on (0 = OK, 1 = DIFF)."""
    cols = _setup(
        [{"subaccount_id": "sa_967400d3", "symbol": "600900.SH", "shares": 3900}],
        [{"symbol": "600900.SH", "shares": 3900}],
    )
    assert reconcile_one(cols, SUB)["ok"] is True
    cols.subaccount_positions.update_one(
        {"symbol": "600900.SH"}, {"$set": {"shares": 3800}}
    )
    assert reconcile_one(cols, SUB)["ok"] is False
