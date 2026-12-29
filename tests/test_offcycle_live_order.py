import sys
import types

import pytest

from tools import offcycle_live_order as tool


class _FakeBroker:
    def __init__(self, deals):
        self._deals = deals
        self.placed = []

    def query_deals_raw(self):
        return list(self._deals)

    def place_order(self, signal):
        self.placed.append(signal)
        return str(4600 + len(self.placed))

    def query_positions(self):
        return {"600018.SH": {"last_price": 6.30, "can_use_volume": 19400}}

    def close(self):
        pass


def _deal(trade_id, order_id, volume, price, trade_time="10:08:26", side="buy"):
    return {
        "trade_id": trade_id,
        "order_id": order_id,
        "volume": volume,
        "price": price,
        "amount": volume * price,
        "trade_time": trade_time,
        "side": side,
        "side_code": 48,  # gateway stamps 48 even for sells; must be ignored
    }


def test_collect_fills_groups_by_order_and_ignores_deal_side():
    broker = _FakeBroker(
        [
            _deal("1", "4601", 500, 10.0),
            _deal("2", "4601", 500, 10.2),
            _deal("3", "4602", 100, 3.2),
            _deal("9", "9999", 100, 1.0),
        ]
    )
    fills = tool.collect_fills(broker, {"4601": "fix-a", "4602": "fix-b"}, poll_seconds=0.01)
    assert set(fills) == {"fix-a", "fix-b"}
    summary = tool.summarize_fills(fills["fix-a"])
    assert summary["filled_size"] == 1000
    assert summary["filled_price"] == round((500 * 10.0 + 500 * 10.2) / 1000, 4)
    assert [row["trade_id"] for row in summary["fills"]] == ["1", "2"]


def test_collect_fills_returns_empty_when_nothing_filled():
    broker = _FakeBroker([])
    assert tool.collect_fills(broker, {"4601": "fix-a"}, poll_seconds=0.01) == {}


def test_expected_size_looks_up_pair():
    pairs = [("600018.SH", 19400), ("000538.SZ", 2000)]
    assert tool._expected_size(pairs, "000538.SZ") == 2000
    assert tool._expected_size(pairs, "600000.SH") == 0


def _load_broker_stub(monkeypatch):
    class StubBroker(_FakeBroker):
        def __init__(self, account_id, shm_config=None):
            super().__init__([_deal("1", "4601", 19400, 6.30)])
            self.account_id = account_id

    fake = types.ModuleType("quant_trader.broker_qmt_shm")
    fake.QmtShmBroker = StubBroker
    monkeypatch.setitem(sys.modules, "quant_trader", types.ModuleType("quant_trader"))
    monkeypatch.setitem(sys.modules, "quant_trader.broker_qmt_shm", fake)


def test_confirm_backfills_fills_into_execution(tmp_path, monkeypatch):
    cfg = tmp_path / "cfg.json"
    cfg.write_text('{"qmt_shm": {"account_id": "62129066", "allow_orders": true}}')
    _load_broker_stub(monkeypatch)

    class _Coll:
        def __init__(self):
            self.docs = []

        def insert_one(self, doc):
            self.docs.append(dict(doc))

        def update_one(self, query, update):
            for doc in self.docs:
                if doc["order_id"] == query["order_id"]:
                    doc.update(update["$set"])

    class _App:
        def __init__(self):
            self.coll = _Coll()

        def __getitem__(self, name):
            return self.coll

    app = _App()
    monkeypatch.setattr(tool, "_mongo_app", lambda: app)

    rc = tool.main(
        [
            "--account", "62129066",
            "--securities-account-id", "acct",
            "--config", str(cfg),
            "--symbols", "600018.SH:19400",
            "--remark-prefix", "fix-test",
            "--market",
            "--confirm",
        ]
    )
    assert rc == 0
    doc = app.coll.docs[0]
    assert doc["action"] == "sell"
    assert doc["status"] == "filled"
    assert doc["filled_size"] == 19400
    assert doc["filled_price"] == 6.30
