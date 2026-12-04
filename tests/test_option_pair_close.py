from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from roll_terminal_qt.option_pair_close import (
    CloseLeg,
    build_close_order,
    can_add_close_pair,
    paired_fill_qty,
    remaining_capacity,
    require_confirmed_account,
    _validate_option_order_quantity,
)


def _leg(direction: str, *, bid: str = "9", ask: str = "11", mark: str = "10") -> CloseLeg:
    return CloseLeg("BTC-USD-260101-100000-C", direction, Decimal("3"), Decimal("3"),
                    Decimal(bid), Decimal(ask), Decimal(mark), Decimal("20"))


def test_long_close_sells_ask_only_above_mark():
    plan = build_close_order(_leg("long"), qty=Decimal("1"))
    assert (plan.side, plan.price, plan.qty) == ("sell", Decimal("11"), Decimal("1"))


def test_exchange_quantity_spec_rejects_fractional_btc_option_and_accepts_valid_fraction():
    btc = {"state": "live", "minSz": "1", "lotSz": "1", "maxLmtSz": "1000000"}
    with pytest.raises(ValueError, match="不少于"):
        _validate_option_order_quantity(Decimal("0.01"), btc, "BTC")
    _validate_option_order_quantity(Decimal("1"), btc, "BTC")
    fractional = {"state": "live", "minSz": "0.01", "lotSz": "0.01", "maxLmtSz": "10"}
    _validate_option_order_quantity(Decimal("0.01"), fractional, "TEST")
    with pytest.raises(ValueError):
        _validate_option_order_quantity(Decimal("0.015"), fractional, "TEST")
    with pytest.raises(ValueError):
        _validate_option_order_quantity(Decimal("10.01"), fractional, "TEST")
    with pytest.raises(ValueError):
        _validate_option_order_quantity(Decimal("1"), None, "TEST")


def test_short_close_buys_bid_only_below_mark():
    plan = build_close_order(_leg("short"), qty=Decimal("1"))
    assert plan.side == "buy"
    assert plan.price == Decimal("9")


@pytest.mark.parametrize("direction,bid,ask", [("long", "9", "10"), ("short", "10", "11")])
def test_close_rejects_price_not_strictly_on_safe_side_of_mark(direction, bid, ask):
    with pytest.raises(ValueError, match="标记价"):
        build_close_order(_leg(direction, bid=bid, ask=ask), qty=Decimal("1"))


def test_capacity_subtracts_active_order_remaining():
    assert remaining_capacity(Decimal("5"), Decimal("2.5")) == Decimal("2.5")
    assert remaining_capacity(Decimal("1"), Decimal("2")) == Decimal("0")


def test_unfilled_pairs_accumulate_only_while_both_legs_fit_limit():
    assert can_add_close_pair(left_open_remaining=Decimal("4"), right_open_remaining=Decimal("3"),
                              per_leg_limit=Decimal("5"), batch_qty=Decimal("1"))
    assert not can_add_close_pair(left_open_remaining=Decimal("5"), right_open_remaining=Decimal("3"),
                                  per_leg_limit=Decimal("5"), batch_qty=Decimal("1"))


def test_unpaired_fill_blocks_accumulating_more_orders():
    assert not can_add_close_pair(left_open_remaining=Decimal("1"), right_open_remaining=Decimal("1"),
                                  per_leg_limit=Decimal("5"), batch_qty=Decimal("1"),
                                  unpaired_filled=Decimal("1"))


def test_asymmetric_fill_is_not_counted_as_paired_completion():
    with pytest.raises(ValueError, match="不相等"):
        paired_fill_qty(Decimal("1"), Decimal("0"))


def test_account_switch_blocks_resume():
    with pytest.raises(RuntimeError, match="账户"):
        require_confirmed_account("account-a", "account-b")


def test_worker_accumulates_two_pairs_then_reconciles(tmp_path, monkeypatch):
    import roll_terminal_qt.option_pair_close as module
    from roll_terminal_qt.option_pair_close import CloseOrderPlan, _PairCloseThread
    journal = tmp_path / "journal.json"
    monkeypatch.setattr(module, "_journal_path", lambda runtime: journal)
    monkeypatch.setattr(module, "_build_strategy_config", lambda inst, runtime: object())
    monkeypatch.setattr(module.time, "sleep", lambda seconds: None)
    sequence = iter(str(i) for i in range(10))
    monkeypatch.setattr(module, "new_custom_order_id", lambda prefix: next(sequence))
    submitted = []
    def place(*args, **kwargs):
        submitted.append(kwargs)
        return SimpleNamespace(ord_id="order" + kwargs["cl_ord_id"], s_code="0")
    runtime = SimpleNamespace(environment="demo", credential_profile_name="test", credentials=SimpleNamespace(profile_name="test"))
    worker = _PairCloseThread(runtime, SimpleNamespace(place_simple_order=place), ("A", "B"),
                              ("long", "short"), Decimal(1), Decimal(5), Decimal(2), total_qty=Decimal(2))
    worker._snapshot_leg = lambda inst, direction, qty: (CloseOrderPlan(inst, "sell" if direction == "long" else "buy", qty, Decimal("10")), object())
    worker._status = lambda row: SimpleNamespace(ord_id=row["ord_id"], size=Decimal(1),
        filled_size=Decimal(1) if len(submitted) == 4 else Decimal(0), state="filled" if len(submitted) == 4 else "live")
    worker._position = lambda inst, direction: (Decimal(8) if len(submitted) == 4 else Decimal(10), Decimal(10))
    outcomes = []
    worker.done.connect(lambda ok, message: outcomes.append((ok, message)))
    worker.run()
    assert len(submitted) == 4
    assert [item["side"] for item in submitted] == ["sell", "buy", "sell", "buy"]
    assert all(item["ord_type"] == "post_only" for item in submitted)
    assert outcomes and outcomes[0][0]
    assert not journal.exists()


def test_worker_stops_after_first_leg_rejection(tmp_path, monkeypatch):
    import roll_terminal_qt.option_pair_close as module
    from roll_terminal_qt.option_pair_close import CloseOrderPlan, _PairCloseThread
    journal = tmp_path / "journal.json"
    monkeypatch.setattr(module, "_journal_path", lambda runtime: journal)
    monkeypatch.setattr(module, "_build_strategy_config", lambda inst, runtime: object())
    monkeypatch.setattr(module, "new_custom_order_id", lambda prefix: "id1")
    place = Mock(return_value=SimpleNamespace(ord_id="", s_code="51000"))
    runtime = SimpleNamespace(environment="demo", credential_profile_name="test", credentials=SimpleNamespace(profile_name="test"))
    worker = _PairCloseThread(runtime, SimpleNamespace(place_simple_order=place), ("A", "B"),
                              ("long", "short"), Decimal(1), Decimal(5), Decimal(1), total_qty=Decimal(1))
    worker._position = lambda inst, direction: (Decimal(2), Decimal(2))
    worker._snapshot_leg = lambda inst, direction, qty: (CloseOrderPlan(inst, "sell", qty, Decimal(10)), object())
    worker._status = Mock(side_effect=RuntimeError("unknown"))
    worker.run()
    assert place.call_count == 1
    assert journal.exists()

