import tempfile
import time
import unittest
import os
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from okx_quant.engine import StrategyEngine
from okx_quant.models import Candle, Credentials
from okx_quant import xzzb_weekly_execution as live
from okx_quant.candle_continuity import bar_step_ms
from okx_quant.strategies.xzzb_weekly import WEEK


class FakeClient:
    def __init__(self, side=1, *, timeout_first=False, inst_id="BTC-USDT-SWAP"):
        self.side = side
        self.timeout_first = timeout_first
        self.inst_id = inst_id
        self.calls = []
        self.statuses = {}
        self.statuses_by_ord_id = {}
        self.order_status_queries = []
        self.position = None
        self.stop_orders = {}
        self.cancel_calls = []
        self.cancel_fails = False
        self.amend_calls = []
        self.amend_fails = False

    def get_account_config(self, *args, **kwargs):
        return SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})

    def get_positions(self, *args, **kwargs):
        return [self.position] if self.position else []

    def get_pending_orders(self, *args, complete_types=None, **kwargs):
        complete_types.add("SWAP")
        return []

    def _fetch_algo_orders(self, *args, complete_types=None, **kwargs):
        complete_types.update({"conditional", "oco", "trigger", "move_order_stop"})
        return [
            SimpleNamespace(
                inst_id=self.inst_id, algo_client_order_id=algo_id, client_order_id=None,
            )
            for algo_id, raw in self.stop_orders.items()
            if raw.get("state") == "live"
        ]

    def get_order_algo(self, credentials, *, environment, inst_id, algo_cl_ord_id):
        return self.stop_orders.get(algo_cl_ord_id)

    def place_stop_loss_algo_order(
        self, credentials, config, *, inst_id, side, size, pos_side,
        stop_loss_trigger_price, algo_cl_ord_id,
    ):
        self.stop_orders[algo_cl_ord_id] = {
            "instId": inst_id,
            "algoClOrdId": algo_cl_ord_id,
            "state": "live",
            "side": side,
            "sz": str(size),
            "slTriggerPx": str(stop_loss_trigger_price),
            "slTriggerPxType": "mark",
            "ordType": "conditional",
            "slOrdPx": "-1",
            "reduceOnly": True,
        }
        return SimpleNamespace(ord_id=f"algo-{algo_cl_ord_id}", cl_ord_id=algo_cl_ord_id)

    def cancel_algo_order(self, credentials, *, environment, inst_id, algo_cl_ord_id):
        self.cancel_calls.append(algo_cl_ord_id)
        if self.cancel_fails:
            raise RuntimeError("cancel not confirmed")
        self.stop_orders[algo_cl_ord_id]["state"] = "canceled"

    def amend_algo_order(self, credentials, *, environment, inst_id, algo_cl_ord_id, new_size):
        self.amend_calls.append((algo_cl_ord_id, new_size))
        if self.amend_fails:
            raise RuntimeError("amend not confirmed")
        self.stop_orders[algo_cl_ord_id]["sz"] = str(new_size)
        return SimpleNamespace(ord_id=f"algo-{algo_cl_ord_id}", cl_ord_id=algo_cl_ord_id)

    def place_simple_order(self, credentials, config, **kwargs):
        self.calls.append(kwargs)
        cid = kwargs["cl_ord_id"]
        if self.timeout_first and len(self.calls) == 1:
            raise TimeoutError("mock submit timeout after request")
        size = kwargs["size"]
        long = kwargs["side"] == "buy"
        current = self.position.position if self.position else D("0")
        signed_order_size = size if long else -size
        if kwargs["reduce_only"]:
            if current == 0 or (current > 0) == long:
                qty = D("0")
            else:
                qty = min(abs(current), size)
            remaining = abs(current) - qty
            self.position = None if remaining == 0 else SimpleNamespace(
                inst_id=kwargs["inst_id"], position=(remaining if current > 0 else -remaining),
                pos_side="net", avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
            )
        else:
            combined = current + signed_order_size
            self.position = None if combined == 0 else SimpleNamespace(
                inst_id=kwargs["inst_id"], position=combined,
                pos_side="net", avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
            )
            qty = size
        status = SimpleNamespace(
            state="filled", filled_size=qty, avg_price=D("100"),
            raw={"fillTime": "1000"},
        )
        self.statuses[cid] = status
        order_id = f"o{len(self.calls)}"
        self.statuses_by_ord_id[order_id] = status
        return SimpleNamespace(ord_id=order_id)


class FakeEngine:
    def __init__(self, client):
        self._client = client
        self.requested_bars = []
        self._stop_event = StopAfterWait()
        self.logs = []
        self.manual = SimpleNamespace(management_mode="auto")
        self._session_id = "S901"
        self._strategy_name = "XZZB B"

    def get_manual_trade_control(self):
        return self.manual

    def _instrument_price_delta_multiplier(self, instrument):
        return instrument.ct_val

    def _get_candles_with_retry(self, inst_id, bar, limit):
        self.requested_bars.append(bar)
        step = bar_step_ms(bar)
        now = int(time.time() * 1000)
        count = 300
        first = now - count * step
        return [Candle(first + i * step, D(100), D(105), D(95), D(100), D(1), True) for i in range(count)]

    def _get_order_with_retry(self, credentials, config, *, inst_id, ord_id=None, cl_ord_id=None):
        self._client.order_status_queries.append({"inst_id": inst_id, "ord_id": ord_id, "cl_ord_id": cl_ord_id})
        if ord_id:
            return self._client.statuses_by_ord_id[ord_id]
        return self._client.statuses[cl_ord_id]

    def _logger(self, message):
        self.logs.append(message)

    def _next_client_order_id(self, *, role):
        return f"xzzb{role}000000001"


class StopAfterWait:
    def __init__(self):
        self.stopped = False

    def is_set(self):
        return self.stopped

    def wait(self, timeout=None):
        self.stopped = True
        return True


class StopAfterSecondWait(StopAfterWait):
    def __init__(self):
        super().__init__()
        self.wait_count = 0

    def wait(self, timeout=None):
        self.wait_count += 1
        if self.wait_count == 1:
            return False
        return super().wait(timeout)


class TestXzzbWeeklyLiveExecution(unittest.TestCase):
    def setUp(self):
        self.instrument = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", inst_type="SWAP", settle_ccy="USDT",
            ct_val_ccy="BTC", ct_val=D("0.01"), ct_mult=D("1"),
            lot_size=D("1"), min_size=D("1"), tick_size=D("1"),
        )
        self.config = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", bar="1D", atr_period=10,
            mtf_filter_bar=None,
            risk_amount=D("100"), entry_side_mode="follow_signal", position_mode="net",
            environment="demo", poll_seconds=0,
            tp_sl_trigger_type="mark", trade_mode="cross",
        )
        self.credentials = SimpleNamespace(api_key="unused")
        self.signal_instrument = self.instrument

    def test_state_replace_retries_transient_windows_permission_error(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            real_replace = os.replace
            calls = 0

            def fail_once(source, target):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise PermissionError("temporary Windows file lock")
                real_replace(source, target)

            with patch("okx_quant.xzzb_weekly_execution.os.replace", side_effect=fail_once):
                live.write_state(base, {"last_ts": 123})
            self.assertEqual(live.read_state(base)["last_ts"], 123)
            self.assertEqual(calls, 2)
            self.assertEqual(list(Path(directory).glob("*.tmp")), [])

    def test_unknown_current_order_is_reconciled_from_exact_terminal_history_match(self):
        historical = SimpleNamespace(
            inst_id=self.instrument.inst_id,
            client_order_id="client-1",
            state="filled",
            filled_size=D("2"),
            avg_price=D("123.4"),
            update_time=123456,
            raw={"ordId": "exchange-order-1"},
        )
        client = SimpleNamespace(get_order_history=Mock(return_value=[historical]))
        engine = FakeEngine(client)
        engine._get_order_with_retry = Mock(side_effect=RuntimeError("查询订单不存在"))

        qty, price, fill_time = live._confirm_order(
            engine, self.credentials, self.config, self.instrument.inst_id, "client-1",
        )

        self.assertEqual((qty, price, fill_time), (D("2"), D("123.4"), "123456"))
        client.get_order_history.assert_called_once_with(
            self.credentials,
            environment=self.config.environment,
            inst_types=("SWAP",),
            limit=100,
            include_algo=False,
        )

    def test_incomplete_order_read_waits_without_processing_signal(self):
        client = FakeClient()

        def failed_pending_read(*args, complete_types=None, errors=None, **kwargs):
            errors.append(("SWAP", "HTTP 403: Cloudflare 拒绝请求或要求验证"))
            return []

        client.get_pending_orders = failed_pending_read
        engine, state = self._run_once(
            client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False},
        )

        self.assertEqual(engine.requested_bars, [])
        self.assertEqual(client.calls, [])
        self.assertNotIn("last_ts", state)
        self.assertTrue(any("委托读取未完成" in message and "等待重读" in message for message in engine.logs))

    def test_permanent_okx_code_50119_remains_manual_check(self):
        client = FakeClient()

        def permanent_error(*args, complete_types=None, errors=None, **kwargs):
            errors.append(("SWAP", "OKX API error code=50119 msg=permission denied"))
            return []

        client.get_pending_orders = permanent_error
        with self.assertRaisesRegex(RuntimeError, "50119"):
            self._run_once(
                client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False},
            )
        self.assertEqual(client.calls, [])

    def test_transient_algo_read_incompleteness_retries_then_recovers(self):
        client = FakeClient()
        read_count = 0

        def fail_then_succeed(*args, errors=None, complete_types=None, **kwargs):
            nonlocal read_count
            read_count += 1
            if read_count == 1:
                errors.append(("conditional", "HTTP 502 Bad Gateway"))
                return []
            complete_types.update({"conditional", "oco", "trigger", "move_order_stop"})
            return []

        client._fetch_algo_orders = fail_then_succeed
        engine, state = self._run_once(
            client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False},
            stop_event=StopAfterSecondWait(),
        )

        self.assertEqual(read_count, 2)
        self.assertTrue(engine.requested_bars)
        self.assertIn("last_ts", state)
        self.assertTrue(any("委托读取已恢复" in message for message in engine.logs))

    def test_transient_order_read_recovers_and_resumes_after_reread(self):
        client = FakeClient()
        read_count = 0

        def fail_then_succeed(*args, complete_types=None, errors=None, **kwargs):
            nonlocal read_count
            read_count += 1
            if read_count == 1:
                errors.append(("SWAP", "HTTP 429 rate limit"))
                return []
            complete_types.add("SWAP")
            return []

        client.get_pending_orders = fail_then_succeed
        engine, state = self._run_once(
            client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False},
            stop_event=StopAfterSecondWait(),
        )

        self.assertEqual(read_count, 2)
        self.assertTrue(engine.requested_bars)
        self.assertTrue(any("委托读取已恢复 | 状态=等待信号" in message for message in engine.logs))
        self.assertIn("last_ts", state)

    def test_confirmed_manual_order_remains_blocking(self):
        client = FakeClient()
        client.get_pending_orders = lambda *args, complete_types=None, **kwargs: (
            complete_types.add("SWAP") or [SimpleNamespace(inst_id=self.instrument.inst_id)]
        )

        with self.assertRaisesRegex(RuntimeError, "普通活动委托，需人工核查"):
            self._run_once(
                client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False},
            )

        self.assertEqual(client.calls, [])

    def test_missing_order_is_checked_once_against_pending_and_history_then_preserved(self):
        client = SimpleNamespace(
            get_pending_orders=Mock(return_value=[]),
            get_order_history=Mock(return_value=[]),
        )
        engine = FakeEngine(client)
        engine._get_order_with_retry = Mock(side_effect=RuntimeError("查询订单不存在"))

        with self.assertRaisesRegex(RuntimeError, "当前委托和历史委托均无匹配记录"):
            live._confirm_order(
                engine, self.credentials, self.config, self.instrument.inst_id, "client-missing",
            )

        engine._get_order_with_retry.assert_called_once()
        client.get_pending_orders.assert_called_once()
        client.get_order_history.assert_called_once()

    def _run_once(self, client, state=None, target=1, manual=None, stop_event=None):
        engine = FakeEngine(client)
        if stop_event is not None:
            engine._stop_event = stop_event
        if manual is not None:
            engine.manual = manual
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            if state is None:
                state = {
                    "bar": self.config.bar,
                    "atr_period": self.config.atr_period,
                    "startup_entry_skip_pending": False,
                }
            live.write_state(base, state)
            with patch.object(live, "state_path", return_value=base), \
                 patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[target]), \
                 patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                live.run(engine, self.credentials, self.config, self.signal_instrument, self.instrument)
            return engine, live.read_state(base)

    def test_unknown_submit_is_not_resubmitted_after_restart(self):
        client = FakeClient(timeout_first=True)
        engine = FakeEngine(client)
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            live.write_state(base, {
                "bar": self.config.bar,
                "atr_period": self.config.atr_period,
                "startup_entry_skip_pending": False,
            })
            with patch.object(live, "state_path", return_value=base), \
                 patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1]), \
                 patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                with self.assertRaisesRegex(TimeoutError, "mock submit timeout"):
                    live.run(engine, self.credentials, self.config, self.signal_instrument, self.instrument)
                pending = live.read_state(base)
                self.assertEqual(pending["pending"]["kind"], "entry")
                self.assertEqual(len(client.calls), 1)
                client.statuses[pending["pending"]["client_id"]] = SimpleNamespace(
                    state="filled", filled_size=D("100"), avg_price=D("100"),
                    raw={"fillTime": "1000"},
                )
                client.position = SimpleNamespace(
                    inst_id="BTC-USDT-SWAP", position=D("100"), pos_side="net",
                    avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
                )
                engine2 = FakeEngine(client)
                with patch.object(live, "state_path", return_value=base), \
                     patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1]), \
                     patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                    live.run(engine2, self.credentials, self.config, self.signal_instrument, self.instrument)
                self.assertEqual(len(client.calls), 1)
                self.assertEqual(live.read_state(base)["owned"]["side"], "long")

    def test_entries_install_fixed_three_atr_exchange_stop_for_both_directions(self):
        for target, expected_side, expected_stop in ((1, "sell", D("97")), (-1, "buy", D("103"))):
            with self.subTest(target=target):
                client = FakeClient()
                engine, state = self._run_once(client, target=target)
                self.assertEqual(len(client.order_status_queries), 1)
                self.assertEqual(client.order_status_queries[0]["ord_id"], "o1")
                self.assertIsNone(client.order_status_queries[0]["cl_ord_id"])
                self.assertEqual(len(client.stop_orders), 1)
                raw = next(iter(client.stop_orders.values()))
                self.assertEqual(raw["side"], expected_side)
                self.assertEqual(D(raw["sz"]), D(state["owned"]["qty"]))
                self.assertEqual(D(raw["slTriggerPx"]), expected_stop)
                self.assertEqual(raw["slTriggerPxType"], "mark")
                self.assertTrue(raw["reduceOnly"])
                self.assertNotIn("cxlOnClosePos", raw)
                self.assertEqual(state["owned"]["atr_at_entry"], "1")
                self.assertEqual(state["owned"]["stop_price"], str(expected_stop))

    def test_stop_readback_allows_omitted_optional_cancel_on_close_but_rejects_false(self):
        stop_id = "xzzbsl000000001"
        base_raw = {
            "instId": self.instrument.inst_id, "algoClOrdId": stop_id,
            "state": "live", "side": "sell", "sz": "1",
            "slTriggerPx": "97", "slTriggerPxType": "mark",
            "ordType": "conditional", "slOrdPx": "-1", "reduceOnly": "true",
        }
        for optional_value, should_pass in ((None, True), ("false", False)):
            with self.subTest(cxlOnClosePos=optional_value):
                client = FakeClient()
                raw = dict(base_raw)
                if optional_value is not None:
                    raw["cxlOnClosePos"] = optional_value
                client.stop_orders[stop_id] = raw
                engine = FakeEngine(client)
                owned = {
                    "side": "long", "qty": "1", "price": "100", "atr_at_entry": "1",
                    "stop_algo_cl_ord_id": stop_id, "stop_price": "97",
                }
                with tempfile.TemporaryDirectory() as directory:
                    base = Path(directory) / "state"
                    if should_pass:
                        self.assertEqual(
                            live._ensure_atr_stop(engine, self.credentials, self.config,
                                                  self.instrument, base, {"owned": owned}, owned, D("1")),
                            stop_id,
                        )
                    else:
                        with self.assertRaisesRegex(RuntimeError, "参数与持仓不一致"):
                            live._ensure_atr_stop(engine, self.credentials, self.config,
                                                  self.instrument, base, {"owned": owned}, owned, D("1"))
                self.assertEqual(client.cancel_calls, [])

    def test_full_exit_cancels_only_owned_stop_before_discarding_ownership(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id=self.instrument.inst_id, position=D("1"), pos_side="net",
            avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
        )
        stop_id = "xzzbsl000000001"
        client.stop_orders[stop_id] = {
            "instId": self.instrument.inst_id, "algoClOrdId": stop_id, "state": "live",
            "side": "sell", "sz": "1", "slTriggerPx": "97", "slTriggerPxType": "mark",
            "ordType": "conditional", "slOrdPx": "-1", "reduceOnly": True,
        }
        _engine, state = self._run_once(client, state={
            "bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False,
            "owned": {"side": "long", "qty": "1", "price": "100", "atr_at_entry": "1",
                      "stop_algo_cl_ord_id": stop_id, "stop_price": "97"},
        }, target=0)
        self.assertEqual(client.cancel_calls, [stop_id])
        self.assertEqual([call["reduce_only"] for call in client.calls], [True])
        self.assertNotIn("owned", state)
        self.assertNotIn("pending", state)

    def test_stop_cancel_failure_keeps_exit_intent_and_recovery_does_not_repeat_close(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id=self.instrument.inst_id, position=D("1"), pos_side="net",
            avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
        )
        stop_id = "xzzbsl000000001"
        client.stop_orders[stop_id] = {
            "instId": self.instrument.inst_id, "algoClOrdId": stop_id, "state": "live",
            "side": "sell", "sz": "1", "slTriggerPx": "97", "slTriggerPxType": "mark",
            "ordType": "conditional", "slOrdPx": "-1", "reduceOnly": True,
        }
        client.cancel_fails = True
        initial = {
            "bar": "1D", "confirmation_bar": "1W", "atr_period": 10,
            "startup_entry_skip_pending": False,
            "owned": {"side": "long", "qty": "1", "price": "100", "atr_at_entry": "1",
                      "stop_algo_cl_ord_id": stop_id, "stop_price": "97"},
        }
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            live.write_state(base, initial)
            with patch.object(live, "state_path", return_value=base), \
                 patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[0]), \
                 patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                with self.assertRaisesRegex(RuntimeError, "cancel not confirmed"):
                    live.run(FakeEngine(client), self.credentials, self.config,
                             self.signal_instrument, self.instrument)
                pending = live.read_state(base)
                self.assertEqual(pending["pending"]["kind"], "exit")
                self.assertEqual(pending["owned"]["qty"], "1")
                self.assertEqual(len(client.calls), 1)
                client.cancel_fails = False
                live.run(FakeEngine(client), self.credentials, self.config,
                         self.signal_instrument, self.instrument)
                recovered = live.read_state(base)
        self.assertEqual(len(client.calls), 1)
        self.assertNotIn("owned", recovered)
        self.assertNotIn("pending", recovered)

    def _partial_exit_state(self, client, base, *, stop_state="live"):
        stop_id = "xzzbsl-owned-partial"
        client.position = SimpleNamespace(
            # One contract remains owned by XZZB and one belongs to SAR.
            inst_id=self.instrument.inst_id, position=D("2"), pos_side="net",
            avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
        )
        client.stop_orders[stop_id] = {
            "instId": self.instrument.inst_id, "algoClOrdId": stop_id, "state": stop_state,
            "side": "sell", "sz": "2", "slTriggerPx": "97", "slTriggerPxType": "mark",
            "ordType": "conditional", "slOrdPx": "-1", "reduceOnly": True,
        }
        exit_id = "xzzbexit-partial"
        client.statuses[exit_id] = SimpleNamespace(
            state="filled", filled_size=D("1"), avg_price=D("100"),
            raw={"fillTime": "2000"},
        )
        state = {
            "bar": "1D", "confirmation_bar": "1W", "atr_period": 10,
            "owned": {"side": "long", "qty": "2", "price": "100", "atr_at_entry": "1",
                      "stop_algo_cl_ord_id": stop_id, "stop_price": "97"},
            "pending": {"kind": "exit", "client_id": exit_id},
        }
        live.write_state(base, state)
        return state, stop_id

    def test_partial_exit_persists_old_qty_then_resizes_stop_to_remaining_quantity(self):
        client = FakeClient()
        engine = FakeEngine(client)
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            state, old_stop_id = self._partial_exit_state(client, base)
            owned = live._reconcile(engine, self.credentials, self.config, self.instrument, base, state)
            persisted = live.read_state(base)
            self.assertEqual(owned["qty"], "1")
            self.assertNotIn("stop_resize_from_qty", owned)
            self.assertNotIn("pending", persisted)
            self.assertEqual(persisted["owned"]["qty"], "1")
            self.assertNotIn("stop_resize_from_qty", persisted["owned"])

            new_stop_id = live._ensure_atr_stop(
                engine, self.credentials, self.config, self.instrument, base, state, owned, D("1"),
            )
            self.assertEqual(client.cancel_calls, [])
            self.assertEqual(client.amend_calls, [(old_stop_id, D("1"))])
            self.assertEqual(new_stop_id, old_stop_id)
            self.assertEqual(client.stop_orders[new_stop_id]["state"], "live")
            self.assertEqual(client.stop_orders[new_stop_id]["sz"], "1")
            self.assertEqual(client.position.position, D("2"))
            self.assertNotIn("stop_resize_from_qty", live.read_state(base)["owned"])

    def test_partial_exit_stop_resize_cancel_failure_recovers_exact_remainder(self):
        client = FakeClient()
        client.amend_fails = True
        engine = FakeEngine(client)
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            state, old_stop_id = self._partial_exit_state(client, base)
            with self.assertRaisesRegex(RuntimeError, "amend not confirmed"):
                live._reconcile(engine, self.credentials, self.config, self.instrument, base, state)
            interrupted = live.read_state(base)["owned"]
            self.assertEqual(interrupted["qty"], "1")
            self.assertEqual(interrupted["stop_resize_from_qty"], "2")
            self.assertEqual(interrupted["stop_algo_cl_ord_id"], old_stop_id)
            self.assertEqual(client.stop_orders[old_stop_id]["state"], "live")
            self.assertEqual(client.stop_orders[old_stop_id]["sz"], "2")

            client.amend_fails = False
            recovered_state = live.read_state(base)
            recovered_owned = recovered_state["owned"]
            live._reconcile(engine, self.credentials, self.config, self.instrument, base, recovered_state)
            new_stop_id = live._ensure_atr_stop(
                engine, self.credentials, self.config, self.instrument, base,
                recovered_state, recovered_owned, D("1"),
            )
        self.assertEqual(client.cancel_calls, [])
        self.assertEqual(client.amend_calls, [(old_stop_id, D("1")), (old_stop_id, D("1"))])
        self.assertEqual(new_stop_id, old_stop_id)
        self.assertEqual(client.stop_orders[new_stop_id]["sz"], "1")
        self.assertEqual(client.stop_orders[new_stop_id]["state"], "live")

    def test_runtime_restart_retries_partial_stop_amend_without_another_close_order(self):
        client = FakeClient()
        client.amend_fails = True
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            initial, old_stop_id = self._partial_exit_state(client, base)
            runtime_patches = (
                patch.object(live, "state_path", return_value=base),
                patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)),
                patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1]),
                patch("okx_quant.indicators.atr", return_value=[D("1")] * 300),
            )
            with runtime_patches[0], runtime_patches[1], runtime_patches[2], runtime_patches[3]:
                with self.assertRaisesRegex(RuntimeError, "amend not confirmed"):
                    live.run(FakeEngine(client), self.credentials, self.config,
                             self.signal_instrument, self.instrument)
            interrupted = live.read_state(base)
            self.assertNotIn("pending", interrupted)
            self.assertEqual(interrupted["owned"]["qty"], "1")
            self.assertEqual(interrupted["owned"]["stop_resize_from_qty"], "2")
            self.assertEqual(client.stop_orders[old_stop_id]["state"], "live")
            self.assertEqual(client.stop_orders[old_stop_id]["sz"], "2")

            client.amend_fails = False
            runtime_patches = (
                patch.object(live, "state_path", return_value=base),
                patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)),
                patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1]),
                patch("okx_quant.indicators.atr", return_value=[D("1")] * 300),
            )
            with runtime_patches[0], runtime_patches[1], runtime_patches[2], runtime_patches[3]:
                live.run(FakeEngine(client), self.credentials, self.config,
                         self.signal_instrument, self.instrument)
            recovered = live.read_state(base)
        self.assertEqual(client.calls, [])
        self.assertEqual(client.stop_orders[old_stop_id]["state"], "live")
        self.assertEqual(client.stop_orders[old_stop_id]["sz"], "1")
        self.assertEqual(client.position.position, D("2"))
        self.assertNotIn("stop_resize_from_qty", recovered["owned"])
        self.assertEqual(recovered["owned"]["qty"], "1")

    def test_exchange_canceled_old_stop_is_recreated_only_with_resize_marker(self):
        client = FakeClient()
        engine = FakeEngine(client)
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            state, old_stop_id = self._partial_exit_state(client, base, stop_state="canceled")
            # The already confirmed partial exit was checkpointed before the stop
            # was auto-canceled by the exchange.
            state["pending"] = {}
            state["owned"]["qty"] = "1"
            state["owned"]["stop_resize_from_qty"] = "2"
            live.write_state(base, state)
            owned = live._reconcile(engine, self.credentials, self.config, self.instrument, base, state)
            new_stop_id = live._ensure_atr_stop(
                engine, self.credentials, self.config, self.instrument, base, state, owned, D("1"),
            )
        self.assertNotEqual(new_stop_id, old_stop_id)
        self.assertEqual(client.stop_orders[new_stop_id]["sz"], "1")
        self.assertEqual(client.cancel_calls, [])

    def test_intraday_live_execution_uses_closed_daily_confirmation(self):
        for bar, period in (("1H", 20), ("4H", 14)):
            with self.subTest(bar=bar):
                client = FakeClient()
                engine = FakeEngine(client)
                config = SimpleNamespace(**vars(self.config))
                config.bar = bar
                config.atr_period = period
                config.mtf_filter_bar = "1D"
                with tempfile.TemporaryDirectory() as directory:
                    base = Path(directory) / "state"
                    with patch.object(live, "state_path", return_value=base), patch(
                        "okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[0]
                    ) as aligned, patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                        live.run(engine, self.credentials, config, self.signal_instrument, self.instrument)
                    self.assertEqual(engine.requested_bars, [bar, "1D"])
                    self.assertEqual(aligned.call_args.kwargs["higher_bar"], "1D")
                    self.assertEqual(live.read_state(base)["confirmation_bar"], "1D")

    def test_first_startup_opportunity_is_skipped_until_a_fresh_alignment(self):
        client = FakeClient()
        engine = FakeEngine(client)
        config = SimpleNamespace(**vars(self.config))
        config.bar = "1H"
        config.atr_period = 20
        config.mtf_filter_bar = "1D"
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            with patch.object(live, "state_path", return_value=base), patch(
                "okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1]
            ), patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                live.run(engine, self.credentials, config, self.signal_instrument, self.instrument)
            state = live.read_state(base)
        self.assertEqual(client.calls, [])
        self.assertFalse(state["startup_entry_skip_pending"])
        self.assertEqual(state["startup_entry_blocked_side"], "long")

        blocked_client = FakeClient()
        _engine, blocked = self._run_once(
            blocked_client,
            state={
                "bar": "1H", "confirmation_bar": "1D", "atr_period": 20,
                "startup_entry_skip_pending": False, "startup_entry_blocked_side": "long",
                "last_ts": 0,
            },
            target=1,
        )
        self.assertEqual(blocked_client.calls, [])
        self.assertEqual(blocked["startup_entry_blocked_side"], "long")

        neutral_client = FakeClient()
        _engine, neutral = self._run_once(
            neutral_client,
            state={
                "bar": "1H", "confirmation_bar": "1D", "atr_period": 20,
                "startup_entry_skip_pending": False, "startup_entry_blocked_side": "long",
                "last_ts": 0,
            },
            target=0,
        )
        self.assertEqual(neutral_client.calls, [])
        self.assertNotIn("startup_entry_blocked_side", neutral)

        next_client = FakeClient()
        self._run_once(
            next_client,
            state={
                "bar": "1H", "confirmation_bar": "1D", "atr_period": 20,
                "startup_entry_skip_pending": False, "last_ts": 0,
            },
            target=1,
        )
        self.assertEqual(len(next_client.calls), 1)

    def test_triggered_atr_stop_blocks_same_direction_until_opposite_signal(self):
        client = FakeClient()
        stop_id = "xzzbsl000000001"
        client.stop_orders[stop_id] = {
            "state": "effective", "actualSz": "100", "actualPx": "97", "triggerTime": "2000",
        }
        state = {"bar": "1D", "atr_period": 10, "owned": {
            "side": "long", "qty": "100", "price": "100", "fill_time": "1000",
            "pos_id": "p1", "pos_ctime": "1000", "atr_at_entry": "1",
            "stop_algo_cl_ord_id": stop_id, "stop_price": "97",
        }}
        engine, after = self._run_once(client, state=state, target=1)
        self.assertNotIn("owned", after)
        self.assertEqual(after["blocked_after_stop_side"], "long")
        self.assertEqual(client.calls, [])

    def test_flat_exchange_archives_stale_local_position_without_sending_close(self):
        client = FakeClient()
        engine, state = self._run_once(client, state={
            "bar": "1D", "confirmation_bar": "1W", "atr_period": 10,
            "startup_entry_skip_pending": False,
            "owned": {"side": "long", "qty": "1", "price": "100", "atr_at_entry": "1"},
        }, target=1)

        self.assertEqual(client.calls, [])
        self.assertNotIn("owned", state)
        self.assertEqual(state["last_flat_reconcile"]["recorded_qty"], "1")
        self.assertEqual(state["startup_entry_blocked_side"], "long")
        self.assertTrue(any("交易所净持仓为空" in message for message in engine.logs))

    def test_local_simulation_reconciles_stale_position_then_opens_fresh_bnb_trade(self):
        """Exercise the S313 recovery path end to end against an isolated fake exchange."""
        client = FakeClient(inst_id="BNB-USDT-SWAP")
        engine = FakeEngine(client)
        instrument = SimpleNamespace(
            inst_id="BNB-USDT-SWAP", inst_type="SWAP", settle_ccy="USDT",
            ct_val_ccy="BNB", ct_val=D("0.01"), ct_mult=D("1"),
            lot_size=D("1"), min_size=D("1"), tick_size=D("0.01"),
        )
        config = SimpleNamespace(
            inst_id="BNB-USDT-SWAP", bar="1H", atr_period=10, mtf_filter_bar="1D",
            risk_amount=D("100"), entry_side_mode="follow_signal", position_mode="net",
            environment="demo", poll_seconds=0, tp_sl_trigger_type="mark", trade_mode="cross",
        )

        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "isolated_xzzb_state"
            live.write_state(base, {
                "bar": "1H", "confirmation_bar": "1D", "atr_period": 10,
                "startup_entry_skip_pending": False,
                "owned": {"side": "long", "qty": "1", "price": "600", "atr_at_entry": "1"},
            })

            def run_cycle(target):
                engine._stop_event = StopAfterWait()
                with patch.object(live, "state_path", return_value=base), \
                     patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                     patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[target]), \
                     patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                    live.run(engine, self.credentials, config, instrument, instrument)
                return live.read_state(base)

            # The exchange is flat. The stale local ownership is archived; the old
            # same-direction signal is blocked, and no close/open order is sent.
            state = run_cycle(1)
            self.assertNotIn("owned", state)
            self.assertEqual(state["startup_entry_blocked_side"], "long")
            self.assertEqual(client.calls, [])

            # Force the simulator to process the next closed bar. A neutral signal
            # clears the stale-signal block, then a new long signal can enter.
            state.pop("last_ts", None)
            live.write_state(base, state)
            state = run_cycle(0)
            self.assertNotIn("startup_entry_blocked_side", state)
            self.assertEqual(client.calls, [])

            state.pop("last_ts", None)
            live.write_state(base, state)
            state = run_cycle(1)
            self.assertEqual(len(client.calls), 1)
            self.assertEqual(client.calls[0]["inst_id"], "BNB-USDT-SWAP")
            self.assertEqual(state["owned"]["side"], "long")
            self.assertEqual(len(client.stop_orders), 1)
            stop = next(iter(client.stop_orders.values()))
            self.assertEqual(D(stop["sz"]), D(state["owned"]["qty"]))
            self.assertEqual(D(stop["slTriggerPx"]), D("97"))
            self.assertTrue(stop["reduceOnly"])
            self.assertTrue(any("已收盘1D同色过滤" in message for message in engine.logs))

            # A position opened after the legacy recovery change must remain
            # recoverable on restart, without adopting the historical position.
            self.assertEqual(state["owned"]["entry_record_revision"], 2)
            recovered = run_cycle(1)
            self.assertEqual(recovered["owned"], state["owned"])
            self.assertEqual(len(client.calls), 1)

    def test_legacy_bnb_requires_own_fill_and_own_working_stop(self):
        from okx_quant.client_order_id import new_strategy_order_id

        symbol = "BNB-USDT-SWAP"
        def order_id(role, session="S1"):
            return new_strategy_order_id(session_id=session, strategy_name="XZZB B", role=role)

        stop_id = order_id("xzzbsl")
        owned = dict(side="long", qty="1", price="600", fill_time="2000",
                     stop_algo_cl_ord_id=stop_id, stop_price="597")
        entry = SimpleNamespace(
            inst_id=symbol, filled_size=D("1"), avg_price=D("600"), side="buy",
            td_mode="cross", client_order_id=order_id("entry"), state="filled", raw={"fillTime": "2000"},
        )
        raw_stop = dict(
            algoClOrdId=stop_id, instId=symbol, state="live", ordType="conditional", slOrdPx="-1",
            side="sell", reduceOnly="true", slTriggerPxType="mark", slTriggerPx="597", sz="1",
        )
        client = SimpleNamespace(get_order_history=Mock(return_value=[entry]),
                                 get_order_algo=Mock(return_value=raw_stop))
        engine = SimpleNamespace(_client=client, _session_id="S1", _strategy_name="XZZB B")
        instrument = SimpleNamespace(inst_id=symbol, inst_type="SWAP")
        positions = [SimpleNamespace(position=D("2"), mgn_mode="cross", pos_side="net", raw={"cTime": "1000"})]
        config = SimpleNamespace(environment="demo", tp_sl_trigger_type="mark", trade_mode="cross")

        def matches():
            return live._legacy_bnb_matches_exchange(engine, self.credentials, config, instrument, owned, positions)

        self.assertTrue(matches())
        raw_stop["sz"] = "2"
        self.assertFalse(matches())
        raw_stop["sz"] = "1"
        client.get_order_history.return_value = [
            entry, SimpleNamespace(inst_id=symbol, filled_size=D("1"), side="sell", raw={"fillTime": "3000"}),
        ]
        self.assertFalse(matches())
        client.get_order_history.return_value = [entry]
        entry.client_order_id = order_id("entry", "S2")
        self.assertFalse(matches())

    def test_bnb_historical_position_is_not_adopted_when_exchange_still_has_position(self):
        client = FakeClient(inst_id="BNB-USDT-SWAP")
        client.position = SimpleNamespace(
            inst_id="BNB-USDT-SWAP", position=D("1"), pos_side="net",
            avg_price=D("600"), raw={"posId": "old-bnb", "cTime": "1000"},
        )
        engine = FakeEngine(client)
        instrument = SimpleNamespace(
            inst_id="BNB-USDT-SWAP", inst_type="SWAP", settle_ccy="USDT",
            ct_val_ccy="BNB", ct_val=D("0.01"), ct_mult=D("1"),
            lot_size=D("1"), min_size=D("1"), tick_size=D("0.01"),
        )
        config = SimpleNamespace(
            inst_id="BNB-USDT-SWAP", bar="1H", atr_period=10, mtf_filter_bar="1D",
            risk_amount=D("100"), entry_side_mode="follow_signal", position_mode="net",
            environment="demo", poll_seconds=0, tp_sl_trigger_type="mark", trade_mode="cross",
        )
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "bnb_xzzb_state"
            old_state = {
                "bar": "1H", "confirmation_bar": "1D", "atr_period": 10,
                "startup_entry_skip_pending": False,
                "owned": {"side": "long", "qty": "1", "price": "600", "atr_at_entry": "1"},
            }
            live.write_state(base, old_state)
            with patch.object(live, "state_path", return_value=base), \
                 patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)):
                with self.assertRaisesRegex(RuntimeError, "BNB XZZB 历史持仓不再自动恢复"):
                    live.run(engine, self.credentials, config, instrument, instrument)

            self.assertEqual(client.calls, [])
            self.assertEqual(live.read_state(base)["owned"], old_state["owned"])
            self.assertTrue(any("原成交或保护单无法核验" in message for message in engine.logs))

    def test_flat_exchange_keeps_state_when_strategy_stop_is_still_live(self):
        client = FakeClient()
        stop_id = "9b182c653bfd49BC" + "a1b2c3xzzd4e5f67"
        client.stop_orders[stop_id] = {"state": "live", "sz": "1"}

        with self.assertRaisesRegex(RuntimeError, "本策略止损单仍显示生效"):
            self._run_once(client, state={
                "bar": "1D", "confirmation_bar": "1W", "atr_period": 10,
                "startup_entry_skip_pending": False,
                "owned": {
                    "side": "long", "qty": "1", "price": "100", "atr_at_entry": "1",
                    "stop_algo_cl_ord_id": stop_id,
                },
            }, target=1)

    def test_reversal_closes_reduce_only_before_opening_opposite_side(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("100"), pos_side="net",
            avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
        )
        state = {"bar": "1D", "atr_period": 10, "owned": {
            "side": "long", "qty": "100", "price": "100", "pos_id": "p1", "pos_ctime": "1000",
        }}
        self._run_once(client, state, target=-1)
        self.assertEqual([call["reduce_only"] for call in client.calls], [True, False])
        self.assertEqual([call["side"] for call in client.calls], ["sell", "sell"])

    def test_manual_control_prevents_any_order_or_reconciliation(self):
        client = FakeClient()
        engine, state = self._run_once(
            client, {"bar": "1D", "atr_period": 10},
            manual=SimpleNamespace(management_mode="manual"),
        )
        self.assertEqual(client.calls, [])
        self.assertEqual(state, {
            "version": 1, "bar": "1D", "confirmation_bar": "1W", "atr_period": 10,
            "startup_entry_skip_pending": True,
        })
        self.assertTrue(any("人工管理状态" in message for message in engine.logs))

    def test_same_direction_foreign_position_is_kept_when_strategy_opens_its_share(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("1"), pos_side="net",
            avg_price=D("100"), raw={"posId": "external", "cTime": "1"},
        )
        self._run_once(client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False})
        self.assertEqual(len(client.calls), 1)
        self.assertFalse(client.calls[0]["reduce_only"])
        self.assertEqual(client.position.position, D("1") + client.calls[0]["size"])

    def test_other_strategy_exit_reduces_only_xzzb_owned_quantity(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("2"), pos_side="net",
            avg_price=D("100"), raw={"posId": "shared", "cTime": "1"},
        )
        stop_id = "9b182c653bfd49BC" + "a1b2c3xzzd4e5f67"
        client.stop_orders[stop_id] = {
            "instId": "BTC-USDT-SWAP", "algoClOrdId": stop_id, "state": "live",
            "side": "sell", "sz": "1", "slTriggerPx": "97", "slTriggerPxType": "mark",
            "ordType": "conditional", "slOrdPx": "-1", "reduceOnly": True, "cxlOnClosePos": True,
        }
        state = {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False, "owned": {
            "side": "long", "qty": "1", "price": "100", "atr_at_entry": "1",
            "stop_algo_cl_ord_id": stop_id, "stop_price": "97",
        }}
        self._run_once(client, state, target=0)
        self.assertEqual([call["size"] for call in client.calls if call["reduce_only"]], [D("1")])
        self.assertEqual(client.position.position, D("1"))

    def test_opposite_entry_does_not_reduce_another_strategy_position(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("1"), pos_side="net",
            avg_price=D("100"), raw={"posId": "shared", "cTime": "1"},
        )
        _, state = self._run_once(
            client, {"bar": "1D", "atr_period": 10, "startup_entry_skip_pending": False}, target=-1,
        )
        self.assertEqual(client.calls, [])
        self.assertEqual(client.position.position, D("1"))
        self.assertEqual(state["waiting_for_flat_side"], "short")

    def test_history_cursor_pages_older_candles_and_rejects_missing_page(self):
        step = bar_step_ms("1D")
        recent = [Candle(3 * step, D(1), D(2), D(1), D(1), D(1), True),
                  Candle(4 * step, D(1), D(2), D(1), D(1), D(1), True)]
        engine = SimpleNamespace(_client=SimpleNamespace(
            get_candles_history_before=lambda inst, bar, before, limit: [
                Candle(2 * step, D(1), D(2), D(1), D(1), D(1), True),
                Candle(step, D(1), D(2), D(1), D(1), D(1), True),
            ]
        ))
        fetched = live._history_through_cursor(engine, "BTC-USDT-SWAP", "1D", recent, 2 * step)
        self.assertEqual([item.ts for item in fetched], [step, 2 * step, 3 * step, 4 * step])
        broken = SimpleNamespace(_client=SimpleNamespace(get_candles_history_before=lambda *args: []))
        with self.assertRaisesRegex(RuntimeError, "未覆盖已处理游标"):
            live._history_through_cursor(broken, "BTC-USDT-SWAP", "1D", recent, 2 * step)

    def test_missed_mismatch_forces_flatten_before_fresh_latest_entry(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("100"), pos_side="net",
            avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
        )
        step = bar_step_ms("1D")
        cursor = int(time.time() * 1000) - step * 2
        state = {"bar": "1D", "atr_period": 10, "last_ts": cursor, "owned": {
            "side": "long", "qty": "100", "price": "100", "pos_id": "p1", "pos_ctime": "1000",
        }}
        engine = FakeEngine(client)
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "state"
            live.write_state(base, state)
            with patch.object(live, "state_path", return_value=base), \
                 patch("okx_quant.strategies.xzzb_weekly.aligned_targets",
                       return_value=[1] * 298 + [-1, 1]), \
                 patch("okx_quant.indicators.atr", return_value=[D("1")] * 300):
                live.run(engine, self.credentials, self.config, self.signal_instrument, self.instrument)
        self.assertEqual([call["reduce_only"] for call in client.calls], [True, False])
        self.assertEqual([call["side"] for call in client.calls], ["sell", "buy"])


if __name__ == "__main__":
    unittest.main()
