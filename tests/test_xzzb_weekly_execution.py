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
            "cxlOnClosePos": True,
        }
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

    def _run_once(self, client, state=None, target=1, manual=None):
        engine = FakeEngine(client)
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
                self.assertTrue(raw["cxlOnClosePos"])
                self.assertEqual(state["owned"]["atr_at_entry"], "1")
                self.assertEqual(state["owned"]["stop_price"], str(expected_stop))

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
            self.assertTrue(any("请人工核查后再启动" in message for message in engine.logs))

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
