import tempfile
import unittest
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from okx_quant.engine import StrategyEngine
from okx_quant.models import Candle, Credentials, Instrument, StrategyConfig


HOUR = 3_600_000
INSTRUMENT = Instrument("BTC-USDT-SWAP", "SWAP", D("0.1"), D("0.01"), D("0.01"), "live",
                        settle_ccy="USDT", ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC")
CREDS = Credentials("mock-key", "mock-secret", "mock-pass")


def config(position_mode="net"):
    return StrategyConfig(
        inst_id="BTC-USDT-SWAP", bar="1H", ema_period=50, atr_period=10,
        atr_stop_multiplier=D("2"), atr_take_multiplier=D("3"), order_size=D("1"),
        trade_mode="cross", signal_mode="both", position_mode=position_mode,
        environment="demo", tp_sl_trigger_type="mark", strategy_id="sar_ef",
        risk_amount=D("100"), sar_version="E", poll_seconds=1,
    )


class StopAfterWait:
    def __init__(self):
        self.stopped = False

    def is_set(self):
        return self.stopped

    def wait(self, _seconds):
        self.stopped = True


def position(size, *, ctime="10000000"):
    return SimpleNamespace(
        inst_id="BTC-USDT-SWAP", position=D(size), pos_side="net", mgn_mode="cross",
        avg_price=D("100"), raw={"cTime": ctime},
    )


class SarLiveExecutionTest(unittest.TestCase):
    def make_engine(self, client):
        engine = StrategyEngine(client, lambda _message: None)
        engine._get_positions_with_retry = Mock(return_value=[])
        engine._get_candles_with_retry = Mock(return_value=[
            Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
            for i in range(55)
        ])
        return engine

    def test_account_position_mode_is_adopted_for_new_sar_session(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="long_short_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        messages = []
        engine._logger = messages.append
        engine._stop_event = StopAfterWait()
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                engine._run_sar_ef_local_strategy(CREDS, config("net"), INSTRUMENT, INSTRUMENT)

            state = sar_live_state.read_state(state_file)

        self.assertEqual(state["signature"][-1], "long_short")
        self.assertTrue(any("SAR 持仓模式已按 OKX 账户自动匹配：long_short" in message for message in messages))
        engine._get_positions_with_retry.assert_called()

    def test_flat_sar_state_can_adopt_new_parameters_and_skip_first_entry(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        messages = []
        engine._logger = messages.append
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            sar_live_state.write_state(state_file, {
                "signature": ["1H", "E", 14, "100", "cross", "net"],
                "last": 53 * HOUR,
                "startup_entry_skip_done": True,
            })
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            state = sar_live_state.read_state(state_file)

        self.assertEqual(state["signature"], ["1H", "E", 10, "100", "cross", "net"])
        self.assertFalse(state["startup_entry_skip_done"])
        self.assertGreaterEqual(state["last"], 53 * HOUR)
        self.assertTrue(any("本地无持仓或待确认委托" in message for message in messages))

    def test_sar_parameter_change_still_blocks_when_old_order_is_pending(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            old_state = {
                "signature": ["1H", "E", 14, "100", "cross", "net"],
                "pending": {"id": "pending-order", "role": "entry"},
            }
            sar_live_state.write_state(state_file, old_state)
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file):
                with self.assertRaisesRegex(RuntimeError, "SAR 参数与持仓记录不一致"):
                    engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            self.assertEqual(sar_live_state.read_state(state_file), old_state)

    def test_first_fresh_entry_after_startup_is_skipped_and_persisted(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        messages = []
        engine._logger = messages.append
        engine._place_entry_order = Mock()
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(54, 1, D("10"))]), \
                 patch("okx_quant.engine.time.time", return_value=(55 * HOUR + 1_000) / 1000):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

            state = sar_live_state.read_state(state_file)

        engine._place_entry_order.assert_not_called()
        self.assertTrue(state["startup_entry_skip_done"])
        self.assertTrue(any("首次有效开仓机会按启动规则跳过" in message for message in messages))

    def test_opposite_signal_waits_for_shared_net_position_without_submitting_order(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        engine._get_positions_with_retry = Mock(return_value=[position("1")])
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        engine._place_entry_order = Mock()
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(54, -1, D("10"))]), \
                 patch("okx_quant.engine.time.time", return_value=(55 * HOUR + 1_000) / 1000):
                sar_live_state.write_state(state_file, {
                    "signature": ["1H", "E", 10, "100", "cross", "net"],
                    "last": 53 * HOUR,
                    "startup_entry_skip_done": True,
                })
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

            state = sar_live_state.read_state(state_file)

        engine._place_entry_order.assert_not_called()
        self.assertEqual(state["waiting_for_flat_entry"], {"side_sign": -1, "signal_ts": 54 * HOUR})

    def test_sar_exit_order_is_submitted_reduce_only(self):
        submitted = []

        def place_simple_order(_credentials, _config, *, inst_id, side, size, ord_type,
                               pos_side, cl_ord_id, reduce_only=False):
            submitted.append(reduce_only)
            return SimpleNamespace()

        client = SimpleNamespace(place_simple_order=place_simple_order)
        engine = self.make_engine(client)
        engine._submit_order_with_recovery = Mock(side_effect=lambda *args, submit_fn, **_kwargs: submit_fn())
        engine._place_entry_order(CREDS, config(), INSTRUMENT, "sell", D("1"), None,
                                  cl_ord_id="sar-close-1", label="平仓报单")
        self.assertEqual(submitted, [True])

    def test_three_atr_intrabar_move_closes_long_immediately(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        messages = []
        engine._logger = messages.append
        live_rows = [Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                     for i in range(55)]
        current = Candle(55 * HOUR, D("100"), D("101"), D("90"), D("92"), D("1"), False)
        price_rows = [*live_rows, current]
        engine._dynamic_stop_candle_page = Mock(return_value=price_rows)
        engine._get_trigger_price_with_retry = Mock(return_value=D("92"))
        # The exchange net position includes one SAR unit plus one other
        # strategy's unit. SAR must reduce only its own recorded unit.
        state_file_position = position("2")
        submitted = []

        def place(_credentials, _config, _instrument, side, size, pos_side, *, cl_ord_id, label=""):
            submitted.append((side, size, pos_side, label))
            return SimpleNamespace()

        engine._place_entry_order = Mock(side_effect=place)
        client.get_order = Mock(side_effect=lambda *_args, cl_ord_id, **_kwargs: SimpleNamespace(
            state="filled", filled_size=D("1"), avg_price=D("92"), ord_id="exit-1",
            raw={"fillTime": "200000000"},
        ))
        engine._get_positions_with_retry = Mock(side_effect=lambda *_args, **_kwargs:
            [state_file_position] if len(submitted) == 0 else [position("1")])

        from okx_quant import sar_live_state
        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                sar_live_state.write_state(state_file, {
                    "signature": ["1H", "E", 10, "100", "cross", "net"],
                    "last": 54 * HOUR,
                    "position": {"id": "entry-1", "cid": "entry-cid", "size": "1", "price": "100",
                                 "side": "buy", "ts": 10_000_000, "pos_side": None},
                })
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

        self.assertEqual(len(submitted), 1, messages)
        self.assertEqual((submitted[0][0], submitted[0][3]), ("sell", "平仓报单"))
        self.assertEqual(submitted[0][1], D("1"))
        self.assertTrue(any("开仓时3倍ATR固定止损" in message for message in messages))

    def test_entry_candle_minute_backfill_detects_brief_adverse_crossing(self):
        engine = self.make_engine(SimpleNamespace())
        minute = lambda ts, low, confirmed=True: Candle(
            ts, D("100"), D("101"), D(low), D("100"), D("1"), confirmed,
        )
        engine._dynamic_stop_candle_page = Mock(side_effect=lambda _inst, _source, _bar,
                                                 before_ts=None, limit=300: (
            [minute(120_000, "92")] if before_ts is None else [minute(60_000, "99")]
        ))
        with patch("okx_quant.engine.time.time", return_value=180_000 / 1000):
            hit, cursor = engine._scan_sar_entry_period_minutes(
                inst_id="BTC-USDT-SWAP", trigger_type="mark", direction="long",
                stop_price=D("94"), entry_ts=10_000, period_end_ts=3_600_000,
                last_candle_ts=60_000,
            )
        self.assertTrue(hit)
        self.assertEqual(cursor, 60_000)

    def test_account_mode_matching_uses_long_short_pos_side_for_entry(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="long_short_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        submitted = []
        active = {"position": None}
        fill_time = 55 * HOUR + 1_000

        def place(_credentials, _config, _instrument, side, size, pos_side, *, cl_ord_id, label=""):
            submitted.append((side, size, pos_side, label))
            active["position"] = SimpleNamespace(
                inst_id="BTC-USDT-SWAP", position=size, pos_side="long", mgn_mode="cross",
                avg_price=D("100"), raw={"cTime": str(fill_time), "posId": "position-1"},
            )
            return SimpleNamespace()

        engine._place_entry_order = Mock(side_effect=place)
        engine._get_positions_with_retry = Mock(side_effect=lambda *_args, **_kwargs:
            [] if active["position"] is None else [active["position"]])
        client.get_order = Mock(side_effect=lambda *_args, cl_ord_id, **_kwargs: SimpleNamespace(
            state="filled", filled_size=submitted[-1][1], avg_price=D("100"), ord_id="entry-1",
            raw={"fillTime": str(fill_time)},
        ))
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            sar_live_state.write_state(state_file, {
                "signature": ["1H", "E", 10, "100", "cross", "net"],
                "last": 53 * HOUR,
                "startup_entry_skip_done": True,
            })
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions",
                       return_value=[(54, 1, D("10"))]), \
                 patch("okx_quant.engine.time.time", return_value=fill_time / 1000):
                engine._run_sar_ef_local_strategy(CREDS, config("net"), INSTRUMENT, INSTRUMENT)

        self.assertEqual(len(submitted), 1)
        self.assertEqual((submitted[0][0], submitted[0][2]), ("buy", "long"))
        self.assertEqual(submitted[0][3], "")

    def test_partial_exit_recovery_only_reduces_remaining_position(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        exit_sizes = iter([D("1"), D("1")])
        actual_size = [D("2")]
        close_calls = []

        def place(_credentials, _config, _instrument, side, size, pos_side, *, cl_ord_id, label):
            self.assertEqual((side, pos_side, label), ("sell", None, "平仓报单"))
            close_calls.append(size)
            filled = next(exit_sizes)
            actual_size[0] -= filled
            return SimpleNamespace()

        engine._place_entry_order = Mock(side_effect=place)
        client.get_order = Mock(side_effect=lambda *_args, cl_ord_id, **_kwargs: SimpleNamespace(
            state="filled", filled_size=D("1"), avg_price=D("100"), ord_id="exit-" + cl_ord_id,
            raw={"fillTime": "10000000"},
        ))
        engine._get_positions_with_retry = Mock(side_effect=lambda *_args, **_kwargs:
            [position(actual_size[0])] if actual_size[0] > 0 else [])
        engine._stop_event = StopAfterWait()

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            state = {
                "signature": ["1H", "E", 10, "100", "cross", "net"],
                "last": 50 * HOUR,
                "exit_required": 49 * HOUR,
                "position": {"id": "entry-1", "cid": "entry-cid", "size": "2", "price": "100",
                             "side": "buy", "ts": 10_000_000, "pos_side": None},
            }
            from okx_quant import sar_live_state
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                sar_live_state.write_state(state_file, state)
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

                engine._stop_event = StopAfterWait()
                engine._get_candles_with_retry.side_effect = lambda *_args, **_kwargs: [
                    Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                    for i in range(55)
                ]
                # The exit recovery path runs before candles. The remaining unit is closed,
                # and the patched decision stream contains no fresh signal to reverse into.
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

            self.assertEqual(close_calls, [D("2"), D("1")])
            self.assertEqual(actual_size[0], 0)
            self.assertEqual(engine._place_entry_order.call_count, 2)
            final_state = sar_live_state.read_state(state_file)
            self.assertNotIn("position", final_state)
            self.assertNotIn("exit_required", final_state)


if __name__ == "__main__":
    unittest.main()
