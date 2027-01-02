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
    def test_incomplete_algo_read_blocks_sar_startup(self):
        from okx_quant.okx_client import OkxRestClient
        from okx_quant import sar_live_state

        client = Mock(spec=OkxRestClient)
        client.get_pending_orders = OkxRestClient.get_pending_orders.__get__(client)
        client._fetch_algo_orders = OkxRestClient._fetch_algo_orders.__get__(client)
        client.get_account_config.return_value = SimpleNamespace(position_mode="net_mode", raw={"uid": "mock"})
        engine = self.make_engine(client)
        for failure in (ValueError("算法查询失败"), {"data": [{}] * 100}):
            client._request.side_effect = [{"data": []}, failure]
            with tempfile.TemporaryDirectory() as directory, patch.object(
                sar_live_state, "state_path", return_value=Path(directory) / "sar.json"
            ), self.assertRaisesRegex((ValueError, RuntimeError), "算法查询失败|分页上限"):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            self.assertEqual(client._request.call_args.kwargs["params"]["instId"], INSTRUMENT.inst_id)
            engine._get_candles_with_retry.assert_not_called()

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

    def test_sar_startup_reads_account_config_through_shared_retry_policy(self):
        account_config = SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})
        client = SimpleNamespace(get_account_config=Mock())
        engine = self.make_engine(client)
        engine._retry_policy.call_okx_read_with_retry = Mock(return_value=account_config)
        engine._run_sar_ef_locked_strategy = Mock()
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch.object(sar_live_state, "state_path", return_value=state_file):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

        engine._retry_policy.call_okx_read_with_retry.assert_called_once()
        client.get_account_config.assert_not_called()
        engine._run_sar_ef_locked_strategy.assert_called_once_with(
            CREDS, config(), INSTRUMENT, INSTRUMENT, account_config,
        )

    def test_sar_account_config_startup_error_keeps_root_cause(self):
        engine = self.make_engine(SimpleNamespace())
        engine._retry_policy.call_okx_read_with_retry = Mock(side_effect=RuntimeError("HTTP 429 rate limit"))
        engine._run_sar_ef_locked_strategy = Mock()

        with self.assertRaisesRegex(RuntimeError, "账户配置失败.*HTTP 429 rate limit"):
            engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

        engine._run_sar_ef_locked_strategy.assert_not_called()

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

    def test_flat_sar_state_can_adopt_parameters_after_account_mode_change(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="long_short_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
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

        self.assertEqual(state["signature"], ["1H", "E", 10, "100", "cross", "long_short"])
        self.assertFalse(state["startup_entry_skip_done"])

    def test_pending_sar_order_is_reconciled_from_exact_terminal_history_match(self):
        historical = SimpleNamespace(
            inst_id=INSTRUMENT.inst_id,
            client_order_id="sar-entry-client-id",
            state="filled",
            filled_size=D("1"),
            avg_price=D("100"),
            order_id="exchange-order-1",
            update_time=55 * HOUR,
            raw={"fillTime": str(55 * HOUR), "ordId": "exchange-order-1"},
        )
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
            get_order_history=Mock(return_value=[historical]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        engine._get_order_with_retry = Mock(side_effect=RuntimeError("查询订单不存在"))
        engine._get_positions_with_retry = Mock(return_value=[position("1", ctime=str(55 * HOUR))])
        engine._dynamic_stop_candle_page = Mock(return_value=[])
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            sar_live_state.write_state(state_file, {
                "signature": ["1H", "E", 10, "100", "cross", "net"],
                "last": 53 * HOUR,
                "startup_entry_skip_done": True,
                "pending": {
                    "id": "sar-entry-client-id", "role": "entry", "side": "buy",
                    "pos_side": None, "signal": 54 * HOUR, "ts": 55 * HOUR,
                    "atr": "1", "entry_bar_ts": 55 * HOUR,
                },
            })
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            state = sar_live_state.read_state(state_file)

        self.assertNotIn("pending", state)
        self.assertEqual(state["position"]["id"], "exchange-order-1")
        self.assertEqual(state["position"]["size"], "1")
        client.get_order_history.assert_called_once_with(
            CREDS,
            environment="demo",
            inst_types=("SWAP",),
            limit=100,
            include_algo=False,
        )

    def test_pending_sar_order_stays_unresolved_when_history_is_nonterminal(self):
        live_order = SimpleNamespace(
            inst_id=INSTRUMENT.inst_id,
            client_order_id="sar-entry-client-id",
            state="live",
            filled_size=D("0"),
            avg_price=None,
            order_id="exchange-order-1",
            update_time=55 * HOUR,
            raw={"ordId": "exchange-order-1"},
        )
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "mock-account"})),
            get_order_history=Mock(return_value=[live_order]),
        )
        engine = self.make_engine(client)
        engine._get_order_with_retry = Mock(side_effect=RuntimeError("查询订单不存在"))
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            original_pending = {
                "id": "sar-entry-client-id", "role": "entry", "side": "buy",
                "pos_side": None, "signal": 54 * HOUR, "ts": 55 * HOUR, "atr": "1",
            }
            sar_live_state.write_state(state_file, {
                "signature": ["1H", "E", 10, "100", "cross", "net"],
                "pending": original_pending,
            })
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file):
                with self.assertRaisesRegex(RuntimeError, "仍无法确认"):
                    engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            state = sar_live_state.read_state(state_file)

        self.assertEqual(state["pending"], original_pending)
        self.assertNotIn("position", state)

    def test_pending_sar_terminal_order_requires_valid_fill_and_matching_identity(self):
        from okx_quant import sar_live_state

        cases = (
            ("missing filled size", "filled", None, "sar-entry-client-id", "exchange-order-1",
             "成交数量缺失或无效"),
            ("zero filled size", "filled", D("0"), "sar-entry-client-id", "exchange-order-1",
             "成交数量无效"),
            ("wrong client id", "filled", D("1"), "different-client-id", "exchange-order-1",
             "clOrdId 与待确认记录不一致"),
            ("wrong exchange id", "filled", D("1"), "sar-entry-client-id", "different-order-id",
             "ordId 与待确认记录不一致"),
            ("missing canceled size", "canceled", None, "sar-entry-client-id", "exchange-order-1",
             "成交数量缺失或无效"),
        )

        for name, order_state, filled_size, client_id, returned_order_id, error in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                client = SimpleNamespace(
                    get_account_config=Mock(return_value=SimpleNamespace(
                        position_mode="net_mode", raw={"uid": "mock-account"},
                    )),
                    get_pending_orders=Mock(return_value=[]),
                )
                engine = self.make_engine(client)
                engine._get_order_with_retry = Mock(return_value=SimpleNamespace(
                    ord_id=returned_order_id,
                    state=order_state,
                    filled_size=filled_size,
                    avg_price=D("100"),
                    raw={"clOrdId": client_id},
                ))
                state_file = Path(directory) / "sar.json"
                original_pending = {
                    "id": "sar-entry-client-id", "ord_id": "exchange-order-1",
                    "role": "entry", "side": "buy", "pos_side": None,
                    "signal": 54 * HOUR, "ts": 55 * HOUR, "atr": "1",
                }
                sar_live_state.write_state(state_file, {
                    "signature": ["1H", "E", 10, "100", "cross", "net"],
                    "pending": original_pending,
                })
                with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                     patch.object(sar_live_state, "state_path", return_value=state_file):
                    with self.assertRaisesRegex(RuntimeError, error):
                        engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
                self.assertEqual(sar_live_state.read_state(state_file)["pending"], original_pending)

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
        self.check_shared_wait("net_mode", "net", -1)

    def test_positive_short_quantity_blocks_long_in_hedge_mode(self):
        self.check_shared_wait("long_short_mode", "short", 1)

    def check_shared_wait(self, mode, pos_side, direction):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode=mode, raw={"uid": "mock-account"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        engine._stop_event = StopAfterWait()
        shared = position("1")
        shared.pos_side = pos_side
        engine._get_positions_with_retry = Mock(return_value=[shared])
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        engine._place_entry_order = Mock()
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(54, direction, D("10"))]), \
                 patch("okx_quant.engine.time.time", return_value=(55 * HOUR + 1_000) / 1000):
                sar_live_state.write_state(state_file, {
                    "signature": ["1H", "E", 10, "100", "cross", "net"],
                    "last": 53 * HOUR,
                    "startup_entry_skip_done": True,
                })
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

            state = sar_live_state.read_state(state_file)

        engine._place_entry_order.assert_not_called()
        self.assertEqual(state["waiting_for_flat_entry"], {"side_sign": direction, "signal_ts": 54 * HOUR})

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
            hit, cursor, hit_ts = engine._scan_sar_entry_period_minutes(
                inst_id="BTC-USDT-SWAP", trigger_type="mark", direction="long",
                stop_price=D("94"), entry_ts=10_000, period_end_ts=3_600_000,
                last_candle_ts=60_000,
            )
        self.assertTrue(hit)
        self.assertEqual(cursor, 60_000)
        self.assertEqual(hit_ts, 120_000)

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
