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


def config():
    return StrategyConfig(
        inst_id="BTC-USDT-SWAP", bar="1H", ema_period=50, atr_period=10,
        atr_stop_multiplier=D("2"), atr_take_multiplier=D("3"), order_size=D("1"),
        trade_mode="cross", signal_mode="both", position_mode="net",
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


class SarStopResilienceTest(unittest.TestCase):
    def _state_context(self, directory, state):
        from okx_quant import sar_live_state
        state_file = Path(directory) / "sar.json"
        sar_live_state.write_state(state_file, state)
        return sar_live_state, state_file

    def test_primary_signal_feed_failure_does_not_skip_fixed_stop(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "acct"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._stop_event = StopAfterWait()
        active = {"size": D("1")}
        def current_positions(*_a, **_k):
            if active["size"] <= 0:
                return []
            return [SimpleNamespace(inst_id=INSTRUMENT.inst_id, position=active["size"], pos_side="net",
                                    mgn_mode="cross", avg_price=D("100"), raw={"cTime": "10000000"})]
        engine._get_positions_with_retry = Mock(side_effect=current_positions)
        engine._get_candles_with_retry = Mock(side_effect=RuntimeError("signal feed unavailable"))
        engine._dynamic_stop_candle_page = Mock(return_value=[
            Candle(10_800_000, D("100"), D("101"), D("90"), D("95"), D("1"), False),
        ])
        engine._get_trigger_price_with_retry = Mock(side_effect=RuntimeError("ticker unavailable"))
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        submitted = []
        def place(*_a, **_k):
            active["size"] = D("0")
            submitted.append(_k)
        engine._place_entry_order = Mock(side_effect=place)
        client.get_order = Mock(return_value=SimpleNamespace(
            state="filled", filled_size=D("1"), avg_price=D("93"), ord_id="exit-1", raw={"fillTime": "20000000"},
        ))
        state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"], "last": 0,
            "position": {"id": "entry", "cid": "entry-cid", "size": "1", "price": "100",
                         "side": "buy", "ts": 10_000_000, "pos_side": None, "atr_at_entry": "2",
                         "stop_price": "94", "entry_bar_ts": 10_800_000},
        }
        with tempfile.TemporaryDirectory() as directory:
            sar_live_state, state_file = self._state_context(directory, state)
            engine._next_client_order_id = Mock(return_value="exit-cid")
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", side_effect=AssertionError("signals must be gated")):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

        engine._place_entry_order.assert_called_once()
        self.assertEqual(submitted[0]["label"], "平仓报单")
        engine._estimate_trade_entry_price_with_retry.assert_not_called()

    def test_missing_signal_cursor_gates_signals_but_keeps_stop_monitoring(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "acct"})),
            get_pending_orders=Mock(return_value=[]),
            get_order=Mock(return_value=SimpleNamespace(
                state="filled", filled_size=D("1"), avg_price=D("93"), ord_id="exit-1", raw={"fillTime": "20000000"},
            )),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._stop_event = StopAfterWait()
        active = {"size": D("1")}
        def current_positions(*_a, **_k):
            if active["size"] <= 0:
                return []
            return [SimpleNamespace(inst_id=INSTRUMENT.inst_id, position=active["size"], pos_side="net",
                                    mgn_mode="cross", avg_price=D("100"), raw={"cTime": "10000000"})]
        engine._get_positions_with_retry = Mock(side_effect=current_positions)
        engine._get_candles_with_retry = Mock(return_value=[
            Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True) for i in range(55)
        ])
        engine._dynamic_stop_candle_page = Mock(return_value=[
            Candle(10_800_000, D("100"), D("101"), D("90"), D("95"), D("1"), False),
        ])
        engine._get_trigger_price_with_retry = Mock(side_effect=RuntimeError("ticker unavailable"))
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        submitted = []
        def place(*_a, **kwargs):
            submitted.append(kwargs)
            active["size"] = D("0")
        engine._place_entry_order = Mock(side_effect=place)
        state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"], "last": -HOUR,
            "position": {"id": "entry", "cid": "entry-cid", "size": "1", "price": "100",
                         "side": "buy", "ts": 10_000_000, "pos_side": None, "atr_at_entry": "2",
                         "stop_price": "94", "entry_bar_ts": 10_800_000},
        }
        with tempfile.TemporaryDirectory() as directory:
            sar_live_state, state_file = self._state_context(directory, state)
            engine._next_client_order_id = Mock(return_value="exit-cid")
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["label"], "平仓报单")
        engine._estimate_trade_entry_price_with_retry.assert_not_called()

    def test_entry_minute_backfill_keeps_cursor_before_incomplete_range(self):
        engine = StrategyEngine(SimpleNamespace(), lambda _message: None)
        minute = lambda ts, low, confirmed: Candle(ts, D("100"), D("101"), D(low), D("100"), D("1"), confirmed)
        pages = [
            [minute(60_000, "99", True), minute(180_000, "99", False), minute(120_000, "99", True)],
            [minute(60_000, "99", True), minute(180_000, "99", False), minute(120_000, "99", True),
             minute(240_000, "92", True)],
        ]
        engine._dynamic_stop_candle_page = Mock(side_effect=lambda *_a, **_k: pages.pop(0))
        with patch("okx_quant.engine.time.time", side_effect=[240_000 / 1000, 300_000 / 1000]):
            hit1, cursor1, hit_ts1 = engine._scan_sar_entry_period_minutes(
                inst_id=INSTRUMENT.inst_id, trigger_type="mark", direction="long", stop_price=D("94"),
                entry_ts=1, period_end_ts=HOUR, last_candle_ts=60_000,
            )
            hit2, cursor2, hit_ts2 = engine._scan_sar_entry_period_minutes(
                inst_id=INSTRUMENT.inst_id, trigger_type="mark", direction="long", stop_price=D("94"),
                entry_ts=1, period_end_ts=HOUR, last_candle_ts=cursor1,
            )
        self.assertFalse(hit1)
        self.assertIsNone(hit_ts1)
        self.assertEqual(cursor1, 120_000)
        self.assertTrue(hit2)
        self.assertEqual(hit_ts2, 240_000)
        self.assertEqual(cursor2, cursor1)

    def test_atr_close_consumes_older_flip_from_same_signal_pass(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "acct"})),
            get_pending_orders=Mock(return_value=[]),
            get_order=Mock(return_value=SimpleNamespace(
                state="filled", filled_size=D("1"), avg_price=D("93"), ord_id="exit-1", raw={"fillTime": "20000000"},
            )),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._stop_event = StopAfterWait()
        active = {"size": D("1")}
        def current_positions(*_a, **_k):
            if active["size"] <= 0:
                return []
            return [SimpleNamespace(inst_id=INSTRUMENT.inst_id, position=active["size"], pos_side="net",
                                    mgn_mode="cross", avg_price=D("100"), raw={"cTime": "10000000"})]
        engine._get_positions_with_retry = Mock(side_effect=current_positions)
        candles = [Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                   for i in range(55)]
        engine._get_candles_with_retry = Mock(return_value=candles)
        engine._dynamic_stop_candle_page = Mock(return_value=[
            Candle(55 * HOUR, D("100"), D("101"), D("90"), D("95"), D("1"), False),
        ])
        engine._get_trigger_price_with_retry = Mock(return_value=D("93"))
        submitted = []
        def place(*_a, **_k):
            submitted.append(_k)
            active["size"] = D("0")
        engine._place_entry_order = Mock(side_effect=place)
        state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"], "last": 53 * HOUR,
            "position": {"id": "entry", "cid": "entry-cid", "size": "1", "price": "100",
                         "side": "buy", "ts": 10_000_000, "pos_side": None, "atr_at_entry": "2",
                         "stop_price": "94", "entry_bar_ts": 10_800_000},
        }
        with tempfile.TemporaryDirectory() as directory:
            sar_live_state, state_file = self._state_context(directory, state)
            engine._next_client_order_id = Mock(return_value="exit-cid")
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(54, -1, D("1"))]), \
                 patch("okx_quant.engine.time.time", return_value=(55 * HOUR + 1_000) / 1000):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            closed = sar_live_state.read_state(state_file)

        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["label"], "平仓报单")
        self.assertEqual(closed["last"], 54 * HOUR)
        self.assertNotIn("position", closed)

    def test_confirmed_wick_allows_same_candle_later_close_flip(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "acct"})),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._stop_event = StopAfterWait()
        active = {"signed_size": D("1")}
        def current_positions(*_a, **_k):
            if active["signed_size"] == 0:
                return []
            return [SimpleNamespace(inst_id=INSTRUMENT.inst_id, position=active["signed_size"], pos_side="net",
                                    mgn_mode="cross", avg_price=D("100"), raw={"cTime": "10000000"})]
        engine._get_positions_with_retry = Mock(side_effect=current_positions)
        candles = [Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                   for i in range(55)]
        candles[-1] = Candle(54 * HOUR, D("100"), D("101"), D("90"), D("100"), D("1"), True)
        engine._get_candles_with_retry = Mock(return_value=candles)
        current_candle = Candle(55 * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), False)
        def stop_page(_inst, _source, _bar, *, limit=300, **_kwargs):
            return [current_candle] if limit == 3 else candles
        engine._dynamic_stop_candle_page = Mock(side_effect=stop_page)
        engine._get_trigger_price_with_retry = Mock(return_value=D("100"))
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        submitted = []
        def place(*args, **kwargs):
            side, size = args[3], args[4]
            submitted.append((side, size, kwargs.get("label", "")))
            active["signed_size"] = size if side == "buy" else -size
            return SimpleNamespace()
        engine._place_entry_order = Mock(side_effect=place)
        client.get_order = Mock(side_effect=lambda *_a, cl_ord_id, **_k: SimpleNamespace(
            state="filled", filled_size=submitted[-1][1], avg_price=D("100"), ord_id=cl_ord_id,
            raw={"fillTime": str(55 * HOUR + 1_000)},
        ))
        state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"], "last": 53 * HOUR,
            "startup_entry_skip_done": True,
            "position": {"id": "entry", "cid": "entry-cid", "size": "1", "price": "100",
                         "side": "buy", "ts": 10_000_000, "pos_side": None, "atr_at_entry": "2",
                         "stop_price": "94", "entry_bar_ts": 10_800_000},
            "sar_atr_stop_cursor": 53 * HOUR,
            "sar_atr_entry_bar_checked": True,
        }
        with tempfile.TemporaryDirectory() as directory:
            sar_live_state, state_file = self._state_context(directory, state)
            engine._next_client_order_id = Mock(side_effect=["exit-cid", "entry-cid"])
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(54, -1, D("1"))]), \
                 patch("okx_quant.engine.time.time", return_value=(55 * HOUR + 1_000) / 1000):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            final_state = sar_live_state.read_state(state_file)

        self.assertEqual(len(submitted), 2)
        self.assertEqual(submitted[0][2], "平仓报单")
        self.assertEqual(submitted[1][0], "sell")
        self.assertEqual(final_state["position"]["side"], "sell")

    def test_reconciled_full_exit_consumes_old_flip_and_clears_stop_cursors(self):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(position_mode="net_mode", raw={"uid": "acct"})),
            get_pending_orders=Mock(return_value=[]),
            get_order=Mock(return_value=SimpleNamespace(
                state="filled", filled_size=D("1"), avg_price=D("93"), ord_id="exit-1", raw={"fillTime": "20000000"},
            )),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._stop_event = StopAfterWait()
        engine._get_positions_with_retry = Mock(return_value=[])
        candles = [Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True) for i in range(55)]
        engine._get_candles_with_retry = Mock(return_value=candles)
        engine._place_entry_order = Mock()
        state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"], "last": 54 * HOUR,
            "position": {"id": "entry", "cid": "entry-cid", "size": "1", "price": "100",
                         "side": "buy", "ts": 10_000_000, "pos_side": None, "atr_at_entry": "2",
                         "stop_price": "94", "entry_bar_ts": 10_800_000},
            "pending": {"id": "exit-cid", "role": "exit", "signal": 54 * HOUR},
            "sar_atr_stop_cursor": 50 * HOUR,
            "sar_atr_entry_minute_cursor": 10_860_000,
            "sar_atr_entry_bar_checked": True,
        }
        with tempfile.TemporaryDirectory() as directory:
            sar_live_state, state_file = self._state_context(directory, state)
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[(53, -1, D("1"))]):
                engine._run_sar_ef_local_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)
            recovered = sar_live_state.read_state(state_file)

        engine._place_entry_order.assert_not_called()
        self.assertNotIn("position", recovered)
        self.assertNotIn("sar_atr_stop_cursor", recovered)
        self.assertNotIn("sar_atr_entry_minute_cursor", recovered)
        self.assertNotIn("sar_atr_entry_bar_checked", recovered)
        self.assertEqual(recovered["last"], 54 * HOUR)


if __name__ == "__main__":
    unittest.main()
