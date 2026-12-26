import tempfile
import time
import unittest
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from okx_quant.models import Candle
from okx_quant import xzzb_weekly_execution as live
from okx_quant.candle_continuity import bar_step_ms
from okx_quant.strategies.xzzb_weekly import WEEK


class FakeClient:
    def __init__(self, side=1, *, timeout_first=False):
        self.side = side
        self.timeout_first = timeout_first
        self.calls = []
        self.statuses = {}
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
                inst_id="BTC-USDT-SWAP", algo_client_order_id=algo_id, client_order_id=None,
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
        if kwargs["reduce_only"]:
            self.position = None
            qty = size
        else:
            self.position = SimpleNamespace(
                inst_id="BTC-USDT-SWAP", position=size if long else -size,
                pos_side="net", avg_price=D("100"), raw={"posId": "p1", "cTime": "1000"},
            )
            qty = size
        self.statuses[cid] = SimpleNamespace(
            state="filled", filled_size=qty, avg_price=D("100"),
            raw={"fillTime": "1000"},
        )
        return SimpleNamespace(ord_id="o1")


class FakeEngine:
    def __init__(self, client):
        self._client = client
        self.requested_bars = []
        self._stop_event = StopAfterWait()
        self.logs = []
        self.manual = SimpleNamespace(management_mode="auto")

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

    def _get_order_with_retry(self, credentials, config, *, inst_id, cl_ord_id):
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
                self.assertEqual(len(client.stop_orders), 1)
                raw = next(iter(client.stop_orders.values()))
                self.assertEqual(raw["side"], expected_side)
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

    def test_unowned_external_position_fails_closed(self):
        client = FakeClient()
        client.position = SimpleNamespace(
            inst_id="BTC-USDT-SWAP", position=D("1"), pos_side="net",
            avg_price=D("100"), raw={"posId": "external", "cTime": "1"},
        )
        with self.assertRaisesRegex(RuntimeError, "未归属持仓"):
            self._run_once(client, {"bar": "1D", "atr_period": 10})
        self.assertEqual(client.calls, [])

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
