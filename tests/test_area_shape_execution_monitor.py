from __future__ import annotations

import unittest
import time
import pytest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from okx_quant.area_shape_execution import AREA_SHAPE_EXECUTION_RULE_VERSION, credential_fingerprint, price_for_net_r
from okx_quant.area_shape_execution_monitor import AreaShapeDemoExecutionMonitor, _verified_protection
from okx_quant.area_shape_trade import (
    AreaShapeConfig, AreaShapePlan, area_shape_lock_profit_r, area_shape_net_progress_r,
)
from okx_quant.engine import StrategyEngine
from okx_quant.models import Candle, Instrument


@pytest.mark.parametrize("direction", ["long", "short"])
@pytest.mark.parametrize("space_sufficient", [True, False])
@pytest.mark.parametrize("fixed_target_r", [2, 5])
def test_confirmed_pattern_fok_uses_tick_safe_stop_and_durable_single_intent(direction, space_sufficient, fixed_target_r):
    monitor, session, client, _ = _fixture()
    plan = AreaShapePlan.from_dict(session["plan_snapshot"])
    plan.config.direction = direction
    plan.config.exit_template = "fixed_1r"
    plan.config.fixed_tp_r = Decimal(fixed_target_r)
    plan.config.min_space_r = Decimal(2)
    plan.support_price, plan.pressure_price = ((Decimal(80), Decimal(120)) if space_sufficient
                                             else (Decimal(90), Decimal(110)))
    now_ms = int(time.time()*1000)
    signal_ts = now_ms - 3_600_000
    session.update(status="signal_pending", direction=direction, plan_snapshot=plan.to_dict(), pending_intent=None,
        baseline_candle_ts=signal_ts-3_600_000, expires_at_candle_ts=signal_ts+24*3_600_000,
        signal_cursor_ts=signal_ts, paused=False, resting_entry_intent=None,
        signal_pending=dict(signal_key="confirmed", signal_candle_ts=signal_ts,
            stop="94.123" if direction == "long" else "105.877", target_buffer_atr="0"))
    client.get_order_book = lambda *_args, **_kwargs: SimpleNamespace(
        raw={"ts": now_ms}, bids=((Decimal(100), Decimal(5)),), asks=((Decimal(100), Decimal(5)),))
    client.get_positions = lambda *_args, **_kwargs: []
    client.get_area_shape_pending_orders = lambda *_args, **_kwargs: []
    with patch.object(monitor, "_submit_or_reconcile_entry") as submit:
        monitor._try_live_entry(session["session_id"])
    if not space_sufficient or fixed_target_r > 2:
        submit.assert_not_called()
        assert session["status"] == "armed" and session["signal_pending"] is None
        assert session["pending_intent"] is None
        return
    submit.assert_called_once()
    intent = session["pending_intent"]
    assert session["status"] == "entry_intent" and intent["entry_kind"] == "fok"
    assert Decimal(intent["stop"]) == Decimal("94.2" if direction == "long" else "105.8")
    assert Decimal(intent["take_profit_price"]) == Decimal("111.6" if direction == "long" else "88.4")
    with patch.object(monitor, "_reconcile_entry_intent") as reconcile, patch.object(monitor, "_submit_or_reconcile_entry") as resend:
        monitor._tick(session["session_id"], dict(session))
    reconcile.assert_called_once()
    resend.assert_not_called()


def test_consumed_pattern_signal_is_cleared_before_looking_for_next_opportunity():
    monitor, session, _, _ = _fixture()
    session.update(status="signal_pending", signal_pending={"signal_key": "expired"}, pending_intent=None)
    monitor._consume_signal(session["session_id"], "盈亏比不足，跳过")
    assert session["status"] == "armed"
    assert session["pending_intent"] is None and session["signal_pending"] is None


def test_retired_entry_line_atr_plan_cannot_be_silently_rearmed_for_new_entry():
    monitor, session, _, _ = _fixture()
    plan = AreaShapePlan.from_dict(session["plan_snapshot"])
    plan.config.stop_basis = "entry_line_atr"
    with patch.object(monitor, "_client_factory") as client_factory:
        with pytest.raises(ValueError, match="已停用"):
            monitor.arm_plan(plan=plan, runtime=monitor._runtimes[session["session_id"]],
                unlocked=True, paper_monitor=None, environment="demo")
    client_factory.assert_not_called()


def test_gtc_fixed_take_profit_must_fit_opposite_line_in_addition_to_minimum_entry_r():
    monitor, session, _, _ = _fixture()
    plan = AreaShapePlan.from_dict(session["plan_snapshot"])
    plan.config.entry_trigger_mode = "direct_touch"
    plan.config.stop_basis = "fixed_price"
    plan.config.fixed_stop_price = Decimal(90)
    plan.config.fixed_tp_r = Decimal(6)
    plan.config.exit_template = "fixed_1r"
    session.update(expires_at_candle_ts=int(time.time()*1000)+24*3_600_000, baseline_candle_ts=1,
        instrument=dict(tick_size="0.1", ct_val="1", ct_mult="1", lot_size="0.1", min_size="0.1"))
    candles = [Candle(1, Decimal(100), Decimal(101), Decimal(99), Decimal(100), Decimal(1), True)]
    intent, reason = monitor._prepare_resting_entry(session, plan, candles)
    assert intent is None and "最低6R" in reason


class _FakeClient:
    def __init__(self, filled_size: Decimal = Decimal("0.4")) -> None:
        self.filled_size = filled_size
        self.placed_ids: list[str] = []
        self.queried_ids: list[str] = []
        self.accepted: set[str] = set()
        self.instrument = Instrument(
            inst_id="BTC-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.1"),
            lot_size=Decimal("0.1"), min_size=Decimal("0.1"), state="live",
            settle_ccy="USDT", ct_val=Decimal("1"), ct_mult=Decimal("1"), ct_val_ccy="BTC",
            inst_family="BTC-USDT",
        )

    def get_positions(self, *args, **kwargs):
        return [SimpleNamespace(inst_id="BTC-USDT-SWAP", position=self.filled_size, pos_side="")]

    def get_area_shape_instrument(self, _inst_id):
        return self.instrument

    def get_order_algo(self, credentials, *, environment, inst_id, algo_id=None, algo_cl_ord_id=None):
        client_id = str(algo_cl_ord_id or algo_id or "")
        self.queried_ids.append(client_id)
        if client_id not in self.accepted:
            return None
        return {
            "state": "live", "instId": "BTC-USDT-SWAP", "side": "sell", "sz": str(self.filled_size),
            "reduceOnly": "true", "posSide": "net", "slTriggerPx": "90", "slTriggerPxType": "last",
            "slOrdPx": "-1", "algoId": "algo-fallback",
        }

    def place_area_shape_demo_protection_algo(self, credentials, config, *, client_order_id, **kwargs):
        self.placed_ids.append(client_order_id)
        self.accepted.add(client_order_id)
        raise TimeoutError("fake response timeout after acceptance")


def _fixture(*, filled: Decimal = Decimal("0.4")):
    api_key = "fake-demo-key"
    credentials = SimpleNamespace(api_key=api_key, profile_name="demo-profile")
    runtime = SimpleNamespace(environment="demo", credential_profile_name="demo-profile", credentials=credentials,
                              position_mode="net", trade_mode="cross")
    plan = AreaShapePlan.create(
        profile_name="demo-profile", environment="demo", symbol="BTC-USDT-SWAP",
        support_price=Decimal("95"), pressure_price=Decimal("120"),
        config=AreaShapeConfig(
            direction="long", exit_template="lock_2r_at_3r",
            notification_events={"signal": False, "accepted": False, "filled": False, "error": False},
        ),
    )
    plan.status = "monitoring"
    client = _FakeClient(filled)
    monitor = AreaShapeDemoExecutionMonitor(client_factory=lambda: client, store_load=lambda: [], store_save=lambda _rows: None)
    session = {
        "session_id": "fake-session", "plan_id": plan.plan_id, "plan_snapshot": plan.to_dict(),
        "profile_name": "demo-profile", "environment": "demo", "api_key_sha256": credential_fingerprint(api_key),
        "symbol": "BTC-USDT-SWAP", "direction": "long", "fee_rate": "0", "slippage_rate": "0",
        "instrument": {"tick_size": "0.1", "ct_val": "1", "ct_mult": "1"}, "rule_version": AREA_SHAPE_EXECUTION_RULE_VERSION,
        "status": "entry_intent", "events": [],
        "pending_intent": {"signal_key": "signal-1", "cl_ord_id": "entry-id",
                            "stop_algo_cl_ord_id": "entry-attached-stop", "side": "buy",
                            "size": "1", "price": "100", "stop": "90", "state": "prepared"},
    }
    monitor._sessions[session["session_id"]] = session
    monitor._runtimes[session["session_id"]] = runtime
    monitor._clients[session["session_id"]] = client
    order = SimpleNamespace(state="partially_filled", ord_id="entry-order", avg_price=Decimal("100"),
                             filled_size=filled, raw={"fillTime": 1_800_000_000_000})
    return monitor, session, client, order


class AreaShapeExecutionMonitorTests(unittest.TestCase):
    def test_pattern_scanner_does_not_duplicate_direct_touch_local_entry(self):
        monitor, session, client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        plan.config = AreaShapeConfig(
            direction="long", atr_period=2, stop_offset_atr=Decimal("0.2"),
            min_space_r=Decimal("1"), entry_trigger_mode="direct_touch",
            notification_events={"signal": False, "accepted": False, "filled": False, "error": False},
        )
        plan.support_price = Decimal("95")
        plan.pressure_price = Decimal("120")
        baseline = 1_800_007_200_000
        candles = [
            Candle(baseline - 2 * 3_600_000, Decimal("100"), Decimal("103"), Decimal("98"), Decimal("100"), Decimal("1"), True),
            Candle(baseline - 3_600_000, Decimal("100"), Decimal("102"), Decimal("99"), Decimal("101"), Decimal("1"), True),
            Candle(baseline, Decimal("101"), Decimal("104"), Decimal("92"), Decimal("102"), Decimal("1"), True),
        ]
        client.get_candles_history = lambda *_args, **_kwargs: candles
        client.get_trigger_price = lambda *_args, **_kwargs: self.fail("this method only scans confirmed pattern signals")
        session.update({
            "status": "armed", "plan_snapshot": plan.to_dict(), "baseline_candle_ts": baseline,
            "signal_cursor_ts": baseline, "expires_at_candle_ts": baseline + 20 * 3_600_000,
            "resting_entry_intent": None, "paused": False,
        })

        monitor._check_new_signals(session["session_id"])

        self.assertEqual(session["status"], "armed")
        self.assertIsNone(session.get("signal_pending"))
        self.assertIsNone(session["resting_entry_intent"])

    def test_direct_touch_arm_posts_gtc_at_entry_line_and_pause_confirms_cancel(self):
        class GtcClient:
            def __init__(self):
                self.instrument = Instrument(
                    inst_id="BTC-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.1"),
                    lot_size=Decimal("0.1"), min_size=Decimal("0.1"), state="live",
                    settle_ccy="USDT", ct_val=Decimal("1"), ct_mult=Decimal("1"), ct_val_ccy="BTC",
                    inst_family="BTC-USDT",
                )
                self.orders = {}
                self.posts = []
                self.cancels = []
                self.candles = [
                    Candle(1_800_000_000_000, Decimal("100"), Decimal("102"), Decimal("98"), Decimal("100"), Decimal("1"), True),
                    Candle(1_800_003_600_000, Decimal("100"), Decimal("103"), Decimal("99"), Decimal("101"), Decimal("1"), True),
                ]

            def get_account_config(self, credentials, *, environment):
                return SimpleNamespace(raw={"uid": "uid-demo", "posMode": "net_mode"})

            def get_area_shape_instrument(self, _inst_id):
                return self.instrument

            def get_area_shape_fee_rate(self, credentials, *, environment, inst_family):
                return Decimal("0")

            def get_positions(self, *args, **kwargs):
                return []

            def get_area_shape_pending_orders(self, *args, **kwargs):
                return []

            def get_candles_history(self, *_args, **_kwargs):
                return self.candles

            def place_area_shape_demo_limit_entry(self, credentials, config, **kwargs):
                self.posts.append(kwargs)
                order = SimpleNamespace(
                    state="live", ord_id="gtc-order", avg_price=Decimal("0"), filled_size=Decimal("0"),
                    raw={"instId": kwargs["inst_id"], "clOrdId": kwargs["client_order_id"],
                         "side": kwargs["side"], "ordType": "limit", "sz": str(kwargs["size"]),
                         "px": str(kwargs["limit_price"])},
                )
                self.orders[kwargs["client_order_id"]] = order

            def get_order(self, credentials, config, *, inst_id, cl_ord_id=None, ord_id=None):
                return self.orders[cl_ord_id or ord_id]

            def cancel_order(self, credentials, config, *, inst_id, cl_ord_id=None, ord_id=None):
                self.cancels.append(cl_ord_id or ord_id)
                order = self.orders[cl_ord_id or ord_id]
                order.state = "canceled"

            def close(self):
                pass

        credentials = SimpleNamespace(api_key="fake-demo-key", profile_name="demo-profile")
        runtime = SimpleNamespace(environment="demo", credential_profile_name="demo-profile", credentials=credentials,
                                  position_mode="net", trade_mode="cross")
        plan = AreaShapePlan.create(
            profile_name="demo-profile", environment="demo", symbol="BTC-USDT-SWAP",
            support_price=Decimal("95"), pressure_price=Decimal("120"),
            config=AreaShapeConfig(atr_period=2, stop_basis="fixed_distance", fixed_stop_distance=Decimal("5"),
                                   stop_offset_atr=Decimal("0.5"), risk_amount=Decimal("100"),
                                   entry_trigger_mode="direct_touch", resting_entry_enabled=False,
                                   exit_template="fixed_1r", fixed_tp_r=Decimal("1"),
                                   break_even_enabled=False,
                                   notification_events={"signal": False, "accepted": False,
                                                        "filled": False, "error": False}),
        )
        plan.status = "monitoring"
        plan.expires_at_candle_ts = 1_800_003_600_000 + 24 * 3_600_000
        client = GtcClient()
        monitor = AreaShapeDemoExecutionMonitor(client_factory=lambda: client, store_load=lambda: [], store_save=lambda _rows: None)

        class PaperMarker:
            def mark_demo_execution(self, _plan_id):
                return plan

        session = monitor.arm_plan(plan=plan, runtime=runtime, unlocked=True, paper_monitor=PaperMarker())
        self.assertEqual(len(client.posts), 1)
        self.assertEqual(client.posts[0]["limit_price"], Decimal("95"))
        self.assertEqual(client.posts[0]["take_profit_price"], Decimal("100"))
        self.assertEqual(session["resting_entry_intent"]["price"], "95")
        self.assertEqual(session["resting_entry_intent"]["take_profit_price"], "100")
        self.assertEqual(session["resting_entry_intent"]["take_profit_algo_cl_ord_id"],
                         session["resting_entry_intent"]["stop_algo_cl_ord_id"])
        self.assertIn("直接价格触发", session["events"][-1]["message"])
        # If the UI pause arrives while a signal is queued, cancellation must
        # win and the queued signal must not race into an alternate FOK entry.
        queued = monitor._sessions[session["session_id"]]
        queued["status"] = "signal_pending"
        queued["signal_pending"] = {"signal_candle_ts": 1_800_003_600_000, "signal_key": "queued"}
        fok_calls = []
        client.place_area_shape_demo_fok_entry = lambda *_args, **_kwargs: fok_calls.append("sent")
        monitor.pause_session(session["session_id"])
        monitor._tick(session["session_id"], monitor.sessions()[0])
        self.assertEqual(client.cancels, [session["resting_entry_intent"]["cl_ord_id"]])
        self.assertEqual(monitor.sessions()[0]["status"], "paused")
        self.assertEqual(fok_calls, [])
        # Resume in the same hour must create a fresh logical entry epoch,
        # while retries of each persisted order still use its original ID.
        resumed = monitor.resume_session(session["session_id"], runtime=runtime, unlocked=True)
        self.assertEqual(len(client.posts), 2)
        self.assertNotEqual(resumed["resting_entry_intent"]["cl_ord_id"], session["resting_entry_intent"]["cl_ord_id"])
        self.assertEqual(resumed["status"], "armed")

    def test_resting_entry_rejects_atr_stop_for_direct_price_entry(self):
        monitor, session, _client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        plan.config.entry_trigger_mode = "direct_touch"
        plan.config.atr_period = 2
        plan.config.stop_offset_atr = Decimal("0.5")
        plan.config.risk_amount = Decimal("100")
        session.update({"plan_snapshot": plan.to_dict(), "baseline_candle_ts": 1_800_000_000_000,
                        "expires_at_candle_ts": 1_800_000_000_000 + 20 * 3_600_000,
                        "instrument": {"tick_size": "0.1", "ct_val": "1", "ct_mult": "1",
                                       "lot_size": "0.1", "min_size": "0.1"}})
        candles = [
            Candle(1_800_000_000_000, Decimal("100"), Decimal("102"), Decimal("90"), Decimal("100"), Decimal("1"), True),
            Candle(1_800_003_600_000, Decimal("100"), Decimal("103"), Decimal("92"), Decimal("101"), Decimal("1"), True),
        ]
        intent, reason = monitor._prepare_resting_entry(session, plan, candles)
        self.assertIsNone(intent)
        self.assertIn("固定止损", reason)

    def test_resting_entry_supports_fixed_price_distance_stop(self):
        monitor, session, _client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        plan.config.entry_trigger_mode = "direct_touch"
        plan.config.atr_period = 200  # Fixed distance and no ATR buffer need no ATR warmup.
        plan.config.stop_basis = "fixed_distance"
        plan.config.fixed_stop_distance = Decimal("10")
        plan.config.risk_amount = Decimal("100")
        session.update({"plan_snapshot": plan.to_dict(), "baseline_candle_ts": 1_800_000_000_000,
                        "expires_at_candle_ts": 1_800_000_000_000 + 20 * 3_600_000,
                        "instrument": {"tick_size": "0.1", "ct_val": "1", "ct_mult": "1",
                                       "lot_size": "0.1", "min_size": "0.1"}})
        candles = [
            Candle(1_800_000_000_000, Decimal("100"), Decimal("102"), Decimal("98"), Decimal("100"), Decimal("1"), True),
            Candle(1_800_003_600_000, Decimal("100"), Decimal("103"), Decimal("99"), Decimal("101"), Decimal("1"), True),
        ]
        intent, reason = monitor._prepare_resting_entry(session, plan, candles)
        self.assertFalse(reason)
        self.assertEqual(intent["price"], "95")
        self.assertEqual(intent["stop"], "85")

    def test_fixed_tp_attached_to_gtc_is_verified_without_a_second_post(self):
        monitor, session, client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        plan.config.exit_template = "fixed_1r"
        plan.config.break_even_enabled = False
        session["plan_snapshot"] = plan.to_dict()
        session["status"] = "position_unprotected"
        session["position"] = {
            "entry": "95", "initial_stop": "90", "size": "0.4", "direction": "long",
            "pos_side": None, "contract_multiplier": "1", "take_profit_algo_cl_ord_id": "combined-tpsl",
            "take_profit_intent": {
                "trigger": "100", "size": "0.4", "side": "sell", "rule_version": session["rule_version"],
            },
        }
        combined = {
            "state": "live", "instId": "BTC-USDT-SWAP", "side": "sell", "sz": "0.4",
            "reduceOnly": "true", "posSide": "net", "slTriggerPx": "90", "slOrdPx": "-1",
            "slTriggerPxType": "last", "tpTriggerPx": "100", "tpOrdPx": "-1",
            "tpTriggerPxType": "last",
        }
        client.get_order_algo = lambda *_args, **_kwargs: combined
        posts = []
        client.place_area_shape_demo_protection_algo = lambda *_args, **kwargs: posts.append(kwargs)

        monitor._ensure_take_profit(session["session_id"])

        self.assertEqual(posts, [])
        self.assertEqual(session["position"]["take_profit"], "100")
        self.assertTrue(session["position"].get("take_profit_verified_at_ms"))
        self.assertEqual(session["status"], "protected")
        # A recovery pass must not recalculate TP from the improved actual fill.
        monitor._ensure_take_profit(session["session_id"])
        self.assertEqual(posts, [])
        self.assertEqual(session["position"]["take_profit"], "100")

    def test_pause_race_without_gtc_intent_finishes_terminal_state(self):
        monitor, session, _client, _order = _fixture()
        session.update({"status": "armed", "paused": True, "cancel_requested": "cancel",
                        "resting_entry_intent": None})
        monitor._tick(session["session_id"], dict(session))
        self.assertEqual(session["status"], "cancelled")
        self.assertNotIn("cancel_requested", session)

    def test_resume_reconciles_old_gtc_before_preparing_new_epoch(self):
        monitor, session, client, _order = _fixture()
        client.get_positions = lambda *_args, **_kwargs: []
        client.get_area_shape_pending_orders = lambda *_args, **_kwargs: []
        calls = []
        credentials = monitor._runtimes[session["session_id"]].credentials
        monitor._sessions[session["session_id"]].update({
            "status": "paused", "paused": True, "account_uid": "demo-uid",
            "resting_entry_intent": {
                "entry_kind": "gtc", "cl_ord_id": "old-gtc", "side": "buy", "size": "1",
                "price": "95", "stop": "90", "stop_algo_cl_ord_id": "old-stop",
            },
        })
        session = monitor._sessions[session["session_id"]]

        def get_account_config(_credentials, *, environment):
            return SimpleNamespace(raw={"uid": "demo-uid"})

        def get_candles_history(*_args, **_kwargs):
            return [
                Candle(1_800_000_000_000, Decimal("100"), Decimal("102"), Decimal("98"), Decimal("100"), Decimal("1"), True),
                Candle(1_800_003_600_000, Decimal("100"), Decimal("103"), Decimal("99"), Decimal("101"), Decimal("1"), True),
            ]

        order = SimpleNamespace(
            state="live", ord_id="old-order", avg_price=Decimal("0"), filled_size=Decimal("0"),
            raw={"instId": "BTC-USDT-SWAP", "clOrdId": "old-gtc", "side": "buy",
                 "ordType": "limit", "sz": "1", "px": "95"},
        )

        def get_order(_credentials, _config, *, inst_id, cl_ord_id=None, ord_id=None):
            calls.append(("get", cl_ord_id))
            return order

        def cancel_order(_credentials, _config, *, inst_id, cl_ord_id=None, ord_id=None):
            calls.append(("cancel", cl_ord_id))
            order.state = "canceled"

        client.get_account_config = get_account_config
        client.get_candles_history = get_candles_history
        client.get_order = get_order
        client.cancel_order = cancel_order
        monitor._sessions[session["session_id"]]["api_key_sha256"] = credential_fingerprint(credentials.api_key)
        monitor._sessions[session["session_id"]]["profile_name"] = "demo-profile"
        result = monitor.resume_session(session["session_id"], runtime=monitor._runtimes[session["session_id"]], unlocked=True)
        self.assertEqual(calls, [("get", "old-gtc"), ("cancel", "old-gtc"), ("get", "old-gtc")])
        self.assertEqual(result["status"], "armed")
        self.assertIsNone(result["resting_entry_intent"])

    def test_resting_entry_includes_target_buffer_in_minimum_space(self):
        monitor, session, _client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        plan.config.entry_trigger_mode = "direct_touch"
        plan.config.atr_period = 2
        plan.config.stop_basis = "fixed_distance"
        plan.config.fixed_stop_distance = Decimal("5")
        plan.config.stop_offset_atr = Decimal("0.5")
        plan.config.target_buffer_atr = Decimal("0.5")
        plan.config.risk_amount = Decimal("100")
        plan.pressure_price = Decimal("100.9")
        session.update({"plan_snapshot": plan.to_dict(), "baseline_candle_ts": 1_800_000_000_000,
                        "expires_at_candle_ts": 1_800_000_000_000 + 20 * 3_600_000,
                        "instrument": {"tick_size": "0.1", "ct_val": "1", "ct_mult": "1",
                                       "lot_size": "0.1", "min_size": "0.1"}})
        candles = [
            Candle(1_800_000_000_000, Decimal("100"), Decimal("102"), Decimal("98"), Decimal("100"), Decimal("1"), True),
            Candle(1_800_003_600_000, Decimal("100"), Decimal("103"), Decimal("99"), Decimal("101"), Decimal("1"), True),
        ]
        intent, reason = monitor._prepare_resting_entry(session, plan, candles)
        self.assertIsNone(intent)
        self.assertIn("最低2R", reason)

    def test_protection_verification_requires_live_last_market_reduceonly(self):
        base = {"state": "live", "instId": "BTC-USDT-SWAP", "side": "sell", "sz": "1",
                "reduceOnly": "true", "posSide": "net", "slTriggerPx": "90",
                "slTriggerPxType": "last", "slOrdPx": "-1"}
        kwargs = dict(inst_id="BTC-USDT-SWAP", side="sell", size=Decimal("1"), trigger=Decimal("90"),
                      kind="sl", pos_side=None, position_mode="net")
        self.assertTrue(_verified_protection(base, **kwargs))
        for field, value in (("state", "effective"), ("slTriggerPxType", "mark"), ("slOrdPx", "89")):
            changed = dict(base, **{field: value})
            self.assertFalse(_verified_protection(changed, **kwargs))

    def test_sessions_returns_deepcopy_and_pending_entry_cannot_be_cancelled(self):
        monitor, session, _client, _order = _fixture()
        session["status"] = "needs_manual_rearm"
        session["position"] = None
        snapshot = monitor.sessions()[0]
        snapshot["plan_snapshot"]["config"]["direction"] = "short"
        self.assertEqual(session["plan_snapshot"]["config"]["direction"], "long")
        with self.assertRaises(ValueError):
            monitor.cancel_session(session["session_id"])

    def test_pause_cancels_exchange_trigger_and_waits_for_terminal_confirmation(self):
        monitor, session, client, _order = _fixture()
        session["pending_intent"]["trigger_px"] = "100"
        algo_state = {"state": "live", "ordIdList": [], "algoClOrdId": "entry-id",
                      "instId": "BTC-USDT-SWAP", "side": "buy", "sz": "1", "ordType": "trigger",
                      "triggerPx": "100", "triggerPxType": "last", "ordPx": "100"}
        cancel_calls = []

        def get_algo(credentials, *, environment, inst_id, algo_id=None, algo_cl_ord_id=None):
            return dict(algo_state)

        def cancel_algo(credentials, *, environment, inst_id, algo_id=None, algo_cl_ord_id=None):
            cancel_calls.append(algo_cl_ord_id)
            algo_state["state"] = "canceled"
            return SimpleNamespace()

        client.get_order_algo = get_algo
        client.cancel_algo_order = cancel_algo
        monitor.pause_session(session["session_id"])
        self.assertEqual(session["status"], "entry_intent")
        self.assertEqual(session["cancel_requested"], "pause")

        monitor._reconcile_entry_intent(session["session_id"])

        self.assertEqual(cancel_calls, ["entry-id"])
        self.assertEqual(session["status"], "paused")
        self.assertIsNone(session["pending_intent"])

    def test_baseline_and_unconfirmed_candles_do_not_emit_execution_signals(self):
        monitor, session, _client, _order = _fixture()
        plan = AreaShapePlan.from_dict(session["plan_snapshot"])
        baseline = 1_800_000_000_000
        session.update({"status": "armed", "signal_cursor_ts": baseline, "baseline_candle_ts": baseline,
                        "expires_at_candle_ts": baseline + 24 * 3_600_000})
        class CandleClient:
            def get_candles_history(self, *_args, **_kwargs):
                return [SimpleNamespace(ts=baseline, confirmed=True),
                        SimpleNamespace(ts=baseline + 3_600_000, confirmed=False)]
        monitor._clients[session["session_id"]] = CandleClient()
        monitor._sessions[session["session_id"]] = session
        with patch("okx_quant.area_shape_execution_monitor.AreaShapePlan.observe", autospec=True) as observe:
            monitor._check_new_signals(session["session_id"])
        observe.assert_not_called()
        self.assertEqual(session["status"], "armed")

    def test_immediate_fok_is_not_placed_for_a_stale_confirmed_signal(self):
        api_key = "fake-demo-key"
        credentials = SimpleNamespace(api_key=api_key, profile_name="demo-profile")
        runtime = SimpleNamespace(environment="demo", credential_profile_name="demo-profile", credentials=credentials,
                                  position_mode="net", trade_mode="cross")
        plan = AreaShapePlan.create(profile_name="demo-profile", environment="demo", symbol="BTC-USDT-SWAP",
                                    support_price=Decimal("90"), pressure_price=Decimal("130"),
                                    config=AreaShapeConfig(
                                        notification_events={"signal": False, "accepted": False,
                                                             "filled": False, "error": False},
                                    ))
        plan.status = "monitoring"
        close_ts = 1_800_000_000_000
        session_id = "breakout-session"
        session = {"session_id": session_id, "plan_id": plan.plan_id, "plan_snapshot": plan.to_dict(),
                   "profile_name": "demo-profile", "environment": "demo", "api_key_sha256": credential_fingerprint(api_key),
                   "symbol": "BTC-USDT-SWAP", "status": "signal_pending", "baseline_candle_ts": close_ts - 3_600_000,
                   "expires_at_candle_ts": close_ts + 24 * 3_600_000, "signal_cursor_ts": close_ts,
                   "signal_pending": {"signal_candle_ts": close_ts, "signal_key": "breakout", "entry_trigger": "101"},
                   "events": []}
        class BreakoutClient:
            def get_candles_history(self, *_args, **_kwargs):
                return [SimpleNamespace(ts=close_ts, confirmed=True)]
            def get_trigger_price(self, *_args, **_kwargs):
                return Decimal("100")
        monitor = AreaShapeDemoExecutionMonitor(store_load=lambda: [], store_save=lambda _rows: None)
        session.setdefault("rule_version", AREA_SHAPE_EXECUTION_RULE_VERSION)
        monitor._sessions[session_id] = session
        monitor._runtimes[session_id] = runtime
        monitor._clients[session_id] = BreakoutClient()
        with patch("okx_quant.area_shape_execution_monitor.time.time", return_value=(close_ts + 90 * 60_000) / 1000):
            monitor._try_live_entry(session_id)
        self.assertEqual(session["status"], "armed")
        self.assertIsNone(session.get("pending_intent"))


if __name__ == "__main__":
    unittest.main()
